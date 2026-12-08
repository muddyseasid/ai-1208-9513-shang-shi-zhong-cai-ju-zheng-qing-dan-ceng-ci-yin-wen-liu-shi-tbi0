"""Quarantine vault for unclosed citations, anchor violations, stale revisions, and stream resync."""

from __future__ import annotations

import re
import threading
from collections import Counter, deque

from arbitration_exhibit_nlp.anchor_consistency_guard.contracts import GuardVerdict, ViolationCode
from arbitration_exhibit_nlp.arbitration_wal_store.service import ArbitrationWalStore
from arbitration_exhibit_nlp.exhibit_tree_fsm.contracts import ExhibitNode, FsmAnomaly, FsmAnomalyCode

from .contracts import (
    QuarantineCategory,
    ResyncPlan,
    VaultConfig,
    VaultSummary,
    VaultedCitation,
)

_RESYNC_MARKER_RE = re.compile(
    rb"(\x1e|@sync\b|\n\[(?:P|PG:|p\.)\d+(?::\d+)?\]|\n\xc2\xa7\d+)",
)

_FSM_CATEGORY_MAP: dict[FsmAnomalyCode, QuarantineCategory] = {
    FsmAnomalyCode.DEPTH_OVERFLOW: QuarantineCategory.DEPTH_OVERFLOW,
    FsmAnomalyCode.FRAME_TOKEN_LIMIT: QuarantineCategory.UNCLOSED_NESTING,
    FsmAnomalyCode.UNEXPECTED_RBRACE: QuarantineCategory.ILLEGAL_TRANSITION,
    FsmAnomalyCode.MISSING_KIND_HEADER: QuarantineCategory.ILLEGAL_TRANSITION,
    FsmAnomalyCode.UNKNOWN_NODE_KIND: QuarantineCategory.ILLEGAL_TRANSITION,
    FsmAnomalyCode.MISMATCHED_QUOTE_DELIM: QuarantineCategory.UNCLOSED_NESTING,
    FsmAnomalyCode.UNCLOSED_QUOTE_IN_FRAME: QuarantineCategory.UNCLOSED_NESTING,
    FsmAnomalyCode.UNCLOSED_FRAME_RESYNC: QuarantineCategory.UNCLOSED_NESTING,
    FsmAnomalyCode.TRUNCATED_EOF_FRAME: QuarantineCategory.TRUNCATED_EOF,
    FsmAnomalyCode.EMPTY_CITATION_BODY: QuarantineCategory.RULE_VIOLATION,
    FsmAnomalyCode.STALE_REVISION_ABORT: QuarantineCategory.STALE_REVISION_PARTIAL,
}

_VIOLATION_CATEGORY_MAP: dict[ViolationCode, QuarantineCategory] = {
    ViolationCode.REVISION_MISMATCH: QuarantineCategory.STALE_REVISION_PARTIAL,
    ViolationCode.EXH_NOT_FOUND: QuarantineCategory.INVALID_EXHIBIT,
    ViolationCode.EXH_REVOKED: QuarantineCategory.REVOKED_EXHIBIT,
    ViolationCode.EXH_WITHDRAWN: QuarantineCategory.REVOKED_EXHIBIT,
    ViolationCode.EXH_SUPERSEDED: QuarantineCategory.REVOKED_EXHIBIT,
    ViolationCode.PAGE_JUMP_BACKWARD: QuarantineCategory.PAGE_MONOTONICITY,
    ViolationCode.PAGE_OUT_OF_RANGE: QuarantineCategory.PAGE_MONOTONICITY,
    ViolationCode.INVALID_PAGE_RANGE: QuarantineCategory.PAGE_MONOTONICITY,
    ViolationCode.MISSING_XREF_TARGET: QuarantineCategory.RULE_VIOLATION,
    ViolationCode.EMPTY_REBUTTAL_RATIONALE: QuarantineCategory.RULE_VIOLATION,
    ViolationCode.INVALID_ANCHOR_SPAN: QuarantineCategory.ILLEGAL_TRANSITION,
}


class UnclosedCiteVault:
    """Bounded in-memory ring + SQLite WAL audit store for isolated faulty arbitration citations."""

    def __init__(self, wal_store: ArbitrationWalStore, config: VaultConfig | None = None) -> None:
        self._store = wal_store
        self.config = config or VaultConfig()
        self.config.validate()
        self._lock = threading.RLock()
        self._ring: deque[VaultedCitation] = deque(maxlen=self.config.max_in_memory_records)
        self._total_count = 0
        self._category_counts: Counter[str] = Counter()
        self._docket_counts: Counter[str] = Counter()

    def isolate_fsm_anomaly(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        anomaly: FsmAnomaly,
    ) -> VaultedCitation:
        category = _FSM_CATEGORY_MAP.get(anomaly.code, QuarantineCategory.ILLEGAL_TRANSITION)
        return self._persist_item(
            session_id=session_id,
            docket_id=docket_id,
            revision=revision,
            category=category,
            fault_code=anomaly.code.value,
            byte_offset=anomaly.byte_offset,
            char_offset=anomaly.char_offset,
            raw_excerpt=anomaly.excerpt,
            reason=anomaly.detail,
        )

    def isolate_guard_rejection(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        node: ExhibitNode,
        verdict: GuardVerdict,
    ) -> list[VaultedCitation]:
        saved: list[VaultedCitation] = []
        excerpt = f"{{{node.kind.value}:{node.exhibit_id} «{node.quote_text[:100]}»}}"
        if not verdict.violations:
            saved.append(
                self._persist_item(
                    session_id=session_id,
                    docket_id=docket_id,
                    revision=revision,
                    category=QuarantineCategory.RULE_VIOLATION,
                    fault_code=verdict.status.value,
                    byte_offset=node.byte_start,
                    char_offset=node.char_start,
                    raw_excerpt=excerpt,
                    reason="rejected by consistency guard without explicit violation list",
                )
            )
            return saved

        for violation in verdict.violations:
            category = _VIOLATION_CATEGORY_MAP.get(violation.code, QuarantineCategory.RULE_VIOLATION)
            saved.append(
                self._persist_item(
                    session_id=session_id,
                    docket_id=docket_id,
                    revision=revision,
                    category=category,
                    fault_code=violation.code.value,
                    byte_offset=violation.byte_offset,
                    char_offset=violation.char_offset,
                    raw_excerpt=excerpt,
                    reason=violation.detail,
                )
            )
        return saved

    def isolate_decode_fault(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        fault_code: str,
        byte_offset: int,
        char_offset: int,
        raw_excerpt: str,
        detail: str,
    ) -> VaultedCitation:
        return self._persist_item(
            session_id=session_id,
            docket_id=docket_id,
            revision=revision,
            category=QuarantineCategory.ENCODING_FAULT,
            fault_code=fault_code,
            byte_offset=byte_offset,
            char_offset=char_offset,
            raw_excerpt=raw_excerpt,
            reason=detail,
        )

    def isolate_stale_partial(
        self,
        session_id: str,
        docket_id: str,
        bound_revision: str,
        active_revision: str | None,
        byte_offset: int,
        char_offset: int,
        raw_excerpt: str,
    ) -> VaultedCitation:
        detail = (
            f"isolated uncommitted partial frame after revision changed "
            f"from {bound_revision} to {active_revision}"
        )
        return self._persist_item(
            session_id=session_id,
            docket_id=docket_id,
            revision=bound_revision,
            category=QuarantineCategory.STALE_REVISION_PARTIAL,
            fault_code="stale_revision_partial",
            byte_offset=byte_offset,
            char_offset=char_offset,
            raw_excerpt=raw_excerpt,
            reason=detail,
        )

    def plan_resync(self, raw_tail: bytes, base_byte_offset: int = 0) -> ResyncPlan:
        """Scan corrupted byte tail to locate the next clean top-level frame anchor."""
        if not raw_tail:
            return ResyncPlan(
                found=False,
                marker_kind="none",
                relative_offset=0,
                absolute_byte_offset=base_byte_offset,
                discarded_bytes=0,
                remainder=b"",
            )
        match = _RESYNC_MARKER_RE.search(raw_tail)
        if match is None:
            return ResyncPlan(
                found=False,
                marker_kind="none",
                relative_offset=len(raw_tail),
                absolute_byte_offset=base_byte_offset + len(raw_tail),
                discarded_bytes=len(raw_tail),
                remainder=b"",
            )

        token = match.group(1)
        start = match.start(1)
        if token == b"\x1e":
            marker_kind = "record_separator"
            resume_at = match.end(1)
        elif token.startswith(b"@sync"):
            marker_kind = "sync_directive"
            resume_at = match.end(1)
        elif token.startswith(b"\n["):
            marker_kind = "page_anchor"
            resume_at = start + 1
        else:
            marker_kind = "section_anchor"
            resume_at = start + 1

        return ResyncPlan(
            found=True,
            marker_kind=marker_kind,
            relative_offset=resume_at,
            absolute_byte_offset=base_byte_offset + resume_at,
            discarded_bytes=resume_at,
            remainder=raw_tail[resume_at:],
        )

    def recent_items(self, docket_id: str | None = None, limit: int = 100) -> list[VaultedCitation]:
        with self._lock:
            items = list(self._ring)
        if docket_id is not None:
            items = [item for item in items if item.docket_id == docket_id]
        return items[-max(1, int(limit)):]

    def summary(self) -> VaultSummary:
        with self._lock:
            return VaultSummary(
                total_quarantined=self._total_count,
                in_memory_retained=len(self._ring),
                by_category=dict(self._category_counts),
                by_docket=dict(self._docket_counts),
            )

    def _persist_item(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        category: QuarantineCategory,
        fault_code: str,
        byte_offset: int,
        char_offset: int,
        raw_excerpt: str,
        reason: str,
    ) -> VaultedCitation:
        trimmed = raw_excerpt[: self.config.max_excerpt_chars]
        stored = self._store.record_quarantine(
            session_id=session_id,
            docket_id=docket_id,
            revision=revision,
            fault_code=fault_code,
            byte_offset=byte_offset,
            char_offset=char_offset,
            raw_excerpt=trimmed,
            reason=reason,
        )
        item = VaultedCitation(
            record_id=stored.record_id,
            session_id=session_id,
            docket_id=docket_id,
            revision=revision,
            category=category,
            fault_code=fault_code,
            byte_offset=byte_offset,
            char_offset=char_offset,
            raw_excerpt=trimmed,
            reason=reason,
        )
        with self._lock:
            self._ring.append(item)
            self._total_count += 1
            self._category_counts[category.value] += 1
            self._docket_counts[docket_id] += 1
        return item
