"""Validator enforcing page monotonicity, exhibit registry presence, and revision alignment."""

from __future__ import annotations

from arbitration_exhibit_nlp.arbitration_wal_store.contracts import (
    DocketRevisionRecord,
    ExhibitRegistryEntry,
    ExhibitStatus,
    RevisionNotFoundError,
)
from arbitration_exhibit_nlp.arbitration_wal_store.service import ArbitrationWalStore
from arbitration_exhibit_nlp.exhibit_tree_fsm.contracts import ExhibitNode, NodeKind

from .contracts import (
    GuardConfig,
    GuardVerdict,
    GuardViolation,
    VerdictStatus,
    ViolationCode,
)


class AnchorConsistencyGuard:
    """Checks parsed exhibit citation trees against active docket revision rules and watermarks."""

    def __init__(self, wal_store: ArbitrationWalStore, config: GuardConfig | None = None) -> None:
        self._store = wal_store
        self.config = config or GuardConfig()
        self.config.validate()
        self._session_page_watermarks: dict[str, int] = {}

    def session_watermark(self, session_id: str) -> int:
        return self._session_page_watermarks.get(session_id, 0)

    def reset_session_watermark(self, session_id: str, page: int = 0) -> None:
        self._session_page_watermarks[session_id] = max(0, int(page))

    def evaluate_node(
        self,
        session_id: str,
        docket_id: str,
        bound_revision: str,
        node: ExhibitNode,
    ) -> GuardVerdict:
        """Verify revision alignment, page monotonicity, exhibit registry existence, and rules."""
        try:
            active_rev_rec = self._store.get_active_revision(docket_id)
        except RevisionNotFoundError:
            violation = GuardViolation(
                code=ViolationCode.REVISION_MISMATCH,
                exhibit_id=node.exhibit_id,
                page_observed=node.page_start,
                char_offset=node.char_start,
                byte_offset=node.byte_start,
                detail=f"no active revision registered for docket={docket_id}",
            )
            return GuardVerdict(
                status=VerdictStatus.STALE_REVISION,
                docket_id=docket_id,
                checked_revision=bound_revision,
                active_revision=None,
                validated_exhibits=(),
                max_page_observed=node.page_end,
                violations=(violation,),
            )

        if active_rev_rec.revision != bound_revision:
            violation = GuardViolation(
                code=ViolationCode.REVISION_MISMATCH,
                exhibit_id=node.exhibit_id,
                page_observed=node.page_start,
                char_offset=node.char_start,
                byte_offset=node.byte_start,
                detail=(
                    f"session bound to stale revision={bound_revision}, "
                    f"active revision is {active_rev_rec.revision}"
                ),
            )
            return GuardVerdict(
                status=VerdictStatus.STALE_REVISION,
                docket_id=docket_id,
                checked_revision=bound_revision,
                active_revision=active_rev_rec.revision,
                validated_exhibits=(),
                max_page_observed=node.page_end,
                violations=(violation,),
            )

        violations: list[GuardViolation] = []
        validated_exhibits: list[str] = []
        rules = active_rev_rec.rules
        enforce_monotonic = bool(rules.get("enforce_monotonic_pages", self.config.enforce_monotonic_pages))
        enforce_bounds = bool(rules.get("enforce_registered_page_bounds", self.config.enforce_registered_page_bounds))

        baseline_page = 0 if node.reset_baseline else self._session_page_watermarks.get(session_id, 0)
        cursor_page = baseline_page

        if enforce_monotonic:
            cursor_page = self._check_monotonic_pages(node, cursor_page, violations)
        else:
            cursor_page = max(cursor_page, self._max_page_in_tree(node))

        self._validate_subtree(
            node=node,
            revision_rec=active_rev_rec,
            enforce_bounds=enforce_bounds,
            validated_exhibits=validated_exhibits,
            violations=violations,
        )

        if violations:
            return GuardVerdict(
                status=VerdictStatus.QUARANTINE,
                docket_id=docket_id,
                checked_revision=bound_revision,
                active_revision=active_rev_rec.revision,
                validated_exhibits=tuple(validated_exhibits),
                max_page_observed=cursor_page,
                violations=tuple(violations),
            )

        self._session_page_watermarks[session_id] = max(cursor_page, node.page_end)
        return GuardVerdict(
            status=VerdictStatus.PASS,
            docket_id=docket_id,
            checked_revision=bound_revision,
            active_revision=active_rev_rec.revision,
            validated_exhibits=tuple(validated_exhibits),
            max_page_observed=self._session_page_watermarks[session_id],
            violations=(),
        )

    def _check_monotonic_pages(
        self,
        node: ExhibitNode,
        prev_page: int,
        violations: list[GuardViolation],
    ) -> int:
        cursor = prev_page
        seq = list(node.page_sequence)
        if not seq and node.page_start > 0:
            seq.append(node.page_start)
            if node.page_end > 0 and node.page_end != node.page_start:
                seq.append(node.page_end)

        for pg in seq:
            if pg <= 0:
                continue
            if cursor > 0 and pg < cursor:
                violations.append(
                    GuardViolation(
                        code=ViolationCode.PAGE_JUMP_BACKWARD,
                        exhibit_id=node.exhibit_id,
                        page_observed=pg,
                        char_offset=node.char_start,
                        byte_offset=node.byte_start,
                        detail=f"non-monotonic page anchor jump from P{cursor} backward to P{pg}",
                    )
                )
            else:
                cursor = pg
        return cursor

    def _validate_subtree(
        self,
        node: ExhibitNode,
        revision_rec: DocketRevisionRecord,
        enforce_bounds: bool,
        validated_exhibits: list[str],
        violations: list[GuardViolation],
    ) -> None:
        if node.char_start < 0 or node.char_end <= node.char_start or node.byte_start < 0 or node.byte_end <= node.byte_start:
            violations.append(
                GuardViolation(
                    code=ViolationCode.INVALID_ANCHOR_SPAN,
                    exhibit_id=node.exhibit_id,
                    page_observed=node.page_start,
                    char_offset=node.char_start,
                    byte_offset=node.byte_start,
                    detail=(
                        f"corrupt anchor span chars=({node.char_start},{node.char_end}) "
                        f"bytes=({node.byte_start},{node.byte_end})"
                    ),
                )
            )

        if (
            node.declared_page_start is not None
            and node.declared_page_end is not None
            and node.declared_page_end < node.declared_page_start
        ):
            violations.append(
                GuardViolation(
                    code=ViolationCode.INVALID_PAGE_RANGE,
                    exhibit_id=node.exhibit_id,
                    page_observed=node.declared_page_start,
                    char_offset=node.char_start,
                    byte_offset=node.byte_start,
                    detail=f"reversed declared page range {node.declared_page_start}-{node.declared_page_end}",
                )
            )

        if node.kind == NodeKind.XREF and not node.xref_targets and "ref" not in node.attr_dict():
            violations.append(
                GuardViolation(
                    code=ViolationCode.MISSING_XREF_TARGET,
                    exhibit_id=node.exhibit_id,
                    page_observed=node.page_start,
                    char_offset=node.char_start,
                    byte_offset=node.byte_start,
                    detail="cross-reference block must specify at least one target exhibit via '->' or ref=",
                )
            )

        if node.kind == NodeKind.REBUTTAL and self.config.require_rebuttal_rationale:
            has_text = bool(node.quote_text.strip()) or any(c.quote_text.strip() for c in node.children)
            if not has_text:
                violations.append(
                    GuardViolation(
                        code=ViolationCode.EMPTY_REBUTTAL_RATIONALE,
                        exhibit_id=node.exhibit_id,
                        page_observed=node.page_start,
                        char_offset=node.char_start,
                        byte_offset=node.byte_start,
                        detail="rebuttal block must contain non-empty cross-examination rationale",
                    )
                )

        referenced = node.all_referenced_exhibits()
        resolved_entries: list[ExhibitRegistryEntry] = []
        for exh_id in referenced:
            entry = revision_rec.exhibits.get(exh_id)
            if entry is None:
                violations.append(
                    GuardViolation(
                        code=ViolationCode.EXH_NOT_FOUND,
                        exhibit_id=exh_id,
                        page_observed=node.page_start,
                        char_offset=node.char_start,
                        byte_offset=node.byte_start,
                        detail=f"exhibit {exh_id!r} not registered in revision {revision_rec.revision}",
                    )
                )
                continue
            if self.config.reject_revoked_exhibits and entry.status != ExhibitStatus.VALID:
                code_map = {
                    ExhibitStatus.REVOKED: ViolationCode.EXH_REVOKED,
                    ExhibitStatus.WITHDRAWN: ViolationCode.EXH_WITHDRAWN,
                    ExhibitStatus.SUPERSEDED: ViolationCode.EXH_SUPERSEDED,
                }
                violations.append(
                    GuardViolation(
                        code=code_map.get(entry.status, ViolationCode.EXH_REVOKED),
                        exhibit_id=exh_id,
                        page_observed=node.page_start,
                        char_offset=node.char_start,
                        byte_offset=node.byte_start,
                        detail=f"exhibit {exh_id!r} has non-admissible status={entry.status.value}",
                    )
                )
                continue
            resolved_entries.append(entry)
            if exh_id not in validated_exhibits:
                validated_exhibits.append(exh_id)

        if enforce_bounds and resolved_entries:
            self._check_page_bounds(node, resolved_entries, violations)

        for child in node.children:
            self._validate_subtree(
                node=child,
                revision_rec=revision_rec,
                enforce_bounds=enforce_bounds,
                validated_exhibits=validated_exhibits,
                violations=violations,
            )

    @staticmethod
    def _check_page_bounds(
        node: ExhibitNode,
        entries: list[ExhibitRegistryEntry],
        violations: list[GuardViolation],
    ) -> None:
        eff_start = node.declared_page_start if node.declared_page_start is not None else node.page_start
        eff_end = node.declared_page_end if node.declared_page_end is not None else node.page_end
        if eff_start <= 0 and eff_end <= 0:
            return
        if eff_end <= 0:
            eff_end = eff_start
        if eff_start <= 0:
            eff_start = eff_end

        if node.kind == NodeKind.EXHIBIT:
            primary = entries[0]
            if eff_start < primary.page_min or eff_end > primary.page_max:
                violations.append(
                    GuardViolation(
                        code=ViolationCode.PAGE_OUT_OF_RANGE,
                        exhibit_id=primary.exhibit_id,
                        page_observed=eff_end,
                        char_offset=node.char_start,
                        byte_offset=node.byte_start,
                        detail=(
                            f"cited pages P{eff_start}-P{eff_end} fall outside registered range "
                            f"P{primary.page_min}-P{primary.page_max} for {primary.exhibit_id}"
                        ),
                    )
                )
            return

        union_min = min(e.page_min for e in entries)
        union_max = max(e.page_max for e in entries)
        if eff_start < union_min or eff_end > union_max:
            violations.append(
                GuardViolation(
                    code=ViolationCode.PAGE_OUT_OF_RANGE,
                    exhibit_id=node.exhibit_id,
                    page_observed=eff_end,
                    char_offset=node.char_start,
                    byte_offset=node.byte_start,
                    detail=(
                        f"cross-reference pages P{eff_start}-P{eff_end} exceed combined registered "
                        f"span P{union_min}-P{union_max}"
                    ),
                )
            )

    @classmethod
    def _max_page_in_tree(cls, node: ExhibitNode) -> int:
        best = max(node.page_start, node.page_end)
        for child in node.children:
            best = max(best, cls._max_page_in_tree(child))
        return best
