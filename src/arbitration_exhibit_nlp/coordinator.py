"""End-to-end coordinator wiring all eight arbitration exhibit streaming subsystems."""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Sequence

from .anchor_consistency_guard import AnchorConsistencyGuard, GuardConfig
from .arbitration_wal_store import (
    ArbitrationWalStore,
    CommittedNodeRecord,
    DocketRevisionRecord,
    ExhibitRegistryEntry,
    QuarantineEntryRecord,
)
from .docket_stream_intake import DocketStreamIntake, IntakeConfig, IntakeSessionMetrics
from .exhibit_tree_fsm import ExhibitTreeFsm, FsmConfig
from .filing_receipt_ledger import (
    FilingConflictError,
    FilingReceipt,
    FilingReceiptLedger,
    LedgerConfig,
)
from .nested_quote_lexer import LexerConfig, NestedQuoteLexer
from .tree_emit_arbiter import (
    ArbiterConfig,
    ArbitrationDecision,
    DecisionOutcome,
    EmittedTreeEvent,
    TreeEmitArbiter,
)
from .unclosed_cite_vault import UnclosedCiteVault, VaultConfig, VaultedCitation
from .utf8_anchor_tracker import DecodeFaultKind, DecoderConfig, Utf8AnchorTracker


@dataclass(frozen=True)
class PipelineConfig:
    intake: IntakeConfig = field(default_factory=IntakeConfig)
    decoder: DecoderConfig = field(default_factory=DecoderConfig)
    lexer: LexerConfig = field(default_factory=LexerConfig)
    fsm: FsmConfig = field(default_factory=FsmConfig)
    guard: GuardConfig = field(default_factory=GuardConfig)
    arbiter: ArbiterConfig = field(default_factory=ArbiterConfig)
    vault: VaultConfig = field(default_factory=VaultConfig)
    ledger: LedgerConfig = field(default_factory=LedgerConfig)
    db_filename: str = "arbitration_docket.sqlite3"
    busy_timeout_ms: int = 5000

    @classmethod
    def from_json_file(cls, path: Path) -> PipelineConfig:
        raw = json.loads(path.read_text(encoding="utf-8"))
        storage = raw.get("storage", {})
        ledger_raw = raw.get("ledger", {})
        return cls(
            intake=IntakeConfig(**raw.get("intake", {})),
            decoder=DecoderConfig(**raw.get("decoder", {})),
            lexer=LexerConfig(**raw.get("lexer", {})),
            fsm=FsmConfig(**raw.get("fsm", {})),
            guard=GuardConfig(**raw.get("guard", {})),
            arbiter=ArbiterConfig(**raw.get("arbiter", {})),
            vault=VaultConfig(**raw.get("vault", {})),
            ledger=LedgerConfig(**ledger_raw),
            db_filename=str(storage.get("db_filename", "arbitration_docket.sqlite3")),
            busy_timeout_ms=int(storage.get("busy_timeout_ms", 5000)),
        )


@dataclass(frozen=True)
class IngestChunkReport:
    session_id: str
    docket_id: str
    bound_revision: str
    revision_stale: bool
    bytes_processed: int
    chars_decoded: int
    emitted_events: tuple[EmittedTreeEvent, ...]
    quarantined_items: tuple[VaultedCitation, ...]
    decisions: tuple[ArbitrationDecision, ...]
    pending_depth: int
    eof: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "bound_revision": self.bound_revision,
            "revision_stale": self.revision_stale,
            "bytes_processed": self.bytes_processed,
            "chars_decoded": self.chars_decoded,
            "emitted_events": [e.to_dict() for e in self.emitted_events],
            "quarantined_items": [q.to_dict() for q in self.quarantined_items],
            "pending_depth": self.pending_depth,
            "eof": self.eof,
        }


@dataclass(frozen=True)
class FilingSubmissionResult:
    """Outcome of a clerk filing: receipt plus the streaming report behind it."""

    receipt: FilingReceipt
    report: IngestChunkReport | None
    replayed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt": self.receipt.to_dict(),
            "checklist": self.receipt.to_checklist(),
            "replayed": self.replayed,
            "report": self.report.to_dict() if self.report is not None else None,
        }


class _SessionProcessors:
    __slots__ = ("docket_id", "bound_revision", "decoder", "lexer", "fsm")

    def __init__(
        self,
        docket_id: str,
        bound_revision: str,
        decoder: Utf8AnchorTracker,
        lexer: NestedQuoteLexer,
        fsm: ExhibitTreeFsm,
    ) -> None:
        self.docket_id = docket_id
        self.bound_revision = bound_revision
        self.decoder = decoder
        self.lexer = lexer
        self.fsm = fsm


class ArbitrationStreamPipeline:
    """Thread-safe orchestrator propagating revisions and streaming bytes across all 8 subsystems."""

    def __init__(self, data_dir: str | Path, config: PipelineConfig | None = None) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config = config or self._load_default_config()
        self._lock = threading.RLock()

        db_path = self.data_dir / self.config.db_filename
        self.wal_store = ArbitrationWalStore(db_path, busy_timeout_ms=self.config.busy_timeout_ms)
        self.intake = DocketStreamIntake(self.wal_store, self.config.intake)
        self.guard = AnchorConsistencyGuard(self.wal_store, self.config.guard)
        self.arbiter = TreeEmitArbiter(self.wal_store, self.guard, self.config.arbiter)
        self.vault = UnclosedCiteVault(self.wal_store, self.config.vault)
        self.receipt_ledger = FilingReceiptLedger(self.wal_store, self.config.ledger)
        self._processors: dict[str, _SessionProcessors] = {}

    @staticmethod
    def _load_default_config() -> PipelineConfig:
        candidate = Path(__file__).resolve().parents[2] / "config" / "defaults.json"
        if candidate.is_file():
            try:
                return PipelineConfig.from_json_file(candidate)
            except Exception:
                return PipelineConfig()
        return PipelineConfig()

    def close(self) -> None:
        with self._lock:
            self.wal_store.close()

    def publish_revision(
        self,
        docket_id: str,
        revision: str,
        exhibits: Sequence[ExhibitRegistryEntry],
        rules: dict[str, Any] | None = None,
        expected_current_revision: str | None = None,
    ) -> tuple[DocketRevisionRecord, list[VaultedCitation]]:
        with self._lock:
            record, invalidated_ids = self.wal_store.publish_revision(
                docket_id=docket_id,
                revision=revision,
                exhibits=exhibits,
                rules=rules,
                expected_current_revision=expected_current_revision,
            )
            self.receipt_ledger.mark_superseded(docket_id, revision)
            isolated = self._quarantine_invalidated_sessions(invalidated_ids, revision)
            return record, isolated

    def rollback_revision(
        self,
        docket_id: str,
        target_revision: str,
        expected_current_revision: str | None = None,
    ) -> tuple[DocketRevisionRecord, list[VaultedCitation]]:
        with self._lock:
            record, invalidated_ids = self.wal_store.rollback_revision(
                docket_id=docket_id,
                target_revision=target_revision,
                expected_current_revision=expected_current_revision,
            )
            self.receipt_ledger.mark_superseded(docket_id, target_revision)
            isolated = self._quarantine_invalidated_sessions(invalidated_ids, target_revision)
            return record, isolated

    def open_session(self, session_id: str, docket_id: str) -> IntakeSessionMetrics:
        with self._lock:
            metrics = self.intake.register_session(session_id, docket_id)
            if session_id not in self._processors:
                self._processors[session_id] = _SessionProcessors(
                    docket_id=metrics.docket_id,
                    bound_revision=metrics.bound_revision,
                    decoder=Utf8AnchorTracker(self.config.decoder),
                    lexer=NestedQuoteLexer(self.config.lexer),
                    fsm=ExhibitTreeFsm(self.config.fsm),
                )
            return metrics

    def ingest_chunk(
        self,
        session_id: str,
        chunk: bytes | bytearray | memoryview,
        eof: bool = False,
    ) -> IngestChunkReport:
        with self._lock:
            proc = self._processors.get(session_id)
            if proc is None:
                raise KeyError(f"session_id={session_id!r} not opened in pipeline")
            self.intake.push_chunk(session_id, chunk, eof=eof)
            return self._drain_and_process(session_id, proc, expect_eof=eof)

    def ingest_stream(
        self,
        session_id: str,
        docket_id: str,
        chunks: Iterable[bytes],
    ) -> IngestChunkReport:
        chunk_list = list(chunks)
        with self._lock:
            self.open_session(session_id, docket_id)
            total_bytes = 0
            total_chars = 0
            all_events: list[EmittedTreeEvent] = []
            all_quarantined: list[VaultedCitation] = []
            all_decisions: list[ArbitrationDecision] = []
            revision_stale = False
            pending_depth = 0
            bound_rev = self._processors[session_id].bound_revision

            if not chunk_list:
                rep = self.ingest_chunk(session_id, b"", eof=True)
                self.close_session(session_id)
                return rep

            for idx, piece in enumerate(chunk_list):
                is_last = idx == len(chunk_list) - 1
                rep = self.ingest_chunk(session_id, piece, eof=is_last)
                total_bytes += rep.bytes_processed
                total_chars += rep.chars_decoded
                all_events.extend(rep.emitted_events)
                all_quarantined.extend(rep.quarantined_items)
                all_decisions.extend(rep.decisions)
                revision_stale = revision_stale or rep.revision_stale
                pending_depth = rep.pending_depth
                if revision_stale:
                    break

            self.close_session(session_id)
            return IngestChunkReport(
                session_id=session_id,
                docket_id=docket_id,
                bound_revision=bound_rev,
                revision_stale=revision_stale,
                bytes_processed=total_bytes,
                chars_decoded=total_chars,
                emitted_events=tuple(all_events),
                quarantined_items=tuple(all_quarantined),
                decisions=tuple(all_decisions),
                pending_depth=pending_depth,
                eof=True,
            )

    def close_session(self, session_id: str) -> IntakeSessionMetrics:
        with self._lock:
            return self.intake.close_session(session_id)

    def get_index_tree(
        self,
        docket_id: str,
        revision: str | None = None,
    ) -> list[CommittedNodeRecord]:
        return self.wal_store.query_index_nodes(docket_id, revision=revision)

    def get_quarantine(
        self,
        docket_id: str | None = None,
        session_id: str | None = None,
    ) -> list[QuarantineEntryRecord]:
        return self.wal_store.list_quarantined(docket_id=docket_id, session_id=session_id)

    # ------------------------------------------------------------------
    # Clerk filing: idempotent submission with verifiable receipt ledger
    # ------------------------------------------------------------------

    def submit_filing(
        self,
        submission_id: str,
        docket_id: str,
        payload: bytes | bytearray | memoryview,
        session_id: str | None = None,
    ) -> FilingSubmissionResult:
        """File one complete submission and return an authoritative receipt.

        A byte-identical retransmission under the same ``submission_id`` short-circuits to the
        stored receipt without re-parsing or re-committing anything. A retransmission whose
        bytes differ (e.g. swapped page numbers or a citation switched to withdrawn evidence)
        raises :class:`FilingConflictError`; the original receipt remains untouched. When the
        docket revision races ahead mid-ingest the receipt finalizes as SUPERSEDED and never
        becomes effective.
        """
        raw = bytes(payload)
        sid = session_id or f"filing-{submission_id}"
        with self._lock:
            bound_revision = self.wal_store.get_active_revision_id(docket_id)
            if bound_revision is None:
                raise KeyError(f"cannot file into unknown docket={docket_id}")

            receipt, is_replay = self.receipt_ledger.register_submission(
                submission_id=submission_id,
                docket_id=docket_id,
                bound_revision=bound_revision,
                session_id=sid,
                payload=raw,
            )
            if is_replay:
                return FilingSubmissionResult(receipt=receipt, report=None, replayed=True)

            self.open_session(sid, docket_id)
            try:
                report = self.ingest_chunk(sid, raw, eof=True)
                accepted: list[dict[str, Any]] = []
                deduplicated: list[dict[str, Any]] = []
                rejected: list[dict[str, Any]] = []
                self._collect_receipt_items(sid, report, accepted, deduplicated, rejected)
                active_revision = self.wal_store.get_active_revision_id(docket_id)
                finalized = self.receipt_ledger.finalize_submission(
                    submission_id=submission_id,
                    docket_id=docket_id,
                    bound_revision=bound_revision,
                    accepted=accepted,
                    deduplicated=deduplicated,
                    rejected=rejected,
                    active_revision=active_revision,
                )
            finally:
                if sid in self._processors:
                    self.close_session(sid)
            return FilingSubmissionResult(receipt=finalized, report=report, replayed=False)

    def get_receipt(self, docket_id: str, submission_id: str) -> FilingReceipt:
        return self.receipt_ledger.load_receipt(docket_id, submission_id)

    def list_receipts(self, docket_id: str) -> list[FilingReceipt]:
        return self.receipt_ledger.list_receipts(docket_id)

    def get_clerk_checklist(self, docket_id: str, submission_id: str) -> dict[str, Any]:
        return self.receipt_ledger.load_receipt(docket_id, submission_id).to_checklist()

    def _collect_receipt_items(
        self,
        session_id: str,
        report: IngestChunkReport,
        accepted: list[dict[str, Any]],
        deduplicated: list[dict[str, Any]],
        rejected: list[dict[str, Any]],
    ) -> None:
        """Map committed/deduplicated/quarantined outcomes onto receipt checklist line items."""
        seen_uids: set[str] = set()
        # Committed and idempotently replayed index nodes map to accepted / deduplicated lines.
        for event in report.emitted_events:
            if event.node_uid in seen_uids:
                continue
            seen_uids.add(event.node_uid)
            entry = {
                "node_kind": event.node_kind,
                "exhibit_id": event.exhibit_id,
                "section_path": event.section_path,
                "page_start": event.page_start,
                "page_end": event.page_end,
                "byte_start": event.byte_start,
                "byte_end": event.byte_end,
                "char_start": event.char_start,
                "char_end": event.char_end,
                "fingerprint": self._event_fingerprint(event),
                "idempotency_key": event.idempotency_key,
                "node_uid": event.node_uid,
                "emit_mode": event.emit_mode.value,
            }
            if event.deduplicated:
                deduplicated.append(entry)
            else:
                accepted.append(entry)

        # Quarantined items (revoked/withdrawn evidence, page tampering, stale frames, ...)
        # become rejected lines. Multiple reasons at the same position are retained individually.
        for item in report.quarantined_items:
            rejected.append(
                {
                    "node_kind": "quarantine",
                    "exhibit_id": "",
                    "section_path": (),
                    "page_start": 0,
                    "page_end": 0,
                    "byte_start": item.byte_offset,
                    "byte_end": item.byte_offset,
                    "char_start": item.char_offset,
                    "char_end": item.char_offset,
                    "fingerprint": self._quarantine_fingerprint(item),
                    "idempotency_key": item.record_id,
                    "node_uid": item.record_id,
                    "emit_mode": "rejected",
                    "fault_code": item.fault_code,
                    "reason": item.reason,
                }
            )

    def _event_fingerprint(self, event: EmittedTreeEvent) -> str:
        raw = (
            f"{event.node_kind}|{event.exhibit_id}|{'.'.join(event.section_path)}|"
            f"{event.page_start}|{event.page_end}|{event.byte_start}:{event.byte_end}|"
            f"{event.char_start}:{event.char_end}|{event.idempotency_key}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @staticmethod
    def _quarantine_fingerprint(item: VaultedCitation) -> str:
        raw = (
            f"{item.fault_code}|{item.byte_offset}|{item.char_offset}|{item.revision}|"
            f"{item.raw_excerpt}|{item.reason}"
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def health_summary(self) -> dict[str, Any]:
        return {
            "ok": True,
            "service": "arbitration_exhibit_nlp",
            "journal_mode": self.wal_store.journal_mode(),
            "active_sessions": len(self.intake.list_sessions()),
            "global_buffered_bytes": self.intake.global_buffered_bytes,
            "arbiter": self.arbiter.stats(),
            "vault": self.vault.summary().to_dict(),
        }
    def _drain_and_process(
        self,
        session_id: str,
        proc: _SessionProcessors,
        expect_eof: bool,
    ) -> IngestChunkReport:
        bytes_processed = 0
        chars_decoded = 0
        emitted: list[EmittedTreeEvent] = []
        quarantined: list[VaultedCitation] = []
        decisions: list[ArbitrationDecision] = []
        revision_stale = False
        eof_done = False

        while True:
            drained = self.intake.drain_slice(session_id)
            if drained.revision_stale:
                revision_stale = True
                quarantined.extend(self._quarantine_stale_session(session_id, proc, drained.active_revision))
                break

            if drained.payload:
                bytes_processed += len(drained.payload)
                dec_batch = proc.decoder.feed(drained.payload)
                chars_decoded += len(dec_batch.chars)
                self._handle_decode_faults(session_id, proc, dec_batch.faults, quarantined)
                lex_batch = proc.lexer.feed_chars(dec_batch.chars)
                self._handle_lex_and_fsm(session_id, proc, lex_batch.tokens, emitted, quarantined, decisions)

            if drained.eof:
                eof_done = True
                end_dec = proc.decoder.finish()
                chars_decoded += len(end_dec.chars)
                self._handle_decode_faults(session_id, proc, end_dec.faults, quarantined)
                if end_dec.chars:
                    tail_lex = proc.lexer.feed_chars(end_dec.chars)
                    self._handle_lex_and_fsm(session_id, proc, tail_lex.tokens, emitted, quarantined, decisions)
                eof_lex = proc.lexer.finish()
                self._handle_lex_and_fsm(session_id, proc, eof_lex.tokens, emitted, quarantined, decisions)
                break

            if not drained.payload and not expect_eof:
                break
            if not drained.payload and expect_eof and not drained.eof:
                break

        return IngestChunkReport(
            session_id=session_id,
            docket_id=proc.docket_id,
            bound_revision=proc.bound_revision,
            revision_stale=revision_stale,
            bytes_processed=bytes_processed,
            chars_decoded=chars_decoded,
            emitted_events=tuple(emitted),
            quarantined_items=tuple(quarantined),
            decisions=tuple(decisions),
            pending_depth=proc.fsm.open_depth,
            eof=eof_done,
        )

    def _handle_decode_faults(
        self,
        session_id: str,
        proc: _SessionProcessors,
        faults: Sequence[Any],
        quarantined: list[VaultedCitation],
    ) -> None:
        for fault in faults:
            if fault.kind == DecodeFaultKind.GB18030_FALLBACK_RECOVERED:
                continue
            quarantined.append(
                self.vault.isolate_decode_fault(
                    session_id=session_id,
                    docket_id=proc.docket_id,
                    revision=proc.bound_revision,
                    fault_code=fault.kind.value,
                    byte_offset=fault.byte_offset,
                    char_offset=fault.codepoint_offset,
                    raw_excerpt=fault.raw_hex,
                    detail=fault.detail,
                )
            )

    def _handle_lex_and_fsm(
        self,
        session_id: str,
        proc: _SessionProcessors,
        tokens: Sequence[Any],
        emitted: list[EmittedTreeEvent],
        quarantined: list[VaultedCitation],
        decisions: list[ArbitrationDecision],
    ) -> None:
        if not tokens:
            return
        step = proc.fsm.feed_tokens(tokens)
        for anomaly in step.anomalies:
            quarantined.append(
                self.vault.isolate_fsm_anomaly(
                    session_id=session_id,
                    docket_id=proc.docket_id,
                    revision=proc.bound_revision,
                    anomaly=anomaly,
                )
            )

        for node in step.completed_nodes:
            decision = self.arbiter.arbitrate_and_commit(
                session_id=session_id,
                docket_id=proc.docket_id,
                bound_revision=proc.bound_revision,
                node=node,
            )
            decisions.append(decision)
            if decision.outcome in (DecisionOutcome.COMMITTED, DecisionOutcome.DEDUPLICATED):
                emitted.extend(decision.events)
            elif decision.outcome == DecisionOutcome.QUARANTINED:
                quarantined.extend(
                    self.vault.isolate_guard_rejection(
                        session_id=session_id,
                        docket_id=proc.docket_id,
                        revision=proc.bound_revision,
                        node=node,
                        verdict=decision.verdict,
                    )
                )
            elif decision.outcome == DecisionOutcome.STALE_REJECTED:
                quarantined.append(
                    self.vault.isolate_stale_partial(
                        session_id=session_id,
                        docket_id=proc.docket_id,
                        bound_revision=proc.bound_revision,
                        active_revision=decision.verdict.active_revision,
                        byte_offset=node.byte_start,
                        char_offset=node.char_start,
                        raw_excerpt=f"{{{node.kind.value}:{node.exhibit_id} «{node.quote_text[:80]}»}}",
                    )
                )

    def _quarantine_invalidated_sessions(
        self,
        session_ids: Sequence[str],
        new_revision: str,
    ) -> list[VaultedCitation]:
        isolated: list[VaultedCitation] = []
        for sid in session_ids:
            proc = self._processors.get(sid)
            if proc is not None:
                isolated.extend(self._quarantine_stale_session(sid, proc, new_revision))
        return isolated

    def _quarantine_stale_session(
        self,
        session_id: str,
        proc: _SessionProcessors,
        active_revision: str | None,
    ) -> list[VaultedCitation]:
        isolated: list[VaultedCitation] = []
        drift = self.intake.evict_stale_buffer(session_id)
        snap = proc.decoder.snapshot()
        if drift is not None and drift.dropped_buffered_bytes > 0:
            isolated.append(
                self.vault.isolate_stale_partial(
                    session_id=session_id,
                    docket_id=proc.docket_id,
                    bound_revision=proc.bound_revision,
                    active_revision=active_revision,
                    byte_offset=snap.logical_bytes_decoded,
                    char_offset=snap.codepoints_emitted,
                    raw_excerpt=drift.raw_preview,
                )
            )
        stale_anomalies = proc.fsm.abort_stale_frames(
            f"session bound to {proc.bound_revision} invalidated by active revision {active_revision}"
        )
        for anomaly in stale_anomalies:
            isolated.append(
                self.vault.isolate_fsm_anomaly(
                    session_id=session_id,
                    docket_id=proc.docket_id,
                    revision=proc.bound_revision,
                    anomaly=anomaly,
                )
            )
        proc.lexer.reset_to_root()
        return isolated
