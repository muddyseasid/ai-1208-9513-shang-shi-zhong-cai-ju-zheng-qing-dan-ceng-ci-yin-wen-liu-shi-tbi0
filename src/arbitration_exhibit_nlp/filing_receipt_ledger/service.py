"""Filing receipt ledger: idempotent submission receipts and verifiable clerk checklists."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from typing import Any, Sequence

from arbitration_exhibit_nlp.arbitration_wal_store.service import ArbitrationWalStore
from arbitration_exhibit_nlp.exhibit_tree_fsm.contracts import ExhibitNode

from .contracts import (
    FilingConflictError,
    FilingReceipt,
    LedgerConfig,
    LineItemStatus,
    ReceiptAttempt,
    ReceiptAttemptOutcome,
    ReceiptLineItem,
    ReceiptStatus,
)


class FilingReceiptLedger:
    """Durable ledger deciding when a valid receipt may be issued for a filing submission.

    Guarantees:
      * identical retransmission (same submission_id, same bytes) returns the stored receipt
        and never double-commits into the index;
      * retransmission that mutates declared pages, quotes or cited evidence while reusing the
        submission id is blocked via :class:`FilingConflictError` and audited;
      * receipts bound to a revision that lost the active race are marked SUPERSEDED and never
        become effective;
      * every receipt, line item and attempt is persisted to SQLite, so the same byte position
        with different rejection reasons stays queryable after process restart.
    """

    def __init__(self, wal_store: ArbitrationWalStore, config: LedgerConfig | None = None) -> None:
        self._store = wal_store
        self.config = config or LedgerConfig()
        self.config.validate()
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Deterministic hashing (independent of chunk boundaries)
    # ------------------------------------------------------------------

    @staticmethod
    def hash_payload(payload: bytes) -> str:
        """SHA-256 over the logical concatenation of all submitted bytes.

        The hash is computed over the assembled payload, not the chunk list, so arbitrary
        splitting yields the identical digest.
        """
        return hashlib.sha256(bytes(payload)).hexdigest()

    @staticmethod
    def node_fingerprint(node: ExhibitNode) -> str:
        """Structural fingerprint covering pages, anchors, quote text and referenced evidence.

        Tampering with declared page numbers or swapping in withdrawn evidence changes the
        fingerprint even when the outer submission id is reused.
        """
        canonical = (
            f"{node.kind.value}|{node.exhibit_id}|"
            f"{node.declared_page_start}|{node.declared_page_end}|"
            f"{node.page_start}|{node.page_end}|"
            f"{','.join(node.xref_targets)}|"
            f"{'.'.join(node.section_path)}|"
            f"{node.byte_start}:{node.byte_end}|{node.char_start}:{node.char_end}|"
            f"{node.quote_text}|{node.attr_dict().get('ref', '')}"
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    # ------------------------------------------------------------------
    # Registration / replay / conflict
    # ------------------------------------------------------------------

    def register_submission(
        self,
        submission_id: str,
        docket_id: str,
        bound_revision: str,
        session_id: str,
        payload: bytes,
    ) -> tuple[FilingReceipt | None, bool]:
        """Register or replay a submission.

        Returns ``(receipt, is_replay)``. A fresh registration returns ``(None, False)`` and
        leaves the caller to run the streaming pipeline; a byte-identical replay returns the
        stored receipt with ``is_replay=True`` so the caller skips re-ingestion entirely.
        Raises :class:`FilingConflictError` when the same id carries altered bytes.
        """
        if not submission_id or not docket_id:
            raise ValueError("submission_id and docket_id are required")
        observed_hash = self.hash_payload(payload)
        with self._lock:
            row = self._store.get_receipt_row(docket_id, submission_id)
            if row is None:
                self._store.insert_receipt(
                    submission_id=submission_id,
                    docket_id=docket_id,
                    bound_revision=bound_revision,
                    status=ReceiptStatus.PENDING.value,
                    content_hash=observed_hash,
                    byte_count=len(payload),
                    session_id=session_id,
                )
                self._store.record_receipt_attempt(
                    docket_id,
                    submission_id,
                    ReceiptAttemptOutcome.REGISTERED.value,
                    observed_hash,
                    len(payload),
                    f"registered against {bound_revision}",
                )
                return None, False

            stored_hash = str(row["content_hash"])
            if stored_hash != observed_hash:
                self._store.record_receipt_attempt(
                    docket_id,
                    submission_id,
                    ReceiptAttemptOutcome.CONFLICT_BLOCKED.value,
                    observed_hash,
                    len(payload),
                    "retransmitted payload bytes differ from original submission",
                )
                raise FilingConflictError(
                    submission_id=submission_id,
                    docket_id=docket_id,
                    expected_hash=stored_hash,
                    actual_hash=observed_hash,
                    mismatch=(
                        f"payload sha256 mismatch (stored {len(payload)}-byte stream hash differs); "
                        "page/quote/evidence tampering is not allowed under a reused submission id"
                    ),
                )

            self._store.record_receipt_attempt(
                docket_id,
                submission_id,
                ReceiptAttemptOutcome.REPLAY_ACCEPTED.value,
                observed_hash,
                len(payload),
                "byte-identical retransmission; serving stored receipt without re-ingest",
            )
            return self.load_receipt(docket_id, submission_id), True

    # ------------------------------------------------------------------
    # Finalization (system decides when a valid receipt is issued)
    # ------------------------------------------------------------------

    def finalize_submission(
        self,
        submission_id: str,
        docket_id: str,
        bound_revision: str,
        accepted: Sequence[dict[str, Any]],
        deduplicated: Sequence[dict[str, Any]],
        rejected: Sequence[dict[str, Any]],
        active_revision: str | None,
    ) -> FilingReceipt:
        """Persist the clerk checklist and transition the receipt to its terminal status."""
        with self._lock:
            row = self._store.get_receipt_row(docket_id, submission_id)
            if row is None:
                raise KeyError(f"no receipt for docket={docket_id} submission={submission_id}")
            items: list[dict[str, Any]] = []
            seq = 0
            for bucket, status in (
                (accepted, LineItemStatus.ACCEPTED),
                (deduplicated, LineItemStatus.DEDUPLICATED),
                (rejected, LineItemStatus.REJECTED),
            ):
                for entry in bucket:
                    seq += 1
                    items.append(
                        {
                            "item_seq": seq,
                            "node_kind": str(entry["node_kind"]),
                            "exhibit_id": str(entry["exhibit_id"]),
                            "section_path": tuple(entry.get("section_path", ())),
                            "page_start": int(entry["page_start"]),
                            "page_end": int(entry["page_end"]),
                            "byte_start": int(entry["byte_start"]),
                            "byte_end": int(entry["byte_end"]),
                            "char_start": int(entry["char_start"]),
                            "char_end": int(entry["char_end"]),
                            "fingerprint": str(entry["fingerprint"]),
                            "idempotency_key": str(entry["idempotency_key"]),
                            "node_uid": str(entry["node_uid"]),
                            "status": status.value,
                            "emit_mode": str(entry.get("emit_mode", "")),
                            "fault_code": str(entry.get("fault_code", "")),
                            "reason": str(entry.get("reason", "")),
                        }
                    )
            self._store.replace_receipt_line_items(docket_id, submission_id, items)

            if active_revision != bound_revision:
                status = ReceiptStatus.SUPERSEDED
            elif rejected:
                status = ReceiptStatus.REJECTED
            else:
                status = ReceiptStatus.VALID

            self._store.finalize_receipt(
                docket_id=docket_id,
                submission_id=submission_id,
                status=status.value,
                item_count=len(items),
                accepted_count=len(accepted),
                deduplicated_count=len(deduplicated),
                rejected_count=len(rejected),
            )
            self._store.record_receipt_attempt(
                docket_id,
                submission_id,
                (
                    ReceiptAttemptOutcome.SUPERSEDED.value
                    if status is ReceiptStatus.SUPERSEDED
                    else ReceiptAttemptOutcome.FINALIZED.value
                ),
                str(row["content_hash"]),
                int(row["byte_count"]),
                f"terminal status={status.value} active_revision={active_revision}",
            )
            return self.load_receipt(docket_id, submission_id)

    def mark_superseded(self, docket_id: str, active_revision: str) -> list[str]:
        with self._lock:
            return self._store.mark_receipts_superseded(docket_id, active_revision)

    # ------------------------------------------------------------------
    # Queries (restart-safe: everything is read back from SQLite)
    # ------------------------------------------------------------------

    def load_receipt(self, docket_id: str, submission_id: str) -> FilingReceipt:
        with self._lock:
            row = self._store.get_receipt_row(docket_id, submission_id)
            if row is None:
                raise KeyError(f"no receipt for docket={docket_id} submission={submission_id}")
            return self._hydrate(row)

    def list_receipts(self, docket_id: str) -> list[FilingReceipt]:
        with self._lock:
            rows = self._store.list_receipts(docket_id)
            return [self._hydrate(row) for row in rows]

    def _hydrate(self, row: sqlite3.Row) -> FilingReceipt:
        docket_id = str(row["docket_id"])
        submission_id = str(row["submission_id"])
        item_rows = self._store.list_receipt_line_items(docket_id, submission_id)
        attempt_rows = self._store.list_receipt_attempts(docket_id, submission_id)
        items = tuple(
            ReceiptLineItem(
                item_seq=int(r["item_seq"]),
                node_kind=str(r["node_kind"]),
                exhibit_id=str(r["exhibit_id"]),
                section_path=tuple(json.loads(str(r["section_path_json"]))),
                page_start=int(r["page_start"]),
                page_end=int(r["page_end"]),
                byte_start=int(r["byte_start"]),
                byte_end=int(r["byte_end"]),
                char_start=int(r["char_start"]),
                char_end=int(r["char_end"]),
                fingerprint=str(r["fingerprint"]),
                idempotency_key=str(r["idempotency_key"]),
                node_uid=str(r["node_uid"]),
                status=LineItemStatus(str(r["status"])),
                emit_mode=str(r["emit_mode"]),
                fault_code=str(r["fault_code"]),
                reason=str(r["reason"]),
            )
            for r in item_rows
        )
        attempts = tuple(
            ReceiptAttempt(
                attempt_id=str(r["attempt_id"]),
                submission_id=str(r["submission_id"]),
                docket_id=str(r["docket_id"]),
                outcome=ReceiptAttemptOutcome(str(r["outcome"])),
                observed_hash=str(r["observed_hash"]),
                byte_count=int(r["byte_count"]),
                detail=str(r["detail"]),
                created_at=str(r["created_at"]),
            )
            for r in attempt_rows
        )
        return FilingReceipt(
            submission_id=submission_id,
            docket_id=docket_id,
            bound_revision=str(row["bound_revision"]),
            status=ReceiptStatus(str(row["status"])),
            content_hash=str(row["content_hash"]),
            byte_count=int(row["byte_count"]),
            item_count=int(row["item_count"]),
            accepted_count=int(row["accepted_count"]),
            deduplicated_count=int(row["deduplicated_count"]),
            rejected_count=int(row["rejected_count"]),
            session_id=str(row["session_id"]),
            created_at=str(row["created_at"]),
            finalized_at=str(row["finalized_at"]),
            items=items,
            attempts=attempts,
        )
