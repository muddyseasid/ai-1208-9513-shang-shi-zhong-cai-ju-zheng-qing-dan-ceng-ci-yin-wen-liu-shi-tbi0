"""Tests for the filing receipt ledger: replay, tamper blocking, supersession, durability."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.arbitration_wal_store import (
    ArbitrationWalStore,
    ExhibitRegistryEntry,
    ExhibitStatus,
)
from arbitration_exhibit_nlp.coordinator import ArbitrationStreamPipeline
from arbitration_exhibit_nlp.filing_receipt_ledger import (
    FilingConflictError,
    FilingReceiptLedger,
    LineItemStatus,
    ReceiptStatus,
)


def _exhibits() -> list[ExhibitRegistryEntry]:
    return [
        ExhibitRegistryEntry("E-01", "主合同", 1, 20, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-02", "付款凭证", 10, 30, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-05", "已撤回备忘录", 1, 50, ExhibitStatus.REVOKED, "respondent"),
    ]


class TestFilingReceiptLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name) / "ledger"
        self.pipeline = ArbitrationStreamPipeline(self.data_dir)
        self.docket = "ARB-LEDGER-1"
        self.pipeline.publish_revision(self.docket, "rev-1", _exhibits())
        self.payload = (
            "[P12] §1.1 {exhibit:E-01 pages=12-13 idem=L-01 «主合同交货条款»}\n"
            "[P14] §1.2 {exhibit:E-02 pages=14 idem=L-02 «付款回单»}\n"
        ).encode("utf-8")

    def tearDown(self) -> None:
        self.pipeline.close()
        self._tmp.cleanup()

    def test_first_filing_valid_receipt_with_clerk_checklist(self) -> None:
        result = self.pipeline.submit_filing("SUB-A", self.docket, self.payload)
        self.assertFalse(result.replayed)
        receipt = result.receipt
        self.assertEqual(receipt.status, ReceiptStatus.VALID)
        self.assertTrue(receipt.is_effective)
        self.assertEqual(receipt.accepted_count, 2)
        self.assertEqual(receipt.rejected_count, 0)
        self.assertEqual(receipt.content_hash, FilingReceiptLedger.hash_payload(self.payload))
        checklist = receipt.to_checklist()
        self.assertEqual(checklist["line_total"], 2)
        self.assertTrue(all(line["fingerprint"] for line in checklist["lines"]))

    def test_identical_replay_returns_stored_receipt_without_double_commit(self) -> None:
        first = self.pipeline.submit_filing("SUB-B", self.docket, self.payload)
        nodes_after_first = len(self.pipeline.get_index_tree(self.docket))
        second = self.pipeline.submit_filing("SUB-B", self.docket, self.payload)
        third = self.pipeline.submit_filing("SUB-B", self.docket, self.payload)
        self.assertTrue(second.replayed)
        self.assertTrue(third.replayed)
        self.assertEqual(second.receipt.content_hash, first.receipt.content_hash)
        self.assertEqual(len(self.pipeline.get_index_tree(self.docket)), nodes_after_first)
        outcomes = [a.outcome.value for a in third.receipt.attempts]
        self.assertEqual(outcomes.count("replay_accepted"), 2)
        self.assertEqual(outcomes[0], "registered")

    def test_tampered_pages_reusing_submission_id_are_blocked(self) -> None:
        self.pipeline.submit_filing("SUB-C", self.docket, self.payload)
        tampered = self.payload.replace(b"pages=12-13", b"pages=18-19")
        with self.assertRaises(FilingConflictError) as ctx:
            self.pipeline.submit_filing("SUB-C", self.docket, tampered)
        self.assertNotEqual(ctx.exception.expected_hash, ctx.exception.actual_hash)
        # original receipt stays authoritative and the index is untouched
        original = self.pipeline.get_receipt(self.docket, "SUB-C")
        self.assertEqual(original.status, ReceiptStatus.VALID)
        latest_attempt = original.attempts[-1]
        self.assertEqual(latest_attempt.outcome.value, "conflict_blocked")

    def test_switching_citation_to_withdrawn_evidence_is_rejected_and_quarantined(self) -> None:
        swapped = (
            "[P12] §1.1 {exhibit:E-05 pages=12 idem=SW-1 «偷换成已撤回证据»}\n"
        ).encode("utf-8")
        result = self.pipeline.submit_filing("SUB-D", self.docket, swapped)
        receipt = result.receipt
        self.assertEqual(receipt.status, ReceiptStatus.REJECTED)
        self.assertFalse(receipt.is_effective)
        rejected = [i for i in receipt.items if i.status == LineItemStatus.REJECTED]
        self.assertTrue(any(i.fault_code == "exh_revoked" for i in rejected))
        self.assertEqual(len(self.pipeline.get_index_tree(self.docket)), 0)

    def test_pending_receipt_superseded_on_revision_upgrade_never_effective(self) -> None:
        # register a pending receipt bound to rev-1, then upgrade the docket
        self.pipeline.receipt_ledger.register_submission(
            "SUB-E", self.docket, "rev-1", "sess-e", self.payload
        )
        self.pipeline.publish_revision(
            self.docket, "rev-2", _exhibits(), expected_current_revision="rev-1"
        )
        receipt = self.pipeline.get_receipt(self.docket, "SUB-E")
        self.assertEqual(receipt.status, ReceiptStatus.SUPERSEDED)
        self.assertFalse(receipt.is_effective)
        self.assertEqual(receipt.attempts[-1].outcome.value, "superseded")

    def test_finalize_against_stale_revision_marks_superseded(self) -> None:
        self.pipeline.receipt_ledger.register_submission(
            "SUB-F", self.docket, "rev-1", "sess-f", self.payload
        )
        receipt = self.pipeline.receipt_ledger.finalize_submission(
            submission_id="SUB-F",
            docket_id=self.docket,
            bound_revision="rev-1",
            accepted=[
                {
                    "node_kind": "exhibit",
                    "exhibit_id": "E-01",
                    "section_path": ("1.1",),
                    "page_start": 12,
                    "page_end": 13,
                    "byte_start": 0,
                    "byte_end": 40,
                    "char_start": 0,
                    "char_end": 20,
                    "fingerprint": "fp",
                    "idempotency_key": "L-01",
                    "node_uid": "nd-1",
                    "emit_mode": "early_leaf",
                }
            ],
            deduplicated=[],
            rejected=[],
            active_revision="rev-2",
        )
        self.assertEqual(receipt.status, ReceiptStatus.SUPERSEDED)

    def test_receipts_and_attempts_survive_pipeline_restart(self) -> None:
        self.pipeline.submit_filing("SUB-G", self.docket, self.payload)
        self.pipeline.submit_filing("SUB-G", self.docket, self.payload)  # replay attempt
        self.pipeline.close()

        reopened = ArbitrationStreamPipeline(self.data_dir)
        try:
            receipt = reopened.get_receipt(self.docket, "SUB-G")
            self.assertEqual(receipt.status, ReceiptStatus.VALID)
            self.assertEqual(len(receipt.attempts), 3)
            checklist = reopened.get_clerk_checklist(self.docket, "SUB-G")
            self.assertEqual(checklist["line_total"], 2)
            listed = reopened.list_receipts(self.docket)
            self.assertEqual([r.submission_id for r in listed], ["SUB-G"])
        finally:
            reopened.close()

    def test_chunked_and_whole_filing_produce_identical_receipt(self) -> None:
        import random

        rng = random.Random(11)
        pieces: list[bytes] = []
        pos = 0
        while pos < len(self.payload):
            step = rng.randint(1, 7)
            pieces.append(self.payload[pos:pos + step])
            pos += step
        whole = self.pipeline.submit_filing("SUB-W", self.docket, self.payload).receipt

        chunked_pipe = ArbitrationStreamPipeline(Path(self._tmp.name) / "chunked")
        try:
            chunked_pipe.publish_revision(self.docket, "rev-1", _exhibits())
            chunked = chunked_pipe.submit_filing("SUB-W", self.docket, b"".join(pieces)).receipt
        finally:
            chunked_pipe.close()
        self.assertEqual(whole.content_hash, chunked.content_hash)
        self.assertEqual(whole.status, chunked.status)
        sig = lambda r: sorted(
            (i.node_kind, i.exhibit_id, i.page_start, i.page_end, i.status.value, i.fingerprint)
            for i in r.items
        )
        self.assertEqual(sig(whole), sig(chunked))


class TestQuarantineDurability(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "q.sqlite3"
        self.store = ArbitrationWalStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_same_position_different_reasons_both_retained_after_restart(self) -> None:
        for code, reason in (
            ("page_jump_backward", "reason A: backward page jump"),
            ("exh_not_found", "reason B: exhibit not registered"),
        ):
            self.store.record_quarantine(
                session_id="s1",
                docket_id="D-Q",
                revision="rev-1",
                fault_code=code,
                byte_offset=100,
                char_offset=50,
                raw_excerpt="{exhibit:E-09 «x»}",
                reason=reason,
            )
        self.store.close()

        reopened = ArbitrationWalStore(self.db_path)
        try:
            rows = reopened.list_quarantined(docket_id="D-Q")
            at_pos = [r for r in rows if r.byte_offset == 100]
            self.assertEqual(len(at_pos), 2)
            self.assertEqual(len({r.record_id for r in at_pos}), 2)
            self.assertEqual({r.reason for r in at_pos},
                             {"reason A: backward page jump", "reason B: exhibit not registered"})
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()
