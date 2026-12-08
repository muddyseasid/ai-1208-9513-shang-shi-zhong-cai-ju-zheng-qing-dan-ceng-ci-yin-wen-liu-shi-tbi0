"""Unit tests for unclosed_cite_vault quarantine isolation and resynchronization planning."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.anchor_consistency_guard import (
    GuardVerdict,
    GuardViolation,
    VerdictStatus,
    ViolationCode,
)
from arbitration_exhibit_nlp.arbitration_wal_store import ArbitrationWalStore
from arbitration_exhibit_nlp.exhibit_tree_fsm import (
    ExhibitNode,
    FsmAnomaly,
    FsmAnomalyCode,
    NodeKind,
)
from arbitration_exhibit_nlp.unclosed_cite_vault import (
    QuarantineCategory,
    UnclosedCiteVault,
    VaultConfig,
)


class TestUnclosedCiteVault(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ArbitrationWalStore(Path(self._tmp.name) / "vault.sqlite3")
        self.vault = UnclosedCiteVault(self.store, VaultConfig(max_in_memory_records=4, max_excerpt_chars=80))

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_isolate_fsm_anomaly_persists_to_wal_and_ring(self) -> None:
        anomaly = FsmAnomaly(
            code=FsmAnomalyCode.TRUNCATED_EOF_FRAME,
            char_offset=18,
            byte_offset=27,
            depth=2,
            excerpt="{bundle:G-1 «未闭合",
            detail="truncated at EOF",
        )
        item = self.vault.isolate_fsm_anomaly("s1", "D-V1", "rev-1", anomaly)
        self.assertEqual(item.category, QuarantineCategory.TRUNCATED_EOF)
        self.assertEqual(len(self.store.list_quarantined(docket_id="D-V1")), 1)
        self.assertEqual(self.vault.summary().total_quarantined, 1)

    def test_isolate_guard_rejection_maps_each_violation_category(self) -> None:
        node = ExhibitNode(
            kind=NodeKind.XREF,
            exhibit_id="E-01",
            xref_targets=("E-99",),
            section_path=("2",),
            depth=1,
            page_start=20,
            page_end=15,
            declared_page_start=20,
            declared_page_end=15,
            page_sequence=(20, 15),
            char_start=5,
            char_end=45,
            byte_start=5,
            byte_end=60,
            quote_text="异常引用",
        )
        verdict = GuardVerdict(
            status=VerdictStatus.QUARANTINE,
            docket_id="D-V2",
            checked_revision="rev-1",
            active_revision="rev-1",
            validated_exhibits=(),
            max_page_observed=20,
            violations=(
                GuardViolation(ViolationCode.EXH_NOT_FOUND, "E-99", 20, 5, 5, "unknown exhibit"),
                GuardViolation(ViolationCode.PAGE_JUMP_BACKWARD, "E-01", 15, 5, 5, "page jumped backward"),
            ),
        )
        saved = self.vault.isolate_guard_rejection("s2", "D-V2", "rev-1", node, verdict)
        self.assertEqual(len(saved), 2)
        self.assertEqual(
            [s.category for s in saved],
            [QuarantineCategory.INVALID_EXHIBIT, QuarantineCategory.PAGE_MONOTONICITY],
        )

    def test_isolate_stale_partial_and_decode_fault(self) -> None:
        stale = self.vault.isolate_stale_partial("s3", "D-V3", "rev-1", "rev-2", 100, 72, "{bundle:G-OLD «半截")
        self.assertEqual(stale.category, QuarantineCategory.STALE_REVISION_PARTIAL)
        dec = self.vault.isolate_decode_fault(
            "s3", "D-V3", "rev-1", "invalid_continuation", 12, 8, "e420", "bad continuation"
        )
        self.assertEqual(dec.category, QuarantineCategory.ENCODING_FAULT)
        summary = self.vault.summary()
        self.assertEqual(summary.by_docket["D-V3"], 2)

    def test_ring_buffer_bounded_while_wal_keeps_all(self) -> None:
        for i in range(6):
            self.vault.isolate_decode_fault("s-ring", "D-RING", "rev-1", "invalid_lead_byte", i * 4, i * 2, f"ff{i}", "bad")
        summary = self.vault.summary()
        self.assertEqual(summary.total_quarantined, 6)
        self.assertEqual(summary.in_memory_retained, 4)
        self.assertEqual(len(self.store.list_quarantined(docket_id="D-RING")), 6)

    def test_plan_resync_finds_next_clean_anchor(self) -> None:
        tail_rs = b"broken junk...\x1e[P15] {exhibit:E-01}"
        p1 = self.vault.plan_resync(tail_rs, base_byte_offset=100)
        self.assertTrue(p1.found)
        self.assertEqual(p1.marker_kind, "record_separator")
        self.assertEqual(p1.remainder, b"[P15] {exhibit:E-01}")
        self.assertEqual(p1.absolute_byte_offset, 115)

        tail_page = b"unclosed quote\n[P22] {exhibit:E-02}"
        p2 = self.vault.plan_resync(tail_page, base_byte_offset=50)
        self.assertTrue(p2.found)
        self.assertEqual(p2.marker_kind, "page_anchor")
        self.assertEqual(p2.remainder, b"[P22] {exhibit:E-02}")

        tail_sec = "残缺引文\n§3.2 {exhibit:E-03}".encode("utf-8")
        p3 = self.vault.plan_resync(tail_sec, base_byte_offset=0)
        self.assertTrue(p3.found)
        self.assertEqual(p3.marker_kind, "section_anchor")
        self.assertTrue(p3.remainder.startswith("§3.2".encode("utf-8")))

    def test_plan_resync_handles_no_marker_tail(self) -> None:
        plan = self.vault.plan_resync(b"completely garbled without anchor", base_byte_offset=10)
        self.assertFalse(plan.found)
        self.assertEqual(plan.remainder, b"")
        self.assertEqual(plan.discarded_bytes, len(b"completely garbled without anchor"))


if __name__ == "__main__":
    unittest.main()
