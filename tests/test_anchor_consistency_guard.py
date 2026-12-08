"""Unit tests for anchor_consistency_guard page monotonicity and exhibit registry checks."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.anchor_consistency_guard import (
    AnchorConsistencyGuard,
    VerdictStatus,
    ViolationCode,
)
from arbitration_exhibit_nlp.arbitration_wal_store import (
    ArbitrationWalStore,
    ExhibitRegistryEntry,
    ExhibitStatus,
)
from arbitration_exhibit_nlp.exhibit_tree_fsm import ExhibitNode, NodeKind


def _make_node(
    kind: NodeKind = NodeKind.EXHIBIT,
    exhibit_id: str = "E-01",
    page_start: int = 10,
    page_end: int = 12,
    page_sequence: tuple[int, ...] | None = None,
    xref_targets: tuple[str, ...] = (),
    quote_text: str = "合同正文引文",
    children: tuple[ExhibitNode, ...] = (),
    reset_baseline: bool = False,
    declared_page_start: int | None = None,
    declared_page_end: int | None = None,
) -> ExhibitNode:
    seq = page_sequence if page_sequence is not None else (page_start, page_end)
    return ExhibitNode(
        kind=kind,
        exhibit_id=exhibit_id,
        xref_targets=xref_targets,
        section_path=("1", "1"),
        depth=1,
        page_start=page_start,
        page_end=page_end,
        declared_page_start=declared_page_start,
        declared_page_end=declared_page_end,
        page_sequence=seq,
        char_start=0,
        char_end=32,
        byte_start=0,
        byte_end=48,
        quote_text=quote_text,
        children=children,
        reset_baseline=reset_baseline,
    )


class TestAnchorConsistencyGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ArbitrationWalStore(Path(self._tmp.name) / "guard.sqlite3")
        self.store.publish_revision(
            "D-GUARD",
            "rev-1",
            [
                ExhibitRegistryEntry("E-01", "主合同", 10, 20, ExhibitStatus.VALID),
                ExhibitRegistryEntry("E-02", "付款回单", 15, 30, ExhibitStatus.VALID),
                ExhibitRegistryEntry("E-03", "已作废清单", 1, 50, ExhibitStatus.REVOKED),
                ExhibitRegistryEntry("E-04", "已撤回函件", 1, 50, ExhibitStatus.WITHDRAWN),
            ],
        )
        self.guard = AnchorConsistencyGuard(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_valid_monotonic_exhibits_advance_watermark(self) -> None:
        v1 = self.guard.evaluate_node("s1", "D-GUARD", "rev-1", _make_node(exhibit_id="E-01", page_start=12, page_end=14))
        self.assertTrue(v1.passed)
        self.assertEqual(self.guard.session_watermark("s1"), 14)

        v2 = self.guard.evaluate_node("s1", "D-GUARD", "rev-1", _make_node(exhibit_id="E-02", page_start=16, page_end=18))
        self.assertTrue(v2.passed)
        self.assertEqual(self.guard.session_watermark("s1"), 18)

    def test_backward_page_jump_rejected_unless_reset_baseline(self) -> None:
        self.guard.evaluate_node("s2", "D-GUARD", "rev-1", _make_node(exhibit_id="E-02", page_start=20, page_end=22))
        bad = self.guard.evaluate_node("s2", "D-GUARD", "rev-1", _make_node(exhibit_id="E-01", page_start=15, page_end=15))
        self.assertEqual(bad.status, VerdictStatus.QUARANTINE)
        self.assertIn(ViolationCode.PAGE_JUMP_BACKWARD, {v.code for v in bad.violations})
        self.assertEqual(self.guard.session_watermark("s2"), 22)

        ok_reset = self.guard.evaluate_node(
            "s2", "D-GUARD", "rev-1", _make_node(exhibit_id="E-01", page_start=12, page_end=12, reset_baseline=True)
        )
        self.assertTrue(ok_reset.passed)

    def test_revoked_withdrawn_and_unknown_exhibits_blocked(self) -> None:
        v_rev = self.guard.evaluate_node("s3", "D-GUARD", "rev-1", _make_node(exhibit_id="E-03", page_start=12, page_end=12))
        self.assertEqual(v_rev.violations[0].code, ViolationCode.EXH_REVOKED)

        v_wd = self.guard.evaluate_node("s3", "D-GUARD", "rev-1", _make_node(exhibit_id="E-04", page_start=12, page_end=12))
        self.assertEqual(v_wd.violations[0].code, ViolationCode.EXH_WITHDRAWN)

        v_unk = self.guard.evaluate_node("s3", "D-GUARD", "rev-1", _make_node(exhibit_id="E-99", page_start=12, page_end=12))
        self.assertEqual(v_unk.violations[0].code, ViolationCode.EXH_NOT_FOUND)

    def test_page_out_of_registered_bounds_detected(self) -> None:
        v = self.guard.evaluate_node(
            "s4", "D-GUARD", "rev-1", _make_node(exhibit_id="E-01", page_start=25, page_end=26)
        )
        self.assertFalse(v.passed)
        self.assertEqual(v.violations[0].code, ViolationCode.PAGE_OUT_OF_RANGE)

    def test_xref_requires_target_and_validates_target_bounds(self) -> None:
        missing = self.guard.evaluate_node(
            "s5", "D-GUARD", "rev-1", _make_node(kind=NodeKind.XREF, exhibit_id="E-01", page_start=12, page_end=14)
        )
        self.assertIn(ViolationCode.MISSING_XREF_TARGET, {v.code for v in missing.violations})

        valid_xref = self.guard.evaluate_node(
            "s5",
            "D-GUARD",
            "rev-1",
            _make_node(
                kind=NodeKind.XREF,
                exhibit_id="E-01",
                xref_targets=("E-02",),
                page_start=12,
                page_end=25,
                declared_page_start=12,
                declared_page_end=25,
            ),
        )
        self.assertTrue(valid_xref.passed)
        self.assertEqual(valid_xref.validated_exhibits, ("E-01", "E-02"))

    def test_stale_revision_returns_stale_verdict(self) -> None:
        self.store.publish_revision(
            "D-GUARD",
            "rev-2",
            [ExhibitRegistryEntry("E-01", "主合同", 10, 20, ExhibitStatus.VALID)],
            expected_current_revision="rev-1",
        )
        verdict = self.guard.evaluate_node("s6", "D-GUARD", "rev-1", _make_node(exhibit_id="E-01", page_start=12, page_end=12))
        self.assertEqual(verdict.status, VerdictStatus.STALE_REVISION)
        self.assertEqual(verdict.active_revision, "rev-2")


if __name__ == "__main__":
    unittest.main()
