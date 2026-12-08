"""Unit tests for tree_emit_arbiter early leaf emit vs buffered atomic group commit."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.anchor_consistency_guard import AnchorConsistencyGuard
from arbitration_exhibit_nlp.arbitration_wal_store import (
    ArbitrationWalStore,
    ExhibitRegistryEntry,
    ExhibitStatus,
)
from arbitration_exhibit_nlp.exhibit_tree_fsm import ExhibitNode, NodeKind
from arbitration_exhibit_nlp.tree_emit_arbiter import (
    ArbiterConfig,
    DecisionOutcome,
    EmitMode,
    TreeEmitArbiter,
)


def _node(
    kind: NodeKind,
    exhibit_id: str,
    page_start: int,
    page_end: int,
    char_start: int,
    char_end: int,
    depth: int = 1,
    xref_targets: tuple[str, ...] = (),
    quote_text: str = "仲裁质证引文",
    children: tuple[ExhibitNode, ...] = (),
    attrs: tuple[tuple[str, str], ...] = (),
) -> ExhibitNode:
    return ExhibitNode(
        kind=kind,
        exhibit_id=exhibit_id,
        xref_targets=xref_targets,
        section_path=("1", "2"),
        depth=depth,
        page_start=page_start,
        page_end=page_end,
        declared_page_start=page_start,
        declared_page_end=page_end,
        page_sequence=(page_start, page_end),
        char_start=char_start,
        char_end=char_end,
        byte_start=char_start,
        byte_end=char_end,
        quote_text=quote_text,
        attributes=attrs,
        children=children,
    )


class TestTreeEmitArbiter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ArbitrationWalStore(Path(self._tmp.name) / "arbiter.sqlite3")
        self.store.publish_revision(
            "D-ARB",
            "rev-1",
            [
                ExhibitRegistryEntry("E-01", "主合同", 1, 20, ExhibitStatus.VALID),
                ExhibitRegistryEntry("E-02", "验收单", 10, 30, ExhibitStatus.VALID),
                ExhibitRegistryEntry("E-03", "已作废附件", 1, 30, ExhibitStatus.REVOKED),
            ],
        )
        self.store.open_or_resume_session("sess-1", "D-ARB")
        self.guard = AnchorConsistencyGuard(self.store)
        self.arbiter = TreeEmitArbiter(self.store, self.guard)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_top_level_leaf_exhibit_uses_early_leaf_emit(self) -> None:
        leaf = _node(NodeKind.EXHIBIT, "E-01", 10, 12, 0, 35, attrs=(("idem", "LEAF-1"),))
        self.assertEqual(self.arbiter.classify_emit_mode(leaf), EmitMode.EARLY_LEAF)
        decision = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", leaf)
        self.assertEqual(decision.outcome, DecisionOutcome.COMMITTED)
        self.assertEqual(decision.emit_mode, EmitMode.EARLY_LEAF)
        self.assertEqual(decision.committed_count, 1)
        self.assertEqual(len(self.store.query_index_nodes("D-ARB", "rev-1")), 1)

    def test_composite_bundle_with_xref_uses_buffered_group_commit(self) -> None:
        child1 = _node(NodeKind.EXHIBIT, "E-01", 12, 14, 15, 40, depth=2)
        child2 = _node(NodeKind.XREF, "E-01", 14, 18, 42, 70, depth=2, xref_targets=("E-02",))
        bundle = _node(
            NodeKind.BUNDLE,
            "G-01",
            12,
            18,
            0,
            75,
            depth=1,
            children=(child1, child2),
            attrs=(("idem", "GRP-1"),),
        )
        decision = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", bundle)
        self.assertEqual(decision.outcome, DecisionOutcome.COMMITTED)
        self.assertEqual(decision.emit_mode, EmitMode.BUFFERED_GROUP)
        self.assertEqual(decision.committed_count, 3)
        self.assertEqual(len(self.store.query_index_nodes("D-ARB", "rev-1")), 3)

    def test_invalid_child_blocks_entire_buffered_bundle_atomically(self) -> None:
        good_child = _node(NodeKind.EXHIBIT, "E-01", 12, 13, 10, 30, depth=2)
        bad_child = _node(NodeKind.XREF, "E-01", 13, 15, 32, 60, depth=2, xref_targets=("E-03",))
        bundle = _node(NodeKind.BUNDLE, "G-BAD", 12, 15, 0, 65, depth=1, children=(good_child, bad_child))

        decision = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", bundle)
        self.assertEqual(decision.outcome, DecisionOutcome.QUARANTINED)
        self.assertEqual(decision.committed_count, 0)
        self.assertEqual(self.store.query_index_nodes("D-ARB", "rev-1"), [])

    def test_retry_with_same_idempotency_key_deduplicates(self) -> None:
        leaf = _node(NodeKind.EXHIBIT, "E-01", 10, 11, 0, 28, attrs=(("idem", "IDEM-DUP"),))
        first = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", leaf)
        second = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", leaf)
        self.assertEqual(first.outcome, DecisionOutcome.COMMITTED)
        self.assertEqual(second.outcome, DecisionOutcome.DEDUPLICATED)
        self.assertTrue(second.events[0].deduplicated)
        self.assertEqual(len(self.store.query_index_nodes("D-ARB", "rev-1")), 1)

    def test_stale_revision_commit_rejected_without_dirty_write(self) -> None:
        self.store.publish_revision(
            "D-ARB",
            "rev-2",
            [ExhibitRegistryEntry("E-01", "主合同", 1, 20, ExhibitStatus.VALID)],
            expected_current_revision="rev-1",
        )
        leaf = _node(NodeKind.EXHIBIT, "E-01", 10, 11, 0, 25)
        decision = self.arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", leaf)
        self.assertEqual(decision.outcome, DecisionOutcome.STALE_REJECTED)
        self.assertEqual(self.store.query_index_nodes("D-ARB", "rev-1"), [])
        self.assertEqual(self.arbiter.stats()["stale_rejects"], 1)

    def test_staging_node_limit_quarantines_oversized_group(self) -> None:
        small_arbiter = TreeEmitArbiter(self.store, self.guard, ArbiterConfig(max_staging_nodes=2))
        c1 = _node(NodeKind.EXHIBIT, "E-01", 10, 11, 10, 20, depth=2)
        c2 = _node(NodeKind.EXHIBIT, "E-02", 12, 13, 22, 35, depth=2)
        bundle = _node(NodeKind.BUNDLE, "G-BIG", 10, 13, 0, 40, depth=1, children=(c1, c2))
        decision = small_arbiter.arbitrate_and_commit("sess-1", "D-ARB", "rev-1", bundle)
        self.assertEqual(decision.outcome, DecisionOutcome.QUARANTINED)
        self.assertIn("max_staging_nodes", decision.detail)


if __name__ == "__main__":
    unittest.main()
