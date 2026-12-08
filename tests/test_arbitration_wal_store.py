"""Unit tests for arbitration_wal_store SQLite WAL persistence and revision locking."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.arbitration_wal_store import (
    ArbitrationWalStore,
    CommittedNodeRecord,
    ExhibitRegistryEntry,
    ExhibitStatus,
    RevisionConflictError,
    RevisionNotFoundError,
    RevisionStatus,
    SessionInvalidatedError,
    SessionLifecycle,
)


def _make_exhibits() -> list[ExhibitRegistryEntry]:
    return [
        ExhibitRegistryEntry("E-01", "主合同", 1, 20, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-02", "付款凭证", 10, 30, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-03", "已作废备忘录", 1, 15, ExhibitStatus.REVOKED, "respondent"),
    ]


class TestArbitrationWalStore(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "wal_test.sqlite3"
        self.store = ArbitrationWalStore(self.db_path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_wal_mode_enabled_and_revision_publish(self) -> None:
        self.assertEqual(self.store.journal_mode().lower(), "wal")
        rec, invalidated = self.store.publish_revision("D-100", "rev-1", _make_exhibits(), {"strict": True})
        self.assertEqual(rec.revision, "rev-1")
        self.assertEqual(rec.status, RevisionStatus.ACTIVE)
        self.assertEqual(invalidated, [])
        self.assertEqual(len(rec.exhibits), 3)
        self.assertEqual(rec.exhibits["E-03"].status, ExhibitStatus.REVOKED)

    def test_optimistic_lock_rejects_stale_revision_publish(self) -> None:
        self.store.publish_revision("D-101", "rev-1", _make_exhibits())
        self.store.publish_revision("D-101", "rev-2", _make_exhibits(), expected_current_revision="rev-1")
        with self.assertRaises(RevisionConflictError) as ctx:
            self.store.publish_revision("D-101", "rev-3", _make_exhibits(), expected_current_revision="rev-1")
        self.assertEqual(ctx.exception.expected, "rev-1")
        self.assertEqual(ctx.exception.actual, "rev-2")

    def test_upgrade_and_rollback_invalidate_active_sessions(self) -> None:
        self.store.publish_revision("D-102", "rev-1", _make_exhibits())
        cp1 = self.store.open_or_resume_session("sess-a", "D-102")
        self.assertEqual(cp1.bound_revision, "rev-1")
        self.assertEqual(cp1.state, SessionLifecycle.OPEN)

        _, invalidated_up = self.store.publish_revision(
            "D-102", "rev-2", _make_exhibits(), expected_current_revision="rev-1"
        )
        self.assertEqual(invalidated_up, ["sess-a"])
        self.assertEqual(self.store.get_session("sess-a").state, SessionLifecycle.INVALIDATED)

        cp2 = self.store.open_or_resume_session("sess-b", "D-102")
        self.assertEqual(cp2.bound_revision, "rev-2")
        rev_back, invalidated_rb = self.store.rollback_revision(
            "D-102", "rev-1", expected_current_revision="rev-2"
        )
        self.assertEqual(rev_back.revision, "rev-1")
        self.assertEqual(invalidated_rb, ["sess-b"])
        self.assertEqual(self.store.get_active_revision("D-102").revision, "rev-1")

    def test_idempotent_atomic_commit_deduplicates_retries(self) -> None:
        self.store.publish_revision("D-103", "rev-1", _make_exhibits())
        self.store.open_or_resume_session("sess-c", "D-103")
        node = CommittedNodeRecord(
            node_uid="nd-001",
            session_id="sess-c",
            docket_id="D-103",
            revision="rev-1",
            idempotency_key="idem-k1",
            node_kind="exhibit",
            exhibit_id="E-01",
            section_path=("1", "1"),
            page_start=12,
            page_end=13,
            char_start=0,
            char_end=40,
            byte_start=0,
            byte_end=60,
            emit_mode="early_leaf",
            payload={"quote_text": "主合同条款"},
        )
        out1 = self.store.commit_nodes_atomic("sess-c", "rev-1", [node], 60, 40, 13)
        self.assertEqual(out1.committed_count, 1)
        self.assertEqual(out1.deduplicated_count, 0)

        out2 = self.store.commit_nodes_atomic("sess-c", "rev-1", [node], 60, 40, 13)
        self.assertEqual(out2.committed_count, 0)
        self.assertEqual(out2.deduplicated_count, 1)
        self.assertEqual(len(self.store.query_index_nodes("D-103", "rev-1")), 1)

    def test_commit_blocked_on_invalidated_session(self) -> None:
        self.store.publish_revision("D-104", "rev-1", _make_exhibits())
        self.store.open_or_resume_session("sess-stale", "D-104")
        self.store.publish_revision("D-104", "rev-2", _make_exhibits(), expected_current_revision="rev-1")
        node = CommittedNodeRecord(
            node_uid="nd-stale",
            session_id="sess-stale",
            docket_id="D-104",
            revision="rev-1",
            idempotency_key="idem-stale",
            node_kind="exhibit",
            exhibit_id="E-01",
            section_path=("1",),
            page_start=5,
            page_end=5,
            char_start=0,
            char_end=12,
            byte_start=0,
            byte_end=18,
            emit_mode="early_leaf",
        )
        with self.assertRaises(SessionInvalidatedError):
            self.store.commit_nodes_atomic("sess-stale", "rev-1", [node], 18, 12, 5)
        self.assertEqual(self.store.query_index_nodes("D-104", "rev-1"), [])

    def test_quarantine_persistence_and_unknown_docket_error(self) -> None:
        with self.assertRaises(RevisionNotFoundError):
            self.store.get_active_revision("UNKNOWN-DOCKET")
        rec = self.store.record_quarantine(
            session_id="s-q",
            docket_id="D-105",
            revision="rev-1",
            fault_code="unclosed_nesting",
            byte_offset=42,
            char_offset=28,
            raw_excerpt="{exhibit:E-01 «未闭合",
            reason="truncated before closing delimiter",
        )
        listed = self.store.list_quarantined(docket_id="D-105")
        self.assertEqual(len(listed), 1)
        self.assertEqual(listed[0].record_id, rec.record_id)
        self.assertEqual(listed[0].byte_offset, 42)


if __name__ == "__main__":
    unittest.main()
