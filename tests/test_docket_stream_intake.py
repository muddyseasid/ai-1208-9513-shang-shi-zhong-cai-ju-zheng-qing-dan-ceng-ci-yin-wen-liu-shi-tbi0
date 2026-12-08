"""Unit tests for docket_stream_intake bounded buffering and revision drift detection."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from arbitration_exhibit_nlp.arbitration_wal_store import (
    ArbitrationWalStore,
    ExhibitRegistryEntry,
    ExhibitStatus,
)
from arbitration_exhibit_nlp.docket_stream_intake import (
    BackpressureError,
    DocketStreamIntake,
    IntakeConfig,
    IntakeSessionState,
    SessionNotRegisteredError,
)


def _base_exhibits() -> list[ExhibitRegistryEntry]:
    return [ExhibitRegistryEntry("E-01", "供货合同", 1, 20, ExhibitStatus.VALID)]


class TestDocketStreamIntake(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = ArbitrationWalStore(Path(self._tmp.name) / "intake.sqlite3")
        self.store.publish_revision("DK-1", "rev-1", _base_exhibits())
        self.store.publish_revision("DK-2", "rev-1", _base_exhibits())
        self.intake = DocketStreamIntake(
            self.store,
            IntakeConfig(
                max_session_buffer_bytes=64,
                max_total_buffer_bytes=96,
                drain_chunk_bytes=16,
                max_active_sessions=4,
            ),
        )

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_fifo_chunk_drain_preserves_exact_byte_stream(self) -> None:
        self.intake.register_session("s1", "DK-1")
        payload = b"[P12] section-1.2 {exhibit:E-01 text-body}"
        for idx in range(0, len(payload), 7):
            chunk = payload[idx: idx + 7]
            self.intake.push_chunk("s1", chunk, eof=(idx + 7 >= len(payload)))

        assembled = bytearray()
        eof_seen = False
        while not eof_seen:
            sl = self.intake.drain_slice("s1", max_bytes=11)
            assembled.extend(sl.payload)
            eof_seen = sl.eof
        self.assertEqual(bytes(assembled), payload)
        self.assertEqual(self.intake.global_buffered_bytes, 0)
        metrics = self.intake.session_metrics("s1")
        self.assertEqual(metrics.state, IntakeSessionState.EOF_REACHED)
        self.assertEqual(metrics.total_bytes_drained, len(payload))

    def test_per_session_backpressure_enforced(self) -> None:
        self.intake.register_session("s-bp", "DK-1")
        self.intake.push_chunk("s-bp", b"a" * 40)
        with self.assertRaises(BackpressureError) as ctx:
            self.intake.push_chunk("s-bp", b"b" * 30)
        self.assertEqual(ctx.exception.limit_bytes, 64)
        self.assertEqual(self.intake.session_metrics("s-bp").backpressure_rejects, 1)

    def test_global_buffer_quota_isolates_concurrent_sessions(self) -> None:
        self.intake.register_session("s-a", "DK-1")
        self.intake.register_session("s-b", "DK-2")
        self.intake.push_chunk("s-a", b"x" * 50)
        self.intake.push_chunk("s-b", b"y" * 40)
        with self.assertRaises(BackpressureError):
            self.intake.push_chunk("s-b", b"z" * 10)
        self.intake.drain_slice("s-a", max_bytes=50)
        self.intake.push_chunk("s-b", b"z" * 10)
        self.assertEqual(self.intake.global_buffered_bytes, 50)

    def test_revision_upgrade_marks_session_stale_and_evicts(self) -> None:
        self.intake.register_session("s-old", "DK-1")
        self.intake.push_chunk("s-old", b"[P12] {bundle:G-1 partial")
        self.store.publish_revision("DK-1", "rev-2", _base_exhibits(), expected_current_revision="rev-1")

        sl = self.intake.drain_slice("s-old")
        self.assertTrue(sl.revision_stale)
        self.assertEqual(sl.payload, b"")
        self.assertEqual(sl.active_revision, "rev-2")

        drift = self.intake.evict_stale_buffer("s-old")
        self.assertIsNotNone(drift)
        self.assertEqual(drift.dropped_buffered_bytes, len(b"[P12] {bundle:G-1 partial"))
        self.assertEqual(self.intake.global_buffered_bytes, 0)

    def test_close_session_releases_buffered_memory_and_blocks_push(self) -> None:
        self.intake.register_session("s-close", "DK-1")
        self.intake.push_chunk("s-close", b"1234567890")
        closed = self.intake.close_session("s-close")
        self.assertEqual(closed.state, IntakeSessionState.CLOSED)
        self.assertEqual(self.intake.global_buffered_bytes, 0)
        with self.assertRaises(BackpressureError):
            self.intake.push_chunk("s-close", b"more")

    def test_unregistered_session_raises_error(self) -> None:
        with self.assertRaises(SessionNotRegisteredError):
            self.intake.push_chunk("missing-session", b"abc")


if __name__ == "__main__":
    unittest.main()
