"""Bounded chunked stream multiplexer with per-docket isolation and revision drift detection."""

from __future__ import annotations

import threading
from collections import deque

from arbitration_exhibit_nlp.arbitration_wal_store.contracts import SessionLifecycle
from arbitration_exhibit_nlp.arbitration_wal_store.service import ArbitrationWalStore

from .contracts import (
    BackpressureError,
    DrainedSlice,
    IntakeConfig,
    IntakeSessionMetrics,
    IntakeSessionState,
    RevisionDriftEvent,
    SessionNotRegisteredError,
)


class _SessionBufferSlot:
    """Chunked deque byte queue with head offset cursor to avoid quadratic buffer copies."""

    __slots__ = (
        "session_id",
        "docket_id",
        "bound_revision",
        "state",
        "chunks",
        "head_offset",
        "buffered_bytes",
        "peak_buffered_bytes",
        "total_bytes_ingested",
        "total_bytes_drained",
        "chunks_pushed",
        "backpressure_rejects",
        "eof_marked",
    )

    def __init__(self, session_id: str, docket_id: str, bound_revision: str) -> None:
        self.session_id = session_id
        self.docket_id = docket_id
        self.bound_revision = bound_revision
        self.state = IntakeSessionState.ACTIVE
        self.chunks: deque[bytes] = deque()
        self.head_offset = 0
        self.buffered_bytes = 0
        self.peak_buffered_bytes = 0
        self.total_bytes_ingested = 0
        self.total_bytes_drained = 0
        self.chunks_pushed = 0
        self.backpressure_rejects = 0
        self.eof_marked = False

    def push_bytes(self, data: bytes) -> None:
        if not data:
            return
        self.chunks.append(data)
        self.buffered_bytes += len(data)
        self.total_bytes_ingested += len(data)
        self.chunks_pushed += 1
        if self.buffered_bytes > self.peak_buffered_bytes:
            self.peak_buffered_bytes = self.buffered_bytes

    def drain_bytes(self, max_bytes: int) -> bytes:
        if self.buffered_bytes == 0 or max_bytes <= 0:
            return b""
        want = min(max_bytes, self.buffered_bytes)
        if self.chunks:
            first = self.chunks[0]
            avail_first = len(first) - self.head_offset
            if want <= avail_first:
                start = self.head_offset
                end = start + want
                out = first[start:end]
                if end == len(first):
                    self.chunks.popleft()
                    self.head_offset = 0
                else:
                    self.head_offset = end
                self.buffered_bytes -= want
                self.total_bytes_drained += want
                return out

        parts: list[bytes] = []
        remaining = want
        while remaining > 0 and self.chunks:
            head = self.chunks[0]
            avail = len(head) - self.head_offset
            if avail <= remaining:
                parts.append(head[self.head_offset:] if self.head_offset else head)
                self.chunks.popleft()
                self.head_offset = 0
                remaining -= avail
            else:
                end = self.head_offset + remaining
                parts.append(head[self.head_offset:end])
                self.head_offset = end
                remaining = 0

        result = b"".join(parts)
        self.buffered_bytes -= len(result)
        self.total_bytes_drained += len(result)
        return result

    def clear_pending(self) -> bytes:
        if self.buffered_bytes == 0:
            return b""
        return self.drain_bytes(self.buffered_bytes)


class DocketStreamIntake:
    """Multi-session bounded byte buffer binding each stream to a docket revision in WAL store."""

    def __init__(self, wal_store: ArbitrationWalStore, config: IntakeConfig | None = None) -> None:
        self._store = wal_store
        self.config = config or IntakeConfig()
        self.config.validate()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionBufferSlot] = {}
        self._global_buffered_bytes = 0

    def register_session(self, session_id: str, docket_id: str) -> IntakeSessionMetrics:
        with self._lock:
            if session_id in self._sessions:
                return self._metrics_for(self._sessions[session_id])
            active_slots = sum(
                1 for s in self._sessions.values() if s.state == IntakeSessionState.ACTIVE
            )
            if active_slots >= self.config.max_active_sessions:
                raise BackpressureError(session_id, active_slots, 1, self.config.max_active_sessions)
            checkpoint = self._store.open_or_resume_session(session_id, docket_id)
            slot = _SessionBufferSlot(
                session_id=session_id,
                docket_id=checkpoint.docket_id,
                bound_revision=checkpoint.bound_revision,
            )
            if checkpoint.state == SessionLifecycle.INVALIDATED:
                slot.state = IntakeSessionState.REVISION_STALE
            elif checkpoint.state == SessionLifecycle.CLOSED:
                slot.state = IntakeSessionState.CLOSED
            self._sessions[session_id] = slot
            return self._metrics_for(slot)

    def push_chunk(self, session_id: str, chunk: bytes | bytearray | memoryview, eof: bool = False) -> int:
        raw = bytes(chunk)
        with self._lock:
            slot = self._get_slot(session_id)
            if slot.state == IntakeSessionState.CLOSED:
                raise BackpressureError(session_id, slot.buffered_bytes, len(raw), 0)
            incoming = len(raw)
            if slot.buffered_bytes + incoming > self.config.max_session_buffer_bytes:
                slot.backpressure_rejects += 1
                raise BackpressureError(
                    session_id,
                    slot.buffered_bytes,
                    incoming,
                    self.config.max_session_buffer_bytes,
                )
            if self._global_buffered_bytes + incoming > self.config.max_total_buffer_bytes:
                slot.backpressure_rejects += 1
                raise BackpressureError(
                    session_id,
                    self._global_buffered_bytes,
                    incoming,
                    self.config.max_total_buffer_bytes,
                )
            if incoming > 0:
                slot.push_bytes(raw)
                self._global_buffered_bytes += incoming
            if eof:
                slot.eof_marked = True
            return slot.buffered_bytes

    def drain_slice(self, session_id: str, max_bytes: int | None = None) -> DrainedSlice:
        limit = self.config.drain_chunk_bytes if max_bytes is None else max(1, int(max_bytes))
        with self._lock:
            slot = self._get_slot(session_id)
            active_rev, stale = self._check_revision_status(slot)
            if stale:
                slot.state = IntakeSessionState.REVISION_STALE
                return DrainedSlice(
                    session_id=slot.session_id,
                    docket_id=slot.docket_id,
                    bound_revision=slot.bound_revision,
                    payload=b"",
                    stream_offset=slot.total_bytes_drained,
                    eof=slot.eof_marked and slot.buffered_bytes == 0,
                    revision_stale=True,
                    active_revision=active_rev,
                )

            offset_before = slot.total_bytes_drained
            payload = slot.drain_bytes(limit)
            self._global_buffered_bytes -= len(payload)
            eof_now = slot.eof_marked and slot.buffered_bytes == 0
            if eof_now and slot.state == IntakeSessionState.ACTIVE:
                slot.state = IntakeSessionState.EOF_REACHED
            return DrainedSlice(
                session_id=slot.session_id,
                docket_id=slot.docket_id,
                bound_revision=slot.bound_revision,
                payload=payload,
                stream_offset=offset_before,
                eof=eof_now,
                revision_stale=False,
                active_revision=active_rev,
            )

    def evict_stale_buffer(self, session_id: str) -> RevisionDriftEvent | None:
        """Clear pending buffered bytes for a session whose docket revision has drifted."""
        with self._lock:
            slot = self._get_slot(session_id)
            active_rev, stale = self._check_revision_status(slot)
            if not stale:
                return None
            slot.state = IntakeSessionState.REVISION_STALE
            dropped = slot.clear_pending()
            self._global_buffered_bytes -= len(dropped)
            preview = dropped[:120].decode("utf-8", errors="replace")
            return RevisionDriftEvent(
                session_id=slot.session_id,
                docket_id=slot.docket_id,
                bound_revision=slot.bound_revision,
                active_revision=active_rev,
                dropped_buffered_bytes=len(dropped),
                raw_preview=preview,
            )

    def close_session(self, session_id: str) -> IntakeSessionMetrics:
        with self._lock:
            slot = self._get_slot(session_id)
            if slot.buffered_bytes > 0:
                dropped = slot.clear_pending()
                self._global_buffered_bytes -= len(dropped)
            slot.state = IntakeSessionState.CLOSED
            self._store.close_session(session_id)
            return self._metrics_for(slot)

    def session_metrics(self, session_id: str) -> IntakeSessionMetrics:
        with self._lock:
            return self._metrics_for(self._get_slot(session_id))

    def list_sessions(self) -> list[IntakeSessionMetrics]:
        with self._lock:
            return [self._metrics_for(slot) for slot in self._sessions.values()]

    @property
    def global_buffered_bytes(self) -> int:
        with self._lock:
            return self._global_buffered_bytes

    def _get_slot(self, session_id: str) -> _SessionBufferSlot:
        slot = self._sessions.get(session_id)
        if slot is None:
            raise SessionNotRegisteredError(f"session_id={session_id!r} is not registered")
        return slot

    def _check_revision_status(self, slot: _SessionBufferSlot) -> tuple[str | None, bool]:
        active_rev = self._store.get_active_revision_id(slot.docket_id)
        if slot.state == IntakeSessionState.REVISION_STALE:
            return active_rev, True
        sess = self._store.get_session(slot.session_id)
        stale = (
            (sess is not None and sess.state == SessionLifecycle.INVALIDATED)
            or (active_rev is not None and active_rev != slot.bound_revision)
        )
        return active_rev, stale

    @staticmethod
    def _metrics_for(slot: _SessionBufferSlot) -> IntakeSessionMetrics:
        return IntakeSessionMetrics(
            session_id=slot.session_id,
            docket_id=slot.docket_id,
            bound_revision=slot.bound_revision,
            state=slot.state,
            buffered_bytes=slot.buffered_bytes,
            peak_buffered_bytes=slot.peak_buffered_bytes,
            total_bytes_ingested=slot.total_bytes_ingested,
            total_bytes_drained=slot.total_bytes_drained,
            chunks_pushed=slot.chunks_pushed,
            backpressure_rejects=slot.backpressure_rejects,
        )
