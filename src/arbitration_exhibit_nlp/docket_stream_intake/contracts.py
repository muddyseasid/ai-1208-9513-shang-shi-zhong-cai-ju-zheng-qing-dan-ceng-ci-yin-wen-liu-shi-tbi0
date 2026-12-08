"""Contracts and bounded buffer descriptors for arbitration docket stream intake."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class IntakeSessionState(str, Enum):
    ACTIVE = "active"
    REVISION_STALE = "revision_stale"
    EOF_REACHED = "eof_reached"
    CLOSED = "closed"


class BackpressureError(Exception):
    """Raised when a session or global stream intake buffer exceeds its byte quota."""

    def __init__(self, session_id: str, buffered_bytes: int, incoming_bytes: int, limit_bytes: int) -> None:
        self.session_id = session_id
        self.buffered_bytes = buffered_bytes
        self.incoming_bytes = incoming_bytes
        self.limit_bytes = limit_bytes
        super().__init__(
            f"intake backpressure on session={session_id}: "
            f"buffered={buffered_bytes} + incoming={incoming_bytes} > limit={limit_bytes}"
        )


class SessionNotRegisteredError(KeyError):
    """Raised when operating on an unknown intake session identifier."""


@dataclass(frozen=True)
class IntakeConfig:
    max_session_buffer_bytes: int = 65536
    max_total_buffer_bytes: int = 2097152
    drain_chunk_bytes: int = 4096
    max_active_sessions: int = 256

    def validate(self) -> None:
        if self.max_session_buffer_bytes <= 0:
            raise ValueError("max_session_buffer_bytes must be positive")
        if self.max_total_buffer_bytes < self.max_session_buffer_bytes:
            raise ValueError("max_total_buffer_bytes must be >= max_session_buffer_bytes")
        if self.drain_chunk_bytes <= 0:
            raise ValueError("drain_chunk_bytes must be positive")
        if self.max_active_sessions <= 0:
            raise ValueError("max_active_sessions must be positive")


@dataclass(frozen=True)
class DrainedSlice:
    session_id: str
    docket_id: str
    bound_revision: str
    payload: bytes
    stream_offset: int
    eof: bool
    revision_stale: bool
    active_revision: str | None


@dataclass(frozen=True)
class RevisionDriftEvent:
    session_id: str
    docket_id: str
    bound_revision: str
    active_revision: str | None
    dropped_buffered_bytes: int
    raw_preview: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "bound_revision": self.bound_revision,
            "active_revision": self.active_revision,
            "dropped_buffered_bytes": self.dropped_buffered_bytes,
            "raw_preview": self.raw_preview,
        }


@dataclass(frozen=True)
class IntakeSessionMetrics:
    session_id: str
    docket_id: str
    bound_revision: str
    state: IntakeSessionState
    buffered_bytes: int
    peak_buffered_bytes: int
    total_bytes_ingested: int
    total_bytes_drained: int
    chunks_pushed: int
    backpressure_rejects: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "bound_revision": self.bound_revision,
            "state": self.state.value,
            "buffered_bytes": self.buffered_bytes,
            "peak_buffered_bytes": self.peak_buffered_bytes,
            "total_bytes_ingested": self.total_bytes_ingested,
            "total_bytes_drained": self.total_bytes_drained,
            "chunks_pushed": self.chunks_pushed,
            "backpressure_rejects": self.backpressure_rejects,
        }
