"""Contracts and typed records for the SQLite WAL arbitration docket store."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ExhibitStatus(str, Enum):
    VALID = "valid"
    WITHDRAWN = "withdrawn"
    REVOKED = "revoked"
    SUPERSEDED = "superseded"


class RevisionStatus(str, Enum):
    ACTIVE = "active"
    SUPERSEDED = "superseded"
    ROLLED_BACK = "rolled_back"


class SessionLifecycle(str, Enum):
    OPEN = "open"
    INVALIDATED = "invalidated"
    CLOSED = "closed"


class WalStoreError(Exception):
    """Base error raised by the persistent arbitration WAL store."""


class RevisionConflictError(WalStoreError):
    """Raised when optimistic revision locking rejects a stale write."""

    def __init__(self, docket_id: str, expected: str | None, actual: str | None) -> None:
        self.docket_id = docket_id
        self.expected = expected
        self.actual = actual
        super().__init__(
            f"docket={docket_id} revision conflict: expected={expected!r}, actual={actual!r}"
        )


class RevisionNotFoundError(WalStoreError):
    """Raised when a docket or revision does not exist in the store."""


class SessionInvalidatedError(WalStoreError):
    """Raised when attempting to commit under an invalidated or stale session."""

    def __init__(self, session_id: str, bound_revision: str, active_revision: str | None) -> None:
        self.session_id = session_id
        self.bound_revision = bound_revision
        self.active_revision = active_revision
        super().__init__(
            f"session={session_id} invalidated: bound={bound_revision!r}, active={active_revision!r}"
        )


@dataclass(frozen=True)
class ExhibitRegistryEntry:
    exhibit_id: str
    title: str
    page_min: int
    page_max: int
    status: ExhibitStatus = ExhibitStatus.VALID
    party: str = "claimant"

    def to_dict(self) -> dict[str, Any]:
        return {
            "exhibit_id": self.exhibit_id,
            "title": self.title,
            "page_min": self.page_min,
            "page_max": self.page_max,
            "status": self.status.value,
            "party": self.party,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ExhibitRegistryEntry:
        return cls(
            exhibit_id=str(raw["exhibit_id"]),
            title=str(raw.get("title", "")),
            page_min=int(raw.get("page_min", 1)),
            page_max=int(raw.get("page_max", 9999)),
            status=ExhibitStatus(str(raw.get("status", ExhibitStatus.VALID.value))),
            party=str(raw.get("party", "claimant")),
        )


@dataclass(frozen=True)
class DocketRevisionRecord:
    docket_id: str
    revision: str
    status: RevisionStatus
    parent_revision: str | None
    exhibits: dict[str, ExhibitRegistryEntry]
    rules: dict[str, Any]
    created_at: str

    def to_summary(self) -> dict[str, Any]:
        return {
            "docket_id": self.docket_id,
            "revision": self.revision,
            "status": self.status.value,
            "parent_revision": self.parent_revision,
            "exhibit_count": len(self.exhibits),
            "rules": dict(self.rules),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SessionCheckpoint:
    session_id: str
    docket_id: str
    bound_revision: str
    state: SessionLifecycle
    byte_watermark: int
    char_watermark: int
    last_page: int
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "bound_revision": self.bound_revision,
            "state": self.state.value,
            "byte_watermark": self.byte_watermark,
            "char_watermark": self.char_watermark,
            "last_page": self.last_page,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class CommittedNodeRecord:
    node_uid: str
    session_id: str
    docket_id: str
    revision: str
    idempotency_key: str
    node_kind: str
    exhibit_id: str
    section_path: tuple[str, ...]
    page_start: int
    page_end: int
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    emit_mode: str
    payload: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_uid": self.node_uid,
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "revision": self.revision,
            "idempotency_key": self.idempotency_key,
            "node_kind": self.node_kind,
            "exhibit_id": self.exhibit_id,
            "section_path": list(self.section_path),
            "page_start": self.page_start,
            "page_end": self.page_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "emit_mode": self.emit_mode,
            "payload": dict(self.payload),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class QuarantineEntryRecord:
    record_id: str
    session_id: str
    docket_id: str
    revision: str
    fault_code: str
    byte_offset: int
    char_offset: int
    raw_excerpt: str
    reason: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "revision": self.revision,
            "fault_code": self.fault_code,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "raw_excerpt": self.raw_excerpt,
            "reason": self.reason,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class CommitOutcome:
    committed_count: int
    deduplicated_count: int
    byte_watermark: int
    char_watermark: int
    last_page: int
    committed_uids: tuple[str, ...]
