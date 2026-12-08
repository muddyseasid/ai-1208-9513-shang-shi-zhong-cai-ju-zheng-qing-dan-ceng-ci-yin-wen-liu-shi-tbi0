"""Contracts for the court-filing receipt ledger and verifiable clerk intake checklist."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class ReceiptStatus(str, Enum):
    """Lifecycle of a filing receipt.

    PENDING      : submission stream accepted but not fully arbitrated (citation group
                   may still contain unresolved/conflicting citations).
    VALID        : every line item reached a terminal accepted outcome on the live revision.
    REJECTED     : at least one line item was blocked (tampering, revoked evidence, rule breach).
    SUPERSEDED   : bound revision was upgraded/rolled back before the receipt became effective;
                   the receipt never takes effect against the current docket.
    """

    PENDING = "pending"
    VALID = "valid"
    REJECTED = "rejected"
    SUPERSEDED = "superseded"

    @property
    def is_effective(self) -> bool:
        return self is ReceiptStatus.VALID


class LineItemStatus(str, Enum):
    ACCEPTED = "accepted"
    DEDUPLICATED = "deduplicated"
    REJECTED = "rejected"
    PENDING = "pending"


class ReceiptAttemptOutcome(str, Enum):
    REGISTERED = "registered"
    REPLAY_ACCEPTED = "replay_accepted"
    CONFLICT_BLOCKED = "conflict_blocked"
    FINALIZED = "finalized"
    SUPERSEDED = "superseded"


class ReceiptLedgerError(Exception):
    """Base error for filing receipt ledger failures."""


class FilingConflictError(ReceiptLedgerError):
    """Raised when a retransmitted submission reuses an idempotency key with altered content.

    The original receipt stays authoritative; the conflicting attempt is blocked and audited.
    """

    def __init__(
        self,
        submission_id: str,
        docket_id: str,
        expected_hash: str,
        actual_hash: str,
        mismatch: str,
    ) -> None:
        self.submission_id = submission_id
        self.docket_id = docket_id
        self.expected_hash = expected_hash
        self.actual_hash = actual_hash
        self.mismatch = mismatch
        super().__init__(
            f"submission={submission_id} docket={docket_id} content conflict: {mismatch} "
            f"(expected_sha256={expected_hash[:16]}..., actual_sha256={actual_hash[:16]}...)"
        )


@dataclass(frozen=True)
class LedgerConfig:
    max_excerpt_chars: int = 240
    hash_algorithm: str = "sha256"

    def validate(self) -> None:
        if self.hash_algorithm != "sha256":
            raise ValueError("only sha256 content hashing is supported")
        if self.max_excerpt_chars < 16:
            raise ValueError("max_excerpt_chars must be >= 16")


@dataclass(frozen=True)
class ReceiptLineItem:
    """One verifiable line in the clerk's intake checklist."""

    item_seq: int
    node_kind: str
    exhibit_id: str
    section_path: tuple[str, ...]
    page_start: int
    page_end: int
    byte_start: int
    byte_end: int
    char_start: int
    char_end: int
    fingerprint: str
    idempotency_key: str
    node_uid: str
    status: LineItemStatus
    emit_mode: str
    fault_code: str = ""
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "item_seq": self.item_seq,
            "node_kind": self.node_kind,
            "exhibit_id": self.exhibit_id,
            "section_path": list(self.section_path),
            "page_start": self.page_start,
            "page_end": self.page_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "fingerprint": self.fingerprint,
            "idempotency_key": self.idempotency_key,
            "node_uid": self.node_uid,
            "status": self.status.value,
            "emit_mode": self.emit_mode,
            "fault_code": self.fault_code,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ReceiptAttempt:
    """Durable audit row for every registration/replay/conflict/finalize attempt."""

    attempt_id: str
    submission_id: str
    docket_id: str
    outcome: ReceiptAttemptOutcome
    observed_hash: str
    byte_count: int
    detail: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "attempt_id": self.attempt_id,
            "submission_id": self.submission_id,
            "docket_id": self.docket_id,
            "outcome": self.outcome.value,
            "observed_hash": self.observed_hash,
            "byte_count": self.byte_count,
            "detail": self.detail,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class FilingReceipt:
    """The authoritative, restart-surviving receipt for one submission."""

    submission_id: str
    docket_id: str
    bound_revision: str
    status: ReceiptStatus
    content_hash: str
    byte_count: int
    item_count: int
    accepted_count: int
    deduplicated_count: int
    rejected_count: int
    session_id: str
    created_at: str
    finalized_at: str
    items: tuple[ReceiptLineItem, ...] = field(default_factory=tuple)
    attempts: tuple[ReceiptAttempt, ...] = field(default_factory=tuple)

    @property
    def is_effective(self) -> bool:
        return self.status.is_effective

    def to_dict(self, include_items: bool = True, include_attempts: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "submission_id": self.submission_id,
            "docket_id": self.docket_id,
            "bound_revision": self.bound_revision,
            "status": self.status.value,
            "effective": self.is_effective,
            "content_hash": self.content_hash,
            "byte_count": self.byte_count,
            "item_count": self.item_count,
            "accepted_count": self.accepted_count,
            "deduplicated_count": self.deduplicated_count,
            "rejected_count": self.rejected_count,
            "session_id": self.session_id,
            "created_at": self.created_at,
            "finalized_at": self.finalized_at,
        }
        if include_items:
            payload["items"] = [item.to_dict() for item in self.items]
        if include_attempts:
            payload["attempts"] = [attempt.to_dict() for attempt in self.attempts]
        return payload

    def to_checklist(self) -> dict[str, Any]:
        """Clerk-facing verifiable checklist with a recomputable per-line fingerprint."""
        return {
            "docket_id": self.docket_id,
            "submission_id": self.submission_id,
            "receipt_status": self.status.value,
            "effective": self.is_effective,
            "bound_revision": self.bound_revision,
            "content_hash": self.content_hash,
            "byte_count": self.byte_count,
            "line_total": len(self.items),
            "accepted": self.accepted_count,
            "deduplicated": self.deduplicated_count,
            "rejected": self.rejected_count,
            "lines": [item.to_dict() for item in self.items],
        }
