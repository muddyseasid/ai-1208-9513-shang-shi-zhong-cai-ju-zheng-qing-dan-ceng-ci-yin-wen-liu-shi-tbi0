"""Contracts for quarantined citation frames, resynchronization plans, and vault telemetry."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class QuarantineCategory(str, Enum):
    UNCLOSED_NESTING = "unclosed_nesting"
    TRUNCATED_EOF = "truncated_eof"
    DEPTH_OVERFLOW = "depth_overflow"
    ILLEGAL_TRANSITION = "illegal_transition"
    PAGE_MONOTONICITY = "page_monotonicity"
    INVALID_EXHIBIT = "invalid_exhibit"
    REVOKED_EXHIBIT = "revoked_exhibit"
    STALE_REVISION_PARTIAL = "stale_revision_partial"
    ENCODING_FAULT = "encoding_fault"
    RULE_VIOLATION = "rule_violation"


@dataclass(frozen=True)
class VaultConfig:
    max_in_memory_records: int = 1024
    max_excerpt_chars: int = 240

    def validate(self) -> None:
        if self.max_in_memory_records < 1:
            raise ValueError("max_in_memory_records must be >= 1")
        if self.max_excerpt_chars < 16:
            raise ValueError("max_excerpt_chars must be >= 16")


@dataclass(frozen=True)
class VaultedCitation:
    record_id: str
    session_id: str
    docket_id: str
    revision: str
    category: QuarantineCategory
    fault_code: str
    byte_offset: int
    char_offset: int
    raw_excerpt: str
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "session_id": self.session_id,
            "docket_id": self.docket_id,
            "revision": self.revision,
            "category": self.category.value,
            "fault_code": self.fault_code,
            "byte_offset": self.byte_offset,
            "char_offset": self.char_offset,
            "raw_excerpt": self.raw_excerpt,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ResyncPlan:
    found: bool
    marker_kind: str
    relative_offset: int
    absolute_byte_offset: int
    discarded_bytes: int
    remainder: bytes

    def to_dict(self) -> dict[str, Any]:
        return {
            "found": self.found,
            "marker_kind": self.marker_kind,
            "relative_offset": self.relative_offset,
            "absolute_byte_offset": self.absolute_byte_offset,
            "discarded_bytes": self.discarded_bytes,
            "remainder_len": len(self.remainder),
        }


@dataclass(frozen=True)
class VaultSummary:
    total_quarantined: int
    in_memory_retained: int
    by_category: dict[str, int]
    by_docket: dict[str, int]

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_quarantined": self.total_quarantined,
            "in_memory_retained": self.in_memory_retained,
            "by_category": dict(self.by_category),
            "by_docket": dict(self.by_docket),
        }
