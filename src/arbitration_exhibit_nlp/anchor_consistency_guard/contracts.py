"""Contracts for exhibit anchor consistency checks, violation codes, and verdicts."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class VerdictStatus(str, Enum):
    PASS = "pass"
    QUARANTINE = "quarantine"
    STALE_REVISION = "stale_revision"


class ViolationCode(str, Enum):
    REVISION_MISMATCH = "revision_mismatch"
    EXH_NOT_FOUND = "exh_not_found"
    EXH_REVOKED = "exh_revoked"
    EXH_WITHDRAWN = "exh_withdrawn"
    EXH_SUPERSEDED = "exh_superseded"
    PAGE_JUMP_BACKWARD = "page_jump_backward"
    PAGE_OUT_OF_RANGE = "page_out_of_range"
    INVALID_PAGE_RANGE = "invalid_page_range"
    MISSING_XREF_TARGET = "missing_xref_target"
    EMPTY_REBUTTAL_RATIONALE = "empty_rebuttal_rationale"
    INVALID_ANCHOR_SPAN = "invalid_anchor_span"


@dataclass(frozen=True)
class GuardConfig:
    enforce_monotonic_pages: bool = True
    enforce_registered_page_bounds: bool = True
    require_rebuttal_rationale: bool = True
    reject_revoked_exhibits: bool = True

    def validate(self) -> None:
        if not isinstance(self.enforce_monotonic_pages, bool):
            raise ValueError("enforce_monotonic_pages must be bool")


@dataclass(frozen=True)
class GuardViolation:
    code: ViolationCode
    exhibit_id: str
    page_observed: int
    char_offset: int
    byte_offset: int
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "exhibit_id": self.exhibit_id,
            "page_observed": self.page_observed,
            "char_offset": self.char_offset,
            "byte_offset": self.byte_offset,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class GuardVerdict:
    status: VerdictStatus
    docket_id: str
    checked_revision: str
    active_revision: str | None
    validated_exhibits: tuple[str, ...]
    max_page_observed: int
    violations: tuple[GuardViolation, ...] = ()

    @property
    def passed(self) -> bool:
        return self.status == VerdictStatus.PASS and not self.violations

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status.value,
            "passed": self.passed,
            "docket_id": self.docket_id,
            "checked_revision": self.checked_revision,
            "active_revision": self.active_revision,
            "validated_exhibits": list(self.validated_exhibits),
            "max_page_observed": self.max_page_observed,
            "violations": [v.to_dict() for v in self.violations],
        }
