"""Contracts for early leaf emission vs buffered cross-page validation arbitration."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any

from arbitration_exhibit_nlp.anchor_consistency_guard.contracts import GuardVerdict


class EmitMode(str, Enum):
    EARLY_LEAF = "early_leaf"
    BUFFERED_GROUP = "buffered_group"


class DecisionOutcome(str, Enum):
    COMMITTED = "committed"
    DEDUPLICATED = "deduplicated"
    QUARANTINED = "quarantined"
    STALE_REJECTED = "stale_rejected"


@dataclass(frozen=True)
class ArbiterConfig:
    early_emit_top_level_leaf: bool = True
    atomic_bundle_commit: bool = True
    max_staging_nodes: int = 1024

    def validate(self) -> None:
        if self.max_staging_nodes < 1:
            raise ValueError("max_staging_nodes must be >= 1")


@dataclass(frozen=True)
class EmittedTreeEvent:
    node_uid: str
    idempotency_key: str
    docket_id: str
    revision: str
    emit_mode: EmitMode
    node_kind: str
    exhibit_id: str
    section_path: tuple[str, ...]
    page_start: int
    page_end: int
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    child_count: int
    deduplicated: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_uid": self.node_uid,
            "idempotency_key": self.idempotency_key,
            "docket_id": self.docket_id,
            "revision": self.revision,
            "emit_mode": self.emit_mode.value,
            "node_kind": self.node_kind,
            "exhibit_id": self.exhibit_id,
            "section_path": list(self.section_path),
            "page_start": self.page_start,
            "page_end": self.page_end,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "child_count": self.child_count,
            "deduplicated": self.deduplicated,
        }


@dataclass(frozen=True)
class ArbitrationDecision:
    outcome: DecisionOutcome
    emit_mode: EmitMode
    verdict: GuardVerdict
    events: tuple[EmittedTreeEvent, ...] = ()
    committed_count: int = 0
    deduplicated_count: int = 0
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "outcome": self.outcome.value,
            "emit_mode": self.emit_mode.value,
            "verdict": self.verdict.to_dict(),
            "events": [e.to_dict() for e in self.events],
            "committed_count": self.committed_count,
            "deduplicated_count": self.deduplicated_count,
            "detail": self.detail,
        }
