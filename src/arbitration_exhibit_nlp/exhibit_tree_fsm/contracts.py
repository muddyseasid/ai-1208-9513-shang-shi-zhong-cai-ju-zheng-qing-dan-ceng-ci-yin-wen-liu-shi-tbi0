"""Contracts for hierarchical exhibit tree nodes, FSM anomalies, and parser directives."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class NodeKind(str, Enum):
    EXHIBIT = "exhibit"
    XREF = "xref"
    REBUTTAL = "rebuttal"
    BUNDLE = "bundle"


class FsmAnomalyCode(str, Enum):
    DEPTH_OVERFLOW = "depth_overflow"
    FRAME_TOKEN_LIMIT = "frame_token_limit"
    UNEXPECTED_RBRACE = "unexpected_rbrace"
    MISSING_KIND_HEADER = "missing_kind_header"
    UNKNOWN_NODE_KIND = "unknown_node_kind"
    MISMATCHED_QUOTE_DELIM = "mismatched_quote_delim"
    UNCLOSED_QUOTE_IN_FRAME = "unclosed_quote_in_frame"
    UNCLOSED_FRAME_RESYNC = "unclosed_frame_resync"
    TRUNCATED_EOF_FRAME = "truncated_eof_frame"
    EMPTY_CITATION_BODY = "empty_citation_body"
    STALE_REVISION_ABORT = "stale_revision_abort"


@dataclass(frozen=True)
class FsmConfig:
    max_nesting_depth: int = 6
    max_frame_tokens: int = 4096
    allow_empty_quotes: bool = False

    def validate(self) -> None:
        if self.max_nesting_depth < 1:
            raise ValueError("max_nesting_depth must be >= 1")
        if self.max_frame_tokens < 16:
            raise ValueError("max_frame_tokens must be >= 16")


@dataclass(frozen=True)
class StreamDirectiveEvent:
    name: str
    args: tuple[tuple[str, str], ...]
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int

    def args_dict(self) -> dict[str, str]:
        return dict(self.args)


@dataclass(frozen=True)
class FsmAnomaly:
    code: FsmAnomalyCode
    char_offset: int
    byte_offset: int
    depth: int
    excerpt: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "char_offset": self.char_offset,
            "byte_offset": self.byte_offset,
            "depth": self.depth,
            "excerpt": self.excerpt,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class ExhibitNode:
    kind: NodeKind
    exhibit_id: str
    xref_targets: tuple[str, ...]
    section_path: tuple[str, ...]
    depth: int
    page_start: int
    page_end: int
    declared_page_start: int | None
    declared_page_end: int | None
    page_sequence: tuple[int, ...]
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    quote_text: str
    attributes: tuple[tuple[str, str], ...] = ()
    children: tuple[ExhibitNode, ...] = ()
    schema_dialect: str = "canonical"
    reset_baseline: bool = False

    def attr_dict(self) -> dict[str, str]:
        return dict(self.attributes)

    def all_referenced_exhibits(self) -> tuple[str, ...]:
        seen: list[str] = []
        if self.exhibit_id and self.kind != NodeKind.BUNDLE:
            seen.append(self.exhibit_id)
        for target in self.xref_targets:
            if target and target not in seen:
                seen.append(target)
        attrs = self.attr_dict()
        extra_ref = attrs.get("ref", "")
        if extra_ref:
            for item in extra_ref.split(","):
                cleaned = item.strip()
                if cleaned and cleaned not in seen:
                    seen.append(cleaned)
        return tuple(seen)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "exhibit_id": self.exhibit_id,
            "xref_targets": list(self.xref_targets),
            "section_path": list(self.section_path),
            "depth": self.depth,
            "page_start": self.page_start,
            "page_end": self.page_end,
            "declared_page_start": self.declared_page_start,
            "declared_page_end": self.declared_page_end,
            "page_sequence": list(self.page_sequence),
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "quote_text": self.quote_text,
            "attributes": dict(self.attributes),
            "schema_dialect": self.schema_dialect,
            "reset_baseline": self.reset_baseline,
            "children": [child.to_dict() for child in self.children],
        }


@dataclass(frozen=True)
class FsmStepResult:
    completed_nodes: tuple[ExhibitNode, ...] = ()
    anomalies: tuple[FsmAnomaly, ...] = ()
    directives: tuple[StreamDirectiveEvent, ...] = ()
    observed_pages: tuple[int, ...] = ()
    pending_depth: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)
