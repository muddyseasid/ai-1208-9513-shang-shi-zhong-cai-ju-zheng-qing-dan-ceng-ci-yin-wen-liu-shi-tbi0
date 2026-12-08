"""Data contracts for incremental UTF-8 boundary stitching and codepoint anchor tracking."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class DecodeFaultKind(str, Enum):
    INVALID_LEAD_BYTE = "invalid_lead_byte"
    INVALID_CONTINUATION = "invalid_continuation"
    OVERLONG_SEQUENCE = "overlong_sequence"
    SURROGATE_CODEPOINT = "surrogate_codepoint"
    OUT_OF_UNICODE_RANGE = "out_of_unicode_range"
    TRUNCATED_EOF_SEQUENCE = "truncated_eof_sequence"
    GB18030_FALLBACK_RECOVERED = "gb18030_fallback_recovered"


@dataclass(frozen=True)
class DecoderConfig:
    strip_leading_bom: bool = True
    allow_gb18030_fallback: bool = True
    replacement_char: str = "\ufffd"
    max_fault_records: int = 512

    def validate(self) -> None:
        if len(self.replacement_char) != 1:
            raise ValueError("replacement_char must be a single Unicode codepoint")
        if self.max_fault_records <= 0:
            raise ValueError("max_fault_records must be positive")


@dataclass(frozen=True)
class AnchoredChar:
    char: str
    codepoint_offset: int
    byte_offset: int
    byte_length: int
    grapheme_index: int
    is_combining: bool
    line_no: int
    col_no: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "char": self.char,
            "codepoint_offset": self.codepoint_offset,
            "byte_offset": self.byte_offset,
            "byte_length": self.byte_length,
            "grapheme_index": self.grapheme_index,
            "is_combining": self.is_combining,
            "line_no": self.line_no,
            "col_no": self.col_no,
        }


@dataclass(frozen=True)
class AnchorDecodeFault:
    kind: DecodeFaultKind
    byte_offset: int
    codepoint_offset: int
    raw_hex: str
    recovered_text: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "byte_offset": self.byte_offset,
            "codepoint_offset": self.codepoint_offset,
            "raw_hex": self.raw_hex,
            "recovered_text": self.recovered_text,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class DecodeBatch:
    chars: tuple[AnchoredChar, ...]
    faults: tuple[AnchorDecodeFault, ...]
    bom_stripped: bool

    @property
    def text(self) -> str:
        return "".join(item.char for item in self.chars)


@dataclass(frozen=True)
class TrackerSnapshot:
    raw_bytes_consumed: int
    logical_bytes_decoded: int
    codepoints_emitted: int
    grapheme_clusters: int
    bom_stripped: bool
    pending_byte_count: int
    fault_count: int
    line_no: int
    col_no: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "raw_bytes_consumed": self.raw_bytes_consumed,
            "logical_bytes_decoded": self.logical_bytes_decoded,
            "codepoints_emitted": self.codepoints_emitted,
            "grapheme_clusters": self.grapheme_clusters,
            "bom_stripped": self.bom_stripped,
            "pending_byte_count": self.pending_byte_count,
            "fault_count": self.fault_count,
            "line_no": self.line_no,
            "col_no": self.col_no,
        }
