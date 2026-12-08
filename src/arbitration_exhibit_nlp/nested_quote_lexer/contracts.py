"""Lexical token and fault contracts for incremental arbitration exhibit streams."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class TokenKind(str, Enum):
    PAGE_ANCHOR = "page_anchor"
    SECTION_NUM = "section_num"
    DIRECTIVE = "directive"
    LBRACE = "lbrace"
    RBRACE = "rbrace"
    KIND_HEADER = "kind_header"
    ATTR_PAIR = "attr_pair"
    QUOTE_OPEN = "quote_open"
    QUOTE_CLOSE = "quote_close"
    TEXT_SPAN = "text_span"
    RESYNC_MARK = "resync_mark"
    NEWLINE = "newline"
    EOF = "eof"


@dataclass(frozen=True)
class LexerConfig:
    max_token_chars: int = 8192
    support_legacy_aliases: bool = True
    max_bracket_probe: int = 24

    def validate(self) -> None:
        if self.max_token_chars < 64:
            raise ValueError("max_token_chars must be >= 64")
        if self.max_bracket_probe < 8:
            raise ValueError("max_bracket_probe must be >= 8")


@dataclass(frozen=True)
class LexToken:
    kind: TokenKind
    value: str
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    meta: tuple[tuple[str, str], ...] = ()

    def meta_dict(self) -> dict[str, str]:
        return dict(self.meta)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "value": self.value,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "meta": dict(self.meta),
        }


@dataclass(frozen=True)
class LexFault:
    code: str
    char_offset: int
    byte_offset: int
    excerpt: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "char_offset": self.char_offset,
            "byte_offset": self.byte_offset,
            "excerpt": self.excerpt,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class LexBatch:
    tokens: tuple[LexToken, ...]
    faults: tuple[LexFault, ...]
