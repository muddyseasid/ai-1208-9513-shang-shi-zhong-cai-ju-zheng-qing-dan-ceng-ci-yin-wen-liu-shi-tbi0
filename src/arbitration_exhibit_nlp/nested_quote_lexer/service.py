"""Incremental character-level lexer for nested quotes, braces, sections, and page anchors."""

from __future__ import annotations

import re
from typing import Sequence

from arbitration_exhibit_nlp.utf8_anchor_tracker.contracts import AnchoredChar

from .contracts import LexBatch, LexFault, LexToken, LexerConfig, TokenKind

_PAGE_CANON_RE = re.compile(r"^P(\d+)(?::(\d+))?$")
_PAGE_LEGACY_RE = re.compile(r"^(?:PG:|p\.|pg:)(\d+)(?::(\d+))?$", re.IGNORECASE)
_SECTION_CHARS = set("0123456789.")
_QUOTE_OPENERS = {"«": "QUOTE_GUILLEMET", "《": "QUOTE_BOOK"}
_QUOTE_CLOSERS = {"»": "QUOTE_GUILLEMET", "》": "QUOTE_BOOK"}


class NestedQuoteLexer:
    """Chunk-invariant character state machine tokenizing arbitration citation streams."""

    def __init__(self, config: LexerConfig | None = None) -> None:
        self.config = config or LexerConfig()
        self.config.validate()
        self._mode_stack: list[str] = ["ROOT"]
        self._state = "IDLE"

        self._buf_chars: list[str] = []
        self._buf_char_start = 0
        self._buf_char_end = 0
        self._buf_byte_start = 0
        self._buf_byte_end = 0

        self._bracket_chars: list[AnchoredChar] = []
        self._last_char_end = 0
        self._last_byte_end = 0

    def reset_to_root(self) -> None:
        """Reset scanner mode stack after a resynchronization boundary."""
        self._mode_stack = ["ROOT"]
        self._state = "IDLE"
        self._clear_buffer()
        self._bracket_chars.clear()

    def feed_chars(self, chars: Sequence[AnchoredChar]) -> LexBatch:
        tokens: list[LexToken] = []
        faults: list[LexFault] = []
        for ach in chars:
            self._last_char_end = ach.codepoint_offset + 1
            self._last_byte_end = ach.byte_offset + ach.byte_length
            self._step_char(ach, tokens, faults)
        return LexBatch(tokens=tuple(tokens), faults=tuple(faults))

    def finish(self) -> LexBatch:
        tokens: list[LexToken] = []
        faults: list[LexFault] = []
        if self._state == "IN_QUOTE_ESCAPE":
            self._append_raw("\\", self._buf_char_end, self._buf_byte_end)
            faults.append(
                LexFault(
                    code="DANGLING_ESCAPE_EOF",
                    char_offset=self._last_char_end,
                    byte_offset=self._last_byte_end,
                    excerpt="\\",
                    detail="trailing backslash escape at EOF",
                )
            )
            self._flush_text(tokens)
            self._state = "IDLE"
        elif self._state == "IN_BRACKET":
            self._abort_bracket_as_text(tokens)
        elif self._state == "IN_SECTION":
            self._flush_section(tokens, faults)
        elif self._state == "IN_DIRECTIVE":
            self._flush_directive(tokens)
        elif self._state == "IN_WORD":
            self._flush_word(tokens)
        elif self._state == "IN_QUOTE_TEXT":
            self._flush_text(tokens)
            self._state = "IDLE"

        tokens.append(
            LexToken(
                kind=TokenKind.EOF,
                value="",
                char_start=self._last_char_end,
                char_end=self._last_char_end,
                byte_start=self._last_byte_end,
                byte_end=self._last_byte_end,
            )
        )
        return LexBatch(tokens=tuple(tokens), faults=tuple(faults))

    def _in_quote_mode(self) -> bool:
        return self._mode_stack[-1] in ("QUOTE_GUILLEMET", "QUOTE_BOOK")

    def _step_char(self, ach: AnchoredChar, tokens: list[LexToken], faults: list[LexFault]) -> None:
        ch = ach.char

        if self._state == "IN_QUOTE_ESCAPE":
            self._append_ach(ach)
            self._state = "IN_QUOTE_TEXT"
            if len(self._buf_chars) >= self.config.max_token_chars:
                self._flush_text(tokens)
                self._state = "IDLE"
            return

        if self._state == "IN_BRACKET":
            if ch == "]":
                self._bracket_chars.append(ach)
                self._resolve_bracket(tokens)
                self._state = "IDLE"
                return
            if (
                ch in ("\n", "\r", "{", "}", "«", "»", "《", "》", "\x1e")
                or len(self._bracket_chars) >= self.config.max_bracket_probe
            ):
                self._abort_bracket_as_text(tokens)
                self._state = "IDLE"
                self._step_char(ach, tokens, faults)
                return
            self._bracket_chars.append(ach)
            return

        if self._state == "IN_SECTION":
            if ch in _SECTION_CHARS and len(self._buf_chars) < 64:
                self._append_ach(ach)
                return
            self._flush_section(tokens, faults)
            self._state = "IDLE"
            self._step_char(ach, tokens, faults)
            return

        if self._state == "IN_DIRECTIVE":
            if ch not in ("\n", "\r", "\x1e") and len(self._buf_chars) < 256:
                self._append_ach(ach)
                return
            self._flush_directive(tokens)
            self._state = "IDLE"
            self._step_char(ach, tokens, faults)
            return

        if self._state == "IN_WORD":
            if not ch.isspace() and ch not in ("{", "}", "«", "»", "《", "》", "[", "\x1e"):
                self._append_ach(ach)
                if len(self._buf_chars) >= self.config.max_token_chars:
                    self._flush_word(tokens)
                    self._state = "IDLE"
                return
            self._flush_word(tokens)
            self._state = "IDLE"
            self._step_char(ach, tokens, faults)
            return

        if ch == "\x1e":
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
                self._state = "IDLE"
            tokens.append(self._single_token(TokenKind.RESYNC_MARK, ach))
            self._mode_stack = ["ROOT"]
            return

        if self._in_quote_mode():
            self._step_quote_char(ach, tokens, faults)
            return

        if ch == "\r":
            return
        if ch == "\n":
            tokens.append(self._single_token(TokenKind.NEWLINE, ach))
            return
        if ch.isspace():
            return

        if ch == "[":
            self._bracket_chars = [ach]
            self._state = "IN_BRACKET"
            return
        if ch == "§":
            self._start_buffer(ach)
            self._state = "IN_SECTION"
            return
        if ch == "@" and self._mode_stack[-1] == "ROOT":
            self._start_buffer(ach)
            self._state = "IN_DIRECTIVE"
            return
        if ch == "{":
            tokens.append(self._single_token(TokenKind.LBRACE, ach))
            self._mode_stack.append("HEADER")
            return
        if ch == "}":
            tokens.append(self._single_token(TokenKind.RBRACE, ach))
            if len(self._mode_stack) > 1 and self._mode_stack[-1] == "HEADER":
                self._mode_stack.pop()
            return
        if ch in _QUOTE_OPENERS:
            tokens.append(self._single_token(TokenKind.QUOTE_OPEN, ach, (("delim", ch),)))
            self._mode_stack.append(_QUOTE_OPENERS[ch])
            return
        if ch in _QUOTE_CLOSERS:
            tokens.append(self._single_token(TokenKind.QUOTE_CLOSE, ach, (("delim", ch),)))
            return

        self._start_buffer(ach)
        self._state = "IN_WORD"

    def _step_quote_char(
        self,
        ach: AnchoredChar,
        tokens: list[LexToken],
        faults: list[LexFault],
    ) -> None:
        ch = ach.char
        if ch == "\\":
            if self._state != "IN_QUOTE_TEXT":
                self._buf_chars = []
                self._buf_char_start = ach.codepoint_offset
                self._buf_byte_start = ach.byte_offset
            self._buf_char_end = ach.codepoint_offset + 1
            self._buf_byte_end = ach.byte_offset + ach.byte_length
            self._state = "IN_QUOTE_ESCAPE"
            return

        if ch == "[":
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
            self._bracket_chars = [ach]
            self._state = "IN_BRACKET"
            return

        if ch == "{":
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
                self._state = "IDLE"
            tokens.append(self._single_token(TokenKind.LBRACE, ach))
            self._mode_stack.append("HEADER")
            return

        if ch == "}":
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
                self._state = "IDLE"
            faults.append(
                LexFault(
                    code="UNCLOSED_QUOTE_BEFORE_RBRACE",
                    char_offset=ach.codepoint_offset,
                    byte_offset=ach.byte_offset,
                    excerpt=ch,
                    detail="encountered closing brace while nested quote delimiter was still open",
                )
            )
            tokens.append(self._single_token(TokenKind.RBRACE, ach))
            while len(self._mode_stack) > 1 and self._mode_stack[-1] != "HEADER":
                self._mode_stack.pop()
            if len(self._mode_stack) > 1 and self._mode_stack[-1] == "HEADER":
                self._mode_stack.pop()
            return

        if ch in _QUOTE_OPENERS:
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
                self._state = "IDLE"
            tokens.append(self._single_token(TokenKind.QUOTE_OPEN, ach, (("delim", ch),)))
            self._mode_stack.append(_QUOTE_OPENERS[ch])
            return

        if ch in _QUOTE_CLOSERS:
            if self._state == "IN_QUOTE_TEXT":
                self._flush_text(tokens)
                self._state = "IDLE"
            tokens.append(self._single_token(TokenKind.QUOTE_CLOSE, ach, (("delim", ch),)))
            if len(self._mode_stack) > 1 and self._mode_stack[-1] == _QUOTE_CLOSERS[ch]:
                self._mode_stack.pop()
            return

        if self._state != "IN_QUOTE_TEXT":
            self._start_buffer(ach)
            self._state = "IN_QUOTE_TEXT"
        else:
            self._append_ach(ach)
        if len(self._buf_chars) >= self.config.max_token_chars:
            self._flush_text(tokens)
            self._state = "IDLE"

    def _resolve_bracket(self, tokens: list[LexToken]) -> None:
        raw_text = "".join(item.char for item in self._bracket_chars)
        inner = raw_text[1:-1].strip()
        first = self._bracket_chars[0]
        last = self._bracket_chars[-1]
        self._bracket_chars.clear()

        match = _PAGE_CANON_RE.match(inner)
        dialect = "canonical"
        if match is None and self.config.support_legacy_aliases:
            match = _PAGE_LEGACY_RE.match(inner)
            dialect = "legacy_alias"

        if match is not None:
            page_no = match.group(1)
            line_no = match.group(2) or ""
            meta = (("page", page_no), ("line", line_no), ("dialect", dialect))
            tokens.append(
                LexToken(
                    kind=TokenKind.PAGE_ANCHOR,
                    value=raw_text,
                    char_start=first.codepoint_offset,
                    char_end=last.codepoint_offset + 1,
                    byte_start=first.byte_offset,
                    byte_end=last.byte_offset + last.byte_length,
                    meta=meta,
                )
            )
            return

        tokens.append(
            LexToken(
                kind=TokenKind.TEXT_SPAN,
                value=raw_text,
                char_start=first.codepoint_offset,
                char_end=last.codepoint_offset + 1,
                byte_start=first.byte_offset,
                byte_end=last.byte_offset + last.byte_length,
            )
        )

    def _abort_bracket_as_text(self, tokens: list[LexToken]) -> None:
        if not self._bracket_chars:
            return
        raw_text = "".join(item.char for item in self._bracket_chars)
        first = self._bracket_chars[0]
        last = self._bracket_chars[-1]
        self._bracket_chars.clear()
        tokens.append(
            LexToken(
                kind=TokenKind.TEXT_SPAN,
                value=raw_text,
                char_start=first.codepoint_offset,
                char_end=last.codepoint_offset + 1,
                byte_start=first.byte_offset,
                byte_end=last.byte_offset + last.byte_length,
            )
        )

    def _flush_section(self, tokens: list[LexToken], faults: list[LexFault]) -> None:
        raw = "".join(self._buf_chars)
        body = raw[1:].strip(".")
        if not body or not all(part.isdigit() for part in body.split(".")):
            faults.append(
                LexFault(
                    code="MALFORMED_SECTION_NUM",
                    char_offset=self._buf_char_start,
                    byte_offset=self._buf_byte_start,
                    excerpt=raw,
                    detail="section marker must contain dot-separated positive digits",
                )
            )
            tokens.append(self._buffer_token(TokenKind.TEXT_SPAN, raw))
        else:
            tokens.append(self._buffer_token(TokenKind.SECTION_NUM, body, (("raw", raw),)))
        self._clear_buffer()

    def _flush_directive(self, tokens: list[LexToken]) -> None:
        raw = "".join(self._buf_chars).strip()
        tokens.append(self._buffer_token(TokenKind.DIRECTIVE, raw))
        self._clear_buffer()

    def _flush_word(self, tokens: list[LexToken]) -> None:
        raw = "".join(self._buf_chars)
        if self._mode_stack[-1] == "HEADER":
            if "=" in raw:
                key, val = raw.split("=", 1)
                tokens.append(
                    self._buffer_token(
                        TokenKind.ATTR_PAIR,
                        raw,
                        (("key", key.strip()), ("val", val.strip().strip('"'))),
                    )
                )
            elif ":" in raw:
                kind_part, id_part = raw.split(":", 1)
                tokens.append(
                    self._buffer_token(
                        TokenKind.KIND_HEADER,
                        raw,
                        (("raw_kind", kind_part.strip()), ("target", id_part.strip())),
                    )
                )
            else:
                tokens.append(self._buffer_token(TokenKind.TEXT_SPAN, raw))
        else:
            tokens.append(self._buffer_token(TokenKind.TEXT_SPAN, raw))
        self._clear_buffer()

    def _flush_text(self, tokens: list[LexToken]) -> None:
        if not self._buf_chars:
            return
        raw = "".join(self._buf_chars)
        tokens.append(self._buffer_token(TokenKind.TEXT_SPAN, raw))
        self._clear_buffer()

    def _start_buffer(self, ach: AnchoredChar) -> None:
        self._buf_chars = [ach.char]
        self._buf_char_start = ach.codepoint_offset
        self._buf_char_end = ach.codepoint_offset + 1
        self._buf_byte_start = ach.byte_offset
        self._buf_byte_end = ach.byte_offset + ach.byte_length

    def _append_ach(self, ach: AnchoredChar) -> None:
        self._buf_chars.append(ach.char)
        self._buf_char_end = ach.codepoint_offset + 1
        self._buf_byte_end = ach.byte_offset + ach.byte_length

    def _append_raw(self, ch: str, char_end: int, byte_end: int) -> None:
        self._buf_chars.append(ch)
        self._buf_char_end = char_end
        self._buf_byte_end = byte_end

    def _clear_buffer(self) -> None:
        self._buf_chars = []
        self._buf_char_start = 0
        self._buf_char_end = 0
        self._buf_byte_start = 0
        self._buf_byte_end = 0

    def _buffer_token(
        self,
        kind: TokenKind,
        value: str,
        meta: tuple[tuple[str, str], ...] = (),
    ) -> LexToken:
        return LexToken(
            kind=kind,
            value=value,
            char_start=self._buf_char_start,
            char_end=self._buf_char_end,
            byte_start=self._buf_byte_start,
            byte_end=self._buf_byte_end,
            meta=meta,
        )

    @staticmethod
    def _single_token(
        kind: TokenKind,
        ach: AnchoredChar,
        meta: tuple[tuple[str, str], ...] = (),
    ) -> LexToken:
        return LexToken(
            kind=kind,
            value=ach.char,
            char_start=ach.codepoint_offset,
            char_end=ach.codepoint_offset + 1,
            byte_start=ach.byte_offset,
            byte_end=ach.byte_offset + ach.byte_length,
            meta=meta,
        )
