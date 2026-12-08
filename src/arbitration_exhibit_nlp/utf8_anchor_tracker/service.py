"""Byte-level incremental UTF-8 decoder with BOM stripping, fallback recovery, and anchor tracking."""

from __future__ import annotations

import unicodedata

from .contracts import (
    AnchorDecodeFault,
    AnchoredChar,
    DecodeBatch,
    DecodeFaultKind,
    DecoderConfig,
    TrackerSnapshot,
)

_UTF8_BOM = b"\xef\xbb\xbf"


def _is_combining_codepoint(ch: str) -> bool:
    if unicodedata.combining(ch) > 0:
        return True
    cat = unicodedata.category(ch)
    return cat in ("Mn", "Me") or ch == "\u200d" or "\ufe00" <= ch <= "\ufe0f"


def _expected_utf8_len(lead: int) -> int:
    if lead < 0x80:
        return 1
    if 0xC2 <= lead <= 0xDF:
        return 2
    if 0xE0 <= lead <= 0xEF:
        return 3
    if 0xF0 <= lead <= 0xF4:
        return 4
    return 0


def _continuation_bounds(lead: int) -> tuple[int, int]:
    if lead == 0xE0:
        return (0xA0, 0xBF)
    if lead == 0xED:
        return (0x80, 0x9F)
    if lead == 0xF0:
        return (0x90, 0xBF)
    if lead == 0xF4:
        return (0x80, 0x8F)
    return (0x80, 0xBF)


class Utf8AnchorTracker:
    """Chunk-boundary-invariant UTF-8 byte state machine tracking exact byte and codepoint offsets."""

    def __init__(self, config: DecoderConfig | None = None) -> None:
        self.config = config or DecoderConfig()
        self.config.validate()
        self._bom_state = 0 if self.config.strip_leading_bom else 3
        self._bom_probe = bytearray()
        self._bom_stripped = False

        self._seq_buf = bytearray()
        self._seq_expected = 0
        self._seq_start_logical = 0

        self._raw_bytes_consumed = 0
        self._logical_bytes_decoded = 0
        self._codepoint_offset = 0
        self._grapheme_index = -1
        self._line_no = 1
        self._col_no = 0
        self._fault_count = 0
        self._pending_gb_lead: int | None = None
        self._pending_gb_offset = 0

    def feed(self, chunk: bytes | bytearray | memoryview) -> DecodeBatch:
        """Feed an arbitrary slice of bytes and emit all newly completed anchored codepoints."""
        raw = bytes(chunk)
        emitted: list[AnchoredChar] = []
        faults: list[AnchorDecodeFault] = []
        bom_just_stripped = False

        for byte_val in raw:
            self._raw_bytes_consumed += 1
            if self._bom_state < 3:
                expected_bom = _UTF8_BOM[self._bom_state]
                if byte_val == expected_bom:
                    self._bom_probe.append(byte_val)
                    self._bom_state += 1
                    if self._bom_state == 3:
                        self._bom_probe.clear()
                        self._bom_stripped = True
                        bom_just_stripped = True
                    continue
                prefix = bytes(self._bom_probe)
                self._bom_probe.clear()
                self._bom_state = 3
                for prev_byte in prefix:
                    self._process_logical_byte(prev_byte, emitted, faults)
            self._process_logical_byte(byte_val, emitted, faults)

        return DecodeBatch(
            chars=tuple(emitted),
            faults=tuple(faults),
            bom_stripped=bom_just_stripped,
        )

    def finish(self) -> DecodeBatch:
        """Flush any buffered BOM probe, GB18030 lead byte, or truncated multi-byte sequence at EOF."""
        emitted: list[AnchoredChar] = []
        faults: list[AnchorDecodeFault] = []

        if self._bom_state < 3 and self._bom_probe:
            prefix = bytes(self._bom_probe)
            self._bom_probe.clear()
            self._bom_state = 3
            for prev_byte in prefix:
                self._process_logical_byte(prev_byte, emitted, faults)
        else:
            self._bom_state = 3

        if self._pending_gb_lead is not None:
            bad = bytes([self._pending_gb_lead])
            bad_off = self._pending_gb_offset
            self._pending_gb_lead = None
            self._emit_fault_char(
                DecodeFaultKind.TRUNCATED_EOF_SEQUENCE,
                bad,
                bad_off,
                "truncated trailing non-UTF-8 byte at EOF",
                emitted,
                faults,
            )

        if self._seq_buf:
            truncated = bytes(self._seq_buf)
            start_off = self._seq_start_logical
            self._seq_buf.clear()
            self._seq_expected = 0
            self._emit_fault_char(
                DecodeFaultKind.TRUNCATED_EOF_SEQUENCE,
                truncated,
                start_off,
                f"truncated UTF-8 sequence of length {len(truncated)} at EOF",
                emitted,
                faults,
            )

        return DecodeBatch(chars=tuple(emitted), faults=tuple(faults), bom_stripped=False)

    def snapshot(self) -> TrackerSnapshot:
        pending = len(self._bom_probe) + len(self._seq_buf) + (1 if self._pending_gb_lead is not None else 0)
        return TrackerSnapshot(
            raw_bytes_consumed=self._raw_bytes_consumed,
            logical_bytes_decoded=self._logical_bytes_decoded,
            codepoints_emitted=self._codepoint_offset,
            grapheme_clusters=max(0, self._grapheme_index + 1),
            bom_stripped=self._bom_stripped,
            pending_byte_count=pending,
            fault_count=self._fault_count,
            line_no=self._line_no,
            col_no=self._col_no,
        )

    def _process_logical_byte(
        self,
        byte_val: int,
        emitted: list[AnchoredChar],
        faults: list[AnchorDecodeFault],
    ) -> None:
        if self._pending_gb_lead is not None:
            lead = self._pending_gb_lead
            lead_off = self._pending_gb_offset
            self._pending_gb_lead = None
            pair = bytes([lead, byte_val])
            if 0xA1 <= byte_val <= 0xFE:
                try:
                    decoded = pair.decode("gb18030")
                    if len(decoded) == 1:
                        self._record_fault(
                            DecodeFaultKind.GB18030_FALLBACK_RECOVERED,
                            pair,
                            lead_off,
                            decoded,
                            "recovered mixed GB18030 two-byte character",
                            faults,
                        )
                        self._emit_char(decoded, lead_off, 2, emitted)
                        return
                except UnicodeDecodeError:
                    pass
            self._emit_fault_char(
                DecodeFaultKind.INVALID_LEAD_BYTE,
                bytes([lead]),
                lead_off,
                f"unrecoverable non-UTF-8 lead byte 0x{lead:02x}",
                emitted,
                faults,
            )

        if not self._seq_buf:
            if byte_val < 0x80:
                offset = self._logical_bytes_decoded
                self._emit_char(chr(byte_val), offset, 1, emitted)
                return

            expected = _expected_utf8_len(byte_val)
            if expected == 0:
                offset = self._logical_bytes_decoded
                if self.config.allow_gb18030_fallback and 0xA1 <= byte_val <= 0xBF:
                    self._pending_gb_lead = byte_val
                    self._pending_gb_offset = offset
                    return
                kind = (
                    DecodeFaultKind.OVERLONG_SEQUENCE
                    if byte_val in (0xC0, 0xC1)
                    else DecodeFaultKind.OUT_OF_UNICODE_RANGE
                    if byte_val >= 0xF5
                    else DecodeFaultKind.INVALID_LEAD_BYTE
                )
                self._emit_fault_char(
                    kind,
                    bytes([byte_val]),
                    offset,
                    f"invalid UTF-8 lead byte 0x{byte_val:02x}",
                    emitted,
                    faults,
                )
                return

            self._seq_start_logical = self._logical_bytes_decoded
            self._seq_buf.append(byte_val)
            self._seq_expected = expected
            return

        lead = self._seq_buf[0]
        if len(self._seq_buf) == 1:
            low, high = _continuation_bounds(lead)
        else:
            low, high = (0x80, 0xBF)

        if low <= byte_val <= high:
            self._seq_buf.append(byte_val)
            if len(self._seq_buf) == self._seq_expected:
                seq_bytes = bytes(self._seq_buf)
                start_off = self._seq_start_logical
                self._seq_buf.clear()
                self._seq_expected = 0
                ch = seq_bytes.decode("utf-8")
                self._emit_char(ch, start_off, len(seq_bytes), emitted)
            return

        bad_prefix = bytes(self._seq_buf)
        start_off = self._seq_start_logical
        self._seq_buf.clear()
        self._seq_expected = 0

        if len(bad_prefix) == 1 and lead == 0xED and 0xA0 <= byte_val <= 0xBF:
            fault_kind = DecodeFaultKind.SURROGATE_CODEPOINT
            detail = f"rejected UTF-16 surrogate sequence starting with 0x{lead:02x} 0x{byte_val:02x}"
        elif len(bad_prefix) == 1 and lead in (0xE0, 0xF0) and 0x80 <= byte_val < low:
            fault_kind = DecodeFaultKind.OVERLONG_SEQUENCE
            detail = f"rejected overlong UTF-8 continuation 0x{lead:02x} 0x{byte_val:02x}"
        elif len(bad_prefix) == 1 and lead == 0xF4 and 0x90 <= byte_val <= 0xBF:
            fault_kind = DecodeFaultKind.OUT_OF_UNICODE_RANGE
            detail = f"rejected codepoint above U+10FFFF: 0x{lead:02x} 0x{byte_val:02x}"
        else:
            if (
                self.config.allow_gb18030_fallback
                and len(bad_prefix) == 1
                and 0xC2 <= bad_prefix[0] <= 0xF4
                and 0xC0 <= byte_val <= 0xFE
            ):
                pair = bytes([bad_prefix[0], byte_val])
                try:
                    recovered = pair.decode("gb18030")
                    if len(recovered) == 1:
                        self._record_fault(
                            DecodeFaultKind.GB18030_FALLBACK_RECOVERED,
                            pair,
                            start_off,
                            recovered,
                            "recovered mixed GB18030 sequence after non-UTF-8 continuation",
                            faults,
                        )
                        self._emit_char(recovered, start_off, 2, emitted)
                        return
                except UnicodeDecodeError:
                    pass
            fault_kind = DecodeFaultKind.INVALID_CONTINUATION
            detail = f"invalid continuation 0x{byte_val:02x} after prefix {bad_prefix.hex()}"

        self._emit_fault_char(fault_kind, bad_prefix, start_off, detail, emitted, faults)
        # Re-evaluate current byte so valid ASCII / UTF-8 markers after a bad byte are never lost.
        self._process_logical_byte(byte_val, emitted, faults)

    def _emit_fault_char(
        self,
        kind: DecodeFaultKind,
        raw_bytes: bytes,
        byte_offset: int,
        detail: str,
        emitted: list[AnchoredChar],
        faults: list[AnchorDecodeFault],
    ) -> None:
        self._record_fault(kind, raw_bytes, byte_offset, self.config.replacement_char, detail, faults)
        self._emit_char(self.config.replacement_char, byte_offset, len(raw_bytes), emitted)

    def _record_fault(
        self,
        kind: DecodeFaultKind,
        raw_bytes: bytes,
        byte_offset: int,
        recovered: str,
        detail: str,
        faults: list[AnchorDecodeFault],
    ) -> None:
        self._fault_count += 1
        if len(faults) < self.config.max_fault_records:
            faults.append(
                AnchorDecodeFault(
                    kind=kind,
                    byte_offset=byte_offset,
                    codepoint_offset=self._codepoint_offset,
                    raw_hex=raw_bytes.hex(),
                    recovered_text=recovered,
                    detail=detail,
                )
            )

    def _emit_char(
        self,
        ch: str,
        byte_offset: int,
        byte_length: int,
        emitted: list[AnchoredChar],
    ) -> None:
        combining = _is_combining_codepoint(ch)
        if not combining or self._grapheme_index < 0:
            self._grapheme_index += 1
        line_no = self._line_no
        col_no = self._col_no
        anchored = AnchoredChar(
            char=ch,
            codepoint_offset=self._codepoint_offset,
            byte_offset=byte_offset,
            byte_length=byte_length,
            grapheme_index=self._grapheme_index,
            is_combining=combining,
            line_no=line_no,
            col_no=col_no,
        )
        emitted.append(anchored)
        self._logical_bytes_decoded += byte_length
        self._codepoint_offset += 1
        if ch == "\n":
            self._line_no += 1
            self._col_no = 0
        else:
            self._col_no += 1
