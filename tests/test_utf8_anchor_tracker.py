"""Unit tests for utf8_anchor_tracker incremental UTF-8 decoding and anchor tracking."""

from __future__ import annotations

import random
import unittest

from arbitration_exhibit_nlp.utf8_anchor_tracker import (
    DecodeFaultKind,
    DecoderConfig,
    Utf8AnchorTracker,
)


class TestUtf8AnchorTracker(unittest.TestCase):
    def _decode_with_chunks(self, payload: bytes, chunks: list[bytes], cfg: DecoderConfig | None = None):
        tracker = Utf8AnchorTracker(cfg)
        chars = []
        faults = []
        bom_seen = False
        for part in chunks:
            batch = tracker.feed(part)
            chars.extend(batch.chars)
            faults.extend(batch.faults)
            bom_seen = bom_seen or batch.bom_stripped
        end = tracker.finish()
        chars.extend(end.chars)
        faults.extend(end.faults)
        return chars, faults, bom_seen, tracker.snapshot()

    def test_split_utf8_bom_stripped_with_zero_offset(self) -> None:
        raw = b"\xef\xbb\xbf[P12] \xc2\xa71.2"
        one_byte = [bytes([b]) for b in raw]
        chars, faults, bom_seen, snap = self._decode_with_chunks(raw, one_byte)
        self.assertTrue(bom_seen)
        self.assertEqual(faults, [])
        self.assertEqual("".join(c.char for c in chars), "[P12] §1.2")
        self.assertEqual(chars[0].codepoint_offset, 0)
        self.assertEqual(chars[0].byte_offset, 0)
        self.assertEqual(snap.raw_bytes_consumed, len(raw))
        self.assertEqual(snap.logical_bytes_decoded, len(raw) - 3)

    def test_non_bom_ef_prefix_preserved(self) -> None:
        text = "\uf800条款"
        raw = text.encode("utf-8")
        self.assertEqual(raw[0], 0xEF)
        chars, faults, bom_seen, _ = self._decode_with_chunks(raw, [bytes([b]) for b in raw])
        self.assertFalse(bom_seen)
        self.assertEqual(faults, [])
        self.assertEqual("".join(c.char for c in chars), text)
        self.assertEqual(chars[0].codepoint_offset, 0)

    def test_split_multibyte_legal_symbols_and_combining_offsets(self) -> None:
        text = "[P12] §1.2 «合同条款e\u0301与《附件一》⚖️𠀀»"
        raw = text.encode("utf-8")
        c_whole, f_whole, _, s_whole = self._decode_with_chunks(raw, [raw])
        c_byte1, f_byte1, _, s_byte1 = self._decode_with_chunks(raw, [bytes([b]) for b in raw])
        rng = random.Random(19)
        rand_chunks = []
        pos = 0
        while pos < len(raw):
            step = rng.randint(1, 5)
            rand_chunks.append(raw[pos: pos + step])
            pos += step
        c_rand, f_rand, _, s_rand = self._decode_with_chunks(raw, rand_chunks)

        self.assertEqual(f_whole, [])
        self.assertEqual(c_whole, c_byte1)
        self.assertEqual(c_whole, c_rand)
        self.assertEqual(s_whole, s_byte1)
        self.assertEqual(s_whole, s_rand)
        combining = [c for c in c_byte1 if c.char == "\u0301"]
        self.assertEqual(len(combining), 1)
        self.assertTrue(combining[0].is_combining)
        prev_e = c_byte1[combining[0].codepoint_offset - 1]
        self.assertEqual(prev_e.char, "e")
        self.assertEqual(combining[0].grapheme_index, prev_e.grapheme_index)

    def test_invalid_continuation_surrogate_and_gb18030_fallback(self) -> None:
        gb_he = "合".encode("gb18030")
        raw = b"[P1]" + gb_he + b"\xed\xa0\x80" + b"\xe4[P2]"
        chars, faults, _, _ = self._decode_with_chunks(raw, [bytes([b]) for b in raw])
        decoded = "".join(c.char for c in chars)
        self.assertIn("合", decoded)
        self.assertTrue(decoded.endswith("[P2]"))
        kinds = {f.kind for f in faults}
        self.assertIn(DecodeFaultKind.GB18030_FALLBACK_RECOVERED, kinds)
        self.assertIn(DecodeFaultKind.SURROGATE_CODEPOINT, kinds)
        self.assertIn(DecodeFaultKind.INVALID_CONTINUATION, kinds)

    def test_overlong_and_out_of_range_rejected_strict(self) -> None:
        cfg = DecoderConfig(allow_gb18030_fallback=False)
        raw = b"\xc0\xaf\xe0\x80\xaf\xf4\x90\x80\x80OK"
        chars, faults, _, _ = self._decode_with_chunks(raw, [bytes([b]) for b in raw], cfg)
        decoded = "".join(c.char for c in chars)
        self.assertTrue(decoded.endswith("OK"))
        kinds = [f.kind for f in faults]
        self.assertIn(DecodeFaultKind.OVERLONG_SEQUENCE, kinds)
        self.assertIn(DecodeFaultKind.OUT_OF_UNICODE_RANGE, kinds)

    def test_truncated_multibyte_sequence_at_eof(self) -> None:
        raw = "合同".encode("utf-8") + b"\xe4\xb8"
        chars, faults, _, snap = self._decode_with_chunks(raw, [bytes([b]) for b in raw])
        self.assertEqual("".join(c.char for c in chars), "合同\ufffd")
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].kind, DecodeFaultKind.TRUNCATED_EOF_SEQUENCE)
        self.assertEqual(snap.pending_byte_count, 0)

    def test_line_and_column_tracking_across_chunks(self) -> None:
        raw = "第一行\n第二行§1\n".encode("utf-8")
        chars, _, _, snap = self._decode_with_chunks(raw, [raw[:5], raw[5:11], raw[11:]])
        sec = next(c for c in chars if c.char == "§")
        self.assertEqual(sec.line_no, 2)
        self.assertEqual(sec.col_no, 3)
        self.assertEqual(snap.line_no, 3)
        self.assertEqual(snap.col_no, 0)


if __name__ == "__main__":
    unittest.main()
