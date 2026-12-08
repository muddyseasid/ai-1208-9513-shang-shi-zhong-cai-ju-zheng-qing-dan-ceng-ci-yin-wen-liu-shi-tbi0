"""Unit tests for nested_quote_lexer incremental lexical scanning."""

from __future__ import annotations

import random
import unittest

from arbitration_exhibit_nlp.nested_quote_lexer import NestedQuoteLexer, TokenKind
from arbitration_exhibit_nlp.utf8_anchor_tracker import Utf8AnchorTracker


class TestNestedQuoteLexer(unittest.TestCase):
    def _lex_stream(self, raw: bytes, chunks: list[bytes]):
        decoder = Utf8AnchorTracker()
        lexer = NestedQuoteLexer()
        tokens = []
        faults = []
        for part in chunks:
            db = decoder.feed(part)
            lb = lexer.feed_chars(db.chars)
            tokens.extend(lb.tokens)
            faults.extend(lb.faults)
        end_db = decoder.finish()
        if end_db.chars:
            lb = lexer.feed_chars(end_db.chars)
            tokens.extend(lb.tokens)
            faults.extend(lb.faults)
        eof_lb = lexer.finish()
        tokens.extend(eof_lb.tokens)
        faults.extend(eof_lb.faults)
        return tokens, faults

    def test_arbitrary_split_invariance_byte_random_single(self) -> None:
        text = (
            "[P12:3] §1.2.4 {bundle:G-01 party=claimant «主合同\\»转义 "
            "{exhibit:E-01 pages=12-13 «《附件一》第3条 [P13] 签章页»}»}\n"
        )
        raw = b"\xef\xbb\xbf" + text.encode("utf-8")
        t_single, f_single = self._lex_stream(raw, [raw])
        t_byte1, f_byte1 = self._lex_stream(raw, [bytes([b]) for b in raw])

        rng = random.Random(99)
        rchunks = []
        idx = 0
        while idx < len(raw):
            step = rng.randint(1, 13)
            rchunks.append(raw[idx: idx + step])
            idx += step
        t_rand, f_rand = self._lex_stream(raw, rchunks)

        self.assertEqual(f_single, [])
        self.assertEqual(t_single, t_byte1)
        self.assertEqual(t_single, t_rand)
        self.assertEqual(f_single, f_byte1)
        self.assertEqual(f_single, f_rand)

    def test_legacy_page_anchor_aliases(self) -> None:
        raw = "[PG:14] [p.15:2] [注1]".encode("utf-8")
        tokens, faults = self._lex_stream(raw, [bytes([b]) for b in raw])
        self.assertEqual(faults, [])
        pages = [t for t in tokens if t.kind == TokenKind.PAGE_ANCHOR]
        self.assertEqual(len(pages), 2)
        self.assertEqual(pages[0].meta_dict()["page"], "14")
        self.assertEqual(pages[0].meta_dict()["dialect"], "legacy_alias")
        self.assertEqual(pages[1].meta_dict()["page"], "15")
        self.assertEqual(pages[1].meta_dict()["line"], "2")
        non_page = [t for t in tokens if t.kind == TokenKind.TEXT_SPAN and t.value == "[注1]"]
        self.assertEqual(len(non_page), 1)

    def test_escape_across_chunk_boundary(self) -> None:
        text = "{exhibit:E-01 «包含\\»符号与\\\\斜杠»}"
        raw = text.encode("utf-8")
        slash_idx = raw.index(b"\\")
        chunks = [raw[: slash_idx + 1], raw[slash_idx + 1:]]
        tokens, faults = self._lex_stream(raw, chunks)
        self.assertEqual(faults, [])
        spans = [t.value for t in tokens if t.kind == TokenKind.TEXT_SPAN]
        self.assertEqual("".join(spans), "包含»符号与\\斜杠")

    def test_unclosed_quote_before_rbrace_recovers_mode(self) -> None:
        text = "{exhibit:E-01 «未闭合引文}\n[P18] §2.1 {exhibit:E-02 «恢复后的引文»}"
        raw = text.encode("utf-8")
        tokens, faults = self._lex_stream(raw, [bytes([b]) for b in raw])
        self.assertTrue(any(f.code == "UNCLOSED_QUOTE_BEFORE_RBRACE" for f in faults))
        kinds = [t.kind for t in tokens]
        self.assertIn(TokenKind.PAGE_ANCHOR, kinds)
        self.assertIn(TokenKind.SECTION_NUM, kinds)
        headers = [t.value for t in tokens if t.kind == TokenKind.KIND_HEADER]
        self.assertEqual(headers, ["exhibit:E-01", "exhibit:E-02"])

    def test_resync_mark_resets_nested_lexer_mode(self) -> None:
        text = "{bundle:G-1 «断裂半截\x1e[P20] §3.1 {exhibit:E-03 «正常证据»}"
        raw = text.encode("utf-8")
        tokens, _ = self._lex_stream(raw, [bytes([b]) for b in raw])
        self.assertTrue(any(t.kind == TokenKind.RESYNC_MARK for t in tokens))
        pages = [t.meta_dict()["page"] for t in tokens if t.kind == TokenKind.PAGE_ANCHOR]
        self.assertEqual(pages, ["20"])

    def test_malformed_section_number_reports_fault(self) -> None:
        raw = "§abc [P10]".encode("utf-8")
        tokens, faults = self._lex_stream(raw, [raw])
        self.assertEqual(len(faults), 1)
        self.assertEqual(faults[0].code, "MALFORMED_SECTION_NUM")
        self.assertTrue(any(t.kind == TokenKind.PAGE_ANCHOR for t in tokens))

    def test_dangling_backslash_at_eof_records_fault(self) -> None:
        raw = "{exhibit:E-01 «尾部反斜杠\\".encode("utf-8")
        _, faults = self._lex_stream(raw, [bytes([b]) for b in raw])
        self.assertTrue(any(f.code == "DANGLING_ESCAPE_EOF" for f in faults))


if __name__ == "__main__":
    unittest.main()
