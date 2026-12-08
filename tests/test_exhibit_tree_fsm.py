"""Unit tests for exhibit_tree_fsm hierarchical citation pushdown state machine."""

from __future__ import annotations

import unittest

from arbitration_exhibit_nlp.exhibit_tree_fsm import (
    ExhibitTreeFsm,
    FsmAnomalyCode,
    FsmConfig,
    NodeKind,
)
from arbitration_exhibit_nlp.nested_quote_lexer import NestedQuoteLexer
from arbitration_exhibit_nlp.utf8_anchor_tracker import Utf8AnchorTracker


class TestExhibitTreeFsm(unittest.TestCase):
    def _parse(self, text: str, cfg: FsmConfig | None = None, byte_by_byte: bool = True):
        dec = Utf8AnchorTracker()
        lex = NestedQuoteLexer()
        fsm = ExhibitTreeFsm(cfg)
        raw = text.encode("utf-8")
        chunks = [bytes([b]) for b in raw] if byte_by_byte else [raw]
        nodes = []
        anomalies = []
        directives = []
        for ch in chunks:
            db = dec.feed(ch)
            lb = lex.feed_chars(db.chars)
            res = fsm.feed_tokens(lb.tokens)
            nodes.extend(res.completed_nodes)
            anomalies.extend(res.anomalies)
            directives.extend(res.directives)
        end_db = dec.finish()
        if end_db.chars:
            lb = lex.feed_chars(end_db.chars)
            res = fsm.feed_tokens(lb.tokens)
            nodes.extend(res.completed_nodes)
            anomalies.extend(res.anomalies)
        eof_lb = lex.finish()
        res = fsm.feed_tokens(eof_lb.tokens)
        nodes.extend(res.completed_nodes)
        anomalies.extend(res.anomalies)
        return nodes, anomalies, directives, fsm

    def test_nested_bundle_with_inner_book_quotes_and_page_propagation(self) -> None:
        text = (
            "[P12] §1.2 {bundle:G-01 «核心合同组 "
            "{exhibit:E-01 «主合同《附件一》第3条»} "
            "[P14] {xref:E-01->E-02 pages=12-14 «补签协议交叉引用»}»}"
        )
        nodes, anomalies, _, _ = self._parse(text, byte_by_byte=True)
        self.assertEqual(anomalies, [])
        self.assertEqual(len(nodes), 1)
        root = nodes[0]
        self.assertEqual(root.kind, NodeKind.BUNDLE)
        self.assertEqual(root.section_path, ("1", "2"))
        self.assertEqual(root.page_start, 12)
        self.assertEqual(root.page_end, 14)
        self.assertEqual(len(root.children), 2)
        self.assertEqual(root.children[0].quote_text, "主合同《附件一》第3条")
        self.assertEqual(root.children[1].xref_targets, ("E-02",))

    def test_legacy_schema_aliases_normalized_cleanly(self) -> None:
        text = (
            "[PG:15] §2.1 {grp:G-LEG «旧版目录 "
            "{ev:E-01 pg=15-16 submitter=claimant req_id=LEG-1 «旧字段证据»} "
            "{ref:E-01->E-02 doc=E-03 «旧字段交叉引用»} "
            "{reb:E-02 «旧字段反驳»}»}"
        )
        nodes, anomalies, _, _ = self._parse(text, byte_by_byte=True)
        self.assertEqual(anomalies, [])
        self.assertEqual(len(nodes), 1)
        grp = nodes[0]
        self.assertEqual(grp.kind, NodeKind.BUNDLE)
        self.assertEqual(grp.schema_dialect, "legacy_alias")
        self.assertEqual(grp.children[0].kind, NodeKind.EXHIBIT)
        self.assertEqual(grp.children[0].declared_page_start, 15)
        self.assertEqual(grp.children[0].declared_page_end, 16)
        self.assertEqual(grp.children[0].attr_dict()["party"], "claimant")
        self.assertEqual(grp.children[0].attr_dict()["idem"], "LEG-1")
        self.assertEqual(grp.children[1].kind, NodeKind.XREF)
        self.assertEqual(grp.children[1].all_referenced_exhibits(), ("E-01", "E-02", "E-03"))
        self.assertEqual(grp.children[2].kind, NodeKind.REBUTTAL)

    def test_depth_overflow_and_unclosed_resync_recovery(self) -> None:
        cfg = FsmConfig(max_nesting_depth=3)
        deep = (
            "[P10] {bundle:G-1 «a {bundle:G-2 «b {bundle:G-3 «c {exhibit:E-01 «超深»}»}»}»}\n"
            "[P11] {bundle:G-BAD «未闭合半截\x1e"
            "[P12] §3.1 {exhibit:E-02 «同步恢复后的合法证据»}"
        )
        nodes, anomalies, _, _ = self._parse(deep, cfg=cfg, byte_by_byte=True)
        codes = {a.code for a in anomalies}
        self.assertIn(FsmAnomalyCode.DEPTH_OVERFLOW, codes)
        self.assertIn(FsmAnomalyCode.UNCLOSED_FRAME_RESYNC, codes)
        self.assertEqual(len(nodes), 1)
        self.assertEqual(nodes[0].exhibit_id, "E-02")
        self.assertEqual(nodes[0].page_start, 12)

    def test_mismatched_quote_delimiters_and_unexpected_rbrace(self) -> None:
        text = "} [P10] {exhibit:E-01 «左双尖配右书名》} [P11] {exhibit:E-02 «合法节点»}"
        nodes, anomalies, _, _ = self._parse(text, byte_by_byte=True)
        codes = {a.code for a in anomalies}
        self.assertIn(FsmAnomalyCode.UNEXPECTED_RBRACE, codes)
        self.assertIn(FsmAnomalyCode.MISMATCHED_QUOTE_DELIM, codes)
        self.assertEqual([n.exhibit_id for n in nodes], ["E-02"])

    def test_truncated_eof_frame_reported(self) -> None:
        text = "[P12] §1.1 {exhibit:E-01 «截断在流尾的证据"
        nodes, anomalies, _, fsm = self._parse(text, byte_by_byte=True)
        self.assertEqual(nodes, [])
        self.assertEqual(fsm.open_depth, 0)
        self.assertEqual([a.code for a in anomalies], [FsmAnomalyCode.TRUNCATED_EOF_FRAME])

    def test_abort_stale_frames_clears_open_stack(self) -> None:
        dec = Utf8AnchorTracker()
        lex = NestedQuoteLexer()
        fsm = ExhibitTreeFsm()
        raw = "[P12] {bundle:G-1 «外层 {exhibit:E-01 «内层半截".encode("utf-8")
        res = fsm.feed_tokens(lex.feed_chars(dec.feed(raw).chars).tokens)
        self.assertEqual(res.pending_depth, 2)
        aborted = fsm.abort_stale_frames("revision upgraded to rev-2")
        self.assertEqual(len(aborted), 2)
        self.assertTrue(all(a.code == FsmAnomalyCode.STALE_REVISION_ABORT for a in aborted))
        self.assertEqual(fsm.open_depth, 0)

    def test_directive_reset_marks_next_top_level_node(self) -> None:
        text = "@case ARB-9 rev=rev-1\n@reset\n[P5] §1.1 {exhibit:E-01 «重置基线后首条»}"
        nodes, anomalies, directives, _ = self._parse(text, byte_by_byte=False)
        self.assertEqual(anomalies, [])
        self.assertEqual([d.name for d in directives], ["@case", "@reset"])
        self.assertEqual(len(nodes), 1)
        self.assertTrue(nodes[0].reset_baseline)


if __name__ == "__main__":
    unittest.main()
