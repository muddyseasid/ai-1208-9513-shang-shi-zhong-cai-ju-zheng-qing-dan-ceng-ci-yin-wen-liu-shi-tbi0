"""Integration tests for CLI commands (demo, bench, fuzz) and live stdlib HTTP API."""

from __future__ import annotations

import base64
import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from arbitration_exhibit_nlp.cli import main as cli_main
from arbitration_exhibit_nlp.coordinator import ArbitrationStreamPipeline
from arbitration_exhibit_nlp.http_api import create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.data_dir = Path(self._tmp.name)
        self.pipeline = ArbitrationStreamPipeline(self.data_dir / "http")
        self.server = create_http_server("127.0.0.1", 0, self.pipeline)
        self.port = self.server.server_address[1]
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=3)
        self.pipeline.close()
        self._tmp.cleanup()

    def _request(self, method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
        url = f"http://127.0.0.1:{self.port}{path}"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def _run_cli(self, argv: list[str]) -> tuple[int, dict]:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = cli_main(argv)
        return code, json.loads(buf.getvalue())

    def test_cli_demo_succeeds_with_dual_anchors_and_stale_isolation(self) -> None:
        code, out = self._run_cli(["demo", "--data-dir", str(self.data_dir / "cli-demo")])
        self.assertEqual(code, 0)
        self.assertTrue(out["ok"])
        self.assertGreaterEqual(out["committed_rev1_nodes"], 5)
        self.assertGreaterEqual(out["early_leaf_events"], 2)
        self.assertGreaterEqual(out["buffered_group_events"], 3)
        self.assertGreaterEqual(out["stale_isolated_on_upgrade"], 1)
        self.assertTrue(out["stale_session_rejected"])

    def test_cli_bench_measures_throughput_and_peak_memory(self) -> None:
        code, out = self._run_cli(["bench", "--items", "120", "--data-dir", str(self.data_dir / "cli-bench")])
        self.assertEqual(code, 0)
        self.assertTrue(out["ok"])
        self.assertEqual(out["committed_nodes"], 120)
        self.assertGreater(out["throughput_items_per_sec"], 0)
        self.assertGreater(out["peak_memory_kb"], 0)

    def test_cli_fuzz_split_invariance(self) -> None:
        code, out = self._run_cli(
            ["fuzz", "--seed", "17", "--iterations", "12", "--data-dir", str(self.data_dir / "cli-fuzz")]
        )
        self.assertEqual(code, 0)
        self.assertTrue(out["ok"])
        self.assertEqual(out["split_equivalence_failures"], 0)
        self.assertTrue(out["revision_isolation_passed"])
        self.assertGreater(out["quarantine_records_verified"], 0)

    def test_http_healthz_and_routes(self) -> None:
        status_h, health = self._request("GET", "/healthz")
        self.assertEqual(status_h, 200)
        self.assertTrue(health["ok"])
        self.assertEqual(health["journal_mode"].lower(), "wal")

        status_r, routes = self._request("GET", "/routes")
        self.assertEqual(status_r, 200)
        self.assertTrue(routes["ok"])
        paths = {r["path"] for r in routes["routes"]}
        self.assertIn("/api/v1/revisions", paths)
        self.assertIn("/api/v1/streams/ingest", paths)
        self.assertIn("/api/v1/dockets/{docket_id}/tree", paths)

    def test_http_revision_publish_ingest_chunked_and_query_tree_and_quarantine(self) -> None:
        st_rev, rev_body = self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-01",
                "revision": "rev-1",
                "exhibits": [
                    {"exhibit_id": "E-01", "title": "合资合同", "page_min": 1, "page_max": 20, "status": "valid"},
                    {"exhibit_id": "E-02", "title": "付款记录", "page_min": 10, "page_max": 30, "status": "valid"},
                    {"exhibit_id": "E-09", "title": "废止附件", "page_min": 1, "page_max": 30, "status": "revoked"},
                ],
            },
        )
        self.assertEqual(st_rev, 201)
        self.assertTrue(rev_body["ok"])

        raw = (
            b"\xef\xbb\xbf"
            + "[P12] §1.1 {exhibit:E-01 pages=12 «合资合同第2条»}\n"
            "[P14] §1.2 {xref:E-01->E-02 pages=12-16 «对照付款记录»}\n"
            "[P18] §1.3 {exhibit:E-09 pages=18 «已废止证据应隔离»}\n".encode("utf-8")
        )
        chunks_b64 = [base64.b64encode(raw[i: i + 5]).decode("ascii") for i in range(0, len(raw), 5)]
        st_ing, ing_body = self._request(
            "POST",
            "/api/v1/streams/ingest",
            {"session_id": "http-s1", "docket_id": "HTTP-01", "chunks_b64": chunks_b64},
        )
        self.assertEqual(st_ing, 200)
        self.assertEqual(len(ing_body["report"]["emitted_events"]), 2)
        self.assertGreaterEqual(len(ing_body["report"]["quarantined_items"]), 1)

        st_tree, tree = self._request("GET", "/api/v1/dockets/HTTP-01/tree")
        self.assertEqual(st_tree, 200)
        self.assertEqual(tree["count"], 2)

        st_quar, quar = self._request("GET", "/api/v1/dockets/HTTP-01/quarantine")
        self.assertEqual(st_quar, 200)
        self.assertGreaterEqual(quar["count"], 1)

    def test_http_optimistic_lock_conflict_and_rollback(self) -> None:
        self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-02",
                "revision": "rev-1",
                "exhibits": [{"exhibit_id": "E-01", "title": "合同", "page_min": 1, "page_max": 20}],
            },
        )
        self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-02",
                "revision": "rev-2",
                "expected_current_revision": "rev-1",
                "exhibits": [{"exhibit_id": "E-01", "title": "合同", "page_min": 1, "page_max": 25}],
            },
        )
        st_conflict, conflict = self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-02",
                "revision": "rev-3",
                "expected_current_revision": "rev-1",
                "exhibits": [{"exhibit_id": "E-01", "title": "合同", "page_min": 1, "page_max": 30}],
            },
        )
        self.assertEqual(st_conflict, 409)
        self.assertEqual(conflict["code"], "revision_conflict")

        # Open partial session under rev-2 then roll back to rev-1
        self._request(
            "POST",
            "/api/v1/streams/ingest",
            {
                "session_id": "http-partial",
                "docket_id": "HTTP-02",
                "text": "[P12] §1.1 {bundle:G-OPEN «未闭半截",
                "eof": False,
            },
        )
        st_rb, rb_body = self._request(
            "POST",
            "/api/v1/revisions/rollback",
            {
                "docket_id": "HTTP-02",
                "target_revision": "rev-1",
                "expected_current_revision": "rev-2",
            },
        )
        self.assertEqual(st_rb, 200)
        self.assertEqual(rb_body["revision"]["revision"], "rev-1")
        self.assertGreaterEqual(rb_body["isolated_stale_count"], 1)

    def test_http_unknown_route_and_invalid_body_return_errors(self) -> None:
        st_404, body_404 = self._request("GET", "/api/v1/unknown")
        self.assertEqual(st_404, 404)
        self.assertFalse(body_404["ok"])

        st_400, body_400 = self._request("POST", "/api/v1/streams/ingest", {"session_id": "x"})
        self.assertEqual(st_400, 400)
        self.assertFalse(body_400["ok"])

    def _publish_filing_docket(self) -> None:
        self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-FILE",
                "revision": "rev-1",
                "exhibits": [
                    {"exhibit_id": "E-01", "title": "主合同", "page_min": 1, "page_max": 20, "status": "valid"},
                    {"exhibit_id": "E-05", "title": "撤回备忘录", "page_min": 1, "page_max": 30, "status": "revoked"},
                ],
            },
        )

    def test_http_filing_receipt_replay_and_clerk_checklist(self) -> None:
        self._publish_filing_docket()
        text = "[P12] §1.1 {exhibit:E-01 pages=12 idem=HF-1 «主合同条款»}\n"
        st1, body1 = self._request(
            "POST",
            "/api/v1/filings",
            {"submission_id": "HS-1", "docket_id": "HTTP-FILE", "text": text},
        )
        self.assertEqual(st1, 201)
        self.assertEqual(body1["receipt"]["status"], "valid")
        self.assertTrue(body1["receipt"]["effective"])
        self.assertEqual(body1["checklist"]["line_total"], 1)

        st2, body2 = self._request(
            "POST",
            "/api/v1/filings",
            {"submission_id": "HS-1", "docket_id": "HTTP-FILE", "text": text},
        )
        self.assertEqual(st2, 200)
        self.assertTrue(body2["replayed"])
        self.assertEqual(body2["receipt"]["content_hash"], body1["receipt"]["content_hash"])

        st_list, listed = self._request("GET", "/api/v1/dockets/HTTP-FILE/receipts")
        self.assertEqual(st_list, 200)
        self.assertEqual(listed["count"], 1)

        st_get, detail = self._request("GET", "/api/v1/dockets/HTTP-FILE/receipts/HS-1")
        self.assertEqual(st_get, 200)
        self.assertEqual(detail["checklist"]["lines"][0]["exhibit_id"], "E-01")
        self.assertTrue(detail["receipt"]["attempts"])

    def test_http_filing_tamper_conflict_and_revoked_evidence_rejection(self) -> None:
        self._publish_filing_docket()
        text = "[P12] §1.1 {exhibit:E-01 pages=12 idem=HT-1 «原始引文»}\n"
        st_ok, _ = self._request(
            "POST",
            "/api/v1/filings",
            {"submission_id": "HS-2", "docket_id": "HTTP-FILE", "text": text},
        )
        self.assertEqual(st_ok, 201)

        tampered = text.replace("pages=12", "pages=19")
        st_conf, conflict = self._request(
            "POST",
            "/api/v1/filings",
            {"submission_id": "HS-2", "docket_id": "HTTP-FILE", "text": tampered},
        )
        self.assertEqual(st_conf, 409)
        self.assertEqual(conflict["code"], "filing_content_conflict")
        self.assertNotEqual(conflict["expected_hash"], conflict["actual_hash"])

        st_rej, rejected = self._request(
            "POST",
            "/api/v1/filings",
            {
                "submission_id": "HS-3",
                "docket_id": "HTTP-FILE",
                "text": "[P13] §1.2 {exhibit:E-05 pages=13 idem=HT-2 «引用撤回证据»}\n",
            },
        )
        self.assertEqual(st_rej, 201)
        self.assertEqual(rejected["receipt"]["status"], "rejected")
        self.assertFalse(rejected["receipt"]["effective"])
        fault_codes = [i["fault_code"] for i in rejected["checklist"]["lines"] if i["status"] == "rejected"]
        self.assertIn("exh_revoked", fault_codes)

    def test_http_filing_receipt_superseded_on_concurrent_revision_upgrade(self) -> None:
        self._publish_filing_docket()
        # a pending receipt bound to rev-1 loses the race to rev-2
        self.pipeline.receipt_ledger.register_submission(
            "HS-RACE", "HTTP-FILE", "rev-1", "sess-race", b"pending"
        )
        st_up, upgrade = self._request(
            "POST",
            "/api/v1/revisions",
            {
                "docket_id": "HTTP-FILE",
                "revision": "rev-2",
                "expected_current_revision": "rev-1",
                "exhibits": [
                    {"exhibit_id": "E-01", "title": "主合同", "page_min": 1, "page_max": 22, "status": "valid"},
                ],
            },
        )
        self.assertEqual(st_up, 201)
        self.assertTrue(upgrade["ok"])
        _, detail = self._request("GET", "/api/v1/dockets/HTTP-FILE/receipts/HS-RACE")
        self.assertEqual(detail["receipt"]["status"], "superseded")
        self.assertFalse(detail["receipt"]["effective"])


if __name__ == "__main__":
    unittest.main()
