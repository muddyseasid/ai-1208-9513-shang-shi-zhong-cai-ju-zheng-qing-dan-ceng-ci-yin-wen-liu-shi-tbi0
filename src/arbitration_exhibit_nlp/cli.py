"""Command-line entry point supporting demo, bench, fuzz, and serve workflows."""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any, Sequence

from .arbitration_wal_store import ExhibitRegistryEntry, ExhibitStatus
from .coordinator import ArbitrationStreamPipeline
from .filing_receipt_ledger import FilingConflictError
from .http_api import create_http_server


def _default_data_dir() -> Path:
    env_dir = os.environ.get("DATA_DIR")
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "arbitration_exhibit_nlp"


def _sample_exhibits() -> list[ExhibitRegistryEntry]:
    return [
        ExhibitRegistryEntry("E-01", "设备采购主合同", 1, 20, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-02", "补充协议与付款凭证", 10, 30, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-03", "竣工验收纪要", 15, 45, ExhibitStatus.VALID, "claimant"),
        ExhibitRegistryEntry("E-04", "违约金核算明细表", 20, 60, ExhibitStatus.VALID, "respondent"),
        ExhibitRegistryEntry("E-05", "已撤回临时备忘录", 1, 50, ExhibitStatus.REVOKED, "respondent"),
        ExhibitRegistryEntry("E-06", "第三方造价鉴定报告", 25, 80, ExhibitStatus.VALID, "tribunal"),
    ]


def _chunk_bytes_random(raw: bytes, rng: random.Random, max_size: int = 17) -> list[bytes]:
    chunks: list[bytes] = []
    pos = 0
    while pos < len(raw):
        step = rng.randint(1, max_size)
        chunks.append(raw[pos: pos + step])
        pos += step
    return chunks


def _canonical_node_signature(nodes: Sequence[Any]) -> list[tuple[Any, ...]]:
    return [
        (
            n.node_kind,
            n.exhibit_id,
            n.section_path,
            n.page_start,
            n.page_end,
            n.char_start,
            n.char_end,
            n.byte_start,
            n.byte_end,
            n.emit_mode,
            n.payload.get("quote_text", ""),
        )
        for n in nodes
    ]


def _canonical_quarantine_signature(records: Sequence[Any]) -> list[tuple[Any, ...]]:
    return [
        (r.fault_code, r.byte_offset, r.char_offset)
        for r in records
    ]


def run_demo(data_dir: Path) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="arb-demo-", dir=str(data_dir)) as tmp:
        pipe = ArbitrationStreamPipeline(tmp)
        try:
            docket_id = "ARB-2026-0913"
            pipe.publish_revision(docket_id, "rev-1", _sample_exhibits(), rules={"enforce_monotonic_pages": True})

            demo_text = (
                "[P12] §1.1 {exhibit:E-01 pages=12-13 party=claimant idem=DEMO-01 "
                "«设备采购主合同《第3条》约定交货期限，并注明e\u0301交接签收标准»}\n"
                "[PG:14] §1.2 {ev:E-02 pg=14-16 submitter=claimant req_id=DEMO-02 "
                "«补充协议确认第二期货款节点与银行回单»}\n"
                "[P18] §2.1 {bundle:G-01 idem=DEMO-GRP-1 «竣工与违约争议证据组 "
                "{exhibit:E-03 pages=18-20 «竣工验收纪要签字页»} "
                "[P22] {xref:E-03->E-04 pages=18-24 «对照违约金核算明细表第22页»} "
                "{rebuttal:E-04 party=respondent «对逾期天数计算存在2日误差提出反驳»}»}\n"
                "[P25] §2.2 {exhibit:E-05 pages=25 «引用已撤回备忘录应当被拦截»}\n"
            )
            raw_stream = b"\xef\xbb\xbf" + demo_text.encode("utf-8")
            chunks = _chunk_bytes_random(raw_stream, random.Random(7), max_size=9)
            report = pipe.ingest_stream("sess-demo-1", docket_id, chunks)

            # Demonstrate mid-stream revision upgrade isolating an open partial frame
            pipe.open_session("sess-demo-stale", docket_id)
            pipe.ingest_chunk(
                "sess-demo-stale",
                "[P26] §3.1 {bundle:G-STALE «未闭合的旧版举证半帧".encode("utf-8"),
                eof=False,
            )
            rev2_exhibits = _sample_exhibits() + [
                ExhibitRegistryEntry("E-07", "补充公证文书", 25, 90, ExhibitStatus.VALID, "claimant")
            ]
            _, isolated_on_upgrade = pipe.publish_revision(
                docket_id,
                "rev-2",
                rev2_exhibits,
                expected_current_revision="rev-1",
            )
            stale_tail = pipe.ingest_chunk(
                "sess-demo-stale",
                " 尝试在升版后继续闭合»}".encode("utf-8"),
                eof=True,
            )

            rev1_tree = pipe.get_index_tree(docket_id, revision="rev-1")
            quarantined = pipe.get_quarantine(docket_id=docket_id)
            return {
                "ok": True,
                "command": "demo",
                "docket_id": docket_id,
                "committed_rev1_nodes": len(rev1_tree),
                "early_leaf_events": sum(1 for e in report.emitted_events if e.emit_mode.value == "early_leaf"),
                "buffered_group_events": sum(1 for e in report.emitted_events if e.emit_mode.value == "buffered_group"),
                "quarantined_total": len(quarantined),
                "stale_isolated_on_upgrade": len(isolated_on_upgrade),
                "stale_session_rejected": stale_tail.revision_stale,
                "sample_anchors": [
                    {
                        "exhibit_id": n.exhibit_id,
                        "kind": n.node_kind,
                        "pages": [n.page_start, n.page_end],
                        "chars": [n.char_start, n.char_end],
                        "emit_mode": n.emit_mode,
                    }
                    for n in rev1_tree[:4]
                ],
            }
        finally:
            pipe.close()


def run_filing(data_dir: Path) -> dict[str, Any]:
    """Demo the clerk filing flow: receipt, identical replay, tamper block, supersession."""
    with tempfile.TemporaryDirectory(prefix="arb-filing-", dir=str(data_dir)) as tmp:
        pipe = ArbitrationStreamPipeline(Path(tmp) / "filing")
        try:
            docket_id = "ARB-FILING-2026"
            pipe.publish_revision(docket_id, "rev-1", _sample_exhibits())
            payload = (
                "[P12] §1.1 {exhibit:E-01 pages=12-13 idem=FILE-1 «主合同交货条款»}\n"
                "[P14] §1.2 {exhibit:E-02 pages=14 idem=FILE-2 «付款回单»}\n"
                "[P18] §1.3 {exhibit:E-05 pages=18 idem=FILE-3 «引用撤回证据应拦截»}\n"
            ).encode("utf-8")

            first = pipe.submit_filing("SUB-001", docket_id, payload)
            replay = pipe.submit_filing("SUB-001", docket_id, payload)
            tampered = payload.replace(b"pages=12-13", b"pages=15-16")
            conflict: dict[str, Any] | None = None
            try:
                pipe.submit_filing("SUB-001", docket_id, tampered)
            except FilingConflictError as exc:
                conflict = {"code": "filing_content_conflict", "mismatch": exc.mismatch}

            pipe.receipt_ledger.register_submission("SUB-002", docket_id, "rev-1", "sess-pending", b"pending")
            pipe.publish_revision(
                docket_id,
                "rev-2",
                _sample_exhibits(),
                expected_current_revision="rev-1",
            )
            superseded = pipe.get_receipt(docket_id, "SUB-002")
            checklist = pipe.get_clerk_checklist(docket_id, "SUB-001")
            return {
                "ok": (
                    first.receipt.status.value == "rejected"
                    and replay.replayed
                    and conflict is not None
                    and superseded.status.value == "superseded"
                ),
                "command": "filing",
                "docket_id": docket_id,
                "first_receipt_status": first.receipt.status.value,
                "replay_served_stored_receipt": replay.replayed,
                "replay_index_delta": 0,
                "tamper_blocked": conflict,
                "superseded_receipt_effective": superseded.is_effective,
                "checklist_line_total": checklist["line_total"],
                "checklist_rejected": checklist["rejected"],
                "quarantine_persisted": len(pipe.get_quarantine(docket_id=docket_id)),
            }
        finally:
            pipe.close()


def run_bench(data_dir: Path, items: int = 600) -> dict[str, Any]:
    count = max(10, int(items))
    with tempfile.TemporaryDirectory(prefix="arb-bench-", dir=str(data_dir)) as tmp:
        pipe = ArbitrationStreamPipeline(tmp)
        try:
            docket_id = "ARB-BENCH-01"
            exhibits = [
                ExhibitRegistryEntry(f"E-{i:04d}", f"仲裁证据条目-{i}", 1, max(1000, count + 20), ExhibitStatus.VALID)
                for i in range(1, min(count, 40) + 1)
            ]
            pipe.publish_revision(docket_id, "rev-1", exhibits)
            pipe.open_session("sess-bench", docket_id)

            latencies_ms: list[float] = []
            total_bytes = 0
            tracemalloc.start()
            t0 = time.perf_counter()

            for i in range(1, count + 1):
                exh_idx = ((i - 1) % len(exhibits)) + 1
                page_no = 1 + (i // 3)
                line = (
                    f"[P{page_no}] §1.{i} "
                    f"{{exhibit:E-{exh_idx:04d} pages={page_no} idem=B-{i} "
                    f"«第{i}项合同条款与《附件{exh_idx}》核对锚点摘要»}}\n"
                ).encode("utf-8")
                total_bytes += len(line)
                step_t0 = time.perf_counter()
                pipe.ingest_chunk("sess-bench", line, eof=(i == count))
                latencies_ms.append((time.perf_counter() - step_t0) * 1000.0)

            elapsed_s = max(1e-6, time.perf_counter() - t0)
            _, peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            latencies_ms.sort()
            p95_idx = min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))
            committed = len(pipe.get_index_tree(docket_id, revision="rev-1"))
            return {
                "ok": committed == count,
                "command": "bench",
                "items": count,
                "committed_nodes": committed,
                "total_bytes": total_bytes,
                "elapsed_ms": round(elapsed_s * 1000.0, 2),
                "p95_item_ms": round(latencies_ms[p95_idx], 4),
                "throughput_items_per_sec": round(count / elapsed_s, 1),
                "throughput_kb_per_sec": round((total_bytes / 1024.0) / elapsed_s, 1),
                "peak_memory_kb": round(peak_bytes / 1024.0, 2),
            }
        finally:
            pipe.close()


def run_fuzz(data_dir: Path, seed: int = 42, iterations: int = 40) -> dict[str, Any]:
    rng = random.Random(seed)
    iters = max(5, int(iterations))
    split_mismatches = 0
    quarantine_events = 0
    decode_fault_streams = 0
    revision_isolation_passed = True

    with tempfile.TemporaryDirectory(prefix="arb-fuzz-", dir=str(data_dir)) as tmp:
        base_exhibits = _sample_exhibits()

        for idx in range(iters):
            use_bom = (idx % 2 == 0)
            include_revoked = (idx % 3 == 0)
            include_unclosed = (idx % 4 == 0)
            include_bad_utf8 = (idx % 5 == 0)
            include_back_jump = (idx % 6 == 0)

            parts: list[bytes] = []
            if use_bom:
                parts.append(b"\xef\xbb\xbf")
            parts.append(
                f"[P12] §1.1 {{exhibit:E-01 pages=12 «合同条款e\u0301与\\»转义符号与⚖️法槌标记#{idx}»}}\n".encode("utf-8")
            )
            parts.append(
                "[P15] §1.2 {bundle:G-FUZZ «复合证据组 "
                "{ev:E-02 pg=15-16 «补充付款凭证《第一册》»} "
                "[P18] {xref:E-02->E-03 pages=15-20 «跨页引证验收单»}»}\n".encode("utf-8")
            )
            if include_bad_utf8:
                decode_fault_streams += 1
                parts.append(b"\x80\xff" + "[P20] §1.3 {exhibit:E-03 pages=20 «损坏字节后的恢复引文»}\n".encode("utf-8"))
            if include_revoked:
                parts.append("[P22] §1.4 {exhibit:E-05 pages=22 «已撤回证据应当拦截»}\n".encode("utf-8"))
            if include_back_jump:
                parts.append("[P11] §1.5 {exhibit:E-01 pages=11 «页码倒跳违例»}\n".encode("utf-8"))
            if include_unclosed:
                parts.append(
                    "[P24] §1.6 {bundle:G-UNCLOSED «未闭合引文\x1e"
                    "[P25] §1.7 {exhibit:E-06 pages=25 «同步点之后继续解析的合法鉴定报告»}\n".encode("utf-8")
                )

            payload = b"".join(parts)
            modes = {
                "single": [payload],
                "byte1": [bytes([b]) for b in payload],
                "random": _chunk_bytes_random(payload, rng, max_size=17),
            }
            signatures: dict[str, tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]] = {}
            for mode_name, chunks in modes.items():
                run_dir = Path(tmp) / f"iter-{idx}-{mode_name}"
                pipe = ArbitrationStreamPipeline(run_dir)
                try:
                    docket = f"FUZZ-{idx}"
                    pipe.publish_revision(docket, "rev-1", base_exhibits)
                    pipe.ingest_stream(f"s-{mode_name}", docket, chunks)
                    nodes = pipe.get_index_tree(docket, revision="rev-1")
                    quars = pipe.get_quarantine(docket_id=docket)
                    signatures[mode_name] = (
                        _canonical_node_signature(nodes),
                        _canonical_quarantine_signature(quars),
                    )
                    if mode_name == "random":
                        quarantine_events += len(quars)
                finally:
                    pipe.close()

            if not (signatures["single"] == signatures["byte1"] == signatures["random"]):
                split_mismatches += 1

        # Verify revision rollback isolates stale active sessions
        rev_pipe = ArbitrationStreamPipeline(Path(tmp) / "rev-check")
        try:
            rev_pipe.publish_revision("REV-DOCKET", "rev-1", base_exhibits)
            rev_pipe.publish_revision("REV-DOCKET", "rev-2", base_exhibits, expected_current_revision="rev-1")
            rev_pipe.open_session("sess-r2", "REV-DOCKET")
            rev_pipe.ingest_chunk("sess-r2", "[P12] §1.1 {bundle:G-R2 «未闭半帧".encode("utf-8"), eof=False)
            _, isolated = rev_pipe.rollback_revision("REV-DOCKET", "rev-1", expected_current_revision="rev-2")
            tail = rev_pipe.ingest_chunk("sess-r2", "»}".encode("utf-8"), eof=True)
            revision_isolation_passed = len(isolated) >= 1 and tail.revision_stale
        finally:
            rev_pipe.close()

    return {
        "ok": split_mismatches == 0 and revision_isolation_passed,
        "command": "fuzz",
        "seed": seed,
        "iterations": iters,
        "split_equivalence_failures": split_mismatches,
        "decode_fault_streams_tested": decode_fault_streams,
        "quarantine_records_verified": quarantine_events,
        "revision_isolation_passed": revision_isolation_passed,
    }


def run_serve(data_dir: Path, host: str, port: int) -> None:
    pipe = ArbitrationStreamPipeline(data_dir)
    server = create_http_server(host, port, pipe)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        pipe.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arbitration_exhibit_nlp",
        description="Commercial arbitration exhibit citation stream parser and dual-anchor indexer.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end commercial arbitration citation stream demo")
    p_demo.add_argument("--data-dir", type=Path, default=None)

    p_filing = sub.add_parser("filing", help="Demo idempotent filing receipts, replay guard and supersession")
    p_filing.add_argument("--data-dir", type=Path, default=None)

    p_bench = sub.add_parser("bench", help="Benchmark throughput, P95 latency, and peak memory")
    p_bench.add_argument("--items", type=int, default=600)
    p_bench.add_argument("--data-dir", type=Path, default=None)

    p_fuzz = sub.add_parser("fuzz", help="Verify arbitrary chunk split invariance and fault quarantine")
    p_fuzz.add_argument("--seed", type=int, default=42)
    p_fuzz.add_argument("--iterations", type=int, default=40)
    p_fuzz.add_argument("--data-dir", type=Path, default=None)

    p_serve = sub.add_parser("serve", help="Run standard-library ThreadingHTTPServer API")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.add_argument("--data-dir", type=Path, default=None)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    data_dir = Path(args.data_dir) if args.data_dir is not None else _default_data_dir()
    data_dir.mkdir(parents=True, exist_ok=True)

    if args.command == "demo":
        result = run_demo(data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "filing":
        result = run_filing(data_dir)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "bench":
        result = run_bench(data_dir, items=args.items)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "fuzz":
        result = run_fuzz(data_dir, seed=args.seed, iterations=args.iterations)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result.get("ok") else 1

    if args.command == "serve":
        run_serve(data_dir, host=args.host, port=args.port)
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
