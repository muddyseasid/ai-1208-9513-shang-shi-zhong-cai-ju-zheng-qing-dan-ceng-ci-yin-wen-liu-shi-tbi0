"""Standard-library ThreadingHTTPServer API for arbitration exhibit stream indexing."""

from __future__ import annotations

import base64
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from .arbitration_wal_store import (
    ExhibitRegistryEntry,
    RevisionConflictError,
    RevisionNotFoundError,
    WalStoreError,
)
from .coordinator import ArbitrationStreamPipeline
from .docket_stream_intake import BackpressureError
from .filing_receipt_ledger import FilingConflictError

ROUTE_TABLE = [
    {"method": "GET", "path": "/healthz", "summary": "Service and WAL store health check"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/sessions", "summary": "List stream intake sessions"},
    {"method": "POST", "path": "/api/v1/revisions", "summary": "Publish or upgrade docket exhibit revision"},
    {"method": "POST", "path": "/api/v1/revisions/rollback", "summary": "Roll back docket revision and isolate stale sessions"},
    {"method": "POST", "path": "/api/v1/streams/ingest", "summary": "Ingest chunked or complete citation byte stream"},
    {"method": "POST", "path": "/api/v1/filings", "summary": "Submit an idempotent filing and get a verifiable receipt"},
    {"method": "GET", "path": "/api/v1/dockets/{docket_id}/tree", "summary": "Query committed dual-anchor citation index tree"},
    {"method": "GET", "path": "/api/v1/dockets/{docket_id}/quarantine", "summary": "Query isolated malformed or stale citations"},
    {"method": "GET", "path": "/api/v1/dockets/{docket_id}/receipts", "summary": "List filing receipts for a docket"},
    {"method": "GET", "path": "/api/v1/dockets/{docket_id}/receipts/{submission_id}", "summary": "Fetch one receipt and its clerk intake checklist"},
]


class ArbitrationHttpServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: ArbitrationStreamPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, ArbitrationRequestHandler)


class ArbitrationRequestHandler(BaseHTTPRequestHandler):
    server: ArbitrationHttpServer

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)

        if path == "/healthz":
            self._send_json(HTTPStatus.OK, self.server.pipeline.health_summary())
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"ok": True, "routes": ROUTE_TABLE})
            return

        if path == "/api/v1/sessions":
            sessions = [m.to_dict() for m in self.server.pipeline.intake.list_sessions()]
            self._send_json(HTTPStatus.OK, {"ok": True, "sessions": sessions})
            return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 5 and parts[:3] == ["api", "v1", "dockets"]:
            docket_id = parts[3]
            resource = parts[4]
            if resource == "tree":
                rev = query.get("revision", [None])[0]
                nodes = self.server.pipeline.get_index_tree(docket_id, revision=rev)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "docket_id": docket_id,
                        "revision": rev,
                        "count": len(nodes),
                        "nodes": [n.to_dict() for n in nodes],
                    },
                )
                return
            if resource == "quarantine":
                sid = query.get("session_id", [None])[0]
                records = self.server.pipeline.get_quarantine(docket_id=docket_id, session_id=sid)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "docket_id": docket_id,
                        "count": len(records),
                        "records": [r.to_dict() for r in records],
                    },
                )
                return
            if resource == "receipts":
                receipts = self.server.pipeline.list_receipts(docket_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "docket_id": docket_id,
                        "count": len(receipts),
                        "receipts": [r.to_dict(include_items=False, include_attempts=False) for r in receipts],
                    },
                )
                return

        parts = [p for p in path.split("/") if p]
        if len(parts) == 6 and parts[:3] == ["api", "v1", "dockets"] and parts[4] == "receipts":
            docket_id = parts[3]
            submission_id = parts[5]
            receipt = self.server.pipeline.get_receipt(docket_id, submission_id)
            self._send_json(
                HTTPStatus.OK,
                {
                    "ok": True,
                    "receipt": receipt.to_dict(),
                    "checklist": receipt.to_checklist(),
                },
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        try:
            if path == "/api/v1/revisions":
                self._handle_publish_revision(body)
                return
            if path == "/api/v1/revisions/rollback":
                self._handle_rollback_revision(body)
                return
            if path == "/api/v1/streams/ingest":
                self._handle_ingest_stream(body)
                return
            if path == "/api/v1/filings":
                self._handle_submit_filing(body)
                return
        except FilingConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "ok": False,
                    "error": str(exc),
                    "code": "filing_content_conflict",
                    "submission_id": exc.submission_id,
                    "expected_hash": exc.expected_hash,
                    "actual_hash": exc.actual_hash,
                    "mismatch": exc.mismatch,
                },
            )
            return
        except RevisionConflictError as exc:
            self._send_json(HTTPStatus.CONFLICT, {"ok": False, "error": str(exc), "code": "revision_conflict"})
            return
        except RevisionNotFoundError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc), "code": "revision_not_found"})
            return
        except BackpressureError as exc:
            self._send_json(HTTPStatus.TOO_MANY_REQUESTS, {"ok": False, "error": str(exc), "code": "backpressure"})
            return
        except (WalStoreError, KeyError, ValueError, TypeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"route not found: {path}"})

    def _handle_publish_revision(self, body: dict[str, Any]) -> None:
        docket_id = str(body.get("docket_id", "")).strip()
        revision = str(body.get("revision", "")).strip()
        raw_exhibits = body.get("exhibits") or []
        exhibits = [ExhibitRegistryEntry.from_dict(item) for item in raw_exhibits]
        rules = body.get("rules") or {}
        expected_rev = body.get("expected_current_revision")
        record, isolated = self.server.pipeline.publish_revision(
            docket_id=docket_id,
            revision=revision,
            exhibits=exhibits,
            rules=rules,
            expected_current_revision=str(expected_rev) if expected_rev is not None else None,
        )
        self._send_json(
            HTTPStatus.CREATED,
            {
                "ok": True,
                "revision": record.to_summary(),
                "isolated_stale_count": len(isolated),
                "isolated_stale": [item.to_dict() for item in isolated],
            },
        )

    def _handle_rollback_revision(self, body: dict[str, Any]) -> None:
        docket_id = str(body.get("docket_id", "")).strip()
        target_revision = str(body.get("target_revision", "")).strip()
        expected_rev = body.get("expected_current_revision")
        record, isolated = self.server.pipeline.rollback_revision(
            docket_id=docket_id,
            target_revision=target_revision,
            expected_current_revision=str(expected_rev) if expected_rev is not None else None,
        )
        self._send_json(
            HTTPStatus.OK,
            {
                "ok": True,
                "revision": record.to_summary(),
                "isolated_stale_count": len(isolated),
                "isolated_stale": [item.to_dict() for item in isolated],
            },
        )

    def _handle_ingest_stream(self, body: dict[str, Any]) -> None:
        session_id = str(body.get("session_id", "")).strip()
        docket_id = str(body.get("docket_id", "")).strip()
        if not session_id or not docket_id:
            raise ValueError("session_id and docket_id are required")

        chunks_b64 = body.get("chunks_b64")
        if chunks_b64 is not None:
            chunks = [base64.b64decode(item) for item in chunks_b64]
            report = self.server.pipeline.ingest_stream(session_id, docket_id, chunks)
            self._send_json(HTTPStatus.OK, {"ok": True, "report": report.to_dict()})
            return

        text_payload = body.get("text")
        if text_payload is None:
            raise ValueError("provide either 'text' or 'chunks_b64'")
        raw = str(text_payload).encode("utf-8")
        eof = bool(body.get("eof", True))
        self.server.pipeline.open_session(session_id, docket_id)
        report = self.server.pipeline.ingest_chunk(session_id, raw, eof=eof)
        if eof:
            self.server.pipeline.close_session(session_id)
        self._send_json(HTTPStatus.OK, {"ok": True, "report": report.to_dict()})

    def _handle_submit_filing(self, body: dict[str, Any]) -> None:
        submission_id = str(body.get("submission_id", "")).strip()
        docket_id = str(body.get("docket_id", "")).strip()
        if not submission_id or not docket_id:
            raise ValueError("submission_id and docket_id are required")

        if body.get("payload_b64") is not None:
            payload = base64.b64decode(str(body["payload_b64"]))
        elif body.get("text") is not None:
            payload = str(body["text"]).encode("utf-8")
        else:
            raise ValueError("provide either 'text' or 'payload_b64'")

        session_id = str(body["session_id"]).strip() if body.get("session_id") else None
        result = self.server.pipeline.submit_filing(
            submission_id=submission_id,
            docket_id=docket_id,
            payload=payload,
            session_id=session_id,
        )
        status = HTTPStatus.OK if result.replayed else HTTPStatus.CREATED
        self._send_json(status, {"ok": True, **result.to_dict()})

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        if length > 2 * 1024 * 1024:
            raise ValueError("request body exceeds 2 MiB limit")
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON request payload must be an object")
        return data

    def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(int(status))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def create_http_server(
    host: str,
    port: int,
    pipeline: ArbitrationStreamPipeline,
) -> ArbitrationHttpServer:
    return ArbitrationHttpServer((host, port), pipeline)
