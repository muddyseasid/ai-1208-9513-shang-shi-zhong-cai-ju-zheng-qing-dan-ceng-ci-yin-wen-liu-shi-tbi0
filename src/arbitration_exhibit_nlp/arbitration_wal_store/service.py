"""SQLite WAL-backed revision registry, session checkpoint, and citation index store."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from .contracts import (
    CommitOutcome,
    CommittedNodeRecord,
    DocketRevisionRecord,
    ExhibitRegistryEntry,
    ExhibitStatus,
    QuarantineEntryRecord,
    RevisionConflictError,
    RevisionNotFoundError,
    RevisionStatus,
    SessionCheckpoint,
    SessionInvalidatedError,
    SessionLifecycle,
    WalStoreError,
)


def _utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class ArbitrationWalStore:
    """Thread-safe SQLite WAL persistence layer for commercial arbitration exhibit streams."""

    def __init__(self, db_path: str | Path, busy_timeout_ms: int = 5000) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._busy_timeout_ms = max(500, int(busy_timeout_ms))
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self.db_path),
            timeout=self._busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._revision_cache: dict[tuple[str, str], DocketRevisionRecord] = {}
        self._configure_pragmas()
        self._initialize_schema()

    def _configure_pragmas(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms}")

    def _initialize_schema(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS docket_revisions (
            docket_id TEXT NOT NULL,
            revision TEXT NOT NULL,
            status TEXT NOT NULL,
            parent_revision TEXT,
            rules_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (docket_id, revision)
        );
        CREATE TABLE IF NOT EXISTS exhibit_registry (
            docket_id TEXT NOT NULL,
            revision TEXT NOT NULL,
            exhibit_id TEXT NOT NULL,
            title TEXT NOT NULL,
            page_min INTEGER NOT NULL,
            page_max INTEGER NOT NULL,
            status TEXT NOT NULL,
            party TEXT NOT NULL,
            PRIMARY KEY (docket_id, revision, exhibit_id),
            FOREIGN KEY (docket_id, revision)
                REFERENCES docket_revisions(docket_id, revision)
                ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS stream_sessions (
            session_id TEXT PRIMARY KEY,
            docket_id TEXT NOT NULL,
            bound_revision TEXT NOT NULL,
            state TEXT NOT NULL,
            byte_watermark INTEGER NOT NULL DEFAULT 0,
            char_watermark INTEGER NOT NULL DEFAULT 0,
            last_page INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS committed_index_nodes (
            node_uid TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            docket_id TEXT NOT NULL,
            revision TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            node_kind TEXT NOT NULL,
            exhibit_id TEXT NOT NULL,
            section_path_json TEXT NOT NULL,
            page_start INTEGER NOT NULL,
            page_end INTEGER NOT NULL,
            char_start INTEGER NOT NULL,
            char_end INTEGER NOT NULL,
            byte_start INTEGER NOT NULL,
            byte_end INTEGER NOT NULL,
            emit_mode TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE (docket_id, revision, idempotency_key)
        );
        CREATE INDEX IF NOT EXISTS idx_committed_docket_rev
            ON committed_index_nodes(docket_id, revision, char_start);
        CREATE TABLE IF NOT EXISTS quarantine_records (
            record_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            docket_id TEXT NOT NULL,
            revision TEXT NOT NULL,
            fault_code TEXT NOT NULL,
            byte_offset INTEGER NOT NULL,
            char_offset INTEGER NOT NULL,
            raw_excerpt TEXT NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_quarantine_docket
            ON quarantine_records(docket_id, session_id, created_at);
        """
        with self._lock:
            self._conn.executescript(ddl)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]) if row else ""

    def publish_revision(
        self,
        docket_id: str,
        revision: str,
        exhibits: Sequence[ExhibitRegistryEntry],
        rules: dict[str, Any] | None = None,
        expected_current_revision: str | None = None,
    ) -> tuple[DocketRevisionRecord, list[str]]:
        """Atomically publish a new revision with optimistic lock and invalidate older sessions."""
        if not docket_id or not revision:
            raise WalStoreError("docket_id and revision must be non-empty")
        now = _utc_iso()
        rules_payload = dict(rules or {})
        invalidated_sessions: list[str] = []

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur_row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                    (docket_id, RevisionStatus.ACTIVE.value),
                ).fetchone()
                actual_current = str(cur_row["revision"]) if cur_row else None
                if expected_current_revision is not None and actual_current != expected_current_revision:
                    raise RevisionConflictError(docket_id, expected_current_revision, actual_current)
                if actual_current is not None and expected_current_revision is None and actual_current == revision:
                    raise RevisionConflictError(docket_id, None, actual_current)

                existing = self._conn.execute(
                    "SELECT 1 FROM docket_revisions WHERE docket_id = ? AND revision = ?",
                    (docket_id, revision),
                ).fetchone()
                if existing is not None:
                    raise RevisionConflictError(docket_id, expected_current_revision, revision)

                if actual_current is not None:
                    self._conn.execute(
                        "UPDATE docket_revisions SET status = ? WHERE docket_id = ? AND revision = ?",
                        (RevisionStatus.SUPERSEDED.value, docket_id, actual_current),
                    )
                    stale_rows = self._conn.execute(
                        "SELECT session_id FROM stream_sessions WHERE docket_id = ? AND state = ? AND bound_revision != ?",
                        (docket_id, SessionLifecycle.OPEN.value, revision),
                    ).fetchall()
                    invalidated_sessions = [str(r["session_id"]) for r in stale_rows]
                    if invalidated_sessions:
                        self._conn.execute(
                            "UPDATE stream_sessions SET state = ?, updated_at = ? "
                            "WHERE docket_id = ? AND state = ? AND bound_revision != ?",
                            (
                                SessionLifecycle.INVALIDATED.value,
                                now,
                                docket_id,
                                SessionLifecycle.OPEN.value,
                                revision,
                            ),
                        )

                self._conn.execute(
                    "INSERT INTO docket_revisions (docket_id, revision, status, parent_revision, rules_json, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        docket_id,
                        revision,
                        RevisionStatus.ACTIVE.value,
                        actual_current,
                        json.dumps(rules_payload, ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )
                for entry in exhibits:
                    if entry.page_min <= 0 or entry.page_max < entry.page_min:
                        raise WalStoreError(
                            f"invalid page bounds for exhibit {entry.exhibit_id}: {entry.page_min}..{entry.page_max}"
                        )
                    self._conn.execute(
                        "INSERT INTO exhibit_registry "
                        "(docket_id, revision, exhibit_id, title, page_min, page_max, status, party) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            docket_id,
                            revision,
                            entry.exhibit_id,
                            entry.title,
                            entry.page_min,
                            entry.page_max,
                            entry.status.value,
                            entry.party,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

        with self._lock:
            self._revision_cache = {
                k: v for k, v in self._revision_cache.items() if k[0] != docket_id
            }
        record = self.get_revision(docket_id, revision)
        return record, invalidated_sessions

    def rollback_revision(
        self,
        docket_id: str,
        target_revision: str,
        expected_current_revision: str | None = None,
    ) -> tuple[DocketRevisionRecord, list[str]]:
        """Roll back the active revision to a previously published revision and invalidate open sessions."""
        now = _utc_iso()
        invalidated_sessions: list[str] = []
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur_row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                    (docket_id, RevisionStatus.ACTIVE.value),
                ).fetchone()
                actual_current = str(cur_row["revision"]) if cur_row else None
                if expected_current_revision is not None and actual_current != expected_current_revision:
                    raise RevisionConflictError(docket_id, expected_current_revision, actual_current)

                target_row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND revision = ?",
                    (docket_id, target_revision),
                ).fetchone()
                if target_row is None:
                    raise RevisionNotFoundError(f"target revision not found: {docket_id}@{target_revision}")

                if actual_current is not None and actual_current != target_revision:
                    self._conn.execute(
                        "UPDATE docket_revisions SET status = ? WHERE docket_id = ? AND revision = ?",
                        (RevisionStatus.ROLLED_BACK.value, docket_id, actual_current),
                    )
                self._conn.execute(
                    "UPDATE docket_revisions SET status = ? WHERE docket_id = ? AND revision = ?",
                    (RevisionStatus.ACTIVE.value, docket_id, target_revision),
                )
                stale_rows = self._conn.execute(
                    "SELECT session_id FROM stream_sessions WHERE docket_id = ? AND state = ? AND bound_revision != ?",
                    (docket_id, SessionLifecycle.OPEN.value, target_revision),
                ).fetchall()
                invalidated_sessions = [str(r["session_id"]) for r in stale_rows]
                if invalidated_sessions:
                    self._conn.execute(
                        "UPDATE stream_sessions SET state = ?, updated_at = ? "
                        "WHERE docket_id = ? AND state = ? AND bound_revision != ?",
                        (
                            SessionLifecycle.INVALIDATED.value,
                            now,
                            docket_id,
                            SessionLifecycle.OPEN.value,
                            target_revision,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

        with self._lock:
            self._revision_cache = {
                k: v for k, v in self._revision_cache.items() if k[0] != docket_id
            }
        return self.get_revision(docket_id, target_revision), invalidated_sessions

    def get_active_revision_id(self, docket_id: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                (docket_id, RevisionStatus.ACTIVE.value),
            ).fetchone()
            return str(row["revision"]) if row is not None else None

    def get_active_revision(self, docket_id: str) -> DocketRevisionRecord:
        rev_id = self.get_active_revision_id(docket_id)
        if rev_id is None:
            raise RevisionNotFoundError(f"no active revision for docket={docket_id}")
        return self.get_revision(docket_id, rev_id)

    def get_revision(self, docket_id: str, revision: str) -> DocketRevisionRecord:
        cache_key = (docket_id, revision)
        with self._lock:
            cached = self._revision_cache.get(cache_key)
            if cached is not None:
                return cached
            rev_row = self._conn.execute(
                "SELECT docket_id, revision, status, parent_revision, rules_json, created_at "
                "FROM docket_revisions WHERE docket_id = ? AND revision = ?",
                (docket_id, revision),
            ).fetchone()
            if rev_row is None:
                raise RevisionNotFoundError(f"revision not found: {docket_id}@{revision}")
            exh_rows = self._conn.execute(
                "SELECT exhibit_id, title, page_min, page_max, status, party "
                "FROM exhibit_registry WHERE docket_id = ? AND revision = ? ORDER BY exhibit_id",
                (docket_id, revision),
            ).fetchall()
            exhibits = {
                str(r["exhibit_id"]): ExhibitRegistryEntry(
                    exhibit_id=str(r["exhibit_id"]),
                    title=str(r["title"]),
                    page_min=int(r["page_min"]),
                    page_max=int(r["page_max"]),
                    status=ExhibitStatus(str(r["status"])),
                    party=str(r["party"]),
                )
                for r in exh_rows
            }
            record = DocketRevisionRecord(
                docket_id=str(rev_row["docket_id"]),
                revision=str(rev_row["revision"]),
                status=RevisionStatus(str(rev_row["status"])),
                parent_revision=str(rev_row["parent_revision"]) if rev_row["parent_revision"] else None,
                exhibits=exhibits,
                rules=json.loads(str(rev_row["rules_json"])),
                created_at=str(rev_row["created_at"]),
            )
            self._revision_cache[cache_key] = record
            return record

    def open_or_resume_session(self, session_id: str, docket_id: str) -> SessionCheckpoint:
        now = _utc_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT")
                    return self._row_to_checkpoint(existing)

                rev_row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                    (docket_id, RevisionStatus.ACTIVE.value),
                ).fetchone()
                if rev_row is None:
                    raise RevisionNotFoundError(f"cannot open session for unknown docket={docket_id}")
                bound_rev = str(rev_row["revision"])
                self._conn.execute(
                    "INSERT INTO stream_sessions "
                    "(session_id, docket_id, bound_revision, state, byte_watermark, char_watermark, last_page, updated_at) "
                    "VALUES (?, ?, ?, ?, 0, 0, 0, ?)",
                    (session_id, docket_id, bound_rev, SessionLifecycle.OPEN.value, now),
                )
                row = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_checkpoint(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_session(self, session_id: str) -> SessionCheckpoint | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM stream_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            return self._row_to_checkpoint(row) if row is not None else None

    def close_session(self, session_id: str) -> SessionCheckpoint | None:
        now = _utc_iso()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None
                if str(row["state"]) == SessionLifecycle.OPEN.value:
                    self._conn.execute(
                        "UPDATE stream_sessions SET state = ?, updated_at = ? WHERE session_id = ?",
                        (SessionLifecycle.CLOSED.value, now, session_id),
                    )
                updated = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_checkpoint(updated)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def commit_nodes_atomic(
        self,
        session_id: str,
        expected_revision: str,
        nodes: Sequence[CommittedNodeRecord],
        byte_watermark: int,
        char_watermark: int,
        last_page: int,
    ) -> CommitOutcome:
        """Atomically persist index nodes with revision freshness check and idempotency dedupe."""
        now = _utc_iso()
        committed_uids: list[str] = []
        dedup_count = 0

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                sess = self._conn.execute(
                    "SELECT * FROM stream_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if sess is None:
                    raise WalStoreError(f"unknown session_id={session_id}")
                docket_id = str(sess["docket_id"])
                bound_rev = str(sess["bound_revision"])
                sess_state = SessionLifecycle(str(sess["state"]))

                active_row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                    (docket_id, RevisionStatus.ACTIVE.value),
                ).fetchone()
                active_rev = str(active_row["revision"]) if active_row else None

                if sess_state != SessionLifecycle.OPEN or bound_rev != active_rev or expected_revision != active_rev:
                    raise SessionInvalidatedError(session_id, bound_rev, active_rev)

                for node in nodes:
                    existing = self._conn.execute(
                        "SELECT node_uid FROM committed_index_nodes "
                        "WHERE docket_id = ? AND revision = ? AND idempotency_key = ?",
                        (docket_id, expected_revision, node.idempotency_key),
                    ).fetchone()
                    if existing is not None:
                        dedup_count += 1
                        continue
                    self._conn.execute(
                        "INSERT INTO committed_index_nodes "
                        "(node_uid, session_id, docket_id, revision, idempotency_key, node_kind, exhibit_id, "
                        "section_path_json, page_start, page_end, char_start, char_end, byte_start, byte_end, "
                        "emit_mode, payload_json, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            node.node_uid,
                            session_id,
                            docket_id,
                            expected_revision,
                            node.idempotency_key,
                            node.node_kind,
                            node.exhibit_id,
                            json.dumps(list(node.section_path), ensure_ascii=False),
                            node.page_start,
                            node.page_end,
                            node.char_start,
                            node.char_end,
                            node.byte_start,
                            node.byte_end,
                            node.emit_mode,
                            json.dumps(node.payload, ensure_ascii=False, sort_keys=True),
                            node.created_at or now,
                        ),
                    )
                    committed_uids.append(node.node_uid)

                new_byte = max(int(sess["byte_watermark"]), int(byte_watermark))
                new_char = max(int(sess["char_watermark"]), int(char_watermark))
                new_page = max(int(sess["last_page"]), int(last_page))
                self._conn.execute(
                    "UPDATE stream_sessions SET byte_watermark = ?, char_watermark = ?, last_page = ?, updated_at = ? "
                    "WHERE session_id = ?",
                    (new_byte, new_char, new_page, now, session_id),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

        return CommitOutcome(
            committed_count=len(committed_uids),
            deduplicated_count=dedup_count,
            byte_watermark=new_byte,
            char_watermark=new_char,
            last_page=new_page,
            committed_uids=tuple(committed_uids),
        )

    def record_quarantine(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        fault_code: str,
        byte_offset: int,
        char_offset: int,
        raw_excerpt: str,
        reason: str,
    ) -> QuarantineEntryRecord:
        now = _utc_iso()
        digest = hashlib.sha256(
            f"{session_id}|{docket_id}|{revision}|{fault_code}|{byte_offset}|{char_offset}|{raw_excerpt}".encode("utf-8")
        ).hexdigest()[:20]
        record_id = f"qr-{digest}"
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    "INSERT OR REPLACE INTO quarantine_records "
                    "(record_id, session_id, docket_id, revision, fault_code, byte_offset, char_offset, "
                    "raw_excerpt, reason, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        record_id,
                        session_id,
                        docket_id,
                        revision,
                        fault_code,
                        int(byte_offset),
                        int(char_offset),
                        raw_excerpt[:240],
                        reason[:400],
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return QuarantineEntryRecord(
            record_id=record_id,
            session_id=session_id,
            docket_id=docket_id,
            revision=revision,
            fault_code=fault_code,
            byte_offset=int(byte_offset),
            char_offset=int(char_offset),
            raw_excerpt=raw_excerpt[:240],
            reason=reason[:400],
            created_at=now,
        )

    def query_index_nodes(
        self,
        docket_id: str,
        revision: str | None = None,
    ) -> list[CommittedNodeRecord]:
        with self._lock:
            target_rev = revision
            if target_rev is None:
                row = self._conn.execute(
                    "SELECT revision FROM docket_revisions WHERE docket_id = ? AND status = ?",
                    (docket_id, RevisionStatus.ACTIVE.value),
                ).fetchone()
                if row is None:
                    return []
                target_rev = str(row["revision"])
            rows = self._conn.execute(
                "SELECT * FROM committed_index_nodes WHERE docket_id = ? AND revision = ? "
                "ORDER BY char_start ASC, byte_start ASC, node_uid ASC",
                (docket_id, target_rev),
            ).fetchall()
            return [
                CommittedNodeRecord(
                    node_uid=str(r["node_uid"]),
                    session_id=str(r["session_id"]),
                    docket_id=str(r["docket_id"]),
                    revision=str(r["revision"]),
                    idempotency_key=str(r["idempotency_key"]),
                    node_kind=str(r["node_kind"]),
                    exhibit_id=str(r["exhibit_id"]),
                    section_path=tuple(json.loads(str(r["section_path_json"]))),
                    page_start=int(r["page_start"]),
                    page_end=int(r["page_end"]),
                    char_start=int(r["char_start"]),
                    char_end=int(r["char_end"]),
                    byte_start=int(r["byte_start"]),
                    byte_end=int(r["byte_end"]),
                    emit_mode=str(r["emit_mode"]),
                    payload=json.loads(str(r["payload_json"])),
                    created_at=str(r["created_at"]),
                )
                for r in rows
            ]

    def list_quarantined(
        self,
        docket_id: str | None = None,
        session_id: str | None = None,
    ) -> list[QuarantineEntryRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if docket_id is not None:
            clauses.append("docket_id = ?")
            params.append(docket_id)
        if session_id is not None:
            clauses.append("session_id = ?")
            params.append(session_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT * FROM quarantine_records {where} ORDER BY byte_offset ASC, record_id ASC",
                params,
            ).fetchall()
            return [
                QuarantineEntryRecord(
                    record_id=str(r["record_id"]),
                    session_id=str(r["session_id"]),
                    docket_id=str(r["docket_id"]),
                    revision=str(r["revision"]),
                    fault_code=str(r["fault_code"]),
                    byte_offset=int(r["byte_offset"]),
                    char_offset=int(r["char_offset"]),
                    raw_excerpt=str(r["raw_excerpt"]),
                    reason=str(r["reason"]),
                    created_at=str(r["created_at"]),
                )
                for r in rows
            ]

    def list_revisions(self, docket_id: str) -> list[DocketRevisionRecord]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT revision FROM docket_revisions WHERE docket_id = ? ORDER BY created_at ASC",
                (docket_id,),
            ).fetchall()
            return [self.get_revision(docket_id, str(r["revision"])) for r in rows]

    def existing_idempotency_keys(
        self,
        docket_id: str,
        revision: str,
        keys: Sequence[str],
    ) -> set[str]:
        unique_keys = [k for k in dict.fromkeys(keys) if k]
        if not unique_keys:
            return set()
        placeholders = ",".join("?" for _ in unique_keys)
        with self._lock:
            rows = self._conn.execute(
                f"SELECT idempotency_key FROM committed_index_nodes "
                f"WHERE docket_id = ? AND revision = ? AND idempotency_key IN ({placeholders})",
                [docket_id, revision, *unique_keys],
            ).fetchall()
            return {str(r["idempotency_key"]) for r in rows}

    @staticmethod
    def _row_to_checkpoint(row: sqlite3.Row) -> SessionCheckpoint:
        return SessionCheckpoint(
            session_id=str(row["session_id"]),
            docket_id=str(row["docket_id"]),
            bound_revision=str(row["bound_revision"]),
            state=SessionLifecycle(str(row["state"])),
            byte_watermark=int(row["byte_watermark"]),
            char_watermark=int(row["char_watermark"]),
            last_page=int(row["last_page"]),
            updated_at=str(row["updated_at"]),
        )
