"""Arbiter deciding incremental early-leaf emit vs buffered whole-group verification and commit."""

from __future__ import annotations

import hashlib

from arbitration_exhibit_nlp.anchor_consistency_guard.contracts import GuardVerdict, VerdictStatus
from arbitration_exhibit_nlp.anchor_consistency_guard.service import AnchorConsistencyGuard
from arbitration_exhibit_nlp.arbitration_wal_store.contracts import (
    CommittedNodeRecord,
    SessionInvalidatedError,
    SessionLifecycle,
)
from arbitration_exhibit_nlp.arbitration_wal_store.service import ArbitrationWalStore
from arbitration_exhibit_nlp.exhibit_tree_fsm.contracts import ExhibitNode, NodeKind

from .contracts import (
    ArbiterConfig,
    ArbitrationDecision,
    DecisionOutcome,
    EmitMode,
    EmittedTreeEvent,
)


class TreeEmitArbiter:
    """Separates fast early-emit leaf exhibits from buffered atomic validation of cross-page groups."""

    def __init__(
        self,
        wal_store: ArbitrationWalStore,
        guard: AnchorConsistencyGuard,
        config: ArbiterConfig | None = None,
    ) -> None:
        self._store = wal_store
        self._guard = guard
        self.config = config or ArbiterConfig()
        self.config.validate()
        self._early_leaf_commits = 0
        self._buffered_group_commits = 0
        self._quarantined_groups = 0
        self._stale_rejects = 0

    def classify_emit_mode(self, node: ExhibitNode) -> EmitMode:
        """Top-level pure leaf exhibits emit immediately; cross-references/rebuttals/bundles buffer."""
        if (
            self.config.early_emit_top_level_leaf
            and node.kind == NodeKind.EXHIBIT
            and node.depth == 1
            and not node.children
            and not node.xref_targets
            and "ref" not in node.attr_dict()
        ):
            return EmitMode.EARLY_LEAF
        return EmitMode.BUFFERED_GROUP

    def arbitrate_and_commit(
        self,
        session_id: str,
        docket_id: str,
        bound_revision: str,
        node: ExhibitNode,
    ) -> ArbitrationDecision:
        emit_mode = self.classify_emit_mode(node)
        staged_nodes = self._flatten_for_staging(node)
        if len(staged_nodes) > self.config.max_staging_nodes:
            verdict = self._guard.evaluate_node(session_id, docket_id, bound_revision, node)
            self._quarantined_groups += 1
            return ArbitrationDecision(
                outcome=DecisionOutcome.QUARANTINED,
                emit_mode=emit_mode,
                verdict=verdict,
                detail=(
                    f"group node count {len(staged_nodes)} exceeds "
                    f"max_staging_nodes={self.config.max_staging_nodes}"
                ),
            )

        records = self._build_commit_records(
            session_id=session_id,
            docket_id=docket_id,
            revision=bound_revision,
            emit_mode=emit_mode,
            root_node=node,
            staged_nodes=staged_nodes,
        )
        dedup_decision = self._check_existing_idempotent_replay(
            session_id=session_id,
            docket_id=docket_id,
            bound_revision=bound_revision,
            emit_mode=emit_mode,
            node=node,
            records=records,
        )
        if dedup_decision is not None:
            return dedup_decision

        verdict = self._guard.evaluate_node(session_id, docket_id, bound_revision, node)
        if verdict.status == VerdictStatus.STALE_REVISION:
            self._stale_rejects += 1
            return ArbitrationDecision(
                outcome=DecisionOutcome.STALE_REJECTED,
                emit_mode=emit_mode,
                verdict=verdict,
                detail="rejected commit because docket revision advanced or rolled back",
            )

        if not verdict.passed:
            self._quarantined_groups += 1
            return ArbitrationDecision(
                outcome=DecisionOutcome.QUARANTINED,
                emit_mode=emit_mode,
                verdict=verdict,
                detail=f"group failed {len(verdict.violations)} anchor/registry check(s); zero nodes committed",
            )

        max_byte = max(r.byte_end for r in records)
        max_char = max(r.char_end for r in records)
        max_page = max(verdict.max_page_observed, max(r.page_end for r in records))

        try:
            outcome = self._store.commit_nodes_atomic(
                session_id=session_id,
                expected_revision=bound_revision,
                nodes=records,
                byte_watermark=max_byte,
                char_watermark=max_char,
                last_page=max_page,
            )
        except SessionInvalidatedError as exc:
            self._stale_rejects += 1
            return ArbitrationDecision(
                outcome=DecisionOutcome.STALE_REJECTED,
                emit_mode=emit_mode,
                verdict=verdict,
                detail=str(exc),
            )

        committed_set = set(outcome.committed_uids)
        events = tuple(
            EmittedTreeEvent(
                node_uid=rec.node_uid,
                idempotency_key=rec.idempotency_key,
                docket_id=rec.docket_id,
                revision=rec.revision,
                emit_mode=emit_mode,
                node_kind=rec.node_kind,
                exhibit_id=rec.exhibit_id,
                section_path=rec.section_path,
                page_start=rec.page_start,
                page_end=rec.page_end,
                char_start=rec.char_start,
                char_end=rec.char_end,
                byte_start=rec.byte_start,
                byte_end=rec.byte_end,
                child_count=len(rec.payload.get("children_ids", ())),
                deduplicated=rec.node_uid not in committed_set,
            )
            for rec in records
        )

        if outcome.committed_count == 0 and outcome.deduplicated_count > 0:
            return ArbitrationDecision(
                outcome=DecisionOutcome.DEDUPLICATED,
                emit_mode=emit_mode,
                verdict=verdict,
                events=events,
                committed_count=0,
                deduplicated_count=outcome.deduplicated_count,
                detail="all nodes matched existing idempotency keys in WAL store",
            )

        if emit_mode == EmitMode.EARLY_LEAF:
            self._early_leaf_commits += outcome.committed_count
        else:
            self._buffered_group_commits += outcome.committed_count

        return ArbitrationDecision(
            outcome=DecisionOutcome.COMMITTED,
            emit_mode=emit_mode,
            verdict=verdict,
            events=events,
            committed_count=outcome.committed_count,
            deduplicated_count=outcome.deduplicated_count,
            detail=f"committed {outcome.committed_count} node(s) in {emit_mode.value} mode",
        )

    def stats(self) -> dict[str, int]:
        return {
            "early_leaf_commits": self._early_leaf_commits,
            "buffered_group_commits": self._buffered_group_commits,
            "quarantined_groups": self._quarantined_groups,
            "stale_rejects": self._stale_rejects,
        }

    def _check_existing_idempotent_replay(
        self,
        session_id: str,
        docket_id: str,
        bound_revision: str,
        emit_mode: EmitMode,
        node: ExhibitNode,
        records: list[CommittedNodeRecord],
    ) -> ArbitrationDecision | None:
        active_rev = self._store.get_active_revision_id(docket_id)
        sess = self._store.get_session(session_id)
        if active_rev is None or active_rev != bound_revision or sess is None or sess.state != SessionLifecycle.OPEN:
            return None
        existing = self._store.existing_idempotency_keys(
            docket_id, bound_revision, [rec.idempotency_key for rec in records]
        )
        if len(existing) != len(records):
            return None
        verdict = GuardVerdict(
            status=VerdictStatus.PASS,
            docket_id=docket_id,
            checked_revision=bound_revision,
            active_revision=active_rev,
            validated_exhibits=node.all_referenced_exhibits(),
            max_page_observed=max(self._guard.session_watermark(session_id), node.page_end),
            violations=(),
        )
        events = tuple(
            EmittedTreeEvent(
                node_uid=rec.node_uid,
                idempotency_key=rec.idempotency_key,
                docket_id=rec.docket_id,
                revision=rec.revision,
                emit_mode=emit_mode,
                node_kind=rec.node_kind,
                exhibit_id=rec.exhibit_id,
                section_path=rec.section_path,
                page_start=rec.page_start,
                page_end=rec.page_end,
                char_start=rec.char_start,
                char_end=rec.char_end,
                byte_start=rec.byte_start,
                byte_end=rec.byte_end,
                child_count=len(rec.payload.get("children_ids", ())),
                deduplicated=True,
            )
            for rec in records
        )
        return ArbitrationDecision(
            outcome=DecisionOutcome.DEDUPLICATED,
            emit_mode=emit_mode,
            verdict=verdict,
            events=events,
            committed_count=0,
            deduplicated_count=len(records),
            detail="idempotent replay matched existing committed nodes in WAL store",
        )

    def _flatten_for_staging(self, root: ExhibitNode) -> list[tuple[ExhibitNode, str | None]]:
        result: list[tuple[ExhibitNode, str | None]] = []

        def visit(cur: ExhibitNode, parent_key: str | None) -> None:
            key = self._stable_node_hash(cur)
            result.append((cur, parent_key))
            for child in cur.children:
                visit(child, key)

        visit(root, None)
        return result

    def _build_commit_records(
        self,
        session_id: str,
        docket_id: str,
        revision: str,
        emit_mode: EmitMode,
        root_node: ExhibitNode,
        staged_nodes: list[tuple[ExhibitNode, str | None]],
    ) -> list[CommittedNodeRecord]:
        records: list[CommittedNodeRecord] = []
        root_idem = root_node.attr_dict().get("idem", "")
        for idx, (cur, parent_hash) in enumerate(staged_nodes):
            cur_attrs = cur.attr_dict()
            explicit_idem = cur_attrs.get("idem", "")
            if explicit_idem:
                idem_key = explicit_idem
            elif idx == 0 and root_idem:
                idem_key = root_idem
            elif root_idem:
                idem_key = f"{root_idem}::child-{idx}"
            else:
                idem_key = self._derive_idempotency_key(docket_id, revision, cur, idx)

            uid_digest = hashlib.sha256(
                f"{docket_id}|{revision}|{idem_key}|{cur.char_start}|{cur.char_end}".encode("utf-8")
            ).hexdigest()[:20]
            node_uid = f"nd-{uid_digest}"

            payload = {
                "quote_text": cur.quote_text,
                "xref_targets": list(cur.xref_targets),
                "attributes": cur_attrs,
                "schema_dialect": cur.schema_dialect,
                "depth": cur.depth,
                "parent_hash": parent_hash,
                "children_ids": [c.exhibit_id for c in cur.children],
                "declared_page_start": cur.declared_page_start,
                "declared_page_end": cur.declared_page_end,
            }
            records.append(
                CommittedNodeRecord(
                    node_uid=node_uid,
                    session_id=session_id,
                    docket_id=docket_id,
                    revision=revision,
                    idempotency_key=idem_key,
                    node_kind=cur.kind.value,
                    exhibit_id=cur.exhibit_id,
                    section_path=cur.section_path,
                    page_start=cur.page_start,
                    page_end=cur.page_end,
                    char_start=cur.char_start,
                    char_end=cur.char_end,
                    byte_start=cur.byte_start,
                    byte_end=cur.byte_end,
                    emit_mode=emit_mode.value,
                    payload=payload,
                )
            )
        return records

    @staticmethod
    def _stable_node_hash(node: ExhibitNode) -> str:
        raw = f"{node.kind.value}|{node.exhibit_id}|{node.char_start}|{node.char_end}|{node.byte_start}|{node.byte_end}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]

    @staticmethod
    def _derive_idempotency_key(docket_id: str, revision: str, node: ExhibitNode, idx: int) -> str:
        raw = (
            f"{docket_id}|{revision}|{node.kind.value}|{node.exhibit_id}|"
            f"{'.'.join(node.section_path)}|{node.page_start}|{node.page_end}|"
            f"{node.char_start}|{node.char_end}|{idx}"
        )
        return "auto-" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
