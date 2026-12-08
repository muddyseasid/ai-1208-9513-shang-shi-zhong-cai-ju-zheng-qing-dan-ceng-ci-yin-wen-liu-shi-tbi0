"""Pushdown finite-state machine assembling hierarchical arbitration exhibit trees."""

from __future__ import annotations

from typing import Sequence

from arbitration_exhibit_nlp.nested_quote_lexer.contracts import LexToken, TokenKind

from .contracts import (
    ExhibitNode,
    FsmAnomaly,
    FsmAnomalyCode,
    FsmConfig,
    FsmStepResult,
    NodeKind,
    StreamDirectiveEvent,
)

_KIND_ALIASES: dict[str, tuple[NodeKind, str]] = {
    "exhibit": (NodeKind.EXHIBIT, "canonical"),
    "ev": (NodeKind.EXHIBIT, "legacy_alias"),
    "exh": (NodeKind.EXHIBIT, "legacy_alias"),
    "xref": (NodeKind.XREF, "canonical"),
    "ref": (NodeKind.XREF, "legacy_alias"),
    "crossref": (NodeKind.XREF, "legacy_alias"),
    "rebuttal": (NodeKind.REBUTTAL, "canonical"),
    "reb": (NodeKind.REBUTTAL, "legacy_alias"),
    "obj": (NodeKind.REBUTTAL, "legacy_alias"),
    "bundle": (NodeKind.BUNDLE, "canonical"),
    "group": (NodeKind.BUNDLE, "legacy_alias"),
    "grp": (NodeKind.BUNDLE, "legacy_alias"),
}

_ATTR_ALIASES: dict[str, tuple[str, str]] = {
    "pages": ("pages", "canonical"),
    "pg": ("pages", "legacy_alias"),
    "party": ("party", "canonical"),
    "submitter": ("party", "legacy_alias"),
    "idem": ("idem", "canonical"),
    "req_id": ("idem", "legacy_alias"),
    "ref": ("ref", "canonical"),
    "doc": ("ref", "legacy_alias"),
    "weight": ("weight", "canonical"),
    "seal": ("seal", "canonical"),
}

_QUOTE_MATCH = {"«": "»", "《": "》"}


def _parse_page_range(raw: str) -> tuple[int | None, int | None]:
    cleaned = raw.strip().lstrip("Pp")
    if not cleaned:
        return None, None
    if "-" in cleaned:
        left, right = cleaned.split("-", 1)
        if left.strip().isdigit() and right.strip().isdigit():
            return int(left.strip()), int(right.strip())
        return None, None
    if cleaned.isdigit():
        val = int(cleaned)
        return val, val
    return None, None


class _OpenFrame:
    __slots__ = (
        "depth",
        "section_path",
        "char_start",
        "byte_start",
        "page_start",
        "page_end",
        "page_sequence",
        "kind",
        "exhibit_id",
        "xref_targets",
        "attributes",
        "quote_stack",
        "quote_chunks",
        "children",
        "token_count",
        "dialect",
        "poisoned",
        "reset_baseline",
        "has_quote_body",
    )

    def __init__(
        self,
        depth: int,
        section_path: tuple[str, ...],
        char_start: int,
        byte_start: int,
        page_start: int,
        reset_baseline: bool,
    ) -> None:
        self.depth = depth
        self.section_path = section_path
        self.char_start = char_start
        self.byte_start = byte_start
        self.page_start = page_start
        self.page_end = page_start
        self.page_sequence: list[int] = [page_start] if page_start > 0 else []
        self.kind: NodeKind | None = None
        self.exhibit_id = ""
        self.xref_targets: tuple[str, ...] = ()
        self.attributes: dict[str, str] = {}
        self.quote_stack: list[str] = []
        self.quote_chunks: list[str] = []
        self.children: list[ExhibitNode] = []
        self.token_count = 0
        self.dialect = "canonical"
        self.poisoned = False
        self.reset_baseline = reset_baseline
        self.has_quote_body = False

    def preview(self) -> str:
        body = "".join(self.quote_chunks)[:80]
        head = f"{self.kind.value if self.kind else 'unknown'}:{self.exhibit_id}"
        return f"{{{head} {body}}}"[:160]


class ExhibitTreeFsm:
    """Pushdown state machine turning lexical tokens into validated hierarchical ExhibitNode trees."""

    def __init__(self, config: FsmConfig | None = None) -> None:
        self.config = config or FsmConfig()
        self.config.validate()
        self._stack: list[_OpenFrame] = []
        self._section_path: tuple[str, ...] = ("0",)
        self._current_page = 0
        self._pending_reset = False
        self._overflow_depth = 0

    @property
    def open_depth(self) -> int:
        return len(self._stack)

    @property
    def current_page(self) -> int:
        return self._current_page

    @property
    def current_section(self) -> tuple[str, ...]:
        return self._section_path

    def feed_tokens(self, tokens: Sequence[LexToken]) -> FsmStepResult:
        completed: list[ExhibitNode] = []
        anomalies: list[FsmAnomaly] = []
        directives: list[StreamDirectiveEvent] = []
        observed_pages: list[int] = []

        for tok in tokens:
            self._handle_token(tok, completed, anomalies, directives, observed_pages)

        return FsmStepResult(
            completed_nodes=tuple(completed),
            anomalies=tuple(anomalies),
            directives=tuple(directives),
            observed_pages=tuple(observed_pages),
            pending_depth=len(self._stack),
            metadata={
                "current_page": self._current_page,
                "section_path": list(self._section_path),
            },
        )

    def abort_stale_frames(self, reason: str) -> tuple[FsmAnomaly, ...]:
        """Extract and discard all open uncommitted frames when docket revision changes."""
        anomalies: list[FsmAnomaly] = []
        for frame in reversed(self._stack):
            anomalies.append(
                FsmAnomaly(
                    code=FsmAnomalyCode.STALE_REVISION_ABORT,
                    char_offset=frame.char_start,
                    byte_offset=frame.byte_start,
                    depth=frame.depth,
                    excerpt=frame.preview(),
                    detail=reason,
                )
            )
        self._stack.clear()
        self._overflow_depth = 0
        return tuple(anomalies)

    def _handle_token(
        self,
        tok: LexToken,
        completed: list[ExhibitNode],
        anomalies: list[FsmAnomaly],
        directives: list[StreamDirectiveEvent],
        observed_pages: list[int],
    ) -> None:
        if tok.kind == TokenKind.EOF:
            if self._stack or self._overflow_depth > 0:
                for frame in reversed(self._stack):
                    anomalies.append(
                        FsmAnomaly(
                            code=FsmAnomalyCode.TRUNCATED_EOF_FRAME,
                            char_offset=frame.char_start,
                            byte_offset=frame.byte_start,
                            depth=frame.depth,
                            excerpt=frame.preview(),
                            detail="unclosed citation frame truncated at stream EOF",
                        )
                    )
                self._stack.clear()
                self._overflow_depth = 0
            return

        if tok.kind == TokenKind.RESYNC_MARK:
            self._flush_resync(tok, anomalies)
            return

        if self._overflow_depth > 0:
            if tok.kind == TokenKind.LBRACE:
                self._overflow_depth += 1
            elif tok.kind == TokenKind.RBRACE:
                self._overflow_depth -= 1
            return

        if self._stack:
            top = self._stack[-1]
            top.token_count += 1
            if top.token_count > self.config.max_frame_tokens and not top.poisoned:
                top.poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.FRAME_TOKEN_LIMIT,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=top.depth,
                        excerpt=top.preview(),
                        detail=f"frame exceeded max_frame_tokens={self.config.max_frame_tokens}",
                    )
                )

        if tok.kind == TokenKind.NEWLINE:
            return

        if tok.kind == TokenKind.DIRECTIVE:
            event = self._parse_directive(tok)
            directives.append(event)
            if event.name in ("@reset", "@section-reset"):
                self._pending_reset = True
            elif event.name == "@sync":
                self._flush_resync(tok, anomalies)
            return

        if tok.kind == TokenKind.PAGE_ANCHOR:
            meta = tok.meta_dict()
            page_no = int(meta.get("page", "0"))
            self._current_page = page_no
            observed_pages.append(page_no)
            if self._stack:
                top = self._stack[-1]
                if top.page_start == 0:
                    top.page_start = page_no
                top.page_end = page_no
                top.page_sequence.append(page_no)
                if meta.get("dialect") == "legacy_alias":
                    top.dialect = "legacy_alias"
            return

        if tok.kind == TokenKind.SECTION_NUM:
            self._section_path = tuple(tok.value.split("."))
            return

        if tok.kind == TokenKind.LBRACE:
            next_depth = len(self._stack) + 1
            if next_depth > self.config.max_nesting_depth:
                self._overflow_depth = 1
                if self._stack:
                    self._stack[-1].poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.DEPTH_OVERFLOW,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=next_depth,
                        excerpt=tok.value,
                        detail=f"nesting depth {next_depth} exceeds max_nesting_depth={self.config.max_nesting_depth}",
                    )
                )
                return
            frame = _OpenFrame(
                depth=next_depth,
                section_path=self._section_path,
                char_start=tok.char_start,
                byte_start=tok.byte_start,
                page_start=self._current_page,
                reset_baseline=self._pending_reset if next_depth == 1 else False,
            )
            if next_depth == 1:
                self._pending_reset = False
            self._stack.append(frame)
            return

        if tok.kind == TokenKind.RBRACE:
            if not self._stack:
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.UNEXPECTED_RBRACE,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=0,
                        excerpt="}",
                        detail="unexpected closing brace at root level",
                    )
                )
                return
            frame = self._stack.pop()
            self._close_frame(frame, tok, completed, anomalies)
            return

        if not self._stack:
            return

        top = self._stack[-1]
        if tok.kind == TokenKind.KIND_HEADER and top.kind is None:
            meta = tok.meta_dict()
            raw_kind = meta.get("raw_kind", "").lower()
            target = meta.get("target", "")
            resolved = _KIND_ALIASES.get(raw_kind)
            if resolved is None:
                top.poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.UNKNOWN_NODE_KIND,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=top.depth,
                        excerpt=tok.value,
                        detail=f"unrecognized citation block kind={raw_kind!r}",
                    )
                )
                return
            kind_enum, dialect = resolved
            top.kind = kind_enum
            if dialect == "legacy_alias":
                top.dialect = "legacy_alias"
            if "->" in target:
                src, dst_part = target.split("->", 1)
                top.exhibit_id = src.strip()
                top.xref_targets = tuple(t.strip() for t in dst_part.split(",") if t.strip())
            else:
                top.exhibit_id = target.strip()
                top.xref_targets = ()
            return

        if tok.kind == TokenKind.ATTR_PAIR and not top.quote_stack:
            meta = tok.meta_dict()
            raw_key = meta.get("key", "").lower()
            raw_val = meta.get("val", "")
            mapped = _ATTR_ALIASES.get(raw_key)
            if mapped is not None:
                canon_key, dialect = mapped
                if dialect == "legacy_alias":
                    top.dialect = "legacy_alias"
                top.attributes[canon_key] = raw_val
            else:
                top.attributes[raw_key] = raw_val
            return

        if tok.kind == TokenKind.QUOTE_OPEN:
            delim = tok.meta_dict().get("delim", tok.value)
            total_depth = len(self._stack) + len(top.quote_stack)
            if total_depth > self.config.max_nesting_depth:
                top.poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.DEPTH_OVERFLOW,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=total_depth,
                        excerpt=delim,
                        detail=f"nested quote depth {total_depth} exceeds max_nesting_depth={self.config.max_nesting_depth}",
                    )
                )
                return
            top.has_quote_body = True
            if top.quote_stack:
                top.quote_chunks.append(delim)
            top.quote_stack.append(delim)
            return

        if tok.kind == TokenKind.QUOTE_CLOSE:
            delim = tok.meta_dict().get("delim", tok.value)
            if not top.quote_stack:
                top.poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.MISMATCHED_QUOTE_DELIM,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=top.depth,
                        excerpt=delim,
                        detail=f"closing quote {delim!r} without matching opening delimiter",
                    )
                )
                return
            opener = top.quote_stack[-1]
            if _QUOTE_MATCH.get(opener) != delim:
                top.poisoned = True
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.MISMATCHED_QUOTE_DELIM,
                        char_offset=tok.char_start,
                        byte_offset=tok.byte_start,
                        depth=top.depth,
                        excerpt=f"{opener}...{delim}",
                        detail=f"expected closing {_QUOTE_MATCH.get(opener)!r} for {opener!r}, got {delim!r}",
                    )
                )
                return
            top.quote_stack.pop()
            if top.quote_stack:
                top.quote_chunks.append(delim)
            return

        if tok.kind == TokenKind.TEXT_SPAN and top.quote_stack:
            top.quote_chunks.append(tok.value)

    def _close_frame(
        self,
        frame: _OpenFrame,
        close_tok: LexToken,
        completed: list[ExhibitNode],
        anomalies: list[FsmAnomaly],
    ) -> None:
        if frame.quote_stack:
            frame.poisoned = True
            anomalies.append(
                FsmAnomaly(
                    code=FsmAnomalyCode.UNCLOSED_QUOTE_IN_FRAME,
                    char_offset=close_tok.char_start,
                    byte_offset=close_tok.byte_start,
                    depth=frame.depth,
                    excerpt=frame.preview(),
                    detail=f"closing brace reached with {len(frame.quote_stack)} unclosed quote(s)",
                )
            )
        if frame.kind is None and not frame.poisoned:
            frame.poisoned = True
            anomalies.append(
                FsmAnomaly(
                    code=FsmAnomalyCode.MISSING_KIND_HEADER,
                    char_offset=frame.char_start,
                    byte_offset=frame.byte_start,
                    depth=frame.depth,
                    excerpt=frame.preview(),
                    detail="citation block missing required <kind>:<exhibit_id> header",
                )
            )

        quote_text = "".join(frame.quote_chunks).strip()
        if not self.config.allow_empty_quotes and not quote_text and not frame.children and not frame.poisoned:
            frame.poisoned = True
            anomalies.append(
                FsmAnomaly(
                    code=FsmAnomalyCode.EMPTY_CITATION_BODY,
                    char_offset=frame.char_start,
                    byte_offset=frame.byte_start,
                    depth=frame.depth,
                    excerpt=frame.preview(),
                    detail="citation block has empty quote text and no nested children",
                )
            )

        if frame.poisoned or frame.kind is None:
            if self._stack:
                self._stack[-1].poisoned = True
            return

        decl_start, decl_end = _parse_page_range(frame.attributes.get("pages", ""))
        page_start = frame.page_start if frame.page_start > 0 else (decl_start or 0)
        page_end = frame.page_end if frame.page_end > 0 else (decl_end or page_start)
        if decl_start is not None and page_start == 0:
            page_start = decl_start
        if decl_end is not None and page_end == 0:
            page_end = decl_end

        node = ExhibitNode(
            kind=frame.kind,
            exhibit_id=frame.exhibit_id,
            xref_targets=frame.xref_targets,
            section_path=frame.section_path,
            depth=frame.depth,
            page_start=page_start,
            page_end=page_end,
            declared_page_start=decl_start,
            declared_page_end=decl_end,
            page_sequence=tuple(frame.page_sequence),
            char_start=frame.char_start,
            char_end=close_tok.char_end,
            byte_start=frame.byte_start,
            byte_end=close_tok.byte_end,
            quote_text=quote_text,
            attributes=tuple(sorted(frame.attributes.items())),
            children=tuple(frame.children),
            schema_dialect=frame.dialect,
            reset_baseline=frame.reset_baseline,
        )
        if self._stack:
            parent = self._stack[-1]
            parent.children.append(node)
            if node.page_start > 0 and parent.page_start == 0:
                parent.page_start = node.page_start
            if node.page_end > 0:
                parent.page_end = node.page_end
            for pg in node.page_sequence:
                if not parent.page_sequence or parent.page_sequence[-1] != pg:
                    parent.page_sequence.append(pg)
        else:
            completed.append(node)

    def _flush_resync(self, tok: LexToken, anomalies: list[FsmAnomaly]) -> None:
        if self._stack:
            for frame in reversed(self._stack):
                anomalies.append(
                    FsmAnomaly(
                        code=FsmAnomalyCode.UNCLOSED_FRAME_RESYNC,
                        char_offset=frame.char_start,
                        byte_offset=frame.byte_start,
                        depth=frame.depth,
                        excerpt=frame.preview(),
                        detail=f"aborted unclosed frame upon resync marker at char={tok.char_start}",
                    )
                )
            self._stack.clear()
        self._overflow_depth = 0

    @staticmethod
    def _parse_directive(tok: LexToken) -> StreamDirectiveEvent:
        parts = tok.value.split()
        name = parts[0].lower() if parts else "@unknown"
        args: list[tuple[str, str]] = []
        for idx, token in enumerate(parts[1:]):
            if "=" in token:
                k, v = token.split("=", 1)
                args.append((k.strip(), v.strip()))
            else:
                args.append((f"arg{idx}", token.strip()))
        return StreamDirectiveEvent(
            name=name,
            args=tuple(args),
            char_start=tok.char_start,
            char_end=tok.char_end,
            byte_start=tok.byte_start,
            byte_end=tok.byte_end,
        )
