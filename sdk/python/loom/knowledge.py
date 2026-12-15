"""Knowledge client. Surface: add / search / upsert / get / list / grep / delete +
bulk_add / bulk_delete (batch ops) + dedup_list / dedup_resolve (admin) +
upload / ingest / ingest_status / ingest_cancel / wait_for_ingest / ingest_file
(a file's bytes, extracted by the server's extractor service)."""

from __future__ import annotations

import asyncio
import builtins
import hashlib
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from loom.errors import LoomError
from loom.ops import CodeLink, DerivedFromOut, PartOut, TextOwner, UseGuidance

if TYPE_CHECKING:
    from loom.agent import Agent


@dataclass(frozen=True)
class SearchHit:
    source_uri: str
    chunk_idx: int
    content: str
    tags: list[str]
    distance: float
    similarity: float
    # The namespace the chunk came from (a namespace_scope="all_mine" fan-out
    # reads many) and its heading breadcrumb; empty for unstructured text.
    namespace: str = ""
    section_path: tuple[str, ...] = ()
    section: str = ""
    # The section is noise: unanswered questions alone, or dated notes with no decision.
    noise: bool = False
    # The document's title ('' for none), the https link to it at its source and when
    # that source last changed, ISO 8601 in UTC; None when the document has none.
    title: str = ""
    source_link: str | None = None
    source_modified_at: str | None = None
    # The worst state of the code the hit's section describes, as on memory hits: `fresh`,
    # `moved`, `changed`, `unresolved`, `missing`, or `unknown` when Loom could not check
    # its repository or read its marks; '' when the section tracks no code.
    code_state: str = ""
    # The commit that put `code_state` at `changed`, `unresolved` or `missing`, and the
    # commit its worst anchor was anchored at; '' otherwise.
    code_changed_since: str = ""
    code_rev: str = ""
    # The section's anchors whose code is now at another path or name.
    code_moved: list[CodeLink] = field(default_factory=list)
    # Every anchor of the section that left fresh: state, change kind, commits, new place.
    stale_anchors: list[PartOut] = field(default_factory=list)
    # What changed, where to fix the text and what to check; '' when nothing does.
    stale_note: str = ""
    # Where the document's text is changed; None when the server named no place.
    text_owner: TextOwner | None = None
    # What to do before relying on the hit; None when the server sent no guidance.
    use_guidance: UseGuidance | None = None
    # Why the original file hid the chunk's text: `hidden_slide` or `hidden_sheet` on any
    # hit, any other reason only with include_hidden; '' for none.
    hidden: str = ""
    # The documents this page was built from that changed since (`revised`, `deleted`,
    # `gone`, or `returned` to the text used), each as its reader may know of it.
    derived_from_changes: list[DerivedFromOut] = field(default_factory=list)
    # The live document that replaces this one, as you may know of it ({"readable",
    # "namespace", "source_uri", "title"}): read that one instead. None when none does.
    replaced_by: dict[str, Any] | None = None
    # Who said the cited text and when, for a chunk of a meeting or chat: its kind,
    # title, item time, time precision, the cited turns (speaker, offset, UTC time, link,
    # char range in `content`), `speakers` and `offset_text`. None for any other document.
    discussion: dict[str, Any] | None = None


@dataclass(frozen=True)
class SearchPage:
    """One answer of `knowledge.search`: its hits, and for a search ordered by date the
    cursor that reads the next page (None when no document follows).

    - `live`: what the request's `live_sources` returned (`results`, `sources`,
      `reason`); None when it named none.
    - `coverage`: what an answer to `known_as_of` covers; None without it. Send
      `known_as_of` with `order="relevance"`: the server refuses it with an order by date.
    - `vector_methods`, `lexical_methods`: what ranked each leg.
    - `code_note`: what the hits' code states compare; '' when no hit names code.
    - `degraded`: what the read fell back on or left out.
    - `raw`: the answer as the server sent it, for every other field (`reranked_by`,
      `embedding_model`, `namespaces_skipped`, `stale_dropped`, `vector_index_skipped`,
      `tie_shortlisted_legs`, `ignored_args`). `raw["results"][i]` is the wire hit that
      `hits[i]` was built from, with its `revision`, `score` and `synced_from`. Not
      compared and not printed."""

    hits: list[SearchHit]
    next_cursor: str | None = None
    live: dict[str, Any] | None = None
    coverage: dict[str, Any] | None = None
    vector_methods: tuple[str, ...] = ()
    lexical_methods: tuple[str, ...] = ()
    degraded: tuple[str, ...] = ()
    code_note: str = ""
    raw: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)


def _hit(payload: dict[str, Any]) -> SearchHit:
    return SearchHit(
        source_uri=payload["source_uri"],
        chunk_idx=int(payload["chunk_idx"]),
        content=payload["content"],
        tags=list(payload["tags"]),
        distance=float(payload["distance"]),
        similarity=float(payload["similarity"]),
        namespace=str(payload.get("namespace") or ""),
        section_path=tuple(str(x) for x in (payload.get("section_path") or ())),
        section=str(payload.get("section") or ""),
        noise=bool(payload.get("noise")),
        title=str(payload.get("title") or ""),
        source_link=payload.get("source_link") or None,
        source_modified_at=payload.get("source_modified_at") or None,
        code_state=str(payload.get("code_state") or ""),
        code_changed_since=str(payload.get("code_changed_since") or ""),
        code_rev=str(payload.get("code_rev") or ""),
        code_moved=list(payload.get("code_moved") or ()),
        stale_anchors=list(payload.get("stale_anchors") or ()),
        stale_note=str(payload.get("stale_note") or ""),
        text_owner=payload.get("text_owner") or None,
        use_guidance=payload.get("use_guidance") or None,
        hidden=str(payload.get("hidden") or ""),
        derived_from_changes=list(payload.get("derived_from_changes") or []),
        replaced_by=payload.get("replaced_by") or None,
        discussion=payload.get("discussion") or None,
    )


# The states a knowledge.ingest job ends in; any other is still running.
INGEST_DONE = frozenset({"ready", "partial", "failed", "cancelled"})


# The name of a transcript upload in Loom's JSON form, whose file carries its own title.
_TRANSCRIPT_JSON = ".transcript.json"


def _default_title(name: str) -> str:
    """The title `ingest_file` gives a file when its caller gives none: its name less the
    extension; '' for a `.transcript.json` file, which the server titles by the file's
    own `title`, else by its name."""
    return "" if name.casefold().endswith(_TRANSCRIPT_JSON) else Path(name).stem


def _source_fields(source_link: str | None, source_modified_at: str | None) -> dict[str, str]:
    """The source link and source date of a write, each sent only when given."""
    given = {"source_link": source_link, "source_modified_at": source_modified_at}
    return {name: value for name, value in given.items() if value}


def _description(description: str | None) -> dict[str, str]:
    """The `description` of a write, sent only when given; a document written without
    one has none."""
    return {} if description is None else {"description": description}


def _guard(expected_revision: int | None) -> dict[str, int]:
    """The `expected_revision` of a write, sent only when given, so an unguarded write
    carries no field a server a release behind would name in `ignored_args`."""
    return {} if expected_revision is None else {"expected_revision": expected_revision}


def _links(derived_from: list[dict[str, Any]] | None, replaces: list[str] | None) -> dict[str, Any]:
    """The `derived_from` and `replaces` of a write, each sent only when given: omitted
    keeps the stored list, `[]` ends every link it declared."""
    given = {"derived_from": derived_from, "replaces": replaces}
    return {name: list(value) for name, value in given.items() if value is not None}


def _draft_fields(change_note: str | None, expected_draft_sha256: str | None) -> dict[str, str]:
    """The `change_note` and `expected_draft_sha256` of a text write, each sent only when
    given, so a write without them carries no field a server a release behind would name
    in `ignored_args`."""
    given = {"change_note": change_note, "expected_draft_sha256": expected_draft_sha256}
    return {name: value for name, value in given.items() if value is not None}


def _date_range(since: datetime | str | None, until: datetime | str | None) -> dict[str, str]:
    """The `since` and `until` of a search or a list, each sent only when given: a
    datetime as its ISO 8601 text, a text as it is."""
    given = {"since": since, "until": until}
    return {
        name: at.isoformat() if isinstance(at, datetime) else at
        for name, at in given.items()
        if at is not None
    }


class KnowledgeClient:
    def __init__(self, agent: Agent) -> None:
        self._agent = agent

    def _scope(self) -> dict[str, Any]:
        return {"org": self._agent.org, "namespace": self._agent.namespace}

    def _file_scope(self) -> dict[str, Any]:
        """The scope of an upload or a download, which run outside the op routes
        and so get no identity filled in by the server: both must be named."""
        if not self._agent.org or not self._agent.namespace:
            raise ValueError(
                "knowledge.upload and knowledge.download need the Agent's org and "
                "namespace: build it with Agent(org=..., namespace=..., agent=...)"
            )
        return self._scope()

    async def add(
        self,
        content: str,
        *,
        source_uri: str,
        title: str = "",
        description: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        source_link: str | None = None,
        source_modified_at: str | None = None,
        expected_revision: int | None = None,
        derived_from: list[dict[str, Any]] | None = None,
        replaces: list[str] | None = None,
        change_note: str | None = None,
        expected_draft_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Add a document. `description` is stored with the title in each chunk's
        context; `source_link` is an https link to where it came from;
        `source_modified_at` is when its source last changed, ISO 8601 with an offset.
        `expected_revision=0` stores only when no document is live at `source_uri`.
        `derived_from` names the documents it was built from, each
        `{"source_uri", "revision"}` (and `"namespace"` for another namespace's), and
        `replaces` the documents it replaces, as `upsert` takes them.
        `change_note` says what the write changes and why (up to 500 characters), kept
        on the revision or the draft.

        The answer's `outcome` says what the call did: `published`, or with
        `expected_revision`, `unchanged` (the live document already holds this write)
        or `conflict` (another revision is live; nothing was stored, `current` names
        it). Under Agent drafts an agent's write over a live document answers `draft`:
        held for a person, with its `draft_id` and `content_sha256`, which the
        author's next write sends as `expected_draft_sha256`. Raises
        `OlderReplicaError` when the server that answered did not check
        `expected_revision`, and stored the write anyway."""
        payload: dict[str, Any] = self._scope()
        payload.update(
            {
                "content": content,
                "source_uri": source_uri,
                "title": title,
                "tags": tags or [],
                "metadata": metadata or {},
            }
        )
        payload.update(_description(description))
        payload.update(_source_fields(source_link, source_modified_at))
        payload.update(_guard(expected_revision))
        payload.update(_links(derived_from, replaces))
        payload.update(_draft_fields(change_note, expected_draft_sha256))
        return await self._agent.transport.post("/v1/knowledge.add", payload)

    async def dedup_list(
        self,
        *,
        limit: int = 50,
        include_chunk_clusters: bool = False,
    ) -> dict[str, Any]:
        """List cross-URI doc duplicate clusters in this namespace
        (ADMIN). Set include_chunk_clusters=True
        for the higher-cardinality chunk-overlap surface."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "limit": limit,
            "include_chunk_clusters": include_chunk_clusters,
        }
        return await self._agent.transport.post("/v1/knowledge.dedup_list", payload)

    async def dedup_resolve(
        self,
        canonical_uri: str,
        duplicate_uri: str,
        *,
        decision: str,
        confirm_duplicate_uri: str,
    ) -> dict[str, Any]:
        """Soft-supersede one side of a doc duplicate pair (ADMIN).
        `keep_canonical` supersedes the duplicate URI; `swap`
        supersedes the canonical. `confirm_duplicate_uri` defense."""
        payload: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "canonical_uri": canonical_uri,
            "duplicate_uri": duplicate_uri,
            "decision": decision,
            "confirm_duplicate_uri": confirm_duplicate_uri,
        }
        return await self._agent.transport.post("/v1/knowledge.dedup_resolve", payload)

    async def upsert(
        self,
        content: str,
        *,
        source_uri: str,
        title: str = "",
        description: str | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        source_link: str | None = None,
        source_modified_at: str | None = None,
        expected_revision: int | None = None,
        derived_from: list[dict[str, Any]] | None = None,
        replaces: list[str] | None = None,
        change_note: str | None = None,
        expected_draft_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Insert (or replace) content for a source_uri. Prior chunks are
        soft-superseded; search returns the latest content by default. The title,
        description, tags, metadata, `source_link` and `source_modified_at` are replaced
        whole: an upsert that omits the description, the link or the date stores a
        document with none.

        `derived_from` names the documents this text was built from, each
        `{"source_uri", "revision"}` (and `"namespace"` for another namespace's): the
        page is marked when one of them changes or is deleted. Omitted keeps the stored
        list; `[]` ends every link. Sent with the text the document already holds, it
        still applies: naming a source's live revision clears its mark. Without
        `expected_revision`, such a rebuild that another write overtook fails with 409;
        send it again.

        `replaces` names up to 10 documents this one replaces: a source_uri in this
        namespace, or `knowledge:<namespace>/<source_uri>` in another you can write.
        Their open marks close, and search and `get` point their readers here. Omitted
        keeps the stored list; `[]` ends every link it declared. To rename a document,
        write it at the new address with `replaces=[old]`, then delete the old one.

        `expected_revision` stores only over that live revision: the `revision` your
        `get` returned (0 creates only), sent with the `title`, `description`, `tags`
        and `metadata` it answered to keep them. `outcome` is as `add` answers it: on
        `conflict` nothing was stored, so read the document again and redo the edit
        on it; on `draft` the edit waits for a person, and the next one sends the
        answer's `content_sha256` as `expected_draft_sha256`. `change_note` is as `add`
        takes it. Raises `OlderReplicaError` when the server that answered did not
        check `expected_revision`."""
        payload: dict[str, Any] = self._scope()
        payload.update(
            {
                "content": content,
                "source_uri": source_uri,
                "title": title,
                "tags": tags or [],
                "metadata": metadata or {},
            }
        )
        payload.update(_description(description))
        payload.update(_source_fields(source_link, source_modified_at))
        payload.update(_guard(expected_revision))
        payload.update(_links(derived_from, replaces))
        payload.update(_draft_fields(change_note, expected_draft_sha256))
        return await self._agent.transport.post("/v1/knowledge.upsert", payload)

    async def bulk_delete(
        self,
        source_uris: list[str],
    ) -> dict[str, Any]:
        """Soft-delete many documents in one call.

        Returns {"deleted": [{source_uri, chunks_tombstoned}, ...],
                 "total_chunks_tombstoned": N}.
        Idempotent — re-running on already-deleted source_uris returns 0s."""
        payload = self._scope()
        payload["source_uris"] = list(source_uris)
        return await self._agent.transport.post(
            "/v1/knowledge.bulk_delete",
            payload,
        )

    async def bulk_add(
        self,
        entries: list[dict[str, Any]],
        *,
        replace: bool = False,
        source_class: str | None = None,
    ) -> dict[str, Any]:
        """Batched ingestion. Each entry is a dict with at least
        `content` and `source_uri`. Optional: `title`, `tags`, `metadata`,
        `source_link`, `source_modified_at`, `expected_revision`, and `derived_from` and
        `replaces` as `upsert` takes them.
        `replace=True` reloads a corpus: each entry replaces the document at its
        `source_uri`, and one its live document already matches is skipped.
        `source_class` declares content that is not the writer's own (`derived`,
        `external` or `imported`). An entry's `expected_revision` stores it only over
        that live revision, and its `derived_from` names the documents it was built
        from, as `upsert` takes each.
        Returns {"written": [{source_uri, doc_id, chunks_created}, ...],
        "unchanged": [source_uri, ...], "outcomes": [...], "sources_linked": N}: one
        outcome per entry, in input order (`published`, `unchanged`, `conflict` or
        `refused`), and how many documents the `derived_from` lists of the entries
        written or rebuilt name. A result whose `ignored_args` names `replace` came from
        a server that added the entries without replacing. Raises `OlderReplicaError`
        when an entry sent `expected_revision` and the answer has no `outcomes`: the
        server dropped the guard. Raises `NotAppliedError` when an entry sent
        `derived_from` and the answer has no `sources_linked`: the server stored the
        entries without their sources."""
        payload = self._scope()
        payload["entries"] = entries
        if replace:
            payload["replace"] = True
        if source_class is not None:
            payload["source_class"] = source_class
        return await self._agent.transport.post(
            "/v1/knowledge.bulk_add",
            payload,
        )

    async def get(
        self,
        source_uri: str,
        *,
        include_superseded: bool = False,
        lines: tuple[int, int] | None = None,
        known_as_of: datetime | str | None = None,
        revision: int | None = None,
        include_hidden: bool = False,
        include_turns: bool = False,
        turns_cursor: str | None = None,
        draft: Literal["mine"] | None = None,
        draft_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Fetch a single document by source_uri. Returns None when missing, unless a
        live document replaces the address (a rename) or you hold an open draft there (a
        new document held for review): then the answer, with `found: False` and
        `replaced_by` naming that document as you may know of it, or `your_draft`.

        `lines=(start, end)` returns only those lines of the text (from 1, both
        included, at most 2,000) in `content`, and how many lines the text holds in
        `line_count`; `revision` and `content_sha256` stay the whole document's. Raises
        `NotAppliedError` when the server that answered does not know `lines`.

        `known_as_of` (a datetime with a zone, or ISO 8601 text with an offset) reads
        the document as it was recorded at that instant, and `revision` at that
        published revision. With either one the whole answer is returned, never None:
        `as_recorded` says whether it is the current text or an earlier ingestion's
        `passages`, and `history_coverage` what the read covers. The server refuses the
        two together, and either one with `include_superseded` or `lines`.

        `include_hidden` also returns the passages the original file hid (a person's
        token over HTTP only; anyone else gets a 403).

        A meeting or chat document answers `discussion`: its kind, item time, time
        precision and participants. `include_turns=True` adds a page of 200 turns to
        `discussion.turns` with `discussion.next_turns_cursor`; pass it back as
        `turns_cursor`. The server refuses `include_turns` or `turns_cursor` with
        `known_as_of` or `revision` (`PAST_TIME_UNSUPPORTED`: turns are read as the
        document is now) and with `lines` (turn ranges count the whole text), and
        `turns_cursor` without `include_turns`. Raises `NotAppliedError` when the server
        that answered does not know `include_turns`.

        `draft="mine"` also returns your open draft of the document with its text, in the
        answer's `draft`. `draft_id` (36 characters, from the answer's `your_draft` or
        `drafts`, or from `list`) returns that draft with its text to a writer of the
        namespace or its author; an id that names no draft you may read answers
        `draft: None`. A draft of a deleted or a new document comes in an answer with
        `found: False`. A read with `known_as_of` or `revision` serves no draft. Raises
        `NotAppliedError` when the server that answered knows neither field."""
        payload = self._scope()
        payload["source_uri"] = source_uri
        payload["include_superseded"] = include_superseded
        if lines is not None:
            payload["lines"] = {"start": lines[0], "end": lines[1]}
        if known_as_of is not None:
            payload["known_as_of"] = (
                known_as_of.isoformat() if isinstance(known_as_of, datetime) else known_as_of
            )
        if revision is not None:
            payload["revision"] = revision
        if include_hidden:
            payload["include_hidden"] = True
        if include_turns:
            payload["include_turns"] = True
        if turns_cursor is not None:
            payload["turns_cursor"] = turns_cursor
        if draft is not None:
            payload["draft"] = draft
        if draft_id is not None:
            payload["draft_id"] = draft_id
        result = await self._agent.transport.post("/v1/knowledge.get", payload)
        at_a_time = known_as_of is not None or revision is not None
        drafting = (result.get("your_draft") or {}).get("state") == "open"
        answers = at_a_time or result.get("replaced_by") or result.get("draft") or drafting
        if not result.get("found") and not answers:
            return None
        return result

    async def synthesize(
        self,
        source_uris: list[str] | None,
        task: str,
        *,
        datasets: list[dict[str, Any]] | None = None,
        window_chars: int = 24000,
        max_answer_chars: int = 8000,
        max_windows: int = 64,
        user_id: str | None = None,
        include_turns: bool = False,
    ) -> dict[str, Any]:
        """Complete `task` over whole documents by map-reduce and, with `datasets`
        (each `{"source_uri", "dataset_id", "alias"}`, as knowledge.query takes them),
        a calculation over every row of them; `source_uris` may be None when datasets
        are named. Returns `{"answer", "windows", "chunks_read", "documents",
        "reduce_rounds", "citations", "cited_chunks", "unsupported_citations",
        "truncated", "abstain", "abstain_reason", "clarification", "calculations",
        "model"}`. A cited chunk of a meeting or chat names its first and last turns in
        `cited_chunks[i].discussion`, their char ranges in the document's text;
        `include_turns=True` lists every cited turn of a meeting or chat chunk in
        `cited_chunks[i].discussion`, up to 20. Raises `NotAppliedError` when the server
        that answered does not know `include_turns`."""
        body: dict[str, Any] = {
            "org": self._agent.org,
            "namespace": self._agent.namespace,
            "user_id": user_id or self._agent.SENTINEL,
            "source_uris": list(source_uris or []),
            "task": task,
            "window_chars": window_chars,
            "max_answer_chars": max_answer_chars,
            "max_windows": max_windows,
        }
        if datasets:  # only when named, so an older server names nothing as ignored
            body["datasets"] = list(datasets)
        if include_turns:
            body["include_turns"] = True
        return await self._agent.transport.post("/v1/knowledge.synthesize", body)

    async def outline(
        self,
        source_uri: str,
        *,
        section_path: list[str] | None = None,
        include_children: bool = True,
    ) -> dict[str, Any]:
        """A document's table of contents from its chunks' section metadata,
        and, when `section_path` is given, that section's assembled text."""
        payload: dict[str, Any] = {
            **self._scope(),
            "source_uri": source_uri,
            "section_path": list(section_path or []),
            "include_children": include_children,
        }
        return await self._agent.transport.post("/v1/knowledge.outline", payload)

    async def upload(self, data: bytes, filename: str, *, content_type: str = "") -> dict[str, Any]:
        """Store a file's bytes for `ingest`, checked against their sha256 on the
        server. The format comes from `filename` (else `content_type`). Returns
        `{"upload_id", "namespace", "sha256", "size", "filename", "format",
        "expires_at"}`."""
        params = {
            **self._file_scope(),
            "filename": filename,
            "content_type": content_type,
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        return await self._agent.transport.request_json(
            "POST", "/v1/knowledge.upload", params=params, content=data
        )

    async def ingest(
        self,
        upload_id: str,
        *,
        source_uri: str,
        title: str = "",
        description: str = "",
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        expected_revision: int | None = None,
        allow_partial: bool = False,
        options: dict[str, str] | None = None,
        source_link: str | None = None,
        source_modified_at: str | None = None,
        source_class: str | None = None,
    ) -> dict[str, Any]:
        """Extract an uploaded file and publish it as the next revision of
        `source_uri`, as a job: returns `{"ingestion_id", "state", "source_uri",
        "namespace"}`; `ingest_status` or `wait_for_ingest` follow it. `options`
        holds `format`, `encoding` or `sql_dialect` when the file cannot say.
        `source_link` is an https link to where the file came from and
        `source_modified_at` when its source last changed, ISO 8601 with an offset;
        `source_class` declares content that is not the writer's own (`derived`,
        `external` or `imported`)."""
        payload: dict[str, Any] = self._scope()
        payload.update(
            {
                "upload_id": upload_id,
                "source_uri": source_uri,
                "title": title,
                "description": description,
                "tags": tags or [],
                "metadata": metadata or {},
                "expected_revision": expected_revision,
                "allow_partial": allow_partial,
                "options": options or {},
            }
        )
        payload.update(_source_fields(source_link, source_modified_at))
        if source_class is not None:
            payload["source_class"] = source_class
        return await self._agent.transport.post("/v1/knowledge.ingest", payload)

    async def ingest_status(self, ingestion_id: str) -> dict[str, Any]:
        """A job's state, stage, coverage, failure and published revision."""
        payload = {**self._scope(), "ingestion_id": ingestion_id}
        return await self._agent.transport.post("/v1/knowledge.ingest_status", payload)

    async def ingest_cancel(self, ingestion_id: str) -> dict[str, Any]:
        """Stop a job before it publishes; a published revision stays published."""
        payload = {**self._scope(), "ingestion_id": ingestion_id}
        return await self._agent.transport.post("/v1/knowledge.ingest_cancel", payload)

    async def wait_for_ingest(
        self, ingestion_id: str, *, timeout_s: float = 600.0, poll_s: float = 1.0
    ) -> dict[str, Any]:
        """`ingest_status` once the job ends (ready, partial, failed or cancelled).
        Raises TimeoutError, the job still running, after `timeout_s`."""
        deadline = time.monotonic() + timeout_s
        while True:
            status = await self.ingest_status(ingestion_id)
            if not status.get("found") or status.get("state") in INGEST_DONE:
                return status
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"ingestion {ingestion_id} is still {status.get('state')} "
                    f"after {timeout_s:g}s; knowledge.ingest_status follows it"
                )
            await asyncio.sleep(poll_s)

    async def ingest_file(
        self,
        path: str | Path,
        *,
        source_uri: str = "",
        wait: bool = True,
        timeout_s: float = 600.0,
        **ingest_args: Any,
    ) -> dict[str, Any]:
        """Upload a local file and ingest it, named as the ingest CLI names it:
        `source_uri` defaults to its `file://` path and `title` to its name less
        the extension, or for a `.transcript.json` file to the file's own `title`,
        else its name. With `wait`, returns the job's final `ingest_status`;
        without, the `ingest` answer. `ingest_args` are `ingest`'s keywords,
        `source_link`, `source_modified_at` and `source_class` among them."""
        file = Path(path)
        # Read off the event loop: a large file must not stall the agent's other calls.
        data = await asyncio.to_thread(file.read_bytes)
        source_uri = source_uri or f"file://{await asyncio.to_thread(file.resolve)}"
        ingest_args.setdefault("title", _default_title(file.name))
        up = await self.upload(data, file.name)
        job = await self.ingest(up["upload_id"], source_uri=source_uri, **ingest_args)
        if not wait:
            return job
        return await self.wait_for_ingest(job["ingestion_id"], timeout_s=timeout_s)

    async def download(self, source_uri: str) -> bytes:
        """The document as uploaded, or its stored text as Markdown when no
        original file was kept."""
        resp = await self._agent.transport.request(
            "GET", "/v1/knowledge.download", params={**self._file_scope(), "source_uri": source_uri}
        )
        return resp.content

    async def list(
        self,
        *,
        tags: list[str] | None = None,
        tags_every: bool = False,
        include_superseded: bool = False,
        limit: int = 50,
        cursor: str | None = None,
        namespaces: list[str] | None = None,
        uri_prefix: list[str] | None = None,
        fields: list[str] | None = None,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        order: Literal["ingested", "recent", "stale_since"] = "ingested",
        delimiter: Literal["/"] | None = None,
        tags_none: list[str] | None = None,
        stale: bool = False,
        repo: str = "",
        cause: Literal["code", "source", "decision"] | None = None,
        rests_on: str = "",
        mine: bool = False,
        holds_hidden_text: bool = False,
        hidden_not_checked: bool = False,
        exclude_replaced: bool = False,
        has_open_draft: bool = False,
        my_drafts: bool = False,
        protected: bool = False,
        deleted_only: bool = False,
    ) -> dict[str, Any]:
        """Paginated listing of this namespace's documents, or several namespaces' as one.

        Returns {"rows": [...], "next_cursor": str | None, "checked": [...],
        "mine_note": str}; each row names its namespace. Walk pages by threading
        next_cursor back in, with the same `order`: the default lists newest first by
        write time, and `order="recent"` by the document's date (the one `since`
        compares). A server that does not know `order` names it in the answer's
        `ignored_args` and lists by write time. `namespaces`
        lists those too (each must be readable). `tags` matches any one of them,
        in any case; `tags_every=True` needs every one. `uri_prefix` keeps the
        documents whose `source_uri` starts with one of them (up to 8), and
        `fields` names the row fields to return. `since` and `until` keep the
        documents dated inside them, both inclusive (a datetime with a zone, or ISO
        8601 text with an offset): a document's date is its `source_modified_at`,
        or its write time when it has none. `tags_none` leaves out a document
        carrying any one of them, as written (up to 8); a server that does not
        know it names it in the answer's `ignored_args` and leaves none out.

        `delimiter="/"` lists one folder, the one `uri_prefix` (none lists the top), in
        path order: `rows` holds the documents directly under it and `prefixes` each
        next segment as {"namespace", "prefix", "documents"}, `limit` counting both. It
        does not combine with `order`, `stale`, `mine` or the hidden-text filters.

        `stale=True` keeps the documents with a section that may be stale (its code
        changed, moved or went, a document it was built from changed, or a decision it
        rests on changed); with it, `cause` (`code`, `source` or `decision`) keeps only
        those whose open mark has that cause, and `order="stale_since"` lists the oldest
        open mark first, and a page can then hold fewer rows than `limit` while a cursor
        follows. `repo` (a repository's id, owner/name or code namespace; only with
        `stale`) lists that repository's stale sections in every namespace you can read,
        in place of `namespaces`. `rests_on` keeps the documents that rest on one
        decision: `decision:<16 hex>` in the list's one namespace, or
        `<namespace>/decision:<16 hex>`. `mine=True` keeps the documents you are
        responsible for under stewardship; when none is,
        `mine_note` says why. Every row carries its `text_owner` (where its text is
        changed) and open `marks`, and with `stale` or `mine` its `steward` and
        `responsible`. `checked` holds the check state of each repository the rows name
        and, with `stale`, of each one the namespaces' documents describe that you can
        read, or of `repo`: answered with no rows too, so an empty list never reads as
        nothing stale.

        `holds_hidden_text=True` keeps the documents holding text their original hid
        (white text, hidden runs, invisible PDF text); `hidden_not_checked=True` the DOCX,
        HTML and PDF documents whose latest extraction did not check for it.
        `exclude_replaced=True` leaves out the documents a live document replaces (a
        row of one carries `replaced_by` otherwise). `has_open_draft=True` keeps the
        documents with an open draft (in the namespaces you write) and `my_drafts=True`
        those you hold a draft of from the last 30 days; either answers the drafts in
        `drafts`, and neither combines with `delimiter`. `protected=True` keeps the
        protected documents: those a person protected one by one and those under a
        protected prefix; it does not combine with `delimiter`.

        `deleted_only=True` lists this namespace's deleted documents a restore can still
        bring back, newest deletion first; with `uri_prefix`, `limit`, `cursor` and
        `fields` only. Each row adds `deleted_at`, `deleted_reason` (`person`, `moved`,
        `excluded`, `source_retired`, `store_retired`, `copy_expired`, or ''),
        `deleted_source`, `deleted_by` and the decisions a restore brings back
        (`decisions_retired`, `decisions_restorable`, `decisions_restorable_until`,
        `decisions_restorable_ids`). An `excluded` document is let back in through
        `knowledge.source.exclude` `remove`, not restored.

        Raises `NotAppliedError` when the server that answered does not know `delimiter`,
        `stale`, `repo`, `cause`, `rests_on`, `mine`, `holds_hidden_text`,
        `hidden_not_checked`, `exclude_replaced`, `has_open_draft`, `my_drafts`,
        `protected` or `deleted_only`."""
        payload = self._scope()
        payload.update(
            {
                "tags": tags or [],
                "include_superseded": include_superseded,
                "limit": limit,
            }
        )
        if tags_every:
            payload["tags_every"] = True
        if cursor is not None:
            payload["cursor"] = cursor
        if namespaces:
            payload["namespaces"] = namespaces
        if uri_prefix:
            payload["uri_prefix"] = list(uri_prefix)
        if fields:
            payload["fields"] = list(fields)
        if order != "ingested":
            payload["order"] = order
        if delimiter is not None:
            payload["delimiter"] = delimiter
        if tags_none:
            payload["tags_none"] = list(tags_none)
        if stale:
            payload["stale"] = True
        if repo:
            payload["repo"] = repo
        if cause is not None:
            payload["cause"] = cause
        if rests_on:
            payload["rests_on"] = rests_on
        if mine:
            payload["mine"] = True
        if holds_hidden_text:
            payload["holds_hidden_text"] = True
        if hidden_not_checked:
            payload["hidden_not_checked"] = True
        if exclude_replaced:
            payload["exclude_replaced"] = True
        if has_open_draft:
            payload["has_open_draft"] = True
        if my_drafts:
            payload["my_drafts"] = True
        if protected:
            payload["protected"] = True
        if deleted_only:
            payload["deleted_only"] = True
        payload.update(_date_range(since, until))
        return await self._agent.transport.post("/v1/knowledge.list", payload)

    async def grep(
        self,
        pattern: str,
        *,
        mode: Literal["literal", "regex"] = "literal",
        uri_prefix: builtins.list[str] | None = None,
        namespaces: builtins.list[str] | None = None,
        ignore_case: bool = False,
        context: int = 0,
        limit: int = 100,
        cursor: str | None = None,
        include_hidden: bool = False,
    ) -> dict[str, Any]:
        """One page of the lines of this namespace's documents that hold `pattern`, a
        literal string, or an RE2 regular expression with `mode="regex"`.

        Returns {"lines": [...], "truncated": bool, "scanned_documents": int,
        "next_cursor": str | None}; each line is {"namespace", "source_uri", "line",
        "text", "context_before", "context_after", "hidden"}, in path order, then line
        order; `hidden` names why the original hid the passage the line lies in.
        `uri_prefix` keeps the documents whose `source_uri` starts with one of them (up
        to 8), `namespaces` greps those too (each must be readable), `ignore_case`
        matches regardless of case and `context` adds up to 3 lines around each match.
        While `truncated` is true, send `next_cursor` back as `cursor` with the same
        pattern, mode, ignore_case, uri_prefix, namespaces and include_hidden: an empty
        page can still be truncated. `include_hidden` also greps the passages the
        original file hid (a person's token over HTTP only; anyone else gets a 403). A
        server without the op answers `NotFound`."""
        payload = self._scope()
        payload["pattern"] = pattern
        if mode != "literal":
            payload["mode"] = mode
        if uri_prefix:
            payload["uri_prefix"] = list(uri_prefix)
        if namespaces:
            payload["namespaces"] = list(namespaces)
        if ignore_case:
            payload["ignore_case"] = True
        if context:
            payload["context"] = context
        if limit != 100:
            payload["limit"] = limit
        if cursor is not None:
            payload["cursor"] = cursor
        if include_hidden:
            payload["include_hidden"] = True
        return await self._agent.transport.post("/v1/knowledge.grep", payload)

    async def delete(
        self,
        source_uri: str,
        *,
        expected_revision: int | None = None,
    ) -> dict[str, Any]:
        """Soft-delete a document by source_uri.

        Tombstones live chunks; searches stop returning them immediately.
        Idempotent — calling on an already-deleted document is a no-op
        and returns `deleted=False, chunks_tombstoned=0`. `expected_revision`
        deletes only that live revision; another one answers `outcome: conflict`
        and is kept. Raises `OlderReplicaError` when the server that answered did
        not check `expected_revision`."""
        payload = self._scope()
        payload["source_uri"] = source_uri
        payload.update(_guard(expected_revision))
        return await self._agent.transport.post("/v1/knowledge.delete", payload)

    async def restore(
        self,
        source_uri: str,
        *,
        if_revision: int | None = None,
    ) -> dict[str, Any]:
        """Undo a `delete` or `bulk_delete`: the deleted revision and its chunks are
        live again.

        Answers `restored`, or why not in `reason`: `not_found`, `live` (nothing
        to restore), `revision_mismatch`, `not_restorable` (no delete retired it,
        or an erasure reached it), `expired` (the delete is past the 89-day
        window), `purged` (deleted for good for privacy; `purge_cause` says why and
        `purged_at` when). `original` says whether the stored original downloads
        again. `if_revision` restores only that deleted revision."""
        payload = self._scope()
        payload["source_uri"] = source_uri
        if if_revision is not None:
            payload["if_revision"] = if_revision
        return await self._agent.transport.post("/v1/knowledge.restore", payload)

    async def search(
        self,
        query: str,
        *,
        tags: builtins.list[str] | None = None,
        since_seconds: int | None = None,
        top_k: int = 5,
        uri_prefix: builtins.list[str] | None = None,
        tags_every: bool = False,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        order: Literal["relevance", "recent"] = "relevance",
        cursor: str | None = None,
        match: Literal["any", "all"] = "any",
        contains: str | None = None,
        include_hidden: bool = False,
        include_turns: bool = False,
        **extra: Any,
    ) -> builtins.list[SearchHit]:
        """`uri_prefix` scopes the search to documents whose
        source_uri starts with one of the prefixes (a
        primary-key range, not a post-filter). `tags` keeps the chunks carrying
        any one of them, exact case; `tags_every=True` needs every one.
        `since_seconds` reads the time Loom wrote a chunk; `since` and `until`
        keep the documents dated inside them, both inclusive (a datetime with a
        zone, or ISO 8601 text with an offset): a document's date is its
        `source_modified_at`, or its write time when it has none.
        `order="recent"` returns the documents that hold a word of the query,
        newest first by that date, one hit per document; it is sent with
        `search_mode="lexical"`, the one mode it is served in, unless the call
        names another, and its hits carry no score. `cursor` reads
        the page after the one that answered it (`search_page` returns each
        page with its cursor). `match="all"` keeps the chunks that hold every
        word of the query, and `contains` those whose text holds that exact
        string in any case (an error code, an id, a quoted line); with
        `order="recent"` and `contains` the query may be empty. `include_hidden`
        also searches the text the original file hid, each such hit naming why in
        `hidden` (a person's token over HTTP only; anyone else gets a 403). A hit of a
        meeting or chat carries `discussion`, its first and last cited turns;
        `include_turns=True` lists every cited turn, up to 20, and raises
        `NotAppliedError` when the server that answered does not know it. `**extra`
        rides the body as-is: any field the server accepts is reachable without an
        SDK release; `loom.ops.KnowledgeSearchInput` names them.

        Returns the stored hits only: `search_page(..., order="relevance")` with
        the same arguments returns the rest of the answer."""
        page = await self.search_page(
            query,
            tags=tags,
            since_seconds=since_seconds,
            top_k=top_k,
            uri_prefix=uri_prefix,
            tags_every=tags_every,
            since=since,
            until=until,
            order=order,
            cursor=cursor,
            match=match,
            contains=contains,
            include_hidden=include_hidden,
            include_turns=include_turns,
            **extra,
        )
        return page.hits

    async def search_page(
        self,
        query: str,
        *,
        tags: builtins.list[str] | None = None,
        since_seconds: int | None = None,
        top_k: int = 5,
        uri_prefix: builtins.list[str] | None = None,
        tags_every: bool = False,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        order: Literal["relevance", "recent"] = "recent",
        cursor: str | None = None,
        match: Literal["any", "all"] = "any",
        contains: str | None = None,
        include_hidden: bool = False,
        include_turns: bool = False,
        **extra: Any,
    ) -> SearchPage:
        """One page of `search` with the cursor of the next: pass `next_cursor` back as
        `cursor`, with the same query and filters, until it is None. Only a search with
        `order="recent"` (the default here) is paged, and it is sent with
        `search_mode="lexical"`, the one mode that order is served in, unless the call
        names another; a page can hold fewer than `top_k` hits and still have a
        `next_cursor`.

        Raise `LoomError` when the server does not know `cursor`: it answered the
        first page again, so reading on would repeat it. Also when it does not know
        `match` or `contains`: its answer is not filtered by them."""
        payload: dict[str, Any] = self._scope()
        payload.update({"query": query, "tags": tags or [], "top_k": top_k})
        if since_seconds is not None:
            payload["since_seconds"] = since_seconds
        if uri_prefix:
            payload["uri_prefix"] = list(uri_prefix)
        if tags_every:
            payload["tags_every"] = True
        payload.update(_date_range(since, until))
        if order != "relevance":
            payload["order"] = order
        if cursor is not None:
            payload["cursor"] = cursor
        if match != "any":
            payload["match"] = match
        if contains is not None:
            payload["contains"] = contains
        if include_hidden:
            payload["include_hidden"] = True
        if include_turns:
            payload["include_turns"] = True
        payload.update(extra)
        if order == "recent":
            # The one mode an order by date is served in; the server's default is hybrid.
            payload.setdefault("search_mode", "lexical")
        result = await self._agent.transport.post("/v1/knowledge.search", payload)
        if "cursor" in payload and "cursor" in (result.get("ignored_args") or ()):
            raise LoomError(
                "this server does not page knowledge.search: it answered the first page again"
            )
        unfiltered = [
            name
            for name in ("match", "contains")
            if name in payload and name in (result.get("ignored_args") or ())
        ]
        if unfiltered:
            raise LoomError(
                f"this server does not filter knowledge.search by {' or '.join(unfiltered)}: "
                "its answer holds chunks the request left out"
            )
        return SearchPage(
            hits=[_hit(r) for r in result.get("results", [])],
            next_cursor=result.get("next_cursor"),
            live=result.get("live"),
            coverage=result.get("coverage"),
            vector_methods=tuple(str(x) for x in (result.get("vector_methods") or ())),
            lexical_methods=tuple(str(x) for x in (result.get("lexical_methods") or ())),
            degraded=tuple(str(x) for x in (result.get("degraded") or ())),
            code_note=str(result.get("code_note") or ""),
            raw=result,
        )
