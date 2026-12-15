"""Every chunk a read serves from a meeting names its turns, on the real schema: a
Zoom-shaped transcript written through the sync's discussion write and a plain document
beside it; `knowledge.search` serves the transcript's hit with the first and last turns
its chunk covers (every one with `include_turns`, the sentence window's with
`narrow_spans`) and the plain document's with none; `context.pack` prints who said a
passage and when, and lists the same turns; `knowledge.citations.check` names the turn a
found quote stands in; `search.query`'s knowledge hits carry the same `discussion`.

A defect these fail on: a hit whose ranges are counted in the document's text instead of
the hit's content, a turn map read at another revision than the chunk's, a chunk with no
recorded start taken to start the document, a quote placed in the compared text instead
of the raw one, and a read path that serves a meeting's chunk with no `discussion`.

Skips without LOOM_BASE_URL and LOOM_CH_HOST.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx

from server.knowledge.app import discussion_writes
from server.knowledge.app.source_sync_recording import listing_meta
from server.knowledge.domain.discussion import DiscussionItem, Participant
from server.knowledge.domain.sources import SYNC_WORKER_ACTOR, KnowledgeSource
from server.knowledge.domain.transcripts import Entry, recording_turn_map
from server.knowledge.store import documents
from server.memory.domain.provenance import pipeline_actor
from tests.integration._in_process import run
from tests.integration._resources import unique_org

START = datetime(2026, 11, 3, 14, 0, tzinfo=UTC)
LINES = (
    ("Ana Ruiz", "Welcome everyone, the agenda is the launch plan and the cache."),
    ("Ben", "We should drop the zeppelin session cache before the launch."),
    ("Ana Ruiz", "Agreed, the zeppelin cache costs more than it saves."),
    ("Ben", "Then we ship on Tuesday after one more review pass."),
    ("Cy", "I will book the review for Monday morning."),
)
QUOTE = "drop the zeppelin session cache"


def _entries() -> list[Entry]:
    """One line every 12 seconds."""
    return [
        Entry(12.0 * n, 12.0 * n + 10.0, speaker, text) for n, (speaker, text) in enumerate(LINES)
    ]


async def _write_meeting(org: str, ns: str) -> tuple[str, int]:
    """Write the transcript as a recording source's sync pass does: its address and the
    revision it landed as."""
    meeting = uuid.uuid4().hex[:10]
    f = {
        "id": f"rec-{meeting}",
        "name": f"Launch sync {meeting}",
        "modifiedTime": "2026-11-03T14:00:00Z",
        "uri": f"https://api.zoom.us/v2/meetings/{meeting}/recordings",
        "meeting_id": meeting,
    }
    text, tm = recording_turn_map(
        _entries(),
        recording_start=START,
        item_time=START,
        participants=(Participant("Ana Ruiz", "ana@acme.com", "zoom-user-1"),),
    )
    src = KnowledgeSource(
        org=org, namespace=ns, name="calls", kind="recording", source_id=str(uuid.uuid4())
    )
    with pipeline_actor(SYNC_WORKER_ACTOR):
        item = DiscussionItem(listing_meta(f), f["name"], text, tm, {})
        assert await discussion_writes.write_item(src, f, item, ingested_format="transcript")
    doc = await documents.get_one(org, ns, f["uri"])
    assert doc is not None
    return doc.source_uri, doc.revision


def _post(url: str, token: str, op: str, body: dict[str, Any]) -> dict[str, Any]:
    r = httpx.post(
        f"{url}/v1/{op}", json=body, headers={"Authorization": f"Bearer {token}"}, timeout=120
    )
    assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:300]}"
    return r.json()


def _hits(url: str, token: str, at: dict[str, Any], **extra: Any) -> dict[str, dict[str, Any]]:
    body = {**at, "query": "zeppelin session cache", "top_k": 10, **extra}
    return {h["source_uri"]: h for h in _post(url, token, "knowledge.search", body)["results"]}


def test_a_meeting_hit_names_its_turns_on_every_read(
    control_plane_url: str, mint_test_token: Callable[..., str]
) -> None:
    org, ns = unique_org("turn-hits"), f"th-{uuid.uuid4().hex[:8]}"
    uri, revision = run(lambda: _write_meeting(org, ns))
    at = {"org": org, "namespace": ns}
    token = mint_test_token(org=org, namespaces=[ns], roles=["writer"], subject="wes")
    plain = {"source_uri": "notes/cache.md", "title": "Cache notes"}
    body = {**plain, "content": "The zeppelin session cache is kept for one more quarter."}
    _post(control_plane_url, token, "knowledge.add", {**at, **body})

    hits = _hits(control_plane_url, token, at)
    assert hits["notes/cache.md"]["discussion"] is None
    hit = hits[uri]
    said = hit["discussion"]
    assert (said["kind"], said["time_precision"]) == ("meeting", "turn")
    assert hit["revision"] == revision
    # the first and last turns the chunk covers, their ranges in the hit's content
    first, last = said["turns"][0], said["turns"][-1]
    assert hit["content"][first["char_start"] : first["char_end"]].startswith("Ana Ruiz")
    assert said["turn_count"] == len(LINES) and len(said["turns"]) == 2
    assert said["speakers"] == ["Ana Ruiz", "Ben", "Cy"]
    assert last["speaker"] == "Cy" and last["offset_start_ms"] == 48_000
    assert said["offset_text"] == "0:00 into the recording"
    assert datetime.fromisoformat(first["said_at"]) == START

    every = _hits(control_plane_url, token, at, include_turns=True)[uri]["discussion"]
    assert [t["turn_id"] for t in every["turns"]] == [1, 2, 3, 4, 5]
    assert not every["turns_truncated"]

    narrowed = _hits(control_plane_url, token, at, narrow_spans=True)[uri]
    spoken = narrowed["discussion"]["turns"]
    window = narrowed["content"][narrowed["span_start"] : narrowed["span_end"]]
    assert spoken and all(t["speaker"] in {"Ben", "Ana Ruiz"} for t in spoken), window

    # the pack prints who said the passage and when, and lists the same turns
    pack = _post(
        control_plane_url,
        token,
        "context.pack",
        {**at, "agent": "a", "query": "zeppelin session cache", "include_knowledge": True},
    )
    [entry] = [d for d in pack["discussion"] if uri in d["citation"]]
    assert entry["discussion"]["speakers"] == said["speakers"]
    assert " speaker=Ana%20Ruiz,Ben,Cy at=14:00Z offset=0:00" in pack["rendered"]

    # a found quote names the turn it stands in, its range in the document's text
    check = {
        "citations": [{"ref": {"key": uri, "version": revision}, "quote": QUOTE}],
        "include_turns": True,
    }
    [answer] = _post(control_plane_url, token, "knowledge.citations.check", {**at, **check})[
        "citations"
    ]
    assert answer["verdict"] == "found"
    [turn] = answer["discussion"]["turns"]
    assert (turn["turn_id"], turn["speaker"], turn["offset_start_ms"]) == (2, "Ben", 12_000)

    # the unified search's knowledge hits carry the same field
    query = {"query": "drop the zeppelin session cache", "top_k": 10}
    found = _post(control_plane_url, token, "search.query", {**at, **query})
    served = {h["source_uri"]: h for h in found["knowledge"]["results"]}
    assert served[uri]["discussion"]["speakers"] == said["speakers"]
