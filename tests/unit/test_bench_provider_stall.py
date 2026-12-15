"""bench/provider_stall.py without a Loom server: the row checker holds a stalled answer to
its bound, its `degraded` entry and the reference list, the stub sorts each provider call
by the prompt the server sends and times how long a caller waits on a stall, and `compare`
finds a list that moved between two runs of one build under the two authorities."""

from __future__ import annotations

import dataclasses
import json
import math
from pathlib import Path
from typing import Any

import httpx
import pytest

import bench.provider_stall as ps
from bench import _http
from server.memory.app.extract import with_strict_examples_preamble
from server.memory.domain.search_prompts import (
    _HYDE_PROMPT,
    _LLM_TRIPLE_PROMPT,
    _VERB_SYNONYM_PROMPT,
)
from server.memory.domain.set_expansion import collective_phrases

ROWS = {row.name: row for row in ps.contract()}
HYDE = ROWS["hyde"]


def _answer(**kw: Any) -> ps.Answer:
    fields: dict[str, Any] = {
        "query": "Where does Lena Okafor teach?",
        "status": 200,
        "elapsed_s": 6.2,
        "calls": [("hyde", "stall"), ("query", "answer")],
        "held_s": [6.02],
        "degraded": ["memory.search: hyde_dropped (TimeoutError)"],
        "keys": ["people/lena/job", "people/maria/sister"],
    }
    return ps.Answer(**(fields | kw))


def test_a_stalled_answer_without_its_degraded_entry_fails_the_row() -> None:
    reference = [_answer(calls=[], held_s=[], degraded=[], elapsed_s=0.1)]
    assert ps.check_row(HYDE, [_answer()], reference, slack_s=2.0) == []
    problems = ps.check_row(HYDE, [_answer(degraded=[])], reference, slack_s=2.0)
    assert problems == [
        "'Where does Lena Okafor teach?' names no 'memory.search: hyde_dropped' in degraded []"
    ]
    # Another leg's entry is not the row's.
    other = _answer(degraded=["llm: judge_skipped (TimeoutError)"])
    assert ps.check_row(HYDE, [other], reference, slack_s=2.0)


def test_the_row_fails_a_late_unreached_or_moved_answer() -> None:
    reference = [_answer(calls=[], degraded=[])]
    late = ps.check_row(HYDE, [_answer(held_s=[8.5])], reference, slack_s=1.0)
    assert late == ["'Where does Lena Okafor teach?' waited 8.50s on a call, bound 6.0s"]
    unreached = ps.check_row(HYDE, [_answer(calls=[("query", "answer")])], reference, slack_s=2.0)
    assert unreached == ["'Where does Lena Okafor teach?' never reached the hyde call"]
    moved = ps.check_row(HYDE, [_answer(keys=["people/maria/sister"])], reference, slack_s=2.0)
    assert len(moved) == 1 and "the reference" in moved[0]
    assert ps.check_row(HYDE, [_answer()], [], slack_s=2.0) == [
        "'Where does Lena Okafor teach?' has no reference answer"
    ]


def test_a_second_stalled_call_fails_the_row() -> None:
    """HyDE spends the wait and the budget refuses the judge: an answer that also waited on
    a stalled judge ran two bounded calls one after the other."""
    row = ROWS["every_llm_call"]
    query = row.queries[0]
    reference = [_answer(query=query, calls=[("hyde", "nothing")], held_s=[], degraded=[])]
    hyde_only = _answer(query=query)
    assert ps.check_row(row, [hyde_only], reference, slack_s=1.0) == []
    serial = _answer(
        query=query,
        calls=[("hyde", "stall"), ("judge", "stall"), ("intent", "stall")],
        held_s=[6.0, 6.0, 6.0],
        elapsed_s=18.4,
    )
    assert ps.check_row(row, [serial], reference, slack_s=1.0) == [
        f"{query!r} also waited on a stalled intent, judge call"
    ]


def test_a_reference_that_lost_the_leg_too_fails_the_row() -> None:
    row = ROWS["triples"]
    query = row.queries[0]
    stalled = _answer(
        query=query,
        calls=[("triples", "stall"), ("query", "answer")],
        held_s=[3.0],
        degraded=["llm: query_entities_dropped (TimeoutError)"],
    )
    clean = _answer(query=query, calls=[("triples", "nothing")], held_s=[], degraded=[])
    assert ps.check_row(row, [stalled], [clean], slack_s=1.0) == []
    also_dropped = dataclasses.replace(clean, degraded=stalled.degraded)
    assert ps.check_row(row, [stalled], [also_dropped], slack_s=1.0) == [
        f"{query!r} has a reference that names 'llm: query_entities_dropped' too"
    ]
    unreached = dataclasses.replace(clean, calls=[("query", "answer")])
    assert ps.check_row(row, [stalled], [unreached], slack_s=1.0) == [
        f"{query!r} has a reference that never made the triples call"
    ]


def test_a_refused_write_must_blame_its_dependency_and_leave_nothing() -> None:
    """INTERNAL_ERROR is the server's answer to an unhandled exception: a crash, not a
    refusal."""
    row = ROWS["set_embed_stall"]
    refused = ps.Answer(
        query=row.queries[0],
        status=503,
        elapsed_s=60.2,
        calls=[("embed", "stall")] * 3,
        held_s=[20.0] * 3,
        error_code="EMBED_TIMEOUT",
        error_category="dependency",
    )
    assert ps.check_row(row, [refused], [], slack_s=2.0) == []
    for broken in (
        dataclasses.replace(refused, written=True),
        dataclasses.replace(refused, status=200, error_code="", error_category=""),
        dataclasses.replace(
            refused, status=500, error_code="INTERNAL_ERROR", error_category="internal"
        ),
        dataclasses.replace(refused, written=None),  # its key never read back
    ):
        assert ps.check_row(row, [broken], [], slack_s=2.0), broken
    store = dataclasses.replace(refused, error_code="BACKEND_UNAVAILABLE")
    assert ps.check_row(row, [store], [], slack_s=2.0) == [
        f"{row.queries[0]!r} was refused by the store on every try"
    ]


def test_an_error_row_needs_its_code() -> None:
    row = ROWS["query_embed"]
    timed_out = ps.Answer(
        query=row.queries[0],
        status=503,
        elapsed_s=5.1,
        calls=[("query", "stall"), ("query", "stall")],
        held_s=[2.51, 2.5],
        error_code="EMBED_TIMEOUT",
    )
    assert ps.check_row(row, [timed_out], [], slack_s=2.0) == []
    internal = dataclasses.replace(timed_out, status=500, error_code="INTERNAL_ERROR")
    assert ps.check_row(row, [internal], [], slack_s=2.0)


def test_a_refused_row_holds_on_a_dependency_error_that_wrote_nothing() -> None:
    """A set whose embed fails and an ask whose synthesis fails answer the provider's 503;
    a 500 is a crash's answer, and a written row or an unreached call fails too."""
    for name in ("ask_synthesis_fail", "set_embed_fail", "set_embed_stall"):
        row = ROWS[name]
        refused = ps.Answer(
            query=row.queries[0],
            status=503,
            elapsed_s=0.2,
            calls=[(row.stalled, row.stall[row.stalled])] * 3,
            error_code="PROVIDER_UNAVAILABLE",
            error_category="dependency",
        )
        assert ps.check_row(row, [refused], [], slack_s=1.0) == [], name
        for broken in (
            dataclasses.replace(refused, written=True),
            dataclasses.replace(refused, calls=[]),  # never reached the failing call
            dataclasses.replace(refused, status=200, error_code="", error_category=""),
            dataclasses.replace(
                refused, status=500, error_code="INTERNAL_ERROR", error_category="internal"
            ),
        ):
            assert ps.check_row(row, [broken], [], slack_s=1.0), (name, broken)


def test_the_ask_drops_a_stalled_knowledge_read_within_the_bound() -> None:
    row = ROWS["ask_knowledge_embed"]
    query = row.queries[0]
    reference = [_answer(query=query, calls=[("query", "nothing")], held_s=[], degraded=[])]
    bounded = _answer(
        query=query,
        elapsed_s=5.1,
        calls=[("query", "stall")] * 2,
        held_s=[2.5, 2.5],
        degraded=["memory.ask: knowledge_dropped (EMBED_TIMEOUT: did not answer)"],
    )
    assert ps.check_row(row, [bounded], reference, slack_s=1.0) == []
    unbounded = dataclasses.replace(bounded, held_s=[20.0] * 3)
    assert ps.check_row(row, [unbounded], reference, slack_s=1.0)
    # Bounded, but the ask refuses instead of answering without the knowledge read.
    timed_out = dataclasses.replace(bounded, status=503, error_code="EMBED_TIMEOUT")
    assert ps.check_row(row, [timed_out], reference, slack_s=1.0)


def test_the_summary_counts_the_rows_that_hold() -> None:
    unbounded = "'What did Priya Nair visit yesterday?' waited 20.00s on a call, bound 2.5s"
    results = [
        (row, [unbounded] if row.name == "ask_knowledge_embed" else []) for row in ps.contract()
    ]
    assert ps.summary(results) == "15 of 16 rows hold"


def test_every_row_stalls_its_call_and_keeps_its_own_texts() -> None:
    """The server caches per org and text: a row that shared a query or an instance phrase
    with an earlier row would meet the answer that row left, not the provider."""
    seen: set[str] = set()
    for row in ps.contract():
        action = row.stall.get(row.stalled)
        assert action in ("stall", "fail"), row.name
        assert (row.bound_s > 0) == (action == "stall"), row.name
        assert row.compared == bool(row.degraded), row.name
        texts = set(row.queries) | {p for q in row.queries for p in collective_phrases(q)}
        assert not seen & texts, row.name
        seen |= texts
    assert ps.WARM_UP not in seen


def test_the_stub_sorts_calls_by_the_prompt_the_server_sends() -> None:
    stub = ps.Stub(dim=8, stall_s=0.0, queries={"Who keeps Biscuit?"})
    stub.plan = {"synonyms": "stall", "embed": "nothing"}

    def chat(system: str, user: str = "q") -> tuple[int, dict[str, Any]]:
        messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]
        return stub.chat({"messages": messages})

    status, _ = chat(with_strict_examples_preamble(_VERB_SYNONYM_PROMPT))
    assert status == 503
    status, body = chat(_HYDE_PROMPT, "Question: Who keeps Biscuit?")
    assert status == 200 and body["choices"][0]["message"]["content"] == ""
    status, body = chat("Answer from the memories.")
    assert status == 200
    status, body = stub.embeddings({"input": ["Who keeps Biscuit?"]})
    assert status == 200 and body["data"][0]["embedding"] == ps.trigram_vector(
        "Who keeps Biscuit?", 8
    )
    status, body = stub.embeddings({"input": ["sister"]})
    assert body["data"][0]["embedding"] == [-1 / math.sqrt(8)] * 8  # opposite every row
    assert [(call.kind, call.action) for call in stub.since(0)] == [
        ("synonyms", "stall"),
        ("hyde", "answer"),
        ("other", "answer"),
        ("query", "answer"),
        ("embed", "nothing"),
    ]


def test_triples_answer_one_triple_and_nothing_answers_none() -> None:
    stub = ps.Stub(dim=8, stall_s=0.0, queries=set())
    system = with_strict_examples_preamble(_LLM_TRIPLE_PROMPT)
    user = "Who runs the Harbor Bakery?"
    body = {"messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]}
    _, answered = stub.chat(body)
    assert json.loads(answered["choices"][0]["message"]["content"])[0]["v"] == "runs"
    stub.plan = {"triples": "nothing"}
    _, nothing = stub.chat(body)
    assert nothing["choices"][0]["message"]["content"] == "[]"


def test_compare_finds_a_list_that_moved_between_two_runs(tmp_path: Path) -> None:
    def write(name: str, keys: list[str], authority: str, build: str = "abc123") -> str:
        answer = {"query": "q", "keys": keys}
        instrument = {
            "storage_authority": authority,
            "build_commit": build,
            "embedding_model": "stub-trigram",
            "llm_provider": "local",
        }
        rows = {
            "hyde": {"compared": True, "stalled": [answer], "reference": [answer]},
            # An error row serves no list: [] against [] is not a list compared.
            "query_embed": {"compared": False, "stalled": [{"query": "e", "keys": []}]},
        }
        path = tmp_path / name
        path.write_text(json.dumps({"instrument": instrument, "rows": rows}))
        return str(path)

    ch = write("ch.json", ["a", "b"], "clickhouse")
    pg = write("pg.json", ["a", "b"], "postgres")
    assert ps.main(["compare", ch, pg]) == 0
    assert ps.main(["compare", ch, write("moved.json", ["b", "a"], "postgres")]) == 1
    # One authority twice, or two builds, says nothing about mode parity.
    assert ps.main(["compare", ch, ch]) == 1
    assert ps.main(["compare", ch, write("other.json", ["a", "b"], "postgres", "def456")]) == 1


def test_the_stub_times_a_stall_until_the_caller_hangs_up() -> None:
    stub = ps.Stub(dim=8, stall_s=10.0, queries=set())
    stub.plan = {"rerank": "stall"}
    server = stub.serve(0)
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}/rerank"
        with pytest.raises(httpx.ReadTimeout):
            httpx.post(url, json={"candidates": []}, timeout=0.3)
        driver = ps.Driver(stub, "http://unused", "org", "ns")
        (call,) = driver.settled(0)
    finally:
        stub.stopping.set()
        server.shutdown()
    assert (call.kind, call.action) == ("rerank", "stall")
    assert call.held_s is not None and 0.3 <= call.held_s < 2.0


def test_preflight_names_the_setting_that_keeps_the_server_off_the_stub() -> None:
    """A server on the fake embedder or on calibrated gates would fail rows for reasons
    that are not the provider's; one with no build cannot be compared."""
    ready = {
        "fake_embedding": False,
        "llm_provider": "local",
        "adaptive_thresholds": {"calibration_hash": None, "ready": True},
        "build_commit": "abc123",
    }
    assert ps.preflight(ready) == []
    fake = ps.preflight(ready | {"fake_embedding": True})
    assert len(fake) == 1 and "LOOM_EMBEDDING_API_KEY" in fake[0]
    assert ps.preflight(ready | {"llm_provider": "openai"}) == [
        "the server's LLM is 'openai': set LOOM_LLM_PROVIDER=local"
    ]
    calibrated = {"calibration_hash": "c84e771ee904efbe", "ready": True}
    for adaptive in (calibrated, {"calibration_hash": None, "ready": False}):
        assert ps.preflight(ready | {"adaptive_thresholds": adaptive}) == [
            "the server calibrates its gates: set LOOM_ADAPTIVE_THRESHOLDS=false"
        ]
    unknown = ps.preflight(ready | {"build_commit": "unknown"})
    assert len(unknown) == 1 and "LOOM_BUILD_COMMIT" in unknown[0]


def test_a_stall_shorter_than_a_rows_bound_is_refused(capsys: pytest.CaptureFixture[str]) -> None:
    """The stub would fail the call at --stall-s, before the server's own bound ran out."""
    assert ps.main(["run", "--rows", "hyde", "rerank", "--stall-s", "5"]) == 1
    assert "--stall-s must pass 9.0s" in capsys.readouterr().err


def test_a_store_refusal_is_resent_and_a_provider_error_is_not() -> None:
    sent: list[str] = []

    def loom(request: httpx.Request) -> httpx.Response:
        sent.append(json.loads(request.content)["query"])
        if len(sent) == 1:
            return httpx.Response(503, json={"detail": {"code": "BACKEND_UNAVAILABLE"}})
        return httpx.Response(503, json={"detail": {"code": "EMBED_TIMEOUT"}})

    driver = ps.Driver(ps.Stub(dim=8, stall_s=0.0, queries=set()), "http://loom", "org", "ns")
    driver.http = httpx.Client(transport=httpx.MockTransport(loom))
    answer = driver.send(ps.SEARCH, "q", {}, {"query": "stall"})
    assert sent == ["q", "q"] and answer.error_code == "EMBED_TIMEOUT"


def test_the_seed_resends_a_refused_request_and_stops_on_a_lasting_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_http, "backoff_5xx_s", lambda attempt: 0.0)
    sent: list[str] = []

    def loom(request: httpx.Request) -> httpx.Response:
        sent.append(request.url.path)
        if len(sent) == 1:
            return httpx.Response(503, json={"detail": {"code": "BACKEND_UNAVAILABLE"}})
        return httpx.Response(200, json={})

    driver = ps.Driver(ps.Stub(dim=8, stall_s=0.0, queries=set()), "http://loom", "org", "ns")
    driver.http = httpx.Client(transport=httpx.MockTransport(loom))
    driver.seed()
    assert sent[:2] == ["/v1/memory.set"] * 2
    assert len(sent) == len(ps.CORPUS) + 3  # the corpus, one resend, the two warm-ups
    driver.http = httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(500, json={}))
    )
    with pytest.raises(httpx.HTTPStatusError):
        driver.seed()


def test_a_refused_set_reads_its_key_back(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_http, "backoff_5xx_s", lambda attempt: 0.0)
    gets: list[int] = []

    def loom(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/memory.set":
            return httpx.Response(500, json={"detail": {"code": "INTERNAL_ERROR"}})
        return httpx.Response(gets.pop(0), json={"found": False})

    driver = ps.Driver(ps.Stub(dim=8, stall_s=0.0, queries=set()), "http://loom", "org", "ns")
    driver.http = httpx.Client(transport=httpx.MockTransport(loom))
    gets[:] = [503, 200]
    answer = driver.send(ps.SET, "Edda Brandt sails.", {}, {"embed": "fail"})
    assert (answer.status, answer.error_code, answer.written) == (500, "INTERNAL_ERROR", False)
    gets[:] = [503, 503, 503]
    assert driver.send(ps.SET, "Edda Brandt sails.", {}, {"embed": "fail"}).written is None
