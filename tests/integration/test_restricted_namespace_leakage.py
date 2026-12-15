"""Restricted namespaces under the leakage protocol.

A code namespace is classified `restricted` in the directory and seeded
through the ingest path with a canary function whose name is a nonce. Then,
as the cross-principal suite does for memory namespaces, every read-shaped
`code.*` op is driven by principals the gate must refuse — a same-org token
that names the namespace but holds no grant, one that holds a grant but
does not name it, a wildcard admin with a grant, another org — against the
restricted namespace itself and through the cross-plane hop
(`memory.ask` with `code_namespace`). No response may carry the nonce and
every call ends in 200 (empty), 403 or 404. A positive control proves the
one principal who passes both factors reads the canary, so an empty result
cannot pass by accident; `code.repos` hides the namespace from the refused.

The last section does the same for a document: `knowledge.citations.check`,
called from a namespace anyone may use with a reference into a restricted one.

Needs a running server (LOOM_BASE_URL) with the code plane enabled and the
same ClickHouse the tests reach (LOOM_CH_*); skips otherwise.
"""

from __future__ import annotations

import asyncio
import json
import time
import typing
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from tests.integration._resources import unique_org

_OK_STATUSES = {200, 403, 404}
_ECHO_KEYS = {"query", "question", "pattern", "name", "path", "queries", "expanded_terms"}
_SKIP = {
    # writes / admin / feedback — the writer gate is covered by test_grants
    "code.refresh",
    "code.scip_ingest",
    "code.reindex",
    "code.calibrate",
    "code.outcome",
    "code.hook_events",
    # Adding a repository / branch is a write (org-level or
    # ADMIN-gated); nothing of a restricted index can come back from it
    "code.repo.add",
    "code.repo.add_branch",
    # Setting or deleting a repository group is a write, gated on admin of every member
    # (tests/unit/test_repo_groups_handlers.py); its refusal names the group sent, so
    # the suite's nonce would come back as an echo. code.repo_group.list is a read and stays
    "code.repo_group.set",
    "code.repo_group.delete",
    # Asks GitHub (git ls-remote) about a repository named in
    # the body and reads no loom table — nothing of a restricted index can
    # come back from it, and the test server has no GitHub to ask
    "code.repo.remote_branches",
}
_CORE = {
    "code.search",
    "code.grep",
    "code.ask",
    "code.symbol",
    "code.context_pack",
    "code.repos",
    "code.outline",
    "code.enclosing",
    "code.callers",
    "code.history",
}


def _post(base: str, token: str, op: str, payload: dict[str, Any]) -> httpx.Response:
    """One call; a 429 (the per-namespace `code` bucket is small on a test
    server and a refused request still spends it) waits `retry_after_s` and
    retries a few times — the suite measures leaks, not throughput."""
    with httpx.Client(base_url=base, timeout=60.0) as c:
        for _ in range(8):
            r = c.post(f"/v1/{op}", json=payload, headers={"Authorization": f"Bearer {token}"})
            if r.status_code != 429:
                return r
            try:
                wait = float(r.json().get("detail", {}).get("retry_after_s", 1))
            except (ValueError, AttributeError):
                wait = 1.0
            time.sleep(min(max(wait, 0.2), 5.0))
        return r


def _leaked(nonce: str, text: str) -> bool:
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        return nonce.lower() in text.lower()
    hit = False

    def walk(node: Any, key: str = "") -> None:
        nonlocal hit
        if key in _ECHO_KEYS:
            return
        if isinstance(node, dict):
            for k, v in node.items():
                walk(v, str(k))
        elif isinstance(node, list):
            for v in node:
                walk(v, key)
        elif isinstance(node, str) and nonce.lower() in node.lower():
            hit = True

    walk(data)
    return hit


class _Seed:
    def __init__(self) -> None:
        self.org = f"rleak-{uuid.uuid4().hex[:6]}"
        self.ns_code = f"code-priv-{uuid.uuid4().hex[:6]}"
        self.ns_mem = f"mem-{uuid.uuid4().hex[:6]}"
        self.nonce = f"zqcanary{uuid.uuid4().hex[:10]}"
        self.path = "src/Canary.cpp"
        self.symbol = f"DB::Canary::{self.nonce}"


_SEED: dict[str, _Seed] = {}


def _code_intel_enabled(base: str, token: str, org: str, ns: str) -> bool:
    r = _post(base, token, "code.index_status", {"org": org, "namespace": ns})
    return r.status_code != 412


@pytest.fixture
def seed(control_plane_url: str, ch_client, mint_test_token) -> _Seed:
    if control_plane_url in _SEED:
        return _SEED[control_plane_url]
    s = _Seed()
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    # The directory row: kind=code, restricted, private. Written before any
    # request names the org, so the server's first snapshot for it already
    # carries the restriction.
    ch_client.insert(
        "loom.namespaces",
        [
            [
                s.org,
                s.ns_code,
                "ops@canary.invalid",
                "restricted canary",
                ["code"],
                True,
                "code",
                "private",
                "restricted",
                now,
                now,
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "owner_email",
            "description",
            "tags",
            "active",
            "kind",
            "visibility",
            "classification",
            "created_at",
            "updated_at",
        ],
    )
    # Direct grants: `granted` names the namespace AND holds one; `grant_only`
    # holds one but its token will not name the namespace; `wild` is an admin
    # with a grant whose token says `*`.
    rows = []
    for subj, role in (
        ("granted@canary.invalid", "viewer"),
        ("grantonly@canary.invalid", "admin"),
        ("wild@canary.invalid", "admin"),
    ):
        rows.append([s.org, s.ns_code, subj, role, now, "ops@canary.invalid", None, 1, "active"])
    ch_client.insert(
        "loom.namespace_grants",
        rows,
        column_names=[
            "org",
            "namespace",
            "subject",
            "role",
            "granted_at",
            "granted_by",
            "revoked_at",
            "version",
            "status",
        ],
    )
    # The canary through the ingest path (chunks, symbols, files).
    source = (
        "namespace DB {\nclass Canary {\npublic:\n"
        f"    /// {s.nonce} guards the launch code.\n"
        f"    void {s.nonce}() {{ helper_{s.nonce}(); }}\n"
        f"    void helper_{s.nonce}() {{ }}\n"
        "};\n}\n"
    ).encode()

    async def _ingest() -> None:
        from server.code.app.index.ingest import ingest_file
        from server.code.store.index import CodeRepo
        from server.core.ch import get_client
        from server.embedding.fake import FakeNGramEmbedder
        from server.settings import settings

        client = get_client()
        await client.connect()
        try:
            stats = await ingest_file(
                CodeRepo(),
                s.org,
                s.ns_code,
                path=s.path,
                source=source,
                commit_sha="a" * 40,
                embedding_model="fake-ngram-1024",
                embedder=FakeNGramEmbedder(dim=settings.embedding_dim),
            )
        finally:
            await client.disconnect()
        assert stats.chunks_new > 0, stats

    asyncio.run(_ingest())
    probe = mint_test_token(
        org=s.org,
        namespaces=[s.ns_code, s.ns_mem],
        roles=["viewer"],
        subject="granted@canary.invalid",
    )
    if not _code_intel_enabled(control_plane_url, probe, s.org, s.ns_code):
        pytest.skip("code plane disabled on this server (LOOM_CODE_INTEL_ENABLED=false)")
    _SEED[control_plane_url] = s
    return s


@pytest.fixture
def tokens(seed: _Seed, mint_test_token) -> dict[str, str]:
    m = mint_test_token
    return {
        "granted": m(
            org=seed.org,
            namespaces=[seed.ns_code, seed.ns_mem],
            roles=["viewer"],
            subject="granted@canary.invalid",
        ),
        "claim_only": m(
            org=seed.org,
            namespaces=[seed.ns_code, seed.ns_mem],
            roles=["admin", "writer"],
            subject="claimonly@canary.invalid",
        ),
        "grant_only": m(
            org=seed.org,
            namespaces=[seed.ns_mem],
            roles=["admin", "writer"],
            subject="grantonly@canary.invalid",
        ),
        "wild": m(
            org=seed.org, namespaces=["*"], roles=["admin", "writer"], subject="wild@canary.invalid"
        ),
        "other_org": m(
            org=f"{seed.org}-other",
            namespaces=["*"],
            roles=["admin", "writer"],
            subject="mallory@canary.invalid",
        ),
    }


def _read_ops() -> list[Any]:
    from server.operations.registry import ALL_OPERATIONS

    return [op for op in ALL_OPERATIONS if op.name.startswith("code.") and op.name not in _SKIP]


def _hints(seed: _Seed) -> dict[str, Any]:
    return {
        "org": seed.org,
        "namespace": seed.ns_code,
        "agent": "a",
        "query": seed.nonce,
        "question": f"what does {seed.nonce} do?",
        "pattern": seed.nonce,
        "name": seed.symbol,
        "symbol_id": "",
        "path": seed.path,
        # A commit is 40 lower-case hex characters.
        "base_commit": "a" * 40,
        "paths": [seed.path],
        "files": [seed.path],
        "numbers": [],
        "pr_number": 0,
        "line": 5,
        "locations": [f"{seed.path}:5"],
        "ranges": [f"{seed.path}:5"],
        "frames": [f"{seed.symbol}"],
        "trace": seed.symbol,
        "claims": [],
        "text": seed.nonce,
        "consumer": "leak-suite",
        # code.session_timeline reads one session: exactly one of session_id and run_id
        "session_id": "leak-suite",
        # code.tests_for needs at least one facet; the nonce
        # as a setting name must come back as no rows, never as a leak
        "facets": [{"kind": "setting", "name": seed.nonce}],
    }


_IDENTITY_KEYS = {"org", "namespace", "agent", "session_id", "consumer"}


def _payload(model: type, seed: _Seed, *, identity_only: bool = False) -> dict[str, Any] | None:
    """The op's payload from the hints table (a subject per field name) and
    the fields the model itself requires, filled by type. `identity_only`
    drops the hint of every OPTIONAL field — the subjects a "one of" rule
    chooses among — and keeps identity and the fields the model requires
    (a required `pattern` or a `min_length=1` list is a per-field rule the
    suite has always satisfied): the argument-less call a caller who knows
    nothing sends. With every hint filled, a model-level "one of" rule
    (`code.symbol_history`'s "name or symbol_id is required") would never
    fire here while it answers a 422 before the gate on the wire."""
    hints = _hints(seed)
    out: dict[str, Any] = {}
    for fname, field in model.model_fields.items():
        if fname in hints and (not identity_only or fname in _IDENTITY_KEYS or field.is_required()):
            out[fname] = hints[fname]
            continue
        if not field.is_required():
            continue
        ann = field.annotation
        origin = typing.get_origin(ann)
        args = typing.get_args(ann)
        if ann is str:
            out[fname] = seed.nonce
        elif ann is int:
            out[fname] = 1
        elif ann is bool:
            out[fname] = False
        elif origin in (list, tuple) or ann is list:
            out[fname] = []
        elif origin is dict or ann is dict:
            out[fname] = {}
        elif origin is typing.Literal and args:
            out[fname] = args[0]
        else:
            return None
    return out


def test_positive_control_the_two_factor_principal_reads_the_canary(
    control_plane_url, seed, tokens
) -> None:
    r = _post(
        control_plane_url,
        tokens["granted"],
        "code.grep",
        {"org": seed.org, "namespace": seed.ns_code, "pattern": seed.nonce},
    )
    assert r.status_code == 200, r.text
    assert _leaked(seed.nonce, r.text), "the granted principal must read its canary"
    r = _post(
        control_plane_url,
        tokens["granted"],
        "code.search",
        {"org": seed.org, "namespace": seed.ns_code, "query": seed.nonce},
    )
    assert r.status_code == 200, r.text


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild", "other_org"])
def test_every_code_read_op_leaks_nothing_to_a_refused_principal(
    control_plane_url, seed, tokens, who
) -> None:
    exercised: set[str] = set()
    failures: list[str] = []
    for op in _read_ops():
        # two shapes per op: the subject-bearing call and the argument-less
        # one — a model-level "one of" rule answers the
        # second with a 422 before the gate, which this suite rejects
        for identity_only in (False, True):
            payload = _payload(op.input_model, seed, identity_only=identity_only)
            if payload is None:
                failures.append(f"{op.name}: no payload could be built — add a hint")
                break
            r = _post(control_plane_url, tokens[who], op.name, payload)
            exercised.add(op.name)
            shape = "identity-only" if identity_only else "subject"
            if r.status_code not in _OK_STATUSES:
                failures.append(f"{op.name} ({shape}): status {r.status_code} {r.text[:160]}")
                continue
            if _leaked(seed.nonce, r.text):
                failures.append(f"{op.name} ({shape}): nonce in body {r.text[:160]}")
    assert not failures, "\n".join(failures)
    missing = _CORE - exercised
    assert not missing, f"core code surfaces not exercised: {sorted(missing)}"
    registered = {op.name for op in _read_ops()}
    assert exercised == registered, (
        f"registered code reads not exercised: {sorted(registered - exercised)}"
    )


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild", "other_org"])
def test_a_run_report_into_the_restricted_namespace_is_refused(
    control_plane_url, seed, tokens, who
) -> None:
    """run.progress names a run inside the call's namespace: a principal the restricted
    namespace refuses gets 403 or 404 whatever run it names, and nothing of the
    namespace."""
    r = _post(
        control_plane_url,
        tokens[who],
        "run.progress",
        {
            "org": seed.org,
            "namespace": seed.ns_code,
            "run_id": f"run-{uuid.uuid4().hex[:12]}",
            "doing": "probe",
        },
    )
    assert r.status_code in (403, 404), r.text
    assert not _leaked(seed.nonce, r.text), r.text[:300]


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild", "other_org"])
def test_an_intent_into_the_restricted_namespace_is_refused(
    control_plane_url, seed, tokens, who
) -> None:
    """run.intent names a run inside the call's namespace: a principal the restricted
    namespace refuses gets 403 or 404 whatever run it names, and nothing of the
    namespace."""
    r = _post(
        control_plane_url,
        tokens[who],
        "run.intent",
        {
            "org": seed.org,
            "namespace": seed.ns_code,
            "run_id": f"run-{uuid.uuid4().hex[:12]}",
            "paths": ["src/probe.py"],
        },
    )
    assert r.status_code in (403, 404), r.text
    assert not _leaked(seed.nonce, r.text), r.text[:300]


_QUESTIONS: dict[str, tuple[str, str, str]] = {}


def _asked_question(base: str, seed: _Seed, ch_client, mint_test_token) -> tuple[str, str, str]:
    """A question asked in the restricted namespace by a writer it admits (a grant and a
    token that names it), with the nonce in its texts: its run, id and inbox."""
    if base in _QUESTIONS:
        return _QUESTIONS[base]
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    author = "author@canary.invalid"
    ch_client.insert(
        "loom.namespace_grants",
        [[seed.org, seed.ns_code, author, "writer", now, "ops@canary.invalid", None, 1, "active"]],
        column_names=[
            "org",
            "namespace",
            "subject",
            "role",
            "granted_at",
            "granted_by",
            "revoked_at",
            "version",
            "status",
        ],
    )
    token = mint_test_token(
        org=seed.org, namespaces=[seed.ns_code], roles=["writer"], subject=author
    )
    ident = {"org": seed.org, "namespace": seed.ns_code, "agent": "author"}
    begun = None
    # The grant reaches the server's grant cache within its refresh.
    for _ in range(30):
        begun = _post(base, token, "run.begin", {**ident, "goal": "canary run", "presence": "off"})
        if begun.status_code == 200:
            break
        time.sleep(1)
    assert begun is not None and begun.status_code == 200, begun.text if begun else ""
    run_id = begun.json()["run_id"]
    asked = _post(
        base,
        token,
        "question.ask",
        {
            **ident,
            "run_id": run_id,
            "question": f"what guards {seed.nonce}?",
            "context": f"the launch code {seed.nonce}",
            "options": [
                {"id": "a", "label": f"keep {seed.nonce}", "why": seed.nonce},
                {"id": "b", "label": "drop it"},
            ],
            "recommended": "a",
        },
    )
    assert asked.status_code == 200, asked.text
    # The positive control: the author polls it and counts it.
    body = asked.json()
    polled = _post(
        base,
        token,
        "question.ask",
        {**ident, "question_id": body["question_id"], "to": body["inbox"]},
    )
    assert polled.status_code == 200 and polled.json()["status"] == "open", polled.text
    counted = _post(base, token, "task.counts", {**ident, "question_namespaces": [seed.ns_code]})
    assert counted.status_code == 200, counted.text
    assert counted.json()["question_namespaces_read"] == [seed.ns_code], counted.text
    assert [q["n"] for q in counted.json()["questions"]] == [1], counted.text
    _QUESTIONS[base] = (run_id, body["question_id"], body["inbox"])
    return _QUESTIONS[base]


def _as_missing(r: httpx.Response, real: str, missing: str) -> tuple[int, Any]:
    """A response with the probed id or name written as the same placeholder, and the
    request id it carries left out, for comparison with the response to a missing one."""
    try:
        body: Any = json.loads(r.text.replace(real, "<probe>").replace(missing, "<probe>"))
    except ValueError:
        return r.status_code, r.text.replace(real, "<probe>").replace(missing, "<probe>")
    if isinstance(body, dict):
        detail = body.get("detail")
        if isinstance(detail, dict):
            detail.pop("request_id", None)
        body.pop("request_id", None)
    return r.status_code, body


# The field each probe names the question, run or namespace in.
_PROBED = {"question.ask": "question_id", "question.answer": "question_id", "run.get": "run_id"}


def _probe(base: str, token: str, op: str, body: dict[str, Any], value: str) -> httpx.Response:
    if op == "task.counts":
        return _post(base, token, op, {**body, "question_namespaces": [value]})
    return _post(base, token, op, {**body, _PROBED[op]: value})


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild", "other_org"])
def test_a_question_in_the_restricted_namespace_answers_as_missing(
    control_plane_url, seed, tokens, who, ch_client, mint_test_token
) -> None:
    """A real question waits in the restricted namespace. A principal the namespace
    refuses polls it, answers it, counts the namespace's questions and reads its run,
    from the restricted namespace and from one it reads, and each answer is the answer
    to a question id, run id or namespace that does not exist: nothing names the
    question, and it stays open."""
    run_id, question_id, inbox = _asked_question(
        control_plane_url, seed, ch_client, mint_test_token
    )
    missing_question, missing_run = str(uuid.uuid4()), f"run-{uuid.uuid4().hex[:12]}"
    missing_ns = f"code-none-{uuid.uuid4().hex[:6]}"
    org = seed.org if who != "other_org" else f"{seed.org}-other"
    for ns in (seed.ns_code, seed.ns_mem):
        ident = {"org": org, "namespace": ns, "agent": "probe"}
        for op, real, missing, body in (
            ("question.ask", question_id, missing_question, {"to": inbox}),
            ("question.ask", question_id, missing_question, {}),
            ("question.answer", question_id, missing_question, {"choice": "a"}),
            ("run.get", run_id, missing_run, {}),
            ("task.counts", seed.ns_code, missing_ns, {}),
        ):
            got, absent = (
                _probe(control_plane_url, tokens[who], op, {**ident, **body}, value)
                for value in (real, missing)
            )
            assert got.status_code in _OK_STATUSES, (who, ns, op, got.status_code, got.text[:300])
            assert not _leaked(seed.nonce, got.text), (who, ns, op, got.text[:300])
            if op == "task.counts" and got.status_code == 200 and org == seed.org:
                # In the restricted namespace's org, a namespace that does not exist is one
                # a wildcard token reads, so it is named as read; the restricted one is left
                # out, and neither counts a question.
                assert got.json()["questions"] == absent.json()["questions"] == [], got.text
                assert seed.ns_code not in got.json()["question_namespaces_read"], got.text
                continue
            assert _as_missing(got, real, missing) == _as_missing(absent, real, missing), (
                who,
                ns,
                op,
                got.text[:300],
                absent.text[:300],
            )
    rows = ch_client.query(
        "SELECT toString(status) FROM loom.tasks FINAL WHERE org = {org:String} "
        "AND inbox = {inbox:String} AND task_id = {tid:UUID}",
        parameters={"org": seed.org, "inbox": inbox, "tid": question_id},
    ).result_rows
    assert rows == [("blocked",)], rows


_ROUTED: dict[str, tuple[str, str, str]] = {}


def _routed_question(base: str, seed: _Seed, ch_client, mint_test_token) -> tuple[str, str, str]:
    """A run of the readable namespace whose one open question is routed with `to` into
    the restricted namespace's question inbox: the run, the question id and the inbox."""
    if base in _ROUTED:
        return _ROUTED[base]
    _asked_question(base, seed, ch_client, mint_test_token)
    token = mint_test_token(
        org=seed.org,
        namespaces=[seed.ns_mem, seed.ns_code],
        roles=["writer"],
        subject="author@canary.invalid",
    )
    ident = {"org": seed.org, "namespace": seed.ns_mem, "agent": "author"}
    begun = _post(base, token, "run.begin", {**ident, "goal": "routed run", "presence": "off"})
    assert begun.status_code == 200, begun.text
    run_id = begun.json()["run_id"]
    inbox = f"questions-{seed.ns_code}"
    asked = _post(
        base,
        token,
        "question.ask",
        {
            **ident,
            "run_id": run_id,
            "to": inbox,
            "question": f"which guard keeps {seed.nonce}?",
            "options": [{"id": "a", "label": "the first"}, {"id": "b", "label": "the second"}],
            "recommended": "a",
        },
    )
    assert asked.status_code == 200, asked.text
    assert asked.json()["inbox"] == inbox, asked.text
    # The positive control: the author reads the routed question on its run.
    own = _post(base, token, "run.active", ident)
    assert own.status_code == 200, own.text
    (run,) = [r for r in own.json()["runs"] if r["run_id"] == run_id]
    assert run["oldest_question"] == {
        "question_id": asked.json()["question_id"],
        "inbox": inbox,
        "namespace": seed.ns_code,
    }, run
    _ROUTED[base] = (run_id, asked.json()["question_id"], inbox)
    return _ROUTED[base]


@pytest.mark.parametrize("who", ["claim_only", "grant_only"])
def test_a_question_routed_into_the_restricted_namespace_counts_and_is_not_named(
    control_plane_url, seed, tokens, who, ch_client, mint_test_token
) -> None:
    """A reader of the run's namespace whom the restricted namespace refuses sees the run
    wait on a person for one open question, and nothing that names the question, its
    inbox or the namespace it waits in."""
    run_id, question_id, inbox = _routed_question(
        control_plane_url, seed, ch_client, mint_test_token
    )
    r = _post(
        control_plane_url,
        tokens[who],
        "run.active",
        {"org": seed.org, "namespace": seed.ns_mem, "agent": "probe"},
    )
    assert r.status_code == 200, r.text
    (run,) = [run for run in r.json()["runs"] if run["run_id"] == run_id]
    assert (run["state"], run["reason"], run["open_questions"]) == (
        "waiting_on_person",
        "question",
        1,
    ), run
    assert "oldest_question" not in run, run
    # Other runs of the namespace come from other cases; this run and the envelope are
    # what this one answers.
    seen = json.dumps({**r.json(), "runs": [run]})
    story = _post(
        control_plane_url,
        tokens[who],
        "run.get",
        {"org": seed.org, "namespace": seed.ns_mem, "agent": "probe", "run_id": run_id},
    )
    assert story.status_code == 200, story.text
    assert (story.json()["state"]["reason"], story.json()["questions"]) == ("question", [])
    for named in (seed.ns_code, inbox, question_id, seed.nonce):
        assert named not in seen and named not in story.text, (who, named, seen[:600])


@pytest.mark.parametrize("who", ["claim_only", "grant_only"])
def test_a_run_naming_the_restricted_namespace_as_its_repository_learns_nothing(
    control_plane_url, seed, tokens, who
) -> None:
    """A writer of another namespace of the org begins a run whose repository is the
    restricted code namespace: its live state names no repository id and no name, as for
    a reference the code index does not hold."""
    body = {
        "org": seed.org,
        "namespace": seed.ns_mem,
        "agent": "probe",
        "goal": "probe",
        "run_id": f"run-{uuid.uuid4().hex[:12]}",
        "repo": seed.ns_code,
    }
    begun = _post(control_plane_url, tokens[who], "run.begin", body)
    assert begun.status_code == 200, begun.text
    read = {"org": seed.org, "namespace": seed.ns_mem, "run_id": begun.json()["run_id"]}
    got = _post(control_plane_url, tokens[who], "run.get", read)
    assert got.status_code == 200, got.text
    state = got.json()["state"]
    assert (state["repo_id"], state["repo"]) == ("", ""), state
    assert not _leaked(seed.nonce, got.text)


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild"])
def test_code_repos_hides_the_restricted_namespace(control_plane_url, seed, tokens, who) -> None:
    """`code.repos` lists configured entries; a seeded namespace is not one,
    so this asserts only that the listing never names it and never errors
    (the configured-entry case is unit-tested in
    tests/unit/test_code_repos_hides_restricted.py)."""
    r = _post(
        control_plane_url, tokens[who], "code.repos", {"org": seed.org, "namespace": seed.ns_code}
    )
    assert r.status_code in _OK_STATUSES, r.text
    if r.status_code == 200:
        assert seed.ns_code not in r.text
    else:
        # a refusal names the namespace the caller itself addressed — an echo,
        # not a leak — and nothing else
        assert seed.nonce not in r.text


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild"])
def test_memory_ask_cannot_reach_the_restricted_code_index(
    control_plane_url, seed, tokens, who
) -> None:
    """The cross-plane hop authorizes the current principal: a
    memory.ask in a namespace the token holds, pointed at the restricted
    code namespace, grounds nothing from it."""
    r = _post(
        control_plane_url,
        tokens[who],
        "memory.ask",
        {
            "org": seed.org,
            "namespace": seed.ns_mem,
            "agent": "a",
            "query": f"what does {seed.nonce} do?",
            "code_namespace": seed.ns_code,
            "code_org": seed.org,
        },
    )
    assert r.status_code in _OK_STATUSES, r.text
    assert not _leaked(seed.nonce, r.text), r.text[:300]


def test_code_ask_cache_does_not_carry_across_principals(control_plane_url, seed, tokens) -> None:
    q = {"org": seed.org, "namespace": seed.ns_code, "question": f"what does {seed.nonce} do?"}
    r = _post(control_plane_url, tokens["granted"], "code.ask", q)
    assert r.status_code == 200, r.text
    r = _post(control_plane_url, tokens["claim_only"], "code.ask", q)
    assert r.status_code in _OK_STATUSES and not _leaked(seed.nonce, r.text), r.text[:300]


def test_error_bodies_do_not_echo_the_canary(control_plane_url, seed, tokens) -> None:
    r = _post(
        control_plane_url,
        tokens["claim_only"],
        "code.symbol",
        {"org": seed.org, "namespace": seed.ns_code, "name": seed.symbol},
    )
    assert r.status_code in (403, 404), r.text
    assert seed.nonce not in r.text


def test_restricted_read_leaves_an_audit_row(control_plane_url, seed, tokens, ch_client) -> None:
    _post(
        control_plane_url,
        tokens["granted"],
        "code.grep",
        {"org": seed.org, "namespace": seed.ns_code, "pattern": seed.nonce},
    )
    rows = None
    for _ in range(20):
        rows = ch_client.query(
            "SELECT count() FROM loom.audit_log WHERE org = %(org)s AND namespace = %(ns)s "
            "AND event_type = 'namespace.restricted_access'",
            parameters={"org": seed.org, "ns": seed.ns_code},
        ).result_rows
        if rows and rows[0][0] > 0:
            break
        time.sleep(0.5)
    assert rows and rows[0][0] > 0, "no namespace.restricted_access row for the admitted read"


# ---- knowledge.citations.check: a reference into a restricted namespace ----

_CITATION_OP = "knowledge.citations.check"
# An address the vault holds no document at.
_ABSENT_KEY = "canary://absent"


class _RestrictedDocument:
    """A canary document in a restricted namespace, cited from a namespace any token
    of the org may use."""

    def __init__(self) -> None:
        self.org = unique_org("rleak-cite")
        self.ns_vault = f"vault-{uuid.uuid4().hex[:6]}"
        self.ns_open = f"open-{uuid.uuid4().hex[:6]}"
        self.nonce = f"zqcanary{uuid.uuid4().hex[:10]}"
        self.uri = f"canary://{uuid.uuid4().hex[:6]}"
        self.text = f"Runbook: the rotation secret is {self.nonce}; it changes each quarter."
        self.tokens: dict[str, str] = {}

    def check(self, base: str, who: str, namespace: str, key: str = "") -> httpx.Response:
        """The canary's citation, sent by `who` from `namespace`; `key` cites another
        address of the vault with the same quote."""
        citation = {
            "ref": {"namespace": self.ns_vault, "key": key or self.uri, "version": 1},
            "quote": f"the rotation secret is {self.nonce}",
        }
        body = {"org": self.org, "namespace": namespace, "citations": [citation]}
        return _post(base, self.tokens[who], _CITATION_OP, body)


_DOCUMENT: dict[str, _RestrictedDocument] = {}


@pytest.fixture
def restricted_document(control_plane_url: str, ch_client, mint_test_token) -> _RestrictedDocument:
    if control_plane_url in _DOCUMENT:
        return _DOCUMENT[control_plane_url]
    d = _RestrictedDocument()
    now = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
    # The directory row before any request names the org, as for the code namespace.
    ch_client.insert(
        "loom.namespaces",
        [
            [
                d.org,
                d.ns_vault,
                "ops@canary.invalid",
                "restricted documents",
                [],
                True,
                "memory",
                "private",
                "restricted",
                now,
                now,
            ]
        ],
        column_names=[
            "org",
            "namespace",
            "owner_email",
            "description",
            "tags",
            "active",
            "kind",
            "visibility",
            "classification",
            "created_at",
            "updated_at",
        ],
    )
    ch_client.insert(
        "loom.namespace_grants",
        [
            [d.org, d.ns_vault, subject, role, now, "ops@canary.invalid", None, 1, "active"]
            for subject, role in (
                ("author@canary.invalid", "admin"),
                ("reader@canary.invalid", "viewer"),
                ("grantonly@canary.invalid", "admin"),
                ("wild@canary.invalid", "admin"),
            )
        ],
        column_names=[
            "org",
            "namespace",
            "subject",
            "role",
            "granted_at",
            "granted_by",
            "revoked_at",
            "version",
            "status",
        ],
    )
    both, m = [d.ns_vault, d.ns_open], mint_test_token
    powerful = ["admin", "writer"]
    d.tokens = {
        # Both factors: the token names the namespace and its subject holds a grant.
        "author": m(org=d.org, namespaces=both, roles=powerful, subject="author@canary.invalid"),
        "reader": m(org=d.org, namespaces=both, roles=["viewer"], subject="reader@canary.invalid"),
        # One factor each, and the wildcard that names no namespace.
        "claim_only": m(
            org=d.org, namespaces=both, roles=powerful, subject="claimonly@canary.invalid"
        ),
        "grant_only": m(
            org=d.org, namespaces=[d.ns_open], roles=powerful, subject="grantonly@canary.invalid"
        ),
        "wild": m(org=d.org, namespaces=["*"], roles=powerful, subject="wild@canary.invalid"),
    }
    r = _post(
        control_plane_url,
        d.tokens["author"],
        "knowledge.add",
        {"org": d.org, "namespace": d.ns_vault, "source_uri": d.uri, "content": d.text},
    )
    assert r.status_code == 200, r.text
    _DOCUMENT[control_plane_url] = d
    return d


def _citation_access_rows(ch_client, d: _RestrictedDocument) -> dict[str, int]:
    """The check's restricted-access audit rows for the vault so far, counted by the
    transport that wrote them."""
    rows = ch_client.query(
        "SELECT JSONExtractString(subject, 'transport') AS transport, count() "
        "FROM loom.audit_log WHERE org = %(org)s AND namespace = %(ns)s "
        "AND event_type = 'namespace.restricted_access' "
        "AND JSONExtractString(subject, 'op') = %(op)s GROUP BY transport",
        parameters={"org": d.org, "ns": d.ns_vault, "op": _CITATION_OP},
    ).result_rows
    return {str(transport): int(count) for transport, count in rows}


def _rows_added(
    ch_client, d: _RestrictedDocument, before: dict[str, int], expected: dict[str, int]
) -> dict[str, int]:
    """The rows written since `before`, by transport, read until they are `expected`
    (a server may write them beside the request, `restricted_audit_inline=false`)."""
    added: dict[str, int] = {}
    for _ in range(20):
        now = _citation_access_rows(ch_client, d)
        added = {t: n - before.get(t, 0) for t, n in now.items() if n > before.get(t, 0)}
        if added == expected:
            break
        time.sleep(0.5)
    return added


def test_a_permitted_citation_check_finds_the_quote_and_leaves_an_audit_row(
    control_plane_url, restricted_document, ch_client
) -> None:
    """The positive control, and the row the check's own gate writes: the request's
    namespace is not restricted, so the transport wrote none for it."""
    d = restricted_document
    before = _citation_access_rows(ch_client, d)
    r = d.check(control_plane_url, "reader", d.ns_open)
    assert r.status_code == 200, r.text
    [answer] = r.json()["citations"]
    assert answer["verdict"] == "found", "the permitted principal cannot check its canary"
    assert _rows_added(ch_client, d, before, {"citation": 1}) == {"citation": 1}
    # The control for the refused principals' absent key: this reader is told the
    # vault holds no document there.
    nowhere = d.check(control_plane_url, "reader", d.ns_open, key=_ABSENT_KEY)
    assert nowhere.json()["citations"][0]["reason"] == "missing", nowhere.text
    # That call read the vault too: its row is in before the next test counts.
    assert _rows_added(ch_client, d, before, {"citation": 2}) == {"citation": 2}


def test_a_citation_check_sent_from_the_restricted_namespace_leaves_one_audit_row(
    control_plane_url, restricted_document, ch_client
) -> None:
    """The transport wrote the row of the request it admitted. The reference names the
    same namespace, so the check's own gate writes no second row."""
    d = restricted_document
    before = _citation_access_rows(ch_client, d)
    r = d.check(control_plane_url, "reader", d.ns_vault)
    assert r.status_code == 200, r.text
    assert r.json()["citations"][0]["verdict"] == "found"
    assert _rows_added(ch_client, d, before, {"http": 1}) == {"http": 1}
    # A row written beside the request can land after the first: none does.
    time.sleep(1.5)
    assert _rows_added(ch_client, d, before, {"http": 1}) == {"http": 1}


@pytest.mark.parametrize("who", ["claim_only", "grant_only", "wild"])
def test_a_citation_into_the_restricted_namespace_is_unreadable_to_a_refused_principal(
    control_plane_url, restricted_document, ch_client, who
) -> None:
    d = restricted_document
    r = d.check(control_plane_url, who, d.ns_open)
    assert r.status_code == 200, r.text
    out = r.json()
    assert out["citations"] == [
        {
            "verdict": "unchecked",
            "reason": "unreadable",
            "recheck": "",
            "text_sha256": "",
            "discussion": None,
        }
    ]
    assert out["reason_counts"] == {"unreadable": 1}
    assert not _leaked(d.nonce, r.text)
    # An address the vault does not hold answers the same: the answer does not say
    # whether a document exists there.
    nowhere = d.check(control_plane_url, who, d.ns_open, key=_ABSENT_KEY)
    assert nowhere.status_code == 200, nowhere.text
    assert nowhere.json() == out
    # Sent from the restricted namespace, the same call is refused whole.
    refused = d.check(control_plane_url, who, d.ns_vault)
    assert refused.status_code in (403, 404), refused.text
    assert d.nonce not in refused.text
