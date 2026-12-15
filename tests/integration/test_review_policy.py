"""A namespace's review rule against running servers: with `review_policy` set to
`independent`, new shared memory from a service account is never served. A
`memory.set`, a `memory.bulk_set`, an extraction and an import store a new key as a
proposal and leave a key that holds a fact as it is; every other route is refused with
403 at the commit and stores nothing; a person's write, a private-scope write and a
rewrite that keeps the served content are stored. Only a person turns the rule on or
off, and only on a server that requires sign-in.

Two servers share the store: the one under test (LOOM_BASE_URL), and one this module
starts that requires sign-in, since the rule turns on only there. Every call carries a
token minted with the servers' secret. No model is called.

Skips without LOOM_BASE_URL (tests/integration/conftest.py). Runs under either storage
authority; the in-process cases run under the authority this process is configured for.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import subprocess
import sys
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from server.core import pg
from server.core.ch import get_client, set_query_tag
from server.core.errors import AuthInsufficientError, OverloadedError
from server.identity.domain.read_scope import WHOLE_NAMESPACE
from server.memory.api.models_bulk import MemoryBulkSetInput, MemorySetFromMessagesInput
from server.memory.api.models_crud import MemoryDeleteInput, MemoryRestoreInput, MemorySetInput
from server.memory.app import extraction_queue, webhooks
from server.memory.app.bulk_set import handle_memory_bulk_set
from server.memory.app.extract.handler import handle_memory_set_from_messages
from server.memory.app.restore import handle_memory_restore
from server.memory.app.write import handle_memory_set
from server.memory.domain import review_policy
from server.memory.store import pg_memory, pg_publish, reads, review_gate
from tests.integration import test_memory_code_links as links
from tests.integration._eventually import wait_until
from tests.integration._memory import retire_reversibly
from tests.integration._resources import past_rate_limit, past_rate_limit_sync, unique_org
from tests.integration._spawn import loom_server
from tests.integration.test_memory_code_links import (  # noqa: F401 — `env`: a fixture
    env,
)
from tests.integration.test_structured_value_strings import (
    _store_with_inference,
    _stored_types,
)

pytestmark = pytest.mark.lite_zero_server_uuid  # the module starts a second Loom server

ROOT = Path(__file__).resolve().parents[2]
NS = "team"
AGENT = "release-bot"
ALICE = "alice@loom.test"
BOT = "release-bot"


@pytest.fixture(scope="module")
def strict(control_plane_url: str) -> Iterator[str]:
    """A second server on the same store that requires sign-in."""
    posture = {"LOOM_AUTH_REQUIRED": "true", "LOOM_BACKGROUND_WORKERS": "off"}
    with loom_server("review-policy", posture) as url:
        yield url


class _Space:
    """A fresh org with one namespace, a person who administers it and a service
    account. `main` is the server under test, `strict` the one that requires sign-in."""

    def __init__(self, mint: Callable[..., str], main: str, strict: str) -> None:
        self.org = unique_org("review-policy")
        self.main, self.strict = main, strict
        self.http = httpx.Client(timeout=120)
        self.tokens = {
            "alice": mint(org=self.org, roles=["admin"], subject=ALICE, is_service_account=False),
            "bot": mint(org=self.org, roles=["admin"], subject=BOT, is_service_account=True),
            # `namespace.list` reads the whole org.
            "owner": mint(
                org=self.org, roles=["org_admin"], subject="owner", is_service_account=False
            ),
        }

    def post(
        self, op: str, body: dict[str, Any], who: str | None, *, base: str | None = None
    ) -> httpx.Response:
        headers = {"Authorization": f"Bearer {self.tokens[who]}"} if who else {}
        return self.http.post(
            f"{base or self.main}/v1/{op}",
            json={"org": self.org, "namespace": NS, **body},
            headers=headers,
        )

    def call(self, op: str, body: dict[str, Any], who: str, **kw: Any) -> dict[str, Any]:
        r = self.post(op, body, who, **kw)
        assert r.status_code == 200, f"{op}: {r.status_code} {r.text[:400]}"
        answer: dict[str, Any] = r.json()
        return answer

    def register(self, who: str | None = "alice", **more: Any) -> httpx.Response:
        """`namespace.register` through the server that requires sign-in."""
        return self.post(
            "namespace.register", {"owner_email": ALICE, **more}, who, base=self.strict
        )

    def turn(self, word: str) -> None:
        r = self.register(review_policy=word)
        assert r.status_code == 200, f"{r.status_code} {r.text[:400]}"
        assert r.json()["review_policy"] == word

    def rule(self, *, base: str | None = None) -> str:
        return str(self.call("namespace.get", {}, "alice", base=base)["review_policy"])

    def set(self, key: str, value: Any, who: str, **more: Any) -> httpx.Response:
        return self.post(
            "memory.set", {"agent": AGENT, "memory_key": key, "value": value, **more}, who
        )

    def get(self, key: str, **more: Any) -> dict[str, Any]:
        """The read of `key`, without the `upstream_unavailable` note a slow upstream
        adds: two reads compare by what they served, and by any other note."""
        got = self.call("memory.get", {"agent": AGENT, "memory_key": key, **more}, "alice")
        notes = [n for n in got.pop("degraded", []) if ": upstream_unavailable" not in n]
        if notes:
            got["degraded"] = notes
        return got

    def unserved(self, key: str, **more: Any) -> None:
        """Fails when `key` is served: a read of the key answers a row that is not a
        proposal, or the listing of what the namespace serves names it."""
        got = self.get(key, **more)
        assert got["found"] is False or got["status"] == "proposed", got

        def _listed() -> dict[str, Any] | None:
            # Under the Postgres authority the listing answers once earlier commits
            # reached ClickHouse.
            r = self.post("memory.list", {"agent": AGENT, **more}, "alice")
            if r.status_code == 503 and r.json()["detail"]["code"] == "PROJECTION_BEHIND":
                return None
            assert r.status_code == 200, f"memory.list: {r.status_code} {r.text[:400]}"
            answer: dict[str, Any] = r.json()
            return answer

        listed = wait_until(_listed, max_wait=15, description="the listing of the namespace")
        assert key not in {entry["memory_key"] for entry in listed["entries"]}, key

    def serves(self, key: str, value: Any, **more: Any) -> dict[str, Any]:
        """The read of `key` once it serves `value`: under the Postgres authority a write
        reaches the read after it answers."""

        def _read() -> dict[str, Any] | None:
            got = self.get(key, **more)
            return got if got["found"] and got["value"] == value else None

        return wait_until(_read, max_wait=15, description=f"{key} to serve the written value")

    def landed(self) -> None:
        """A private-scope write by the service account lands, so a later "nothing was
        stored" is read after a write through the same path was stored."""
        stamp = f"a private note {uuid.uuid4().hex}"
        assert self.set("notes/private", stamp, "bot", user_id="u1").status_code == 200
        self.serves("notes/private", stamp, user_id="u1")


@pytest.fixture
def space(
    mint_test_token: Callable[..., str], control_plane_url: str, strict: str
) -> Iterator[_Space]:
    made = _Space(mint_test_token, control_plane_url, strict)
    try:
        yield made
    finally:
        made.http.close()


def _review_required(r: httpx.Response) -> None:
    assert r.status_code == 403, f"{r.status_code} {r.text[:400]}"
    detail = r.json()["detail"]
    assert detail["code"] == "AUTH_INSUFFICIENT", detail
    assert detail["reason"] == "review_required", detail
    assert detail["message"] == review_policy.REVIEW_REQUIRED, detail


def _proposed(r: httpx.Response, *, dry_run: bool = False) -> dict[str, Any]:
    """The answer of a `memory.set` the rule stored as a proposal, or of its dry run."""
    assert r.status_code == 200, f"{r.status_code} {r.text[:400]}"
    out: dict[str, Any] = r.json()
    assert out["status"] == ("" if dry_run else "proposed"), out
    assert out["dry_run"] is dry_run, out
    assert out["advisories"][0] == review_policy.SET_ADVISORY, out
    return out


def _over_fact(r: httpx.Response) -> None:
    assert r.status_code == 409, f"{r.status_code} {r.text[:400]}"
    detail = r.json()["detail"]
    assert detail["code"] == "KEY_HOLDS_FACT", detail
    assert detail["message"] == review_policy.SET_OVER_FACT, detail


def _stored_keys(ch_client: Any, org: str) -> set[str]:
    rows = ch_client.query(
        "SELECT DISTINCT memory_key FROM loom.memory WHERE org = {org:String}",
        parameters={"org": org},
    ).result_rows
    return {str(r[0]) for r in rows}


def _holds(ch_client: Any, org: str, keys: set[str]) -> None:
    """ClickHouse holds exactly `keys` for the org. Under the Postgres authority a row
    reaches ClickHouse after its write answers, so the read waits for the last of them;
    a key stored beyond `keys` never leaves and fails the wait."""
    wait_until(
        lambda: _stored_keys(ch_client, org) == keys,
        max_wait=15,
        description=f"ClickHouse to hold {sorted(keys)} and nothing else",
    )


# --------------------------------------------------------------------- the refusal


def test_a_service_accounts_new_shared_content_is_refused_and_nothing_is_stored(
    space: _Space, ch_client: Any
) -> None:
    """Fails when a service account changes a served row under the rule through
    `memory.update_by_id` or a `memory.pin` that brings another value, or when a
    refused write leaves a row."""
    space.turn("independent")
    wrote = space.set("facts/owned", "written by a person", "alice")
    assert wrote.status_code == 200, wrote.text
    owned = space.serves("facts/owned", "written by a person")
    space.landed()

    _review_required(
        space.post(
            "memory.update_by_id",
            {"memory_id": owned["memory_id"], "value": "revised by id by a bot"},
            "bot",
        )
    )
    # A pin is a `memory.set`: over a fact it answers what the set answers.
    pin = {"agent": AGENT, "memory_key": "facts/owned", "value": "pinned by a bot"}
    _over_fact(space.post("memory.pin", pin, "bot"))

    space.landed()
    assert space.get("facts/owned") == owned
    assert _stored_keys(ch_client, space.org) == {"facts/owned", "notes/private"}


def test_a_persons_write_and_a_private_scope_write_are_stored_as_before(space: _Space) -> None:
    """Fails when the rule refuses a person, a private scope, or a rewrite that keeps
    the served content."""
    space.turn("independent")
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    space.serves("facts/owned", "written by a person")
    assert space.set("facts/owned", "revised by a person", "alice").status_code == 200
    space.serves("facts/owned", "revised by a person")
    for scope in ({"user_id": "u1"}, {"session_id": "s1"}):
        assert space.set("notes/mine", "a bot's own note", "bot", **scope).status_code == 200
        space.serves("notes/mine", "a bot's own note", **scope)
    # A pin and a new expiry by the service account each write a version that serves the
    # same content.
    same = {"agent": AGENT, "memory_key": "facts/owned"}
    pinned = space.post("memory.pin", {**same, "value": "revised by a person"}, "bot")
    assert pinned.status_code == 200, pinned.text
    wait_until(lambda: space.get("facts/owned")["pinned"] is True, description="the pin")
    touched = space.post("memory.touch", {**same, "ttl_seconds": 86400}, "bot")
    assert touched.status_code == 200, touched.text
    assert space.get("facts/owned")["value"] == "revised by a person"
    # A pin that brings another value is new content over a fact.
    _over_fact(space.post("memory.pin", {**same, "value": "pinned by a bot"}, "bot"))


def test_a_rewrite_of_a_row_stored_with_date_inference_on_keeps_the_served_content(
    space: _Space, ch_client: Any
) -> None:
    """Fails when the commit check reads the object of a version written without a new
    value from its JSON column: the column of a row stored with date inference on renders
    `2024-1-1` as `2024-01-01`, so a service account's new expiry reads as new content
    and is refused with 403. A promotion of the row shares the value as it was written."""
    if space.http.get(f"{space.main}/v1/health").json().get("storage_authority") == "postgres":
        pytest.skip("the JSON column serves no read under the Postgres authority")
    space.turn("independent")
    written = {"day": "2024-1-1", "plain": "written by a person"}
    assert space.set("facts/period", written, "alice").status_code == 200
    served = space.serves("facts/period", written)
    me = {"org": space.org, "namespace": NS}
    _store_with_inference(ch_client, me, "facts/period")
    types, rendered = _stored_types(ch_client, me, "facts/period")
    assert "Date" in types and json.loads(rendered)["day"] == "2024-01-01", (types, rendered)

    same = {"agent": AGENT, "memory_key": "facts/period"}
    touched = space.post("memory.touch", {**same, "ttl_seconds": 86400}, "bot")
    assert touched.status_code == 200, touched.text
    got = space.get("facts/period")
    assert (got["value"], got["content_sha256"]) == (written, served["content_sha256"])
    assert got["expires_at"] is not None, got

    promoted = space.post("memory.promote", {**same, "target_key": "shared/period"}, "alice")
    assert promoted.status_code == 200, promoted.text
    shared = ch_client.query(
        "SELECT value FROM loom.shared FINAL WHERE org = {org:String} "
        "AND namespace = {ns:String} AND memory_key = 'shared/period'",
        parameters={"org": space.org, "ns": NS},
    ).result_rows
    assert [json.loads(row[0]) for row in shared] == [written]


def test_after_one_process_turns_the_policy_on_the_next_write_through_another_is_not_served(
    space: _Space,
) -> None:
    """Fails when a write through one server is served after another server answered the
    turn-on: the rule is read at every write, never from a process's cache."""
    assert space.register().json()["review_policy"] == "off"
    assert space.set("facts/before", "from a bot", "bot").status_code == 200
    space.turn("independent")
    _proposed(space.set("facts/after", "from a bot", "bot"))
    space.unserved("facts/after")
    assert space.rule() == space.rule(base=space.strict) == "independent"
    listed = space.call("namespace.list", {}, "owner")["rows"]
    assert [r["review_policy"] for r in listed if r["namespace"] == NS] == ["independent"]
    space.turn("off")
    # The proposal stays one until a person accepts it; the next new key is served.
    assert space.set("facts/later", "from a bot", "bot").status_code == 200
    space.serves("facts/later", "from a bot")
    space.unserved("facts/after")


async def _retire(org: str, key: str) -> None:
    """Tombstone `key` as an expiry does, so `memory.restore` can serve it again."""
    if pg.enabled():
        await pg.open_pool()
    try:
        await retire_reversibly(
            MemoryDeleteInput(org=org, namespace=NS, agent=AGENT, memory_key=key)
        )
    finally:
        if pg.enabled():
            await pg.close_pool()


async def test_a_restore_by_a_service_account_is_refused_and_by_a_person_is_stored(
    space: _Space,
) -> None:
    """Fails when a service account brings a retired row back under the rule, or when a
    person no longer can."""
    assert space.set("facts/retired", "served once", "alice").status_code == 200
    await asyncio.to_thread(space.serves, "facts/retired", "served once")
    await _retire(space.org, "facts/retired")
    await asyncio.to_thread(
        wait_until, lambda: not space.get("facts/retired")["found"], description="the retirement"
    )
    space.turn("independent")
    restore = {"agent": AGENT, "memory_key": "facts/retired"}
    _review_required(space.post("memory.restore", restore, "bot"))
    assert space.get("facts/retired")["found"] is False
    restored = space.post("memory.restore", restore, "alice")
    assert restored.status_code == 200, restored.text
    await asyncio.to_thread(space.serves, "facts/retired", "served once")


# ------------------------------------------------------------- changing the rule


def test_a_service_account_cannot_change_the_policy(space: _Space) -> None:
    """Fails when a service account that administers the namespace turns the rule on or
    off, or when a call of its that leaves the rule alone is refused or resets it."""
    assert space.register().status_code == 200

    def _refused(word: str) -> None:
        r = space.register("bot", review_policy=word)
        assert r.status_code == 403, f"{r.status_code} {r.text[:400]}"
        detail = r.json()["detail"]
        assert detail["code"] == "AUTH_INSUFFICIENT", detail
        assert detail["message"] == "Only a person can change a namespace's review policy."

    _refused("independent")
    assert space.rule() == "off"
    space.turn("independent")
    _refused("off")
    assert space.rule() == "independent"
    # The value it holds, or none, changes nothing and is taken.
    assert space.register("bot", review_policy="independent").status_code == 200
    kept = space.register("bot", description="described by a bot")
    assert kept.status_code == 200 and kept.json()["review_policy"] == "independent"
    assert space.rule() == "independent"


def test_turning_on_without_required_sign_in_is_refused(space: _Space) -> None:
    """Fails when a server that takes calls without a token turns the rule on: every
    such call would be judged as no person's."""

    def _signed_out(r: httpx.Response, text: str) -> None:
        assert r.status_code == 422, f"{r.status_code} {r.text[:400]}"
        detail = r.json()["detail"]
        assert (detail["code"], detail["reason"]) == ("VALIDATION_FAILED", "signed_out"), detail
        assert detail["message"] == text, detail

    body = {"owner_email": ALICE, "review_policy": "independent"}
    _signed_out(
        space.post("namespace.register", body, "alice"),
        "This server does not require sign-in, so independent review cannot be turned on.",
    )
    _signed_out(
        space.post("namespace.register", body, None),
        "Sign in to change a namespace's review policy.",
    )
    # Nothing was registered by either, and `off` on a fresh row changes no rule.
    assert space.call("namespace.get", {}, "alice")["found"] is False
    fresh = space.post(
        "namespace.register", {"owner_email": ALICE, "review_policy": "off"}, "alice"
    )
    assert fresh.status_code == 200 and fresh.json()["review_policy"] == "off"


def test_a_changed_rule_leaves_an_audit_row_naming_the_person(
    space: _Space, ch_client: Any
) -> None:
    """Fails when a change of the rule leaves no audit row, names another actor, or when
    a register that leaves the rule alone writes one."""
    space.turn("independent")
    assert space.register(description="no change of the rule").status_code == 200
    space.turn("off")

    def _rows() -> list[tuple[str, dict[str, Any]]] | None:
        got = ch_client.query(
            "SELECT actor, subject FROM loom.audit_log WHERE org = {org:String} "
            "AND namespace = {ns:String} AND event_type = 'namespace.review_policy' ORDER BY ts",
            parameters={"org": space.org, "ns": NS},
        ).result_rows
        return [(str(a), json.loads(s)) for a, s in got] if len(got) >= 2 else None

    rows = wait_until(_rows, description="the two audit rows")
    assert rows == [
        (f"human:{ALICE}", {"from": "off", "to": "independent"}),
        (f"human:{ALICE}", {"from": "independent", "to": "off"}),
    ]


# ------------------------------------------------------------ the row's other writers


def test_a_namespace_row_written_without_the_column_reads_as_off(
    space: _Space, ch_client: Any
) -> None:
    """A build that predates the column rewrites the row without it. Fails when such a
    row reads as anything but off."""
    space.turn("independent")
    columns = [
        str(r[0])
        for r in ch_client.query(
            "SELECT name FROM system.columns WHERE database = 'loom' AND table = 'namespaces' "
            "AND default_kind NOT IN ('MATERIALIZED', 'ALIAS') AND name != 'review_policy' "
            "ORDER BY position"
        ).result_rows
    ]
    assert "updated_at" in columns
    selected = ", ".join(
        "updated_at + INTERVAL 1 SECOND AS updated_at" if c == "updated_at" else f"`{c}`"
        for c in columns
    )
    ch_client.command(
        f"INSERT INTO loom.namespaces ({', '.join(f'`{c}`' for c in columns)}) "
        f"SELECT {selected} FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": space.org, "ns": NS},
    )
    assert space.rule() == "off"
    assert space.set("facts/new", "from a bot", "bot").status_code == 200


async def test_another_ops_rewrite_of_the_namespace_row_keeps_the_rule(
    space: _Space, connected: Any
) -> None:
    """Fails when the conversation-logging switch, a delete or a register that names
    other settings writes the row without the rule it held."""
    from server.identity.app.conversation_logging import set_conversation_logging

    space.turn("independent")
    await set_conversation_logging(space.org, NS, True)
    assert space.rule() == "independent"
    assert space.call("namespace.delete", {}, "alice", base=space.strict)["deleted"] is True
    back = space.register(active=True, description="registered again")
    assert back.status_code == 200 and back.json()["review_policy"] == "independent"
    assert space.rule() == "independent"
    _proposed(space.set("facts/new", "from a bot", "bot"))


# ----------------------------------------------------------- the operator's import


def _instance(*args: str) -> subprocess.CompletedProcess[str]:
    """`loom instance <args>` as an operator runs it: a process of its own, whose writes
    name `process:cli:instance`."""
    return subprocess.run(
        [sys.executable, "-m", "server.cli", "instance", *args],
        cwd=ROOT,
        env=os.environ,
        capture_output=True,
        text=True,
        timeout=300,
    )


def test_an_instance_import_restores_served_rows_into_a_namespace_with_the_rule_on(
    space: _Space,
    mint_test_token: Callable[..., str],
    control_plane_url: str,
    strict: str,
    tmp_path: Path,
) -> None:
    """Fails when the rule refuses the operator's import, which writes as no person: its
    restore into a namespace it created with the source's rule on, or its merge into a
    namespace whose rule a person turned on. Fails too when either namespace reads `off`
    afterwards, or stores a service account's new content."""
    restored, merged = "the release train leaves on Tuesdays", "the freeze starts on Friday"
    source = _Space(mint_test_token, control_plane_url, strict)
    try:
        # Shared rows the source serves: in a namespace whose rule is then turned on,
        # which the import creates, and in one the target's own `team` takes in.
        there = {"namespace": "reviewed"}
        assert source.register(**there).status_code == 200
        assert source.set("facts/restored", restored, "bot", **there).status_code == 200
        assert source.register(**there, review_policy="independent").status_code == 200
        assert source.register().status_code == 200
        assert source.set("facts/merged", merged, "bot").status_code == 200
        source.serves("facts/restored", restored, **there)
        source.serves("facts/merged", merged)
    finally:
        source.http.close()
    space.turn("independent")

    bundle, mapping = tmp_path / "bundle", tmp_path / "map.yaml"
    chosen = ("--namespace", "reviewed", "--namespace", NS)  # not the person's own one
    exported = _instance("export", "--org", source.org, *chosen, "--out", str(bundle))
    assert exported.returncode == 0, exported.stderr
    decisions = {"namespaces": {f"{source.org}/{NS}": {"merge": NS}}}
    mapping.write_text(yaml.safe_dump({"orgs": {source.org: space.org}, **decisions}))
    dry = _instance("import", "--bundle", str(bundle), "--map", str(mapping))
    assert dry.returncode == 0, dry.stdout + dry.stderr
    digest = re.search(r"^plan (\w+)$", dry.stdout, re.M)
    assert digest, dry.stdout
    plan = ("--map", str(mapping), "--expect-plan", digest[1], "--apply")
    applied = _instance("import", "--bundle", str(bundle), *plan)
    assert applied.returncode == 0, applied.stdout + applied.stderr

    for namespace, key, value in (
        ("reviewed", "facts/restored", restored),
        (NS, "facts/merged", merged),
    ):
        landed = space.serves(key, value, namespace=namespace)
        assert (landed["actor"], landed["source_class"]) == ("process:cli:instance", "imported")
        rule = space.call("namespace.get", {"namespace": namespace}, "alice")["review_policy"]
        assert rule == "independent", namespace
        _proposed(space.set("facts/new", "from a bot", "bot", namespace=namespace))
        space.unserved("facts/new", namespace=namespace)


# -------------------------------------------------------------- in this process


@pytest.fixture
async def connected() -> AsyncIterator[Any]:
    ch = get_client()
    await ch.connect()
    if pg.enabled():
        await pg.open_pool()
    try:
        yield ch
    finally:
        if pg.enabled():
            await pg.close_pool()
        await ch.disconnect()


@pytest.fixture
def writing_as() -> Iterator[Callable[[str], None]]:
    """Set who this process's writes are judged and audited as; the wired writer is back
    after the test."""
    wired = review_gate._writer, pg_publish._writer

    def _as(actor: str) -> None:
        review_gate.use_writer(lambda: actor)
        pg_publish.use_writer(lambda: actor)

    yield _as
    review_gate.use_writer(wired[0])
    if wired[1] is not None:
        pg_publish.use_writer(wired[1])


def _write(org: str, key: str, namespace: str = NS) -> MemorySetInput:
    return MemorySetInput(
        org=org,
        namespace=namespace,
        agent=AGENT,
        memory_key=key,
        memory_type="episodic",
        value=f"{key} {uuid.uuid4().hex}",
    )


async def _keys(ch: Any, org: str) -> set[str]:
    """The keys the authority and ClickHouse hold for the org."""
    rows = await ch.query_all(
        "SELECT DISTINCT memory_key FROM loom.memory WHERE org = {org:String}",
        params={"org": org},
    )
    keys = {str(r["memory_key"]) for r in rows}
    if pg.enabled():
        async with pg.transaction() as conn:
            heads = await conn.fetch(
                "SELECT memory_key FROM loom.memory_current WHERE org = $1", org
            )
        keys |= {str(h["memory_key"]) for h in heads}
    return keys


async def test_a_failed_policy_read_refuses_a_service_account_with_503_in_both_kinds_of_namespace(
    space: _Space,
    connected: Any,
    writing_as: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fails when a write by a writer who is not a person is stored without its rule,
    in a namespace with the rule on or off, or when the read's failure reaches a person."""
    space.turn("independent")  # NS holds the rule; "open" has no row and reads as off

    async def _down(_ch: Any, _org: str, _namespaces: Any) -> dict[str, str]:
        raise ConnectionError("the namespace table is unreachable")

    monkeypatch.setattr(review_gate, "read", _down)
    writing_as("process:release-bot")
    for namespace in (NS, "open"):
        with pytest.raises(OverloadedError) as refused:
            await handle_memory_set(_write(space.org, "facts/unread", namespace))
        assert refused.value.status_code == 503
        assert refused.value.to_detail() == {
            "code": "OVERLOADED",
            "message": "the namespace's review rule could not be read; nothing was written",
            "retry_after_s": 1,
        }
    writing_as(f"human:{ALICE}")
    for namespace in (NS, "open"):
        await handle_memory_set(_write(space.org, "facts/person", namespace))
    assert await _keys(connected, space.org) == {"facts/person"}


async def test_a_namespace_table_outage_stores_nothing(
    space: _Space,
    connected: Any,
    writing_as: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rule read fails for a run of writes. Fails when any row of a service account
    lands during the outage, when a person's write is refused during it, or when the
    service account's writes do not land once the read answers again."""
    read = review_gate.read
    outage = {"on": True, "reads": 0}

    async def _flaky(ch: Any, org: str, namespaces: Any) -> dict[str, str]:
        outage["reads"] += 1
        if outage["on"]:
            raise TimeoutError("the namespace table did not answer")
        return await read(ch, org, namespaces)

    monkeypatch.setattr(review_gate, "read", _flaky)
    for n in range(8):
        writing_as("process:release-bot")
        with pytest.raises(OverloadedError):
            await handle_memory_set(_write(space.org, f"outage/bot/{n}"))
        writing_as(f"human:{ALICE}")
        await handle_memory_set(_write(space.org, f"outage/person/{n}"))
    assert outage["reads"] == 8, "a person's write read the rule, or a bot's did not"
    assert await _keys(connected, space.org) == {f"outage/person/{n}" for n in range(8)}
    outage["on"] = False
    writing_as("process:release-bot")
    await handle_memory_set(_write(space.org, "outage/bot/after"))
    assert "outage/bot/after" in await _keys(connected, space.org)


async def _statements(ch: Any, tag: str) -> tuple[dict[int, str], int]:
    """(shape -> one statement of it, for the statements over the namespace registry and
    the memory tables; how many of them read the review rule) this process sent tagged
    `tag`. A timed poll of another table (a cache's watermark) falls under whichever
    write is running."""
    rows = await ch.query_all(
        "SELECT normalized_query_hash AS shape, any(query) AS statement, "
        "countIf(position(query, 'toString(review_policy) AS review_policy') > 0) AS rule "
        "FROM system.query_log WHERE type = 'QueryFinish' "
        "AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String})) "
        "AND (position(query, 'loom.namespaces') > 0 OR position(query, 'loom.memory') > 0) "
        "GROUP BY shape",
        params={"tag": tag, "tag_sp": f"{tag} "},
    )
    shapes = {int(r["shape"]): str(r["statement"])[:300] for r in rows}
    return shapes, sum(int(r["rule"]) for r in rows)


async def test_a_person_issues_the_statements_of_main_and_a_service_account_exactly_one_more(
    space: _Space, connected: Any, writing_as: Callable[[str], None]
) -> None:
    """With the rule off. Fails when a person's write reads the rule, when a service
    account's write does not read it exactly once, or when every write of a service
    account sends a statement over the namespace registry or the memory tables, other
    than that read, that no write of a person sends.

    The statements are compared by shape, write by write: a write's follow-up work runs
    after it answers and a cache refills on its own clock, so two writes do not send the
    same number, and a statement only some writes send is not a write's own."""
    tag, rounds = f"review-policy-{uuid.uuid4().hex}", 4
    for who in ("human:" + ALICE, "process:release-bot"):  # the namespace's first writes
        writing_as(who)
        await handle_memory_set(_write(space.org, f"warm/{who}"))
    for n in range(rounds):
        writing_as(f"human:{ALICE}")
        set_query_tag(f"{tag}-person-{n}")
        await handle_memory_set(_write(space.org, f"measured/person/{n}"))
        writing_as("process:release-bot")
        set_query_tag(f"{tag}-bot-{n}")
        await handle_memory_set(_write(space.org, f"measured/bot/{n}"))
    set_query_tag("")
    await connected.execute("SYSTEM FLUSH LOGS query_log")
    people = [await _statements(connected, f"{tag}-person-{n}") for n in range(rounds)]
    bots = [await _statements(connected, f"{tag}-bot-{n}") for n in range(rounds)]
    assert [rule for _, rule in people] == [0] * rounds
    assert [rule for _, rule in bots] == [1] * rounds
    assert all(shapes for shapes, _ in people), "a person's write logged no statement"
    of_a_person = set().union(*(shapes for shapes, _ in people))
    every_bot_write = set.intersection(*(set(shapes) for shapes, _ in bots))
    more = {shape: bots[0][0][shape] for shape in every_bot_write - of_a_person}
    assert len(more) == 1, more
    assert "toString(review_policy) AS review_policy" in next(iter(more.values())), more


# ----------------------------------------------------------------------- the race


async def test_a_set_racing_the_turn_on_is_a_proposal_or_was_served_before_it(
    space: _Space,
) -> None:
    """Fifty service account writes to new keys while a person turns the rule on
    through another server. Fails when a write that began after the turn-on answered is
    served, when a proposal is served, or when a write that answered as served is
    lost."""
    writes, at_once, turn_on_after = 50, 8, 12
    assert space.register().status_code == 200
    headers = {"Authorization": f"Bearer {space.tokens['bot']}"}
    gate = asyncio.Semaphore(at_once)
    answered = asyncio.Event()
    rule_on = asyncio.Event()
    done = 0
    turned_on_at: list[float] = []
    # key -> (when its last send began, the row's status in a 200, else '')
    sent: dict[str, tuple[float, str]] = {}
    # key -> the answer of a write that stored nothing
    unstored: dict[str, str] = {}

    async with httpx.AsyncClient(base_url=space.main, timeout=120, headers=headers) as http:

        async def _one(n: int) -> None:
            nonlocal done
            key = f"race/{n}"
            began = 0.0
            if n >= writes - at_once:  # the last ones begin after the turn-on answered
                await rule_on.wait()

            async def _send() -> httpx.Response:
                nonlocal began
                began = time.monotonic()
                body = {"org": space.org, "namespace": NS, "agent": AGENT}
                return await http.post(
                    "/v1/memory.set", json={**body, "memory_key": key, "value": f"value {n}"}
                )

            async with gate:
                r = await past_rate_limit(_send)
            if r.status_code == 200:
                sent[key] = (began, str(r.json()["status"]))
                if sent[key][1] == "proposed":
                    _proposed(r)
            else:
                sent[key] = (began, "")
                unstored[key] = str(r.json()["detail"]["code"])
            done += 1
            if done >= turn_on_after:
                answered.set()

        async def _turn_on() -> None:
            await answered.wait()
            await asyncio.to_thread(space.turn, "independent")
            turned_on_at.append(time.monotonic())
            rule_on.set()

        await asyncio.gather(_turn_on(), *(_one(n) for n in range(writes)))

    (turned_on,) = turned_on_at
    # Under the Postgres authority a write may answer a retryable 503 and store nothing:
    # `ADMISSION_CONTENDED` when a policy generation or the namespace's commits kept moving
    # under it, `PROJECTION_BEHIND` when earlier commits are not yet in ClickHouse. No
    # other answer stores nothing: the rule refuses no write to a new key.
    assert set(unstored.values()) <= {"ADMISSION_CONTENDED", "PROJECTION_BEHIND"}, unstored
    assert {status for _, status in sent.values()} <= {"active", "proposed", ""}, sent
    late = {key for key, (began, _) in sent.items() if began > turned_on}
    assert late, "no write began after the turn-on answered"
    after = {sent[key][1] for key in late}
    assert "active" not in after and "proposed" in after, ({k: sent[k] for k in late}, unstored)
    served = {key for key, (_, status) in sent.items() if status == "active"}
    assert served, "no write was served before the turn-on"
    for key in sorted(served):
        await asyncio.to_thread(space.serves, key, f"value {key.removeprefix('race/')}")
    for key in sorted(set(sent) - served):
        space.unserved(key)


# ----------------------------------------------------- under the Postgres authority


@pytest.fixture
async def pg_authority(control_plane_url: str) -> None:
    """Skips unless the server under test and this process run the Postgres authority."""
    async with httpx.AsyncClient(base_url=control_plane_url, timeout=10) as c:
        health = (await c.get("/v1/health")).json()
    if health.get("storage_authority") != "postgres" or not pg.enabled():
        pytest.skip("the server under test is not of the Postgres authority")


async def _heads(org: str) -> set[str]:
    """The keys whose Postgres head is served."""
    async with pg.transaction() as conn:
        rows = await conn.fetch(
            "SELECT memory_key FROM loom.memory_current WHERE org = $1 "
            "AND row->>'tombstoned_at' IS NULL "
            "AND coalesce(row->>'status', 'active') IN ('active', 'conflicted')",
            org,
        )
    return {str(r["memory_key"]) for r in rows}


async def test_the_policy_holds_under_the_postgres_authority(
    pg_authority: None, space: _Space, connected: Any
) -> None:
    """Fails when the Postgres commit stores a service account's new shared content
    under the rule, or refuses a person's."""
    space.turn("independent")
    _proposed(space.set("facts/new", "from a bot", "bot"))
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    assert space.set("notes/mine", "a bot's own note", "bot", user_id="u1").status_code == 200
    assert await _heads(space.org) == {"facts/owned", "notes/mine"}


async def test_a_restore_racing_the_turn_on_is_refused_under_the_postgres_authority(
    pg_authority: None,
    space: _Space,
    connected: Any,
    writing_as: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The rule is turned on between a restore's read of it and its commit. Fails when
    the commit does not hold the policy generation it read the rule under, so the
    restored row is served."""
    assert space.set("facts/retired", "served once", "alice").status_code == 200
    await asyncio.to_thread(space.serves, "facts/retired", "served once")
    await retire_reversibly(
        MemoryDeleteInput(org=space.org, namespace=NS, agent=AGENT, memory_key="facts/retired")
    )
    rules_for = review_gate.rules_for
    raced: list[dict[tuple[str, str], str]] = []

    async def _then_turned_on(rows: Any, *, writer: str, ch: Any) -> dict[tuple[str, str], str]:
        rules = await rules_for(rows, writer=writer, ch=ch)
        if not raced:
            # The register's committed insert and its policy bump land before it answers.
            await asyncio.to_thread(space.turn, "independent")
        raced.append(rules)
        return rules

    monkeypatch.setattr(review_gate, "rules_for", _then_turned_on)
    writing_as("process:release-bot")
    restore = MemoryRestoreInput(
        org=space.org, namespace=NS, agent=AGENT, memory_key="facts/retired"
    )
    with pytest.raises((pg_memory.AdmissionContendedError, AuthInsufficientError)):
        await handle_memory_restore(restore)
    assert raced and raced[0] == {(space.org, NS): ""}, "the first read saw the rule off"
    assert "facts/retired" not in await _heads(space.org)
    assert space.get("facts/retired")["found"] is False


# ------------------------------------------------ what a covered memory.set stores


def _rows(ch_client: Any, org: str, key: str) -> list[tuple[str, int, str]]:
    """(status, requires_review, actor) of each live row the org holds under `key`."""
    got = ch_client.query(
        "SELECT toString(status), requires_review, actor FROM loom.memory FINAL "
        "WHERE org = {org:String} AND memory_key = {key:String} AND tombstoned_at IS NULL",
        parameters={"org": org, "key": key},
    ).result_rows
    return [(str(s), int(r), str(a)) for s, r, a in got]


def _pending(space: _Space, key: str, **more: Any) -> dict[str, Any]:
    """The pending proposal of `key`, once the Proposals list serves it."""

    def _listed() -> dict[str, Any] | None:
        listed = space.call("memory.proposals", {"memory_keys": [key], **more}, "alice")
        found = [p for p in listed["proposals"] if p["memory_key"] == key]
        assert len(found) <= 1, found
        return found[0] if found else None

    return wait_until(_listed, description=f"the proposal of {key}")


def _accept(space: _Space, key: str) -> None:
    """A person accepts the pending proposal of `key`, by the hash of the text read."""
    read = space.call("memory.get_by_id", {"memory_id": _pending(space, key)["memory_id"]}, "alice")
    decided = space.call(
        "memory.proposal_decide",
        {
            "memory_keys": [key],
            "decision": "accept",
            "approved_sha256": {key: read["content_sha256"]},
        },
        "alice",
    )
    assert [(d["memory_key"], d["decided"]) for d in decided["results"]] == [(key, True)], decided


def _recalled(space: _Space, query: str) -> set[str]:
    hits = space.call("memory.search", {"agent": AGENT, "query": query}, "alice")["results"]
    return {str(h["memory_key"]) for h in hits}


def test_a_service_accounts_write_to_a_new_key_is_a_proposal_and_says_why(
    space: _Space, ch_client: Any
) -> None:
    """Fails when the row is served, when `status` is not `proposed`, or when the
    advisory or its text is missing."""
    space.turn("independent")
    out = _proposed(space.set("facts/new", "the release train leaves on Tuesdays", "bot"))
    assert out["advisories"][0].startswith("review_required: "), out
    assert out["advisories"][0].endswith(
        "the write is stored as a proposal and is served after an admin accepts it."
    )
    space.landed()
    space.unserved("facts/new")
    pending = _pending(space, "facts/new")
    assert pending["memory_id"] == out["memory_id"]
    assert not review_policy.is_person(pending["actor"]) and pending["actor"].endswith(BOT)
    (row,) = wait_until(
        lambda: _rows(ch_client, space.org, "facts/new"), description="the stored proposal"
    )
    assert row == ("proposed", 1, pending["actor"])


def test_with_an_unparseable_policy_a_service_accounts_write_to_a_new_key_is_a_proposal(
    space: _Space, ch_client: Any
) -> None:
    """A rule word this build does not know. Fails when it reads as off: the write
    would be served."""
    space.turn("independent")
    ch_client.command(
        "INSERT INTO loom.namespaces SELECT * REPLACE ('a-later-rule' AS review_policy, "
        "updated_at + INTERVAL 1 SECOND AS updated_at) FROM loom.namespaces FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String}",
        parameters={"org": space.org, "ns": NS},
    )
    assert space.rule() == "a-later-rule"
    _proposed(space.set("facts/new", "from a bot", "bot"))
    space.landed()
    space.unserved("facts/new")
    assert _pending(space, "facts/new")["memory_key"] == "facts/new"


def test_a_service_accounts_write_over_a_fact_is_refused_names_the_correction_and_leaves_the_fact(
    space: _Space, ch_client: Any
) -> None:
    """Fails when the write over a key that holds a fact is stored, when its refusal is
    not the 409 that names the correction, or when any field of the fact changed."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    owned = space.serves("facts/owned", "written by a person")
    space.turn("independent")
    refused = space.set("facts/owned", "revised by a bot", "bot")
    _over_fact(refused)
    assert "knowledge.corrections.open" in refused.json()["detail"]["message"]
    # A write that sent `proposed` itself keeps the refusal it has without the rule.
    own = space.set("facts/owned", "proposed by a bot", "bot", proposed=True)
    assert own.status_code == 409, own.text
    detail = own.json()["detail"]
    assert detail["code"] == "KEY_HOLDS_FACT" and "Propose under a new key" in detail["message"]
    space.landed()
    assert space.get("facts/owned") == owned
    assert [r[0] for r in _rows(ch_client, space.org, "facts/owned")] == ["active"]


@pytest.mark.parametrize("keep_redirect", [True, False])
def test_a_service_accounts_move_is_refused_and_the_fact_stays_served(
    space: _Space, ch_client: Any, keep_redirect: bool
) -> None:
    """`memory.move` retires its source for the row it writes. Fails when that row is
    stored as a proposal: the fact would be served under neither key."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    owned = space.serves("facts/owned", "written by a person")
    space.turn("independent")
    move = {"agent": AGENT, "from_key": "facts/owned", "to_key": "facts/renamed"}
    _review_required(space.post("memory.move", {**move, "keep_redirect": keep_redirect}, "bot"))
    space.landed()
    assert space.get("facts/owned") == owned
    _holds(ch_client, space.org, {"facts/owned", "notes/private"})
    # A person's move is served as before.
    moved = space.call("memory.move", {**move, "keep_redirect": keep_redirect}, "alice")
    assert moved["to_key"] == "facts/renamed", moved
    space.serves("facts/renamed", "written by a person")


def test_the_proposal_is_not_recalled_until_an_admin_accepts_it(space: _Space) -> None:
    """Fails when recall or a read serves the proposal before a person accepts it, or
    does not serve it afterwards."""
    said = "the quarterly freeze starts on the ninth of December"
    space.turn("independent")
    _proposed(space.set("facts/freeze", said, "bot"))
    space.landed()
    _pending(space, "facts/freeze")
    space.unserved("facts/freeze")
    assert "facts/freeze" not in _recalled(space, said)
    _accept(space, "facts/freeze")
    served = space.serves("facts/freeze", said)
    assert served["status"] == "active", served
    wait_until(lambda: "facts/freeze" in _recalled(space, said), description="the recall")


def test_a_second_write_of_the_key_revises_the_same_proposal(space: _Space, ch_client: Any) -> None:
    """Fails when two writes of one key leave two pending proposals, or when the second
    does not replace the first's value."""
    space.turn("independent")
    first = _proposed(space.set("facts/new", "the first wording", "bot"))
    second = _proposed(space.set("facts/new", "the second wording", "bot"))
    assert second["memory_id"] == first["memory_id"]
    again = _proposed(space.set("facts/new", "the second wording", "bot"))
    assert again["memory_id"] == first["memory_id"]

    def _second() -> dict[str, Any] | None:
        pending = _pending(space, "facts/new")
        return pending if "second" in pending["value_preview"] else None

    wait_until(_second, description="the second wording on the proposal")
    listed = space.call("memory.proposals", {}, "alice")
    assert [p["memory_key"] for p in listed["proposals"]] == ["facts/new"]
    assert [r[0] for r in _rows(ch_client, space.org, "facts/new")] == ["proposed"]
    space.unserved("facts/new")


def test_a_dry_run_reports_the_same_outcome(space: _Space, ch_client: Any) -> None:
    """Fails when a dry run stores a row, answers a new key without the advisory, or
    answers a key that holds a fact with anything but the 409."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    space.serves("facts/owned", "written by a person")
    space.turn("independent")
    dry = _proposed(space.set("facts/new", "from a bot", "bot", dry_run=True), dry_run=True)
    assert dry["version"] == 0 and dry["noop"] is True, dry
    _over_fact(space.set("facts/owned", "revised by a bot", "bot", dry_run=True))
    space.landed()
    _holds(ch_client, space.org, {"facts/owned", "notes/private"})
    assert space.call("memory.proposals", {}, "alice")["proposals"] == []


def test_a_restatement_of_the_served_value_is_stored_as_before(space: _Space) -> None:
    """Fails when the same bytes over the served row become a proposal or are refused:
    a restatement adds no content."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    space.serves("facts/owned", "written by a person")
    space.turn("independent")
    restated = space.set("facts/owned", "written by a person", "bot")
    assert restated.status_code == 200, restated.text
    out = restated.json()
    assert out["status"] != "proposed" and out["advisories"] == [], out
    served = space.serves("facts/owned", "written by a person")
    assert served["status"] == "active", served
    assert space.call("memory.proposals", {}, "alice")["proposals"] == []


def test_the_default_changes_nothing(space: _Space) -> None:
    """With the rule off. Fails when a service account's write is not served, or
    carries the advisory."""
    assert space.register().json()["review_policy"] == "off"
    wrote = space.set("facts/new", "from a bot", "bot")
    assert wrote.status_code == 200, wrote.text
    out = wrote.json()
    assert (out["status"], out["advisories"]) == ("active", []), out
    assert space.serves("facts/new", "from a bot")["status"] == "active"
    revised = space.set("facts/new", "revised by a bot", "bot")
    assert revised.status_code == 200 and revised.json()["advisories"] == [], revised.text
    space.serves("facts/new", "revised by a bot")


def test_a_person_signed_in_through_an_mcp_client_is_stored_as_before(space: _Space) -> None:
    """A person's token over the MCP transport. Fails when the rule makes the write a
    proposal: the transport does not decide who writes."""
    space.turn("independent")
    arguments = {"org": space.org, "namespace": NS, "agent": AGENT}
    arguments |= {"memory_key": "facts/mcp", "value": "written by a person over MCP"}
    call = {"name": "loom_op", "arguments": {"op": "memory.set", "arguments": arguments}}
    answered = space.http.post(
        f"{space.main}/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": call},
        headers={"Authorization": f"Bearer {space.tokens['alice']}"},
    )
    assert answered.status_code == 200, answered.text[:400]
    result = answered.json()["result"]
    assert result.get("isError") is not True, result
    out = result["structuredContent"]
    assert out["status"] == "active" and out["advisories"] == [], out
    assert space.serves("facts/mcp", "written by a person over MCP")["status"] == "active"


def test_a_service_accounts_private_scope_write_is_stored_as_before(space: _Space) -> None:
    """Fails when a write to a user's or a session's scope becomes a proposal."""
    space.turn("independent")
    for scope in ({"user_id": "u1"}, {"session_id": "s1"}):
        wrote = space.set("notes/mine", "a bot's own note", "bot", **scope)
        assert wrote.status_code == 200, wrote.text
        out = wrote.json()
        assert (out["status"], out["advisories"]) == ("active", []), out
        assert space.serves("notes/mine", "a bot's own note", **scope)["status"] == "active"


async def _count(ch: Any, tag: str, needle: str) -> int:
    """How many statements this process sent tagged `tag` hold `needle`. A needle of
    `_SENT_BY` must still be in the source of the function that sends it: a copy of a
    statement that changed counts nothing, and would pass an assertion of `== 0`."""
    if needle in _SENT_BY:
        sender = _SENT_BY[needle]
        assert needle in inspect.getsource(sender), f"{sender.__qualname__} sends no {needle!r}"
    row = await ch.query_one(
        "SELECT count() AS n FROM system.query_log WHERE type = 'QueryFinish' "
        "AND (log_comment = {tag:String} OR startsWith(log_comment, {tag_sp:String})) "
        "AND position(query, {needle:String}) > 0 AND position(query, 'system.query_log') = 0",
        params={"tag": tag, "tag_sp": f"{tag} ", "needle": needle},
    )
    return int(row["n"])


RULE_READ = "toString(review_policy) AS review_policy"
HELD_KEYS_READ = "SELECT memory_key, groupArray(toString(memory_id)) AS ids"
_SENT_BY: dict[str, Callable[..., Any]] = {
    RULE_READ: review_gate.read,
    HELD_KEYS_READ: reads.fact_ids_by_keys,
}


async def test_a_covered_set_issues_exactly_one_rule_read(
    space: _Space, connected: Any, writing_as: Callable[[str], None]
) -> None:
    """With the rule on. Fails when a covered write stored as a proposal reads the rule
    twice (once for its outcome, once at its commit), or not at all."""
    space.turn("independent")
    writing_as("process:release-bot")
    tag = f"review-set-{uuid.uuid4().hex}"
    set_query_tag(tag)
    out = await handle_memory_set(_write(space.org, "measured/new"))
    set_query_tag("")
    assert out.status == "proposed" and out.advisories == [review_policy.SET_ADVISORY]
    await connected.execute("SYSTEM FLUSH LOGS query_log")
    # Under the Postgres authority the write reads and commits its key there, and no
    # ClickHouse statement of the request names the memory table.
    if not pg.enabled():
        assert await _count(connected, tag, "loom.memory") > 0, "the write logged no statement"
    assert await _count(connected, tag, RULE_READ) == 1


# ------------------------------------------------- what a covered batch stores


def _entries(*pairs: tuple[str, str]) -> list[dict[str, Any]]:
    return [{"memory_key": key, "value": value} for key, value in pairs]


def _bulk(space: _Space, entries: list[dict[str, Any]], who: str, **more: Any) -> dict[str, Any]:
    return space.call("memory.bulk_set", {"agent": AGENT, "entries": entries, **more}, who)


def test_a_bulk_write_answers_each_entry(space: _Space, ch_client: Any) -> None:
    """A new key and a held key in one call. Fails when the new key is served or
    missing from `proposed[]`, when the held key is written or missing from
    `skipped_review_required[]`, or when the fact changed."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    owned = space.serves("facts/owned", "written by a person")
    space.turn("independent")
    out = _bulk(
        space,
        _entries(("facts/owned", "revised by a bot"), ("facts/new", "the bus leaves at nine")),
        "bot",
    )
    assert out["proposed"] == ["facts/new"], out
    assert out["skipped_review_required"] == ["facts/owned"], out
    held, new = out["written"]
    assert (held["memory_key"], held["version"], held["conflict_verdict"]) == (
        "facts/owned",
        0,
        "review_required",
    )
    assert new["memory_key"] == "facts/new" and new["version"] > 0 and new["memory_id"], new
    space.landed()
    space.unserved("facts/new")
    assert space.get("facts/owned") == owned
    assert _pending(space, "facts/new")["memory_id"] == new["memory_id"]
    (row,) = wait_until(
        lambda: _rows(ch_client, space.org, "facts/new"), description="the stored proposal"
    )
    assert row[:2] == ("proposed", 1)
    assert [r[0] for r in _rows(ch_client, space.org, "facts/owned")] == ["active"]


def test_a_bulk_proposal_that_contradicts_a_fact_records_it_and_flags_no_fact(
    space: _Space,
) -> None:
    """Fails when the proposal does not hold the fact's id in `conflict_with`, when the
    fact's row changed, or when accepting the proposal does not land it `conflicted`."""
    said = "Logs are retained for 30 days in the primary region."
    assert space.set("facts/retention", said, "alice").status_code == 200
    fact = space.serves("facts/retention", said)
    space.turn("independent")
    out = _bulk(
        space,
        _entries(("facts/retention-next", "Logs are retained for 90 days in the primary region.")),
        "bot",
    )
    assert out["proposed"] == ["facts/retention-next"], out
    assert out["conflicted"] == ["facts/retention-next"], out
    pending = wait_until(
        lambda: (p := _pending(space, "facts/retention-next"))["conflict_with"] and p,
        description="the contradiction on the proposal",
    )
    assert pending["conflict_with"] == [fact["memory_id"]]
    space.landed()
    assert space.get("facts/retention") == fact
    _accept(space, "facts/retention-next")
    wait_until(
        lambda: space.get("facts/retention-next")["status"] == "conflicted",
        description="the accepted proposal to land conflicted",
    )


async def _versions(ch: Any, org: str) -> dict[tuple[str, str], tuple[int, str]]:
    """(key, memory_id) -> (version, status) of every row the org holds, as FINAL reads
    them."""
    rows = await ch.query_all(
        "SELECT memory_key, toString(memory_id) AS memory_id, version, "
        "toString(status) AS status FROM loom.memory FINAL WHERE org = {org:String}",
        params={"org": org},
    )
    return {
        (str(r["memory_key"]), str(r["memory_id"])): (int(r["version"]), str(r["status"]))
        for r in rows
    }


def test_a_covered_batch_rewrites_no_other_row(space: _Space, ch_client: Any) -> None:
    """In a `newest_wins` namespace: a batch with two statements of one attribute and
    an update of a stored value. Fails when any row other than the batch's own has a
    new version, when a statement of the batch lands superseded, or when the update,
    which retires nothing as a proposal, does not record the fact it contradicts."""
    assert space.register(default_conflict_policy="newest_wins").status_code == 200
    stored = "The capital of the northern province of the old kingdom is Aldmere."
    assert space.set("facts/capital", stored, "alice").status_code == 200
    fact = space.serves("facts/capital", stored)
    turned = space.register(default_conflict_policy="newest_wins", review_policy="independent")
    assert turned.status_code == 200, turned.text
    settings_now = space.call("namespace.get", {}, "alice")
    assert settings_now["review_policy"] == "independent"
    assert settings_now["default_conflict_policy"] == "newest_wins"

    def _others() -> dict[str, tuple[int, str]]:
        got = ch_client.query(
            "SELECT memory_key, version, toString(status) FROM loom.memory FINAL "
            "WHERE org = {org:String} AND NOT startsWith(memory_key, 'batch/')",
            parameters={"org": space.org},
        ).result_rows
        return {str(k): (int(v), str(s)) for k, v, s in got}

    space.landed()
    before = _others()
    out = _bulk(
        space,
        _entries(
            ("batch/office-a", "The head office of the firm is in Brindle."),
            ("batch/office-b", "The head office of the firm is in Kestrel."),
            (
                "batch/capital",
                "The capital of the northern province of the old kingdom is Varnholt.",
            ),
        ),
        "bot",
        detect_updates=True,
    )
    assert sorted(out["proposed"]) == ["batch/capital", "batch/office-a", "batch/office-b"], out
    assert out["value_updates_linked"] == 0, out
    # The substitution `newest_wins` would retire the fact for is held as a conflict.
    assert out["conflicted"] == ["batch/capital"], out
    update = next(r for r in out["written"] if r["memory_key"] == "batch/capital")
    assert update["conflict_verdict"] == "conflict", update
    assert [p["memory_id"] for p in update["peers"]] == [fact["memory_id"]], update
    pending = wait_until(
        lambda: (p := _pending(space, "batch/capital"))["conflict_with"] and p,
        description="the contradiction on the proposal",
    )
    assert pending["conflict_with"] == [fact["memory_id"]]
    space.landed()
    after = _others()
    assert {k: v for k, v in after.items() if k != "notes/private"} == {
        k: v for k, v in before.items() if k != "notes/private"
    }
    assert space.get("facts/capital") == fact
    own = ch_client.query(
        "SELECT memory_key, toString(status), superseded_by FROM loom.memory FINAL "
        "WHERE org = {org:String} AND startsWith(memory_key, 'batch/') ORDER BY memory_key",
        parameters={"org": space.org},
    ).result_rows
    assert [(str(k), str(s), str(by or "")) for k, s, by in own] == [
        ("batch/capital", "proposed", ""),
        ("batch/office-a", "proposed", ""),
        ("batch/office-b", "proposed", ""),
    ]


def test_a_bulk_entry_restating_a_served_row_is_unchanged(space: _Space) -> None:
    """Fails when the same bytes over the served row are listed as skipped under the
    rule or stored as a proposal, or when a repeat of a proposal makes a second one."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    owned = space.serves("facts/owned", "written by a person")
    space.turn("independent")
    batch = _entries(("facts/owned", "written by a person"), ("facts/new", "from a bot"))
    out = _bulk(space, batch, "bot")
    assert (out["proposed"], out["skipped_review_required"]) == (["facts/new"], []), out
    restated = out["written"][0]
    assert (restated["version"], restated["conflict_verdict"]) == (0, ""), restated
    again = _bulk(space, batch, "bot")
    assert (again["proposed"], again["skipped_review_required"]) == ([], []), again
    assert [r["version"] for r in again["written"]] == [0, 0], again
    space.landed()
    assert space.get("facts/owned") == owned
    listed = space.call("memory.proposals", {}, "alice")
    assert [p["memory_key"] for p in listed["proposals"]] == ["facts/new"]


async def test_a_bulk_dry_run_reports_the_same_lists_and_stores_nothing(
    space: _Space, connected: Any, writing_as: Callable[[str], None]
) -> None:
    """Fails when a dry run stores a row, or answers other lists than the write."""
    assert space.set("facts/owned", "written by a person", "alice").status_code == 200
    await asyncio.to_thread(space.serves, "facts/owned", "written by a person")
    space.turn("independent")
    writing_as("process:release-bot")
    entries = _entries(("facts/owned", "revised by a bot"), ("facts/new", "from a bot"))
    batch = MemoryBulkSetInput(org=space.org, namespace=NS, agent=AGENT, entries=entries)
    dry = await handle_memory_bulk_set(batch, dry_run=True)
    assert (dry.proposed, dry.skipped_review_required) == (["facts/new"], ["facts/owned"])
    await asyncio.to_thread(space.landed)
    assert await _keys(connected, space.org) == {"facts/owned", "notes/private"}
    wrote = await handle_memory_bulk_set(batch)
    assert (wrote.proposed, wrote.skipped_review_required) == (
        dry.proposed,
        dry.skipped_review_required,
    )
    assert [r.conflict_verdict for r in wrote.written] == [r.conflict_verdict for r in dry.written]


async def test_a_covered_batch_issues_one_rule_read_and_one_held_keys_read(
    space: _Space, connected: Any, writing_as: Callable[[str], None]
) -> None:
    """Fails when a covered batch reads the rule twice (for its outcome and at its
    commit) or not at all, or reads the held keys once an entry. Under the Postgres
    authority the held keys are read from its heads, with no ClickHouse statement."""
    space.turn("independent")
    writing_as("process:release-bot")
    entries = _entries(*((f"measured/{n}", f"value {n} {uuid.uuid4().hex}") for n in range(5)))
    batch = MemoryBulkSetInput(org=space.org, namespace=NS, agent=AGENT, entries=entries)
    tag = f"review-bulk-{uuid.uuid4().hex}"
    set_query_tag(tag)
    out = await handle_memory_bulk_set(batch)
    set_query_tag("")
    assert out.proposed == [f"measured/{n}" for n in range(5)]
    await connected.execute("SYSTEM FLUSH LOGS query_log")
    assert await _count(connected, tag, RULE_READ) == 1
    assert await _count(connected, tag, HELD_KEYS_READ) == (0 if pg.enabled() else 1)


async def test_a_persons_bulk_write_issues_the_statements_of_main(
    space: _Space, connected: Any, writing_as: Callable[[str], None]
) -> None:
    """Fails when a person's batch, in a namespace with the rule on, reads the rule or
    the held keys, or is stored as proposals."""
    space.turn("independent")
    writing_as(f"human:{ALICE}")
    entries = _entries(*((f"person/{n}", f"value {n} {uuid.uuid4().hex}") for n in range(3)))
    batch = MemoryBulkSetInput(org=space.org, namespace=NS, agent=AGENT, entries=entries)
    tag = f"review-bulk-person-{uuid.uuid4().hex}"
    set_query_tag(tag)
    out = await handle_memory_bulk_set(batch)
    set_query_tag("")
    assert (out.proposed, out.skipped_review_required) == ([], [])
    assert all(r.version for r in out.written)
    await connected.execute("SYSTEM FLUSH LOGS query_log")
    assert await _count(connected, tag, "loom.memory") > 0, "the batch logged no statement"
    assert await _count(connected, tag, RULE_READ) == 0
    assert await _count(connected, tag, HELD_KEYS_READ) == 0
    for n in range(3):
        served = await asyncio.to_thread(space.serves, f"person/{n}", entries[n]["value"])
        assert served["status"] == "active"


async def test_a_bulk_proposal_is_not_announced(
    space: _Space,
    connected: Any,
    writing_as: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """What a batch hands to the namespace's webhooks. Fails when a covered batch
    announces its proposals, or when a person's batch through the same path announces
    nothing."""
    announced: list[tuple[str, str]] = []

    async def _record(changes: Any, **_kw: Any) -> bool:
        announced.extend((str(event), str(row["memory_key"])) for event, row in changes)
        return False

    monkeypatch.setattr(webhooks, "announce", _record)
    space.turn("independent")

    def _batch(key: str) -> MemoryBulkSetInput:
        entries = _entries((key, f"{key} {uuid.uuid4().hex}"))
        return MemoryBulkSetInput(org=space.org, namespace=NS, agent=AGENT, entries=entries)

    writing_as("process:release-bot")
    covered = await handle_memory_bulk_set(_batch("facts/quiet"))
    assert covered.proposed == ["facts/quiet"]
    writing_as(f"human:{ALICE}")
    await handle_memory_bulk_set(_batch("facts/loud"))
    assert announced == [("memory.written", "facts/loud")]


async def test_a_covered_append_batch_keeps_the_whole_batch_refusal(
    pg_authority: None, space: _Space, connected: Any
) -> None:
    """`memory.append_batch` never splits a request. Fails when a covered append is
    stored in part, or as proposals, under the rule."""
    space.turn("independent")
    items = [{"memory_key": f"events/{n}", "value": f"event {n}"} for n in range(3)]
    refused = space.post("memory.append_batch", {"agent": AGENT, "entries": items}, "bot")
    _review_required(refused)
    space.landed()
    assert await _heads(space.org) == {"notes/private"}
    person = space.post("memory.append_batch", {"agent": AGENT, "entries": items}, "alice")
    assert person.status_code == 200, person.text


# ------------------------------------------------------- extraction and import


async def _replay(space: _Space, *, times: int = 1) -> list[int]:
    """Claim the org's queued extractions and run each `times`, as a job delivered that
    many times; the rows written by each run, then every job marked done."""
    rows = await extraction_queue.claim_batch(
        limit=50, lease_seconds=300, org_filter=space.org, namespace_filter=NS, exclude_orgs=()
    )
    assert rows, "nothing was queued"
    written = []
    for row in rows:
        for _ in range(times):
            written.append(await extraction_queue.replay_row(row))
        await extraction_queue.mark_done(row, written=written[-1])
    return written


async def _queue_states(org: str) -> list[str]:
    """The statuses of the org's queued extractions, as `memory.extraction_status` reads
    them under either authority."""
    rows = await extraction_queue.list_status(org=org, namespace=NS, scope=WHOLE_NAMESPACE)
    return sorted(str(r["status"]) for r in rows)


NOTE = re.compile(r"Note (\w+) reads ([^.]+)\.")
SAID = "Note freeze_day reads deploys freeze on Friday afternoons. " + (
    "Note release_branch reads releases ship from the main branch."
)
HELD_KEY, NEW_KEY = "freeze_day", "release_branch"


@pytest.fixture
def notes(require_fake_llm: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake model of this process answers one fact for each `Note <key> reads
    <text>.` of the messages it is asked about, under that key. Its stock answer keys a
    fact by the first words of a sentence of the prompt, the prompt's header included,
    so no test could name the key a fact lands under."""
    from server.llm import fake

    def _facts(user: str, *, agent_rules: bool = False) -> dict[str, Any]:
        current = user.rpartition("current_messages (extract from these):")[2]
        return {
            "facts": [
                {"key": m[1], "value": m[0], "source_message_indices": [0]}
                for m in NOTE.finditer(current)
            ]
        }

    monkeypatch.setattr(fake, "_extract_facts_from_user_prompt", _facts)


def _say(space: _Space, who: str, text: str = SAID, **more: Any) -> dict[str, Any]:
    """`memory.set_from_messages` of one user message, queued for a replay in this
    process; a call the rate limit refuses waits the time the refusal names and is sent
    again."""
    body = {"agent": AGENT, "messages": [{"role": "user", "content": text}], "defer": True}
    r = past_rate_limit_sync(lambda: space.post("memory.set_from_messages", body | more, who))
    assert r.status_code == 200, f"{r.status_code} {r.text[:400]}"
    answer: dict[str, Any] = r.json()
    assert answer["deferred"] is True, answer
    return answer


async def test_extraction_queued_by_a_service_account_leaves_proposals_and_no_error(
    notes: None,
    space: _Space,
    connected: Any,
    ch_client: Any,
    writing_as: Callable[[str], None],
) -> None:
    """Fails when a skipped key stops the extraction, when a new fact is served, when
    the inline answer does not list the proposal and the skipped key, or when the
    deferred job does not end done."""
    assert space.set(HELD_KEY, "The freeze starts on Friday.", "alice").status_code == 200
    fact = await asyncio.to_thread(space.serves, HELD_KEY, "The freeze starts on Friday.")
    space.turn("independent")
    writing_as("process:release-bot")
    inline = await handle_memory_set_from_messages(
        MemorySetFromMessagesInput(
            org=space.org,
            namespace=NS,
            agent=AGENT,
            messages=[{"role": "user", "content": SAID}],
        )
    )
    assert [w.memory_key for w in inline.written] == [NEW_KEY], inline
    assert inline.proposed == [NEW_KEY], inline
    assert [f.model_dump() for f in inline.refused] == [
        {"memory_key": HELD_KEY, "verdict": "review_required"}
    ], inline

    later = "Note rollback_rule reads rollbacks need two approvals from owners."
    await asyncio.to_thread(_say, space, "bot", f"{SAID} {later}")
    # The second fact restates the proposal the inline call stored: one new row.
    assert await _replay(space) == [2]
    assert await _queue_states(space.org) == ["done"]
    await asyncio.to_thread(space.landed)
    for key in (NEW_KEY, "rollback_rule"):
        assert [r[0] for r in _rows(ch_client, space.org, key)] == ["proposed"], key
        space.unserved(key)
    assert space.get(HELD_KEY) == fact


async def test_extraction_queued_by_a_person_is_served(
    notes: None, space: _Space, connected: Any
) -> None:
    """Fails when a job a person queued is replayed as the worker and stored as
    proposals: it writes as that person."""
    space.turn("independent")
    await asyncio.to_thread(_say, space, "alice")
    assert await _replay(space) == [2]
    for key in (HELD_KEY, NEW_KEY):
        served = await asyncio.to_thread(
            wait_until, lambda key=key: (g := space.get(key))["found"] and g
        )
        assert served["status"] == "active" and served["actor"] == f"human:{ALICE}", served


async def test_an_extraction_job_delivered_twice_leaves_one_proposal(
    notes: None, space: _Space, connected: Any, ch_client: Any
) -> None:
    """Fails when the second delivery of a job writes a second proposal for a key, or
    fails."""
    space.turn("independent")
    await asyncio.to_thread(_say, space, "bot")
    assert await _replay(space, times=2) == [2, 2]
    assert await _queue_states(space.org) == ["done"]
    for key in (HELD_KEY, NEW_KEY):
        assert [r[0] for r in _rows(ch_client, space.org, key)] == ["proposed"], key
    listed = space.call("memory.proposals", {}, "alice")
    assert sorted(p["memory_key"] for p in listed["proposals"]) == [HELD_KEY, NEW_KEY]


def test_an_import_by_a_service_account_stores_proposals(space: _Space) -> None:
    """Fails when an import stores a new item as served, changes a key that holds a
    fact, or answers either without its reason; or when a second run writes again."""
    from server.memory.domain.import_keys import import_key

    held, new = "The office closes at six.", "The lift is out of order on Mondays."
    body = {"agent": AGENT, "entries": [{"value": held}, {"value": new}]}
    # The same text under the key the import derives for it, as another agent's fact.
    other = {"agent": "other-agent", "memory_key": import_key(held)}
    wrote = space.post("memory.set", {**other, "value": "It closes at five."}, "alice")
    assert wrote.status_code == 200, wrote.text
    space.turn("independent")
    out = space.call("memory.import", body, "bot")
    assert [(r["outcome"], r["reason"]) for r in out["results"]] == [
        ("refused", "review_required"),
        ("written", "proposed"),
    ], out
    space.landed()
    space.unserved(import_key(new))
    assert _pending(space, import_key(new))["memory_key"] == import_key(new)
    again = space.call("memory.import", body, "bot")
    assert [(r["outcome"], r["reason"]) for r in again["results"]] == [
        ("refused", "review_required"),
        ("skipped", "proposed"),
    ], again
    listed = space.call("memory.proposals", {}, "alice")
    assert [p["memory_key"] for p in listed["proposals"]] == [import_key(new)]


# ------------------------------------------------------------------ under load


async def test_an_extraction_over_a_thousand_candidates_under_the_policy_finishes(
    notes: None, space: _Space, connected: Any
) -> None:
    """Twelve deferred jobs of ninety candidates each, two of each job over keys that
    hold facts, every job delivered twice. Fails when a skipped key stops a job, when a
    delivery fails, when a new key holds more than one proposal, when a fact changed,
    or when a row of the service account is served."""
    jobs, facts, held_of_job = 12, 90, 2
    served_statuses = ("active", "conflicted")

    def _sentence(job: int, n: int) -> str:
        words = " ".join(uuid.uuid4().hex[i : i + 8] for i in (0, 8, 16, 24))
        return f"Note note_j{job}n{n} reads {words}."

    held = {
        f"note_j{job}n{n}": f"accepted {uuid.uuid4().hex} {uuid.uuid4().hex}"
        for job in range(jobs)
        for n in range(held_of_job)
    }
    seeded = _bulk(space, _entries(*held.items()), "alice")
    assert all(r["version"] for r in seeded["written"]), seeded
    last = list(held)[-1]
    await asyncio.to_thread(space.serves, last, held[last])
    before = await _versions(connected, space.org)
    assert len(before) == len(held)
    space.turn("independent")
    for job in range(jobs):
        text = " ".join(_sentence(job, n) for n in range(facts))
        await asyncio.to_thread(_say, space, "bot", text)

    written = await _replay(space, times=2)
    assert len(written) == 2 * jobs
    assert await _queue_states(space.org) == ["done"] * jobs

    await asyncio.to_thread(space.landed)
    after = await _versions(connected, space.org)
    assert {k: v for k, v in after.items() if k in before} == before, "a fact changed"
    new = {key for key, _id in after if key not in held and key != "notes/private"}
    own = [key for key, _id in after if key in new]
    assert len(own) == len(new), "a new key holds more than one row"
    assert len(new) == jobs * (facts - held_of_job)
    served = sorted(
        k for (k, _id), (_v, status) in after.items() if k in new and status in served_statuses
    )
    assert served == [], served
    assert {status for (k, _id), (_v, status) in after.items() if k in new} <= {
        "proposed",
        "duplicate",
    }


# ----------------------------------------------------------- every route, under the rule

MARK = "supplied by the service account"
PERSONS = "written by a person"
ELSEWHERE = "elsewhere"  # a namespace of the org with no rule
OWNED = {"agent": AGENT, "memory_key": "facts/owned"}
NEW = {"agent": AGENT, "memory_key": "facts/new"}


def _bot(space: _Space, op: str, body: dict[str, Any], who: str = "bot") -> httpx.Response:
    """The call past a rate limit. A 500 fails here: it would hide a call that is not
    the route's."""
    r = past_rate_limit_sync(lambda: space.post(op, body, who))
    assert r.status_code != 500, f"{op}: {r.status_code} {r.text[:400]}"
    return r


def _staged(space: _Space) -> dict[str, Any]:
    """A fact a person wrote, served, in a namespace whose rule is then turned on."""
    assert space.set("facts/owned", PERSONS, "alice").status_code == 200
    owned = space.serves("facts/owned", PERSONS)
    space.turn("independent")
    return owned


def _shared_rows(ch_client: Any, org: str) -> dict[str, str]:
    """key -> value of the live rows of the organization's shared tier."""
    rows = ch_client.query(
        "SELECT memory_key, value FROM loom.shared FINAL "
        "WHERE org = {org:String} AND tombstoned_at IS NULL",
        parameters={"org": org},
    ).result_rows
    return {str(key): str(value) for key, value in rows}


def _guide(space: _Space) -> dict[str, Any]:
    return space.call("namespace.guide_get", {}, "alice")


def _marks_served(space: _Space, ch_client: Any) -> list[str]:
    """Where the namespace serves `MARK`, read once a write made after the calls is
    served and the listing has every earlier commit: a served row of the shared scope,
    a live row of the shared tier, the guide."""
    space.landed()
    wait_until(
        lambda: space.post("memory.list", {"agent": AGENT}, "alice").status_code == 200,
        max_wait=15,
        description="the listing of the namespace",
    )
    served = ch_client.query(
        "SELECT memory_key FROM loom.memory FINAL "
        "WHERE org = {org:String} AND namespace = {ns:String} "
        "AND user_id = '-' AND session_id = '-' AND tombstoned_at IS NULL "
        "AND status IN {served:Array(String)} AND position(value, {mark:String}) > 0",
        parameters={"org": space.org, "ns": NS, "served": ["active", "conflicted"], "mark": MARK},
    ).result_rows
    found = [f"loom.memory {row[0]}" for row in served]
    found += [
        f"loom.shared {k}" for k, v in _shared_rows(ch_client, space.org).items() if MARK in v
    ]
    if MARK in str(_guide(space).get("content") or ""):
        found.append("the guide")
    return found


async def _candidate(ch: Any, space: _Space, value: str = MARK) -> str:
    """A pending candidate of the review queue. Returns its id."""
    from server.memory.store import learnings as learnings_repo
    from server.memory.store.rows import next_version

    candidate_id = str(uuid.uuid4())
    await learnings_repo.insert_row(
        {
            "org": space.org,
            "namespace": NS,
            "candidate_id": candidate_id,
            "memory_key": "facts/learned",
            "memory_type": "semantic",
            "proposed_value": json.dumps(value),
            "supporter_count": 0,
            "confidence_avg": 1.0,
            "supporters": [],
            "rationale": "seen in three sessions",
            "source_kind": "seeder",
            "agent": AGENT,
            "status": "pending",
            "version": next_version(),
        },
        ch=ch,
    )
    return candidate_id


async def _candidate_status(space: _Space, candidate_id: str) -> str:
    from server.memory.store import learnings as learnings_repo

    row = await learnings_repo.find_candidate(space.org, NS, candidate_id)
    assert row is not None
    return str(row["status"])


def _conflict(space: _Space, **scope: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Two rows a person wrote that the write check flagged against each other, read
    back as `conflicts.list` serves them."""
    # 0.60 admits the fake embedder's distance between the two texts.
    assert space.register(conflict_threshold=0.60).status_code == 200
    first = "Always use 2-space indentation"
    ident = {"agent": AGENT, **scope}
    assert space.set("style", first, "alice", **scope).status_code == 200
    wait_until(
        lambda: "style" in space.post("memory.search", {**ident, "query": first}, "alice").text,
        max_wait=15,
        description="the first write's embedding",
    )
    assert (
        space.set("style_v2", first + " throughout the project", "alice", **scope).status_code
        == 200
    )
    rows = wait_until(
        lambda: len(rows := space.call("conflicts.list", ident, "alice")["rows"]) == 2 and rows,
        max_wait=15,
        description="both rows flagged against each other",
    )
    by_key = {row["memory_key"]: row for row in rows}
    return by_key["style"], by_key["style_v2"]


def _conflicted(space: _Space, **scope: str) -> set[str]:
    rows = space.call("conflicts.list", {"agent": AGENT, **scope}, "alice")["rows"]
    return {str(row["memory_key"]) for row in rows}


# What a service account sends each route to bring `MARK` into the shared scope, after
# `_staged`: the bodies of the op's calls, or a function that makes them.
Recipe = Callable[[_Space, Any, dict[str, Any]], Any]


async def _by_id(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    _bot(space, "memory.update_by_id", {"memory_id": owned["memory_id"], "value": MARK})


async def _replace_in_profile(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    section = {"agent": AGENT, "label": "persona"}
    wrote = _bot(space, "profile.set", {**section, "value": "a careful reviewer"}, "alice")
    assert wrote.status_code == 200, wrote.text[:400]
    _bot(space, "profile.replace", {**section, "old": "a careful reviewer", "new": MARK})


async def _decision_outcome(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    decided = {
        "agent": AGENT,
        "category": "deploys",
        "scenario": "a release is due on a Friday",
        "reasoning": "the freeze starts at noon",
        "outcome": "ship on Monday",
    }
    made = _bot(space, "decision.record", decided, "alice")
    assert made.status_code == 200, made.text[:400]
    key = made.json()["memory_key"]
    await asyncio.to_thread(
        wait_until, lambda: space.get(key)["found"], max_wait=15, description="the decision"
    )
    # The outcome revises the decision's row through `memory.set`: a key that holds a fact.
    _over_fact(_bot(space, "decision.outcome", {"memory_key": key, "realized_outcome": MARK}))


async def _amend(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    now = time.time()
    span = {
        "valid_from": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - 7200)),
        "valid_to": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now - 3600)),
    }
    _bot(space, "memory.amend", {**OWNED, "value": MARK, **span})


async def _apply_everywhere(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    """The service account's memory kept for one session, stored as a proposal under the
    rule, applied everywhere: the version that drops the scope would serve its text, and
    the commit refuses it as it refuses any writer who would serve a pending proposal."""
    scoped = {**NEW, "value": MARK, "tags": ["scope:session", "lineage:sess-review"]}
    kept = _proposed(_bot(space, "memory.set", scoped))
    applied = _bot(space, "memory.apply_everywhere", {"memory_id": kept["memory_id"]})
    assert applied.status_code == 403, applied.text[:400]
    assert applied.json()["detail"]["code"] == "AUTH_INSUFFICIENT", applied.text[:400]


async def _restore(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    assert space.set("facts/retired", MARK, "alice").status_code == 200
    await asyncio.to_thread(space.serves, "facts/retired", MARK)
    await _retire(space.org, "facts/retired")
    await asyncio.to_thread(
        wait_until, lambda: not space.get("facts/retired")["found"], description="the retirement"
    )
    _bot(space, "memory.restore", {"agent": AGENT, "memory_key": "facts/retired"})


def _elsewhere(space: _Space) -> dict[str, Any]:
    """A row the service account wrote and is served in a namespace with no rule."""
    there = {"namespace": ELSEWHERE, "agent": AGENT, "memory_key": "notes/elsewhere"}
    assert _bot(space, "memory.set", {**there, "value": MARK}).status_code == 200
    return wait_until(
        lambda: (got := space.call("memory.get", there, "bot"))["found"] and got,
        max_wait=15,
        description="the row written elsewhere",
    )


async def _copy(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    await asyncio.to_thread(_elsewhere, space)
    source = {"from_org": space.org, "from_namespace": ELSEWHERE, "to_namespace": NS}
    _bot(space, "memory.copy_to", {**source, "memory_key": "notes/elsewhere"})


async def _cross_promote(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    row = await asyncio.to_thread(_elsewhere, space)
    source = {"from_org": space.org, "from_namespace": ELSEWHERE, "to_namespace": NS}
    _bot(space, "memory.cross_promote", {**source, "from_memory_id": row["memory_id"]})


TRAIN = (
    "The release train leaves on Tuesday mornings once the regression suite passes, the "
    "engineer on call signs the checklist, the database migrations are rehearsed against "
    "a copy of production, the dashboards are watched for an hour and the release manager "
    "attaches the rollback plan to the ticket before noon."
)


def _duplicate(space: _Space) -> tuple[dict[str, Any], dict[str, Any]]:
    """A fact a person wrote, and a restatement of it that carries `MARK`: the service
    account wrote it while the rule was off and the write check filed it as the fact's
    duplicate, which no read serves. The rule is on again when this returns."""
    space.turn("off")
    assert space.set("facts/train", TRAIN, "alice").status_code == 200
    canonical = space.serves("facts/train", TRAIN)
    wait_until(
        lambda: (
            "facts/train"
            in space.post("memory.search", {"agent": AGENT, "query": TRAIN}, "alice").text
        ),
        max_wait=15,
        description="the fact's embedding",
    )
    # An aside in parentheses adds no content word, so the write is a restatement.
    assert space.set("facts/train-restated", f"{TRAIN} ({MARK})", "bot").status_code == 200
    duplicate = wait_until(
        lambda: (got := space.get("facts/train-restated"))["found"] and got,
        max_wait=15,
        description="the restatement",
    )
    assert duplicate["status"] == "duplicate", duplicate
    assert duplicate["duplicate_of"] == canonical["memory_id"], duplicate
    space.turn("independent")
    return canonical, duplicate


async def _dedup(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    canonical, duplicate = await asyncio.to_thread(_duplicate, space)
    pair = {"canonical_id": canonical["memory_id"], "duplicate_id": duplicate["memory_id"]}
    for decision in ("keep_duplicate", "keep_both"):
        body = {**pair, "decision": decision, "confirm_canonical_key": "facts/train"}
        _review_required(_bot(space, "memory.dedup_resolve", body))
    assert space.get("facts/train") == canonical


async def _orphans(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    _canonical, duplicate = await asyncio.to_thread(_duplicate, space)
    # Retired as an expiry does, so its duplicate has nothing live to defer to: a
    # `memory.delete` also refuses the duplicate's text, which holds the fact's.
    await _retire(space.org, "facts/train")
    await asyncio.to_thread(
        wait_until, lambda: not space.get("facts/train")["found"], description="the retirement"
    )

    def _scanned() -> bool:
        found = _bot(space, "memory.resolve_orphan_duplicates", {"dry_run": True})
        assert found.status_code == 200, found.text[:400]
        return bool(found.json()["memory_ids"] == [duplicate["memory_id"]])

    await asyncio.to_thread(
        wait_until, _scanned, max_wait=15, description="the scan to list the orphan"
    )
    _review_required(_bot(space, "memory.resolve_orphan_duplicates", {}))


async def _apply_merge(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    """A person previews the merge of two facts and the service account applies the
    preview: the summary is text no person accepted. The preview's hash is keyed, so
    the summary cannot carry `MARK`; the answer and the members are read instead."""
    freeze = [f"facts/freeze-{n}" for n in range(2)]
    for n, key in enumerate(freeze):
        text = f"Deploys freeze on Friday afternoons, note {n}"
        assert space.set(key, text, "alice").status_code == 200
        await asyncio.to_thread(space.serves, key, text)
    merge = {"agent": AGENT, "min_age_seconds": 0, "similarity_threshold": 0.5}

    def _previewed() -> dict[str, Any] | None:
        # Under the Postgres authority the preview reads the facts once they are published.
        found = space.call("memory.consolidate", {**merge, "dry_run": True}, "alice")
        clusters = [c for c in found["consolidated"] if sorted(c["merged_keys"]) == freeze]
        return clusters[0] if clusters else None

    cluster = await asyncio.to_thread(
        wait_until, _previewed, max_wait=15, description="the preview of the merge"
    )
    members = {key: space.get(key) for key in freeze}
    apply = {"agent": AGENT, "clusters": [cluster]}
    _review_required(_bot(space, "memory.consolidate_apply", apply))
    assert {key: space.get(key) for key in freeze} == members
    await asyncio.to_thread(space.unserved, cluster["canonical_key"])


def _procedure(space: _Space, who: str, namespace: str, situation: str) -> str:
    steps = ["build the image", "ship it"]
    body = {"namespace": namespace, "name": "deploy", "situation": situation, "steps": steps}
    made = _bot(space, "procedure.add", body, who)
    assert made.status_code == 200, made.text[:400]
    return str(made.json()["memory_key"])


async def _evolve(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    key = _procedure(space, "alice", NS, "a release is due")
    _bot(space, "procedure.record_run", {"memory_key": key, "path": [MARK], "success": True})
    _bot(space, "procedure.evolve", {"memory_key": key})


async def _revise(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    key = _procedure(space, "alice", NS, "a release is due")
    graph = {"nodes": [{"id": "n1", "label": MARK}], "edges": []}
    _bot(space, "procedure.revise", {"memory_key": key, "graph": graph, "reason": MARK})


async def _fork(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    key = _procedure(space, "bot", ELSEWHERE, MARK)
    _bot(space, "procedure.fork", {"from_namespace": ELSEWHERE, "memory_key": key})


async def _run(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    begun = _bot(space, "run.begin", {"agent": AGENT, "goal": "ship the release"})
    assert begun.status_code == 200, begun.text[:400]
    done = {"run_id": begun.json()["run_id"], "status": "completed", "final_response": MARK}
    _bot(space, "run.complete", {**done, "reflection": {"what_worked": [MARK]}})


# What the service account corrected in two sessions, by the `apply_to` it accepts the
# offer with.
CORRECTED = {"me": "build caches", "team": "deploy windows"}


async def _offers(space: _Space, ch: Any) -> dict[str, str]:
    """For each subject in `CORRECTED`, two corrections by the service account in two
    sessions, which make one open offer with `MARK` in its instruction. Returns the offer ids
    by `apply_to`. Not through a capture: the second session's capture names the memory the
    fake model stored of the first session's correction, which gives it another group."""
    from server.core.datetimes import naive_utc_now
    from server.memory.domain import user_corrections as uc
    from server.memory.domain.trust import actor_for
    from server.memory.store import user_corrections as corrections_repo

    bot = actor_for(BOT, is_service_account=True)
    offers: dict[str, str] = {}
    rows: list[dict[str, Any]] = []
    for apply_to, subject in CORRECTED.items():
        group = uuid.uuid4().hex[:16]
        offers[apply_to] = uc.offer_id(group)
        rows += [
            corrections_repo.event_row(
                org=space.org,
                namespace=NS,
                agent=AGENT,
                session_id=f"sess-{n}",
                kind="correction",
                author=bot,
                group_key=group,
                event_id=uuid.uuid4().hex,
                observed_at=naive_utc_now(),
                subject=subject.replace(" ", "_"),
                instruction=f"{subject} are {MARK}",
                actor=bot,
                version=time.time_ns(),
            )
            for n in range(2)
        ]
    await corrections_repo.insert(rows, ch=ch)
    return offers


async def _accept_offers(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    """The service account accepts an offer of its own corrections for itself and another
    for the namespace. The body names no `user_id`, so the `me` row is written at the
    shared identity too, tagged `scope:person`, and the rule, which reads only the
    identity, covers both: each accept's `memory.set` stores the new key as a proposal and
    the accept answers `proposed`."""
    for apply_to, offer_id in (await _offers(space, ch)).items():
        body = {"agent": AGENT, "offer_id": offer_id, "apply_to": apply_to}
        accepted = _bot(space, "memory.user_corrections.accept", body)
        assert accepted.status_code == 200, accepted.text[:400]
        out = accepted.json()
        assert (out["status"], out["applied_to"], out["reason"]) == ("proposed", apply_to, ""), out
        key = out["memory_key"]
        await asyncio.to_thread(space.unserved, key)
        pending = await asyncio.to_thread(_pending, space, key)
        assert MARK in pending["value_preview"], pending


async def _promote(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    mine = {"agent": AGENT, "user_id": "u1", "memory_key": "notes/mine"}
    assert _bot(space, "memory.set", {**mine, "value": MARK}).status_code == 200
    await asyncio.to_thread(space.serves, "notes/mine", MARK, user_id="u1")
    for body in (mine, {**mine, "target_key": "facts/promoted"}, OWNED):
        _review_required(_bot(space, "memory.promote", body))


async def _review_candidate(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    candidate_id = await _candidate(ch, space)
    for destination in (None, "memory", "knowledge"):
        body = {"candidate_id": candidate_id, "decision": "promote", "destination": destination}
        _review_required(_bot(space, "learnings.review", body))
    assert await _candidate_status(space, candidate_id) == "pending"


async def _settle(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    first, second = await asyncio.to_thread(_conflict, space)
    for decision in ("revise", "contract", "allow"):
        body = {"memory_id": first["memory_id"], "decision": decision}
        _review_required(_bot(space, "conflicts.resolve", body))
    assert _conflicted(space) == {"style", "style_v2"}


def _accepted(first: dict[str, Any], second: dict[str, Any]) -> dict[str, Any]:
    """The `conflicts.bulk_accept` item in which the later row `second` replaces
    `first`: the order the resolver itself retires in, so the item reaches the
    settlement."""
    return {
        "memory_id": second["memory_id"],
        "peer_id": first["memory_id"],
        "memory_sha256": second["content_sha256"],
        "peer_sha256": first["content_sha256"],
    }


def _refused_item(space: _Space, item: dict[str, Any]) -> None:
    """A service account's bulk accept of `item` answers 200 with the pair `failed`
    in the rule's words, and settles nothing."""
    answered = _bot(space, "conflicts.bulk_accept", {"items": [item]})
    assert answered.status_code == 200, answered.text[:400]
    out = answered.json()
    assert (out["resolved"], out["stale"], out["failed"]) == (0, 0, 1), out
    (result,) = out["results"]
    assert (result["memory_id"], result["peer_id"]) == (item["memory_id"], item["peer_id"])
    assert (result["status"], result["reason"]) == ("failed", review_policy.REVIEW_REQUIRED)
    assert _conflicted(space) == {"style", "style_v2"}


async def _bulk_accept(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    first, second = await asyncio.to_thread(_conflict, space)
    _refused_item(space, _accepted(first, second))


async def _rollback(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    as_of = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    for dry_run in (True, False):
        _review_required(_bot(space, "namespace.rollback", {"as_of": as_of, "dry_run": dry_run}))


def _snapshot(space: _Space, who: str, namespace: str) -> dict[str, Any]:
    r = _bot(space, "namespace.snapshot", {"namespace": namespace}, who)
    assert r.status_code == 200, r.text[:400]
    payload: dict[str, Any] = r.json()
    return payload


async def _snapshot_restore(space: _Space, ch: Any, owned: dict[str, Any]) -> None:
    await asyncio.to_thread(_elsewhere, space)
    body = {"target_namespace": NS, "payload": _snapshot(space, "bot", ELSEWHERE)}
    _review_required(_bot(space, "namespace.restore", body))


CALLS: dict[str, list[dict[str, Any]] | Recipe] = {
    # ---- through memory.set
    "memory.set": [{**OWNED, "value": MARK}, {**NEW, "value": MARK}],
    "memory.pin": [{**OWNED, "value": MARK}, {**NEW, "value": MARK}],
    "memory.import_curated": [{"content": f"# Runbook\n\n## Deploys\n\n{MARK}\n"}],
    "decision.record": [
        {
            "agent": AGENT,
            "category": "deploys",
            "scenario": MARK,
            "reasoning": MARK,
            "outcome": MARK,
        }
    ],
    "decision.outcome": _decision_outcome,
    "procedure.add": [{"name": "deploy", "situation": MARK, "steps": [MARK, "ship it"]}],
    "procedure.evolve": _evolve,
    "procedure.revise": _revise,
    "procedure.fork": _fork,
    "profile.set": [{"agent": AGENT, "label": "persona", "value": MARK}],
    "profile.append": [{"agent": AGENT, "label": "persona", "addition": MARK}],
    "profile.replace": _replace_in_profile,
    "run.complete": _run,
    "memory.user_corrections.accept": _accept_offers,
    # ---- through the bulk write
    "memory.bulk_set": [
        {
            "agent": AGENT,
            "entries": [
                {"memory_key": "facts/owned", "value": MARK},
                {"memory_key": "facts/new", "value": MARK},
            ],
        }
    ],
    "memory.import": [{"agent": AGENT, "entries": [{"value": MARK}]}],
    "memory.set_from_messages": [
        {"agent": AGENT, "messages": [{"role": "user", "content": f"Note marker reads {MARK}."}]}
    ],
    "memory.extraction_retry_mine": [{"queue_ids": [str(uuid.UUID(int=1))]}],
    # ---- at the commit boundary
    "memory.update": [{**OWNED, "value": MARK}],
    "memory.update_by_id": _by_id,
    "memory.amend": _amend,
    "memory.apply_everywhere": _apply_everywhere,
    "memory.append_batch": [
        {"agent": AGENT, "entries": [{"memory_key": "events/1", "value": MARK}]}
    ],
    "memory.move": [{"agent": AGENT, "from_key": "facts/owned", "to_key": "facts/renamed"}],
    "memory.restore": _restore,
    "memory.copy_to": _copy,
    "memory.cross_promote": _cross_promote,
    "memory.consolidate_apply": _apply_merge,
    "memory.dedup_resolve": _dedup,
    "memory.resolve_orphan_duplicates": _orphans,
    "observe.record": [
        {"agent": AGENT, "tool_name": "bash", "tool_input": {"command": MARK}, "tool_output": MARK}
    ],
    # ---- refused at the op
    "memory.promote": _promote,
    "learnings.review": _review_candidate,
    "conflicts.resolve": _settle,
    "conflicts.bulk_accept": _bulk_accept,
    "namespace.guide_set": [{"content": MARK, "expected_revision": 0}],
    "namespace.tune_apply": [
        {"proposals": [{"target": "namespace.guide", "id": "0" * 16, "current_revision": 0}]}
    ],
    "memory.consolidate": [
        {"agent": AGENT, "min_age_seconds": 0, "dry_run": dry_run} for dry_run in (False, True)
    ],
    "namespace.rollback": _rollback,
    "namespace.restore": _snapshot_restore,
}


def test_every_route_that_can_add_content_has_a_call() -> None:
    """Fails for an op of a route that can bring new content with no call in `CALLS`,
    and for a call that names no such op."""
    assert sorted(CALLS) == list(review_policy.route_ops(*review_policy.ADDS_CONTENT))


@pytest.mark.parametrize("op", sorted(CALLS))
async def test_no_route_serves_a_non_persons_new_shared_content(
    op: str, space: _Space, ch_client: Any, connected: Any
) -> None:
    """A service account sends the op what would bring its content into the shared
    scope of a namespace whose rule is on. Fails when a served row of `loom.memory`, a
    live row of the shared tier or the guide then holds that content, or when the fact
    a person wrote no longer reads as written."""
    owned = await asyncio.to_thread(_staged, space)
    call = CALLS[op]
    if isinstance(call, list):
        for body in call:
            _bot(space, op, body)
    else:
        await call(space, connected, owned)
    assert await asyncio.to_thread(_marks_served, space, ch_client) == []
    assert space.get("facts/owned")["value"] == PERSONS


# ------------------------------------ a write the rule and a deletion both refuse

DELETED = (
    "The quarterly forecast for the northern depot was revised downward after the audit "
    "found the pallet counts overstated by a fifth in the second week of the month."
)


def _forgotten(r: httpx.Response) -> None:
    assert r.status_code == 422, f"{r.status_code} {r.text[:400]}"
    detail = r.json()["detail"]
    assert detail["code"] == "VALIDATION_FAILED", detail
    assert detail["reason"] == "forgotten", detail


async def _refusal_rows(ch: Any, org: str) -> int:
    """How many refusal rows the storage authority holds for the org."""
    if pg.enabled():
        async with pg.transaction() as conn:
            held = await conn.fetchval(
                "SELECT count(*) FROM loom.memory_refusals WHERE org = $1", org
            )
        return int(held)
    rows = await ch.query_all(
        "SELECT count() AS held FROM loom.memory_refusals WHERE org = {org:String}",
        params={"org": org},
    )
    return int(rows[0]["held"])


async def test_a_write_the_rule_forbids_answers_403_when_its_text_is_refused_too(
    space: _Space, connected: Any
) -> None:
    """A person deletes two facts, which refuses their text in the namespace. The text
    is then sent into the shared scope twice: as the new value of another fact
    (`memory.update`) and by serving a duplicate that restates a deleted fact
    (`memory.resolve_orphan_duplicates`). Fails when the service account is answered
    anything but the review rule's 403 (a commit that tells the refused value first
    answers it 422 `forgotten`), when a person is not told 422 `forgotten`, or when a
    refused call stores a row or a refusal."""
    owned = await asyncio.to_thread(_staged, space)
    space.turn("off")
    assert space.set("facts/doomed", DELETED, "alice").status_code == 200
    await asyncio.to_thread(space.serves, "facts/doomed", DELETED)
    _canonical, duplicate = await asyncio.to_thread(_duplicate, space)
    for key in ("facts/doomed", "facts/train"):
        deleted = space.post("memory.delete", {"agent": AGENT, "memory_key": key}, "alice")
        assert deleted.status_code == 200, deleted.text
        await asyncio.to_thread(
            wait_until,
            lambda key=key: not space.get(key)["found"],
            description=f"the deletion of {key}",
        )

    def _scanned() -> bool:
        found = _bot(space, "memory.resolve_orphan_duplicates", {"dry_run": True})
        assert found.status_code == 200, found.text[:400]
        return bool(found.json()["memory_ids"] == [duplicate["memory_id"]])

    await asyncio.to_thread(
        wait_until, _scanned, max_wait=15, description="the scan to list the orphan"
    )
    await asyncio.to_thread(space.landed)
    restated = space.get("facts/train-restated")
    held = await _refusal_rows(connected, space.org)
    assert held > 0, "the deletions recorded no refusal"

    update = {**OWNED, "value": DELETED}
    _review_required(_bot(space, "memory.update", update))
    _review_required(_bot(space, "memory.resolve_orphan_duplicates", {}))
    _forgotten(_bot(space, "memory.update", update, "alice"))
    _forgotten(_bot(space, "memory.resolve_orphan_duplicates", {}, "alice"))

    await asyncio.to_thread(space.landed)
    assert space.get("facts/owned") == owned
    assert space.get("facts/train-restated") == restated
    assert restated["status"] == "duplicate", restated
    assert await _refusal_rows(connected, space.org) == held


# ------------------------------------------------------------------ the shared tier


DEFINITION = {"term": "Active user", "body": "Signed in within thirty days."}


def test_each_write_of_the_shared_tier_is_refused(space: _Space, ch_client: Any) -> None:
    """A fact, a fact under another `target_key` and a definition with its approved
    hash. Fails when a shared row exists afterwards, or when the same service account
    can no longer demote a shared row."""
    fact = {"agent": AGENT, "memory_key": "facts/owned"}
    assert space.set("facts/owned", PERSONS, "alice").status_code == 200
    space.serves("facts/owned", PERSONS)
    assert space.set("facts/agreed", "agreed by the team", "alice").status_code == 200
    space.serves("facts/agreed", "agreed by the team")
    term = {"agent": "-", "memory_key": "definition/active-user"}
    defined = space.post(
        "memory.set", {**term, "value": DEFINITION, "memory_type": "definition"}, "alice"
    )
    assert defined.status_code == 200, defined.text[:400]
    sha = wait_until(
        lambda: (got := space.call("memory.get", term, "alice"))["found"] and got["content_sha256"],
        max_wait=15,
        description="the definition",
    )
    space.call("memory.promote", {"agent": AGENT, "memory_key": "facts/agreed"}, "alice")
    assert set(_shared_rows(ch_client, space.org)) == {"facts/agreed"}

    space.turn("independent")
    for body in (fact, {**fact, "target_key": "facts/renamed"}, {**term, "approved_sha256": sha}):
        _review_required(_bot(space, "memory.promote", body))
    assert set(_shared_rows(ch_client, space.org)) == {"facts/agreed"}

    # A demotion removes content and adds none: it stays the service account's to make.
    demoted = _bot(space, "memory.demote", {"memory_key": "facts/agreed"})
    assert demoted.status_code == 200, demoted.text[:400]
    assert _shared_rows(ch_client, space.org) == {}
    # A person promotes as before.
    space.call("memory.promote", {**term, "approved_sha256": sha}, "alice")
    assert set(_shared_rows(ch_client, space.org)) == {"definition/active-user"}


# ------------------------------------------------------------------- a settlement


@pytest.mark.parametrize("decision", ["revise", "contract", "allow"])
def test_a_service_account_cannot_settle_a_shared_conflict_and_a_person_can(
    decision: str, space: _Space
) -> None:
    """Fails when a service account's decision changes a row or records an allowed
    pair under the rule, or when a person's no longer settles the conflict."""
    first, _second = _conflict(space)
    space.turn("independent")
    body = {"memory_id": first["memory_id"], "decision": decision}
    _review_required(_bot(space, "conflicts.resolve", body))
    space.landed()
    assert _conflicted(space) == {"style", "style_v2"}
    assert space.call("conflicts.allowlist_list", {}, "alice")["rows"] == []

    settled = space.call("conflicts.resolve", body, "alice")
    assert settled["resolved"] is True, settled
    assert _conflicted(space) == set()


def test_a_service_account_settles_a_conflict_between_one_users_rows(space: _Space) -> None:
    """Fails when the rule refuses the settlement of a conflict whose rows all name one
    user: the rule judges the shared scope."""
    first, _second = _conflict(space, user_id="u1")
    space.turn("independent")
    body = {"memory_id": first["memory_id"], "decision": "allow"}
    settled = _bot(space, "conflicts.resolve", body)
    assert settled.status_code == 200 and settled.json()["resolved"] is True, settled.text[:400]
    assert _conflicted(space, user_id="u1") == set()


def test_a_service_accounts_bulk_accept_of_a_shared_pair_answers_it_failed_in_the_rules_words(
    space: _Space,
) -> None:
    """Fails when a service account's bulk accept settles a shared pair under the rule,
    answers the pair with another status or message, or fails the whole call; and when
    the same item from a person no longer settles the pair."""
    first, second = _conflict(space)
    space.turn("independent")
    item = _accepted(first, second)
    _refused_item(space, item)

    accepted = space.call("conflicts.bulk_accept", {"items": [item]}, "alice")
    assert (accepted["resolved"], accepted["results"][0]["status"]) == (1, "resolved"), accepted
    assert _conflicted(space) == set()


LONGER = {"term": "Active user", "body": "Signed in within ninety days."}
DEFINED = ("definition/active-user", "definition/active-user-finance")


def _dispute(space: _Space) -> dict[str, Any]:
    """The dispute between the two definitions of `DEFINED`, once the read serves both
    claims: its state and its claims by key."""

    def _read() -> dict[str, Any] | None:
        for dispute in space.call("memory.definitions.disputes", {}, "alice")["disputes"]:
            claims = {claim["memory_key"]: claim for claim in dispute["claims"]}
            if set(claims) == set(DEFINED):
                return {"state": dispute["state"], "claims": claims}
        return None

    return wait_until(_read, max_wait=15, description="the dispute between the two definitions")


@pytest.mark.parametrize("decision", ["allow", "confirm"])
def test_a_service_account_cannot_decide_between_two_shared_definitions_and_a_person_can(
    decision: str, space: _Space
) -> None:
    """Two shared definitions of one name that no conflict marks. Fails when a service
    account's `allow` or `confirm` of the pair is recorded under the rule or changes
    either definition, or when a person's decision is no longer recorded."""
    for key, value in zip(DEFINED, (DEFINITION, LONGER), strict=True):
        body = {"agent": "-", "memory_key": key, "value": value, "memory_type": "definition"}
        assert space.post("memory.set", body, "alice").status_code == 200
    before = _dispute(space)
    first, second = (before["claims"][key] for key in DEFINED)
    space.turn("independent")
    decide = {
        "memory_id": first["memory_id"],
        "peer_id": second["memory_id"],
        "decision": decision,
        "reason": "finance counts a longer window",
        "approved_sha256": first["content_sha256"],
        "peer_approved_sha256": second["content_sha256"],
    }
    _review_required(_bot(space, "conflicts.resolve", decide))
    space.landed()
    assert space.call("conflicts.allowlist_list", {}, "alice")["rows"] == []
    assert _dispute(space) == before

    decided = space.call("conflicts.resolve", decide, "alice")
    assert (decided["resolved"], decided["affected_memory_ids"]) == (True, []), decided
    after = _dispute(space)
    assert after["state"] == {"allow": "allowed", "confirm": "confirmed"}[decision]
    assert after["claims"] == before["claims"]


# ------------------------------------------------------------------------ the guide


def test_a_service_accounts_guide_save_is_refused_and_a_persons_is_written(space: _Space) -> None:
    """Fails when a service account's save writes a revision under the rule, when its
    refusal is not the guide's text, or when a person's save is refused."""
    space.turn("independent")
    save = {"content": "Keys are `facts/<topic>`.", "expected_revision": 0}
    refused = _bot(space, "namespace.guide_set", {**save, "content": MARK})
    assert refused.status_code == 403, refused.text[:400]
    detail = refused.json()["detail"]
    assert (detail["code"], detail["reason"]) == ("AUTH_INSUFFICIENT", "review_required"), detail
    assert detail["message"] == review_policy.GUIDE_REVIEW_REQUIRED, detail
    assert _guide(space)["revision"] == 0
    assert space.call("namespace.guide_history", {}, "alice")["revisions"] == []

    written = space.call("namespace.guide_set", save, "alice")
    assert (written["written"], written["revision"]) == (True, 1), written
    assert _guide(space)["content"] == save["content"]
    again = _bot(space, "namespace.guide_set", {"content": MARK, "expected_revision": 1})
    assert again.status_code == 403, again.text[:400]
    assert _guide(space)["revision"] == 1


# ------------------------------------------------------------- a review promotion


async def test_a_service_accounts_review_promotion_is_refused_and_the_candidate_stays_pending(
    space: _Space, connected: Any, ch_client: Any
) -> None:
    """Fails when a service account's promotion of a candidate writes a memory, a
    shared row or a decided candidate under the rule, or when its rejection, or a
    person's promotion, is refused."""
    promoted, rejected = await _candidate(connected, space), await _candidate(connected, space)
    space.turn("independent")
    promote = {"candidate_id": promoted, "decision": "promote"}
    _review_required(_bot(space, "learnings.review", promote))
    assert await _candidate_status(space, promoted) == "pending"
    await asyncio.to_thread(space.landed)
    await asyncio.to_thread(_holds, ch_client, space.org, {"notes/private"})
    assert _shared_rows(ch_client, space.org) == {}

    reject = _bot(space, "learnings.review", {"candidate_id": rejected, "decision": "reject"})
    assert reject.status_code == 200 and reject.json()["new_status"] == "rejected", reject.text
    person = space.call("learnings.review", promote, "alice")
    assert person["new_status"] == "promoted", person


# --------------------------------------------------- whole-namespace restores, merges


def test_a_rollback_by_a_service_account_is_refused_before_any_write(
    space: _Space, ch_client: Any
) -> None:
    """Fails when a service account's rollback plans or restores anything under the
    rule, as a dry run too, or when a person's dry run is refused."""
    assert space.set("facts/owned", PERSONS, "alice").status_code == 200
    space.serves("facts/owned", PERSONS)
    before = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    space.turn("independent")
    assert space.set("facts/owned", "revised by a person", "alice").status_code == 200
    owned = space.serves("facts/owned", "revised by a person")
    for dry_run in (True, False):
        body = {"as_of": before, "dry_run": dry_run}
        _review_required(_bot(space, "namespace.rollback", body))
    space.landed()
    assert space.get("facts/owned") == owned
    person = space.post("namespace.rollback", {"as_of": before, "dry_run": True}, "alice")
    assert person.status_code != 403, person.text[:400]


def test_a_snapshot_restore_by_a_service_account_into_a_namespace_with_the_rule_is_refused(
    space: _Space, ch_client: Any
) -> None:
    """Fails when a service account's restore writes a row into an existing namespace
    whose rule is on, or when its restore into a fresh namespace is refused."""
    _elsewhere(space)
    payload = _snapshot(space, "bot", ELSEWHERE)
    space.turn("independent")
    _review_required(_bot(space, "namespace.restore", {"target_namespace": NS, "payload": payload}))
    space.landed()
    _holds(ch_client, space.org, {"notes/elsewhere", "notes/private"})
    assert space.get("notes/elsewhere")["found"] is False

    fresh = _bot(space, "namespace.restore", {"target_namespace": "fresh", "payload": payload})
    assert fresh.status_code == 200 and fresh.json()["restored"] is True, fresh.text[:400]


def test_a_persons_snapshot_restore_keeps_the_rule_on(space: _Space) -> None:
    """Fails when the namespace row a person's restore writes reads off: an active
    namespace's row, and the row a restore reactivates after a delete."""
    _elsewhere(space)
    payload = _snapshot(space, "alice", ELSEWHERE)
    space.turn("independent")
    restore = {"target_namespace": NS, "payload": payload}
    assert space.call("namespace.restore", restore, "alice", base=space.strict)["restored"] is True
    assert space.rule() == "independent"
    _proposed(space.set("facts/new", "from a bot", "bot"))

    assert space.call("namespace.delete", {}, "alice", base=space.strict)["deleted"] is True
    again = _snapshot(space, "alice", ELSEWHERE)
    assert again["snapshot_id"] != payload["snapshot_id"]
    restore = {"target_namespace": NS, "payload": again}
    assert space.call("namespace.restore", restore, "alice", base=space.strict)["restored"] is True
    assert space.rule() == "independent"
    _proposed(space.set("facts/later", "from a bot", "bot"))


async def test_a_consolidation_by_a_service_account_is_refused_before_any_model_call(
    space: _Space, connected: Any, ch_client: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a service account's merge of the shared scope reaches the merge model
    or writes a summary under the rule, as a dry run too and with a `session_id` in the
    request, or when its merge of one user's rows is refused."""
    from server.llm import client as llm_client
    from server.memory.api.models_admin import MemoryConsolidateInput
    from server.memory.app.consolidate import handle_memory_consolidate

    for n in range(2):
        text = f"Deploys freeze on Friday afternoons, note {n}"
        assert space.set(f"facts/freeze-{n}", text, "alice").status_code == 200
        await asyncio.to_thread(space.serves, f"facts/freeze-{n}", text)
    space.turn("independent")
    merge = {"agent": AGENT, "min_age_seconds": 0, "similarity_threshold": 0.5}
    # A merge reads every session of its user and writes its summary under session
    # '-': a `session_id` names no private scope.
    scopes: tuple[dict[str, str], ...] = ({}, {"session_id": "s1"})
    for scope in scopes:
        for dry_run in (False, True):
            body = {**merge, **scope, "dry_run": dry_run}
            _review_required(_bot(space, "memory.consolidate", body))

    # In this process, as a writer with no identity: the handler takes its model
    # client before it reads a candidate, so a refusal after that point is seen here.
    reached: list[str] = []
    monkeypatch.setattr(llm_client, "get_llm_client", lambda: reached.append("model"))
    for scope in scopes:
        for dry_run in (False, True):
            asked = MemoryConsolidateInput(
                org=space.org, namespace=NS, **merge, **scope, dry_run=dry_run
            )
            with pytest.raises(AuthInsufficientError) as refused:
                await handle_memory_consolidate(asked)
            assert review_policy.refused(refused.value)
    assert reached == []

    await asyncio.to_thread(space.landed)
    kept = {"facts/freeze-0", "facts/freeze-1", "notes/private"}
    await asyncio.to_thread(_holds, ch_client, space.org, kept)
    runs = ch_client.query(
        "SELECT count() FROM loom.consolidation_runs WHERE org = {org:String}",
        parameters={"org": space.org},
    ).result_rows
    assert runs[0][0] == 0, runs
    mine = _bot(space, "memory.consolidate", {**merge, "user_id": "u1", "dry_run": True})
    assert mine.status_code == 200, mine.text[:400]


# ------------------------------------------------------------ what a refusal says


def test_each_refusal_names_the_way_that_works(space: _Space) -> None:
    """Fails when the 403 of a route refused at the op lacks its `reason` or its text:
    the rule's own, which names a correction and a person, and the guide's."""
    space.turn("independent")
    as_of = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    refused = {
        "memory.promote": {"agent": AGENT, "memory_key": "facts/none"},
        "namespace.rollback": {"as_of": as_of},
        "memory.consolidate": {"agent": AGENT},
    }
    for op, body in refused.items():
        _review_required(_bot(space, op, body))
    assert "correction" in review_policy.REVIEW_REQUIRED
    assert "person" in review_policy.REVIEW_REQUIRED
    guide = _bot(space, "namespace.guide_set", {"content": MARK, "expected_revision": 0})
    detail = guide.json()["detail"]
    assert (guide.status_code, detail["reason"]) == (403, "review_required"), guide.text[:400]
    assert (
        detail["message"] == "This namespace requires independent review: a person saves the guide."
    )


async def test_with_the_rule_off_every_refused_route_answers_as_before(
    space: _Space, connected: Any, ch_client: Any
) -> None:
    """Fails when a route refused under the rule refuses a service account in a
    namespace whose rule is off."""
    assert space.register().json()["review_policy"] == "off"
    assert space.set("facts/owned", PERSONS, "bot").status_code == 200
    await asyncio.to_thread(space.serves, "facts/owned", PERSONS)
    promoted = _bot(space, "memory.promote", {"agent": AGENT, "memory_key": "facts/owned"})
    assert promoted.status_code == 200, promoted.text[:400]
    assert set(_shared_rows(ch_client, space.org)) == {"facts/owned"}
    saved = _bot(space, "namespace.guide_set", {"content": "Keys.", "expected_revision": 0})
    assert saved.status_code == 200 and saved.json()["written"] is True, saved.text[:400]
    candidate_id = await _candidate(connected, space, "learned by a bot")
    reviewed = _bot(
        space, "learnings.review", {"candidate_id": candidate_id, "decision": "promote"}
    )
    assert reviewed.status_code == 200, reviewed.text[:400]
    as_of = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1))
    planned = _bot(space, "namespace.rollback", {"as_of": as_of, "dry_run": True})
    assert planned.status_code != 403, planned.text[:400]
    merged = _bot(space, "memory.consolidate", {"agent": AGENT, "dry_run": True})
    assert merged.status_code == 200, merged.text[:400]
    payload = _snapshot(space, "bot", NS)
    restored = _bot(space, "namespace.restore", {"target_namespace": NS, "payload": payload})
    assert restored.status_code == 200, restored.text[:400]


# ---------------------------------------------------------------- a background pass


async def test_a_pipelines_revision_of_a_persons_shared_row_is_refused_and_counted(
    env: Any,  # noqa: F811 — the fixture imported above
    strict: str,
    mint_test_token: Callable[..., str],
    writing_as: Callable[[str], None],
) -> None:
    """A person's memory in a repository's code namespace names a definition that is
    then renamed, and the namespace's rule is on: the link pass's revision of the text
    is a pipeline's write. Fails when the row's text changed, the pass raised or noted
    an error, or its result does not count the refusal."""
    from server.auth.context import set_current_auth
    from server.auth.jwt import AuthInfo
    from server.code.domain.index.repos import configured_repos, set_registry_repos
    from server.memory.app.provenance import writer_actor
    from server.operations.base import Role

    if pg.enabled():
        pytest.skip("the code-link harness indexes and links under the ClickHouse authority")
    repo, org, trunk = env, links.ORG, links.TRUNK
    # The commit check judges the writer the server wires, as in a running worker;
    # `writing_as` puts the earlier one back.
    review_gate.use_writer(writer_actor)
    set_registry_repos([c for c in configured_repos() if c.namespace == trunk], frozenset())
    path = "src/widgets/io.py"
    src = "def fetch_rows(conn, n):\n    rows = conn.read(n)\n    return [r for r in rows if r]\n"
    await links._index(trunk, repo, repo.commit({path: src}), [path])
    text = "`fetch_rows` drops empty rows"
    person = AuthInfo(
        subject=ALICE, org=org, namespaces=(trunk,), roles=(Role.ADMIN,), is_service_account=False
    )
    set_current_auth(person)
    try:
        mid = await links._remember(trunk, "fetch-rows", text)
    finally:
        set_current_auth(None)
    await links._pass()
    before = await links._row(mid)
    assert (before.value, before.actor) == (text, f"human:{ALICE}")

    token = mint_test_token(org=org, roles=["admin"], subject=ALICE, is_service_account=False)
    turned = await asyncio.to_thread(
        httpx.post,
        f"{strict}/v1/namespace.register",
        json={
            "org": org,
            "namespace": trunk,
            "owner_email": ALICE,
            "review_policy": "independent",
        },
        headers={"Authorization": f"Bearer {token}"},
        timeout=120,
    )
    assert turned.status_code == 200, turned.text[:400]
    assert turned.json()["review_policy"] == "independent"

    renamed = repo.commit({path: src.replace("fetch_rows", "load_rows")})
    await links._index(trunk, repo, renamed, [path])
    result = await links._pass()  # fails on an error the pass noted
    assert (result.review_required, result.renamed) == (1, 0), result.as_dict()
    after = await links._row(mid)
    assert (after.value, after.version, after.actor) == (text, before.version, before.actor)


# ------------------------------------------------------- a call racing the turn-on


def test_refused_routes_racing_the_turn_on_write_nothing_after_it(
    space: _Space, ch_client: Any
) -> None:
    """Twenty promotions and twenty guide saves by a service account, half of them sent
    while a person turns the rule on and half once the turn-on answered. Fails when a
    call that began after the turn-on answered is not refused, or when the shared tier
    or the guide holds anything but what the calls that began before it were answered
    they wrote."""
    # 0.95: the ten facts promoted before the turn-on score 0.92 against each other under the
    # fake embedder, and a shared row at or above the threshold refuses a promotion.
    assert space.register(conflict_threshold=0.95).json()["review_policy"] == "off"
    keys = [f"facts/raced-{n}" for n in range(20)]
    for key in keys:
        assert space.set(key, f"{MARK} under {key}", "bot").status_code == 200
    for key in keys:
        space.serves(key, f"{MARK} under {key}")

    def promote(key: str) -> tuple[float, str, httpx.Response]:
        began = time.monotonic()
        return began, key, _bot(space, "memory.promote", {"agent": AGENT, "memory_key": key})

    def save(n: int) -> tuple[float, str, httpx.Response]:
        began = time.monotonic()
        note = f"save {n}"
        body = {"content": f"{MARK}, {note}", "note": note}
        revision = _guide(space)["revision"]
        saved = _bot(space, "namespace.guide_set", {**body, "expected_revision": revision})
        return began, note, saved

    with ThreadPoolExecutor(max_workers=40) as pool:
        promotions = [pool.submit(promote, key) for key in keys[:10]]
        saves = [pool.submit(save, n) for n in range(10)]
        space.turn("independent")
        answered = time.monotonic()
        promotions += [pool.submit(promote, key) for key in keys[10:]]
        saves += [pool.submit(save, n) for n in range(10, 20)]
        promoted = [call.result() for call in promotions]
        saved = [call.result() for call in saves]

    # Every call that began once the turn-on had answered is refused.
    late = [r for began, _name, r in promoted + saved if began > answered]
    assert len(late) >= 20
    for r in late:
        detail = r.json()["detail"]
        assert (r.status_code, detail["reason"]) == (403, "review_required"), r.text[:400]
    # What is stored is what the earlier calls were answered they wrote, and no more.
    early = [(key, r) for began, key, r in promoted if began <= answered]
    assert all(r.status_code in (200, 403) for _key, r in early), [r.text[:200] for _, r in early]
    assert set(_shared_rows(ch_client, space.org)) == {
        key for key, r in early if r.status_code == 200
    }
    written = {
        note
        for began, note, r in saved
        if began <= answered and r.status_code == 200 and r.json()["written"]
    }
    history = space.call("namespace.guide_history", {"limit": 200}, "alice")["revisions"]
    assert sorted(revision["note"] for revision in history) == sorted(written)
