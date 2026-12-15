"""Unit-suite fixtures: process state a test changes is state it puts back.

The unit job runs under pytest-randomly, so every test must
be able to run after any other. Two kinds of process-global state leaked
under file order and only showed up once the order moved: attributes set
directly on `server.settings.settings`, and the auth principal left in
`current_auth_var` by a sync test. The fixtures here make the rule
mechanical: change settings through `settings_override` (or
`monkeypatch.setattr(settings, ...)`), and the autouse guards fail the test
that leaves either behind, naming what drifted.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import math
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import types
import unittest.mock
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Any

import dns.asyncresolver
import pytest
import pytest_asyncio

# A run from a git hook exports GIT_DIR; drop it so every test's git uses the
# repository the test made.
for _name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
    os.environ.pop(_name, None)

# The unit suite runs as CI does: no dotenv, no LOOM_* or provider keys from
# the developer's shell. Set before `server.settings` builds its singleton.
# LOOM_UPDATE_* are the snapshot tests' regenerate switches and LOOM_TEST_* other
# test switches (LOOM_TEST_REQUIRE_SANDBOX), not settings.
_TEST_SWITCH_PREFIX = ("LOOM_UPDATE_", "LOOM_TEST_")
for _name in [
    n for n in os.environ if n.startswith("LOOM_") and not n.startswith(_TEST_SWITCH_PREFIX)
] + [
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
]:
    os.environ.pop(_name, None)
os.environ["LOOM_ENV_FILE"] = ""

from server.auth.context import current_auth_var  # noqa: E402
from server.code.app import common as code_common  # noqa: E402
from server.settings import settings  # noqa: E402
from tests import _loop_state  # noqa: E402

if TYPE_CHECKING:
    from tests.unit.clock_fake import ManualClock

_REPO = Path(__file__).resolve().parents[2]


@pytest.fixture
def no_blacklisted_values(monkeypatch):
    """Lifecycle field/ordering cases have no refusal policy. The guard's real cache,
    encoded values and commit generations are covered in test_blacklist_restore_paths."""
    from server.memory.app import blacklist_guard

    async def allow(rows, *, policy=None):
        return {}

    async def capture(org):
        return {}

    monkeypatch.setattr(blacklist_guard, "capture_policy", capture)
    monkeypatch.setattr(blacklist_guard, "enforce_rows", allow)
    monkeypatch.setattr(blacklist_guard, "find_match", unittest.mock.AsyncMock(return_value=None))

    async def no_refusal(ch, rows):
        return None

    monkeypatch.setattr("server.memory.store.refusals.check_clickhouse", no_refusal)


@pytest.fixture(autouse=True)
def auth_account_lifecycle(monkeypatch):
    """Direct auth unit calls receive the same mandatory implementation as HTTP/CLI."""
    from server.auth import account_lifecycle
    from server.knowledge.app.connected_accounts import stop_subjects

    monkeypatch.setattr(account_lifecycle, "_stopper", stop_subjects)


@pytest.fixture(autouse=True)
def _no_search_scope_state() -> Iterator[None]:
    """The scope-size flag keeps each namespace's vector count per process, and a write
    starts a count beside its answer; the vector-scan slots are counted per org. Each test
    starts with none."""
    from server.core import tenant_slots
    from server.memory.app import scan_ceiling

    scan_ceiling.reset()
    tenant_slots._VECTOR_SCANS.clear()
    yield
    scan_ceiling.reset()
    tenant_slots._VECTOR_SCANS.clear()


@pytest.fixture(autouse=True)
def _no_usage_meter_state() -> Iterator[None]:
    """A metered request or model call adds to this process's usage meter, which would
    start a flush loop on the session's event loop and flush at exit to whatever
    ClickHouse answers: no loop starts, and each test starts and ends with no totals.
    (Not `monkeypatch`: an autouse fixture that takes it makes every test's monkeypatch
    outlive the process-state check.)"""
    from server.observability import usage_meter

    start_loop = usage_meter._start_loop
    usage_meter._start_loop = lambda: None  # type: ignore[assignment]
    usage_meter.reset()
    yield
    usage_meter.reset()
    usage_meter._start_loop = start_loop  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_vector_index_state() -> Iterator[None]:
    """A knowledge write asks which namespaces have a vector index, and the answer is
    kept per org for a cache period: without this a test would be served the state
    another test's fake answered, and only the first write of an org would read it."""
    from server.core.vectors.index import state as index_state

    index_state.reset_cache()
    yield
    index_state.reset_cache()


@pytest.fixture(autouse=True)
def mirror_latch_world(monkeypatch):
    """A fresh control-plane store, separate from a test's business-domain client.

    Admission uses its real store algorithm; this models the CH boundary and
    makes no claim about native Keeper ordering or real checked HTTP sessions.
    """
    from server.knowledge.store import mirror_latch
    from tests.unit.mirror_latch_fake import KeeperWorld

    world = KeeperWorld()
    monkeypatch.setattr(mirror_latch, "get_client", lambda: world)
    yield world


@pytest.fixture(autouse=True)
def _no_retention_stamp_reads() -> Iterator[None]:
    """`ch.insert` stamps each row bound for a table under namespace retention from the
    namespace directory (`server/identity/app/retention_stamp.py`). The unit fakes of the
    driver hold no directory, so here an insert leaves the rows as the test built them;
    the stamper's own tests call it directly."""
    from server.core import retention_stamps

    async def _unread(ch: Any, table: str, rows: list[dict[str, Any]]) -> float:
        import time

        return time.monotonic()  # read just now

    before = retention_stamps._stamper
    retention_stamps.set_row_stamper(_unread)
    yield
    retention_stamps._stamper = before


@pytest.fixture(autouse=True)
def _retention_clauses_name_namespaces(request: pytest.FixtureRequest) -> Iterator[None]:
    """Until a table's retention backfill finishes, its TTL names each namespace
    (`server/storage/retention_overrides.py`). The unit fakes hold no backfill markers
    and no system tables, so here every table is in that state, no org sets a default
    and no table default is recorded, unless a test is marked `stamp_clauses`."""
    from server.storage import retention_overrides, retention_state

    if request.node.get_closest_marker("stamp_clauses"):
        yield
        return

    async def _none(*_args: Any, **_kwargs: Any) -> dict[str, frozenset[str]]:
        return {}

    async def _unrecorded(*_args: Any, **_kwargs: Any) -> None:
        return None

    before = (
        retention_overrides.backfilled_stamps,
        retention_overrides.fetch_org_defaults,
        retention_state.note_defaults,
    )
    retention_overrides.backfilled_stamps = _none  # type: ignore[assignment]
    retention_overrides.fetch_org_defaults = _none  # type: ignore[assignment]
    retention_state.note_defaults = _unrecorded  # type: ignore[assignment]
    yield
    (
        retention_overrides.backfilled_stamps,
        retention_overrides.fetch_org_defaults,
        retention_state.note_defaults,
    ) = before


@pytest.fixture(autouse=True)
def _no_page_documents(request: pytest.FixtureRequest) -> Iterator[None]:
    """A `knowledge.search` page reads its hits' documents for their title, link and
    date (`hit_documents`). The unit fakes rank chunks and hold no document rows, so
    the read finds none unless a test is marked `page_documents` and answers it. No
    `monkeypatch`: requesting it would set it up ahead of the settings guard."""
    from server.knowledge.store import documents

    before = documents.page_documents
    if not request.node.get_closest_marker("page_documents"):

        async def _none(org: str, addresses: Any, **_: Any) -> list[Any]:
            return []

        documents.page_documents = _none  # type: ignore[assignment]
    yield
    documents.page_documents = before


@pytest.fixture(autouse=True)
def _no_legal_holds(request: pytest.FixtureRequest) -> Iterator[None]:
    """A delete, move, exclusion, retag, source retirement, a turn of namespace
    retention on and an admin's document or source read read the active legal holds
    (`server.knowledge.app.legal_holds`), and so does the funnel's backstop; an admin's
    source read and a source removal also read what waits on them, and a sync turn's
    retirement reads what of its source already waits. An erasure's document steps and
    its census read the held namespaces of their scope, its status and list the
    documents it skipped, and a hold's reads the erasures waiting on it. The unit fakes
    hold no hold, so each read finds none unless a test is marked `legal_holds` and
    answers it. No `monkeypatch`, as above."""
    from server.erasure.store import hold_waits, steps_held
    from server.knowledge.app import document_removals
    from server.knowledge.store import legal_holds

    names = (
        "active_rows",
        "active_rows_in",
        "active_count",
        "active_namespaces",
        "deferred_counts",
        "held_count_of_source",
        "waiting_erasure_counts",
        "waiting_erasure_of",
        "would_run_erasures",
        "still_held_wait_addresses",
    )
    before = {name: getattr(legal_holds, name) for name in names}
    waiting_before = document_removals.deferred_uris
    erasure_before = (
        steps_held.held_namespaces,
        hold_waits.rows_of_erasures,
        hold_waits.waiting_versions,
    )
    if not request.node.get_closest_marker("legal_holds"):

        async def _none(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        async def _zero(*_args: Any, **_kwargs: Any) -> int:
            return 0

        async def _empty_set(*_args: Any, **_kwargs: Any) -> set[str]:
            return set()

        async def _no_counts(*_args: Any, **_kwargs: Any) -> dict[Any, int]:
            return {}

        legal_holds.active_rows = _none  # type: ignore[assignment]
        legal_holds.active_rows_in = _none  # type: ignore[assignment]
        legal_holds.active_count = _zero  # type: ignore[assignment]
        legal_holds.active_namespaces = _empty_set  # type: ignore[assignment]
        legal_holds.deferred_counts = _no_counts  # type: ignore[assignment]
        legal_holds.held_count_of_source = _zero  # type: ignore[assignment]
        legal_holds.waiting_erasure_counts = _none  # type: ignore[assignment]
        legal_holds.waiting_erasure_of = _no_counts  # type: ignore[assignment]
        legal_holds.would_run_erasures = _none  # type: ignore[assignment]
        legal_holds.still_held_wait_addresses = _none  # type: ignore[assignment]
        document_removals.deferred_uris = _empty_set  # type: ignore[assignment]
        steps_held.held_namespaces = _none  # type: ignore[assignment]
        hold_waits.rows_of_erasures = _none  # type: ignore[assignment]
        hold_waits.waiting_versions = _no_counts  # type: ignore[assignment]
    yield
    for name, read in before.items():
        setattr(legal_holds, name, read)
    document_removals.deferred_uris = waiting_before
    (
        steps_held.held_namespaces,
        hold_waits.rows_of_erasures,
        hold_waits.waiting_versions,
    ) = erasure_before


@pytest.fixture(autouse=True)
def _no_upstream_edges(request: pytest.FixtureRequest) -> Iterator[None]:
    """A read that serves memory rows reads the watched edges out of their keys for
    upstream notes (`server.memory.app.upstream`), and the worklist, `memory.health` and
    `memory.backlinks` read the namespace's or a key's (`upstream_worklist`). The unit
    fakes hold no edges, so each read finds none unless a test is marked `upstream_edges`
    and answers it. No `monkeypatch`, as above."""
    from server.memory.store import operator_edges

    names = ("counted_edges", "edges_into", "counted_edge_window", "window_end", "any_counted_edge")
    before = {name: getattr(operator_edges, name) for name in names}
    if not request.node.get_closest_marker("upstream_edges"):

        async def _none(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        async def _no_window(*_args: Any, **_kwargs: Any) -> None:
            return None

        async def _no_edge(*_args: Any, **_kwargs: Any) -> bool:
            return False

        operator_edges.counted_edges = _none  # type: ignore[assignment]
        operator_edges.edges_into = _none  # type: ignore[assignment]
        operator_edges.counted_edge_window = _none  # type: ignore[assignment]
        operator_edges.window_end = _no_window  # type: ignore[assignment]
        operator_edges.any_counted_edge = _no_edge  # type: ignore[assignment]
    yield
    for name, read in before.items():
        setattr(operator_edges, name, read)


@pytest.fixture(autouse=True)
def _no_review_rules(request: pytest.FixtureRequest) -> Iterator[None]:
    """An agent's document act reads its namespace's review rules, its `replaces` the
    protection of the documents it names, and a setting change the protected documents
    of its scope (`document_rules`). The unit fakes hold none of them, so every namespace
    reads as holding no rules and no protected document, unless a test is marked
    `review_rules`. No `monkeypatch`, as `_no_page_documents`."""
    from server.knowledge.app import document_rules
    from server.knowledge.domain.document_review import NO_RULES
    from server.knowledge.store import documents

    before = (
        document_rules.rules_for_many,
        documents.protected_in,
        documents.holds_protected,
        documents.protections,
    )
    if not request.node.get_closest_marker("review_rules"):

        async def _no_rules(org: str, namespaces: Any, **_: Any) -> dict[str, Any]:
            return dict.fromkeys(namespaces, NO_RULES)

        async def _none(*_args: Any, **_kwargs: Any) -> None:
            return None

        async def _held(*_args: Any, **_kwargs: Any) -> bool:
            return False

        async def _unprotected(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            return {}

        document_rules.rules_for_many = _no_rules  # type: ignore[assignment]
        documents.protected_in = _none  # type: ignore[assignment]
        documents.holds_protected = _held  # type: ignore[assignment]
        documents.protections = _unprotected  # type: ignore[assignment]
    yield
    (
        document_rules.rules_for_many,
        documents.protected_in,
        documents.holds_protected,
        documents.protections,
    ) = before


@pytest.fixture(autouse=True)
def _no_document_drafts(request: pytest.FixtureRequest) -> Iterator[None]:
    """A document read, and the drafts effect of a document write, read the document's
    drafts (`document_drafts`). The unit fakes hold none, so every document reads as
    having no draft, unless a test is marked `document_drafts`. No `monkeypatch`, as
    `_no_page_documents`."""
    from server.knowledge.store import document_drafts

    names = ("get", "of_document", "of_documents", "full_rows", "open_of_documents", "open_counts")
    before = {name: getattr(document_drafts, name) for name in names}
    if not request.node.get_closest_marker("document_drafts"):

        async def _none(*_args: Any, **_kwargs: Any) -> None:
            return None

        async def _no_rows(*_args: Any, **_kwargs: Any) -> list[Any]:
            return []

        async def _no_counts(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
            return {}

        document_drafts.get = _none  # type: ignore[assignment]
        document_drafts.of_document = _no_rows  # type: ignore[assignment]
        document_drafts.of_documents = _no_rows  # type: ignore[assignment]
        document_drafts.full_rows = _no_rows  # type: ignore[assignment]
        document_drafts.open_of_documents = _no_rows  # type: ignore[assignment]
        document_drafts.open_counts = _no_counts  # type: ignore[assignment]
    yield
    for name, fn in before.items():
        setattr(document_drafts, name, fn)


class RequestMarkers:
    """The request markers of document sources, in memory: the latest value per (org,
    namespace, source name), with every read and write in order."""

    def __init__(self) -> None:
        self.pending: dict[tuple[str, str, str], bool] = {}
        self.reads: list[tuple[str, str, str]] = []
        self.writes: list[tuple[str, str, str, bool]] = []
        self.scans: list[tuple[str, str, str]] = []

    async def read(self, org: str, namespace: str, name: str, **_: Any) -> bool:
        self.reads.append((org, namespace, name))
        return self.pending.get((org, namespace, name), False)

    async def write(self, org: str, namespace: str, name: str, *, pending: bool, **_: Any) -> None:
        self.writes.append((org, namespace, name, pending))
        self.pending[(org, namespace, name)] = pending

    async def page(self, after: tuple[str, str, str], **_: Any) -> list[tuple[str, str, str]]:
        from server.knowledge.store import source_requests

        self.scans.append(after)
        waiting = sorted(k for k, pending in self.pending.items() if pending and k > after)
        return waiting[: source_requests.PAGE_SIZE]


@pytest.fixture(autouse=True)
def _no_authority_copy(request: pytest.FixtureRequest) -> Iterator[None]:
    """An erasure and a redaction ask ClickHouse whether a `loom authority migrate`
    pre-copy exists (`server.core.authority_copy.marker`): none does unless a test
    is marked `authority_copy` and answers it. No `monkeypatch`, as above."""
    from server.core import authority_copy

    if request.node.get_closest_marker("authority_copy"):
        yield
        return
    real = authority_copy.marker

    async def none(ch: object = None) -> None:
        return None

    authority_copy.marker = none  # type: ignore[assignment]
    try:
        yield
    finally:
        authority_copy.marker = real  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def request_markers(monkeypatch):
    """A sync request and a sync turn read and write the source's request marker
    (`server.knowledge.store.source_requests`) beside the registry and the sync state a
    test's own fake holds: in memory here, so no test reaches a ClickHouse listening on
    this host. A test of the statements calls the functions it imported itself."""
    from server.knowledge.store import source_requests

    markers = RequestMarkers()
    for name in ("read", "write", "page"):
        monkeypatch.setattr(source_requests, name, getattr(markers, name))
    yield markers


class ExclusionRows:
    """The exclusion lists of document sources, in memory: the latest row per (org,
    namespace, source name) as `(source id, detail)`, with every read and write in
    order."""

    def __init__(self) -> None:
        self.rows: dict[tuple[str, str, str], tuple[str, str]] = {}
        self.reads: list[tuple[str, str, tuple[str, ...]]] = []
        self.writes: list[tuple[str, str, str, str, str]] = []

    async def read(self, org: str, namespace: str, names: list[str], **_: Any) -> dict[str, Any]:
        from server.knowledge.store.source_exclusions import StoredList

        self.reads.append((org, namespace, tuple(names)))
        return {
            name: StoredList(*self.rows[(org, namespace, name)])
            for name in names
            if (org, namespace, name) in self.rows
        }

    async def write(
        self, org: str, namespace: str, name: str, *, source_id: str, detail: str, **_: Any
    ) -> None:
        self.writes.append((org, namespace, name, source_id, detail))
        self.rows[(org, namespace, name)] = (source_id, detail)


@pytest.fixture(autouse=True)
def exclusion_rows(monkeypatch):
    """The list, inspect, remove and turn handlers of document sources read a source's
    exclusion list (`server.knowledge.store.source_exclusions`) beside the registry a
    test's own fake holds: in memory here, empty unless the test writes one, so no test
    reaches a ClickHouse listening on this host. A test of the statements calls the
    functions it imported itself."""
    from server.knowledge.store import source_exclusions

    rows = ExclusionRows()
    for name in ("read", "write"):
        monkeypatch.setattr(source_exclusions, name, getattr(rows, name))
    yield rows


@pytest.fixture
def stub_model_command(monkeypatch):
    """Isolate native CLI business/connection tests from provider policy/CH.

    The real admission lifecycle is tested separately in test_provider_command, the
    authority check in test_cli_run_connected. These tests deliberately supply clients
    without configuration tables.
    """
    from server.core import pg_profile
    from server.insights.app import provider_command

    @asynccontextmanager
    async def command():
        yield

    async def checked(_ch):
        return None

    monkeypatch.setattr(provider_command, "model_command", command)
    monkeypatch.setattr(provider_command, "participant_command", command)
    monkeypatch.setattr(pg_profile, "check_configured", checked)


class FakeAuthAttempts:
    """loom.auth_attempts in memory: `insert` appends a row stamped `now`,
    `query_one` counts a kind's rows for a key within the window."""

    def __init__(self) -> None:
        self.now = time.time()
        self.rows: list[dict[str, Any]] = []

    async def insert(self, table: str, rows: list[dict[str, Any]], settings: Any = None) -> None:
        assert table == "loom.auth_attempts"
        self.settings = settings
        # A row's own `at` (on the fake clock) when it names one, else `now`.
        self.rows += [{**r, "at": _epoch(r["at"]) if "at" in r else self.now} for r in rows]

    async def query_one(self, sql: str, params: Any = None) -> dict[str, Any]:
        assert "FROM loom.auth_attempts" in sql
        p = params or {}
        return {"n": self._count(p["kind"], p["key"], p["window"])}

    async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
        assert "FROM loom.auth_attempts" in sql and "GROUP BY kind, key_sha256" in sql
        p = params or {}
        return [
            # bytes, as the driver returns the FixedString column
            {"kind": kind, "key_sha256": key.encode(), "n": self._count(kind, key, p["window"])}
            for kind, key in set(p["pairs"])
        ]

    def _count(self, kind: str, key: str, window: int) -> int:
        return sum(
            r["kind"] == kind and r["key_sha256"] == key and r["at"] > self.now - window
            for r in self.rows
        )


def _epoch(at: Any) -> float:
    """A naive UTC datetime (what the server stores) as epoch seconds."""
    from datetime import UTC

    return float(at.replace(tzinfo=UTC).timestamp())


@pytest.fixture
def auth_attempts(monkeypatch: pytest.MonkeyPatch) -> FakeAuthAttempts:
    """Every `server.auth.attempts.Attempts` counts in one fresh in-memory table."""
    from datetime import UTC, datetime

    from server.auth import attempts, keyring

    fake = FakeAuthAttempts()
    monkeypatch.setattr(attempts, "_default_client", lambda: fake)
    monkeypatch.setattr(attempts, "_clock", lambda: fake.now)
    monkeypatch.setattr(
        keyring, "_now", lambda: datetime.fromtimestamp(fake.now, UTC).replace(tzinfo=None)
    )
    attempts._known_over.clear()
    return fake


@pytest.fixture(scope="session", autouse=True)
def _load_repo_dotenv() -> None:
    """Shadows the integration suite's fixture of the same name: a unit test
    never reads the repo's `.env`."""


@pytest.fixture(scope="session", autouse=True)
def _seed_test_api_key() -> None:
    """Shadows the integration suite's fixture of the same name: no unit test
    runs with a minted wildcard-org `LOOM_API_KEY` in its environment."""


@pytest.fixture
def sock_dir() -> Iterator[Path]:
    """A short directory for unix sockets: an AF_UNIX path is capped near 104 bytes
    on macOS, and pytest's `tmp_path` there is longer."""
    short = Path(tempfile.mkdtemp(prefix="sock-", dir="/tmp"))
    yield short
    shutil.rmtree(short, ignore_errors=True)


@pytest.fixture
def mirror_here(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every configured mirror counts as present on this host: for tests whose git
    is a fake (`gitrepo` patched) and whose git_dir does not exist."""
    from server.code.app.index import mirrors

    monkeypatch.setattr(mirrors, "_present", lambda cfg: True)


@pytest.fixture
def settings_override() -> Iterator[Callable[..., None]]:
    """Set `settings.<field> = value` for one test and restore on teardown.

        def test_x(settings_override):
            settings_override(memory_search_min_similarity=0.3)

    Unknown field names are refused so a renamed setting fails loudly here
    rather than silently testing nothing.
    """
    saved: dict[str, Any] = {}

    def _override(**values: Any) -> None:
        for name, value in values.items():
            if name not in type(settings).model_fields:
                raise AttributeError(f"settings has no field {name!r}")
            if name not in saved:
                saved[name] = getattr(settings, name)
            setattr(settings, name, value)

    yield _override
    for name, value in saved.items():
        setattr(settings, name, value)


@pytest_asyncio.fixture(loop_scope="function")
async def pg_clock(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[ManualClock]:
    """Postgres cleanup deadlines and the test's loop on one manual clock that moves only
    while every task waits, so a paused process cannot spend a deadline before the close or
    drain it bounds has started. `pg`, `pg_migrate`, `cell_control` and `provider_barrier`
    read it.

    It drives the test's own loop, so a test that uses it runs on a function loop
    (`pytest.mark.asyncio(loop_scope="function")`): on the session loop those clocks would
    never move. A task the test leaves on that loop is cancelled and fails the test."""
    marker = request.node.get_closest_marker("asyncio")
    if marker is None or marker.kwargs.get("loop_scope") != "function":
        pytest.fail("pg_clock needs pytest.mark.asyncio(loop_scope='function')")
    from server.cli import cell_control
    from server.core import pg
    from server.core.schema import pg_migrate
    from server.insights.app import provider_barrier

    # Not imported at module level: the import-binding guard's tests import it first.
    from tests.unit.clock_fake import ManualClock, idle_time

    # Not 0: a deadline read before any wait must not be falsy (`end or default`).
    clock = ManualClock(t=1000.0)
    for module in (pg, pg_migrate, cell_control):
        monkeypatch.setattr(module, "time", clock)
    monkeypatch.setattr(provider_barrier, "monotonic", clock.monotonic)
    before = asyncio.all_tasks()
    with idle_time(asyncio.get_running_loop(), clock):
        yield clock
        leaked = asyncio.all_tasks() - before - {asyncio.current_task()}
        for task in leaked:
            task.cancel()
        await asyncio.gather(*leaked, return_exceptions=True)
    assert not leaked, f"the test left tasks on its loop: {leaked}"


@pytest.fixture(autouse=True)
def _settings_left_as_found() -> Iterator[None]:
    """Fail a test that leaves a settings field changed.

    Snapshot + compare is ~0.04 ms per test (841 fields). Fixture teardown
    runs after `monkeypatch` and `settings_override` have restored theirs, so
    only a bare `settings.x = ...` with no restore trips it. The drift is put
    back before failing so one leak does not cascade into the tests after it.
    """
    before = dict(settings.__dict__)
    yield
    after = settings.__dict__
    drifted = sorted(k for k in before if k in after and after[k] != before[k])
    for k in drifted:
        setattr(settings, k, before[k])
    if drifted:
        pytest.fail(
            "test left settings changed: "
            + ", ".join(drifted)
            + " — use the settings_override fixture or monkeypatch.setattr(settings, ...)"
        )


# Test files whose own code leaks process state today. Their leak is still put
# back after each test, but the test does not fail. Delete a line once the
# file restores what it changes.
_KNOWN_PROCESS_STATE_LEAKS: frozenset[str] = frozenset()
# pytest rewrites this for every phase; it is not a test's state.
_PYTEST_ENV = frozenset({"PYTEST_CURRENT_TEST"})
# The session loop's default executor threads and the process-wide pools (the document
# bucket's, the blacklist matchers', the PR overlay's parses, the mail's sends)
# outlive every test by design.
_SHARED_THREAD_PREFIXES = (
    "asyncio_",
    "loom-object-store",
    "loom-blacklist",
    "loom-overlay-parse",
    "loom-rename-parse",
    "loom-rename-pass",
    "loom-mail",
)
_THREAD_JOIN_SECONDS = 2.0


def _restore_env(before: dict[str, str]) -> list[str]:
    changed = sorted(
        k
        for k in (before.keys() | os.environ.keys()) - _PYTEST_ENV
        if before.get(k) != os.environ.get(k)
    )
    for k in changed:
        if k in before:
            os.environ[k] = before[k]
        else:
            os.environ.pop(k, None)
    return changed


def _reset_root_logger(level: int, handlers: list[logging.Handler], latch: bool) -> None:
    """Put back the root logger and the CLI's logging latch.

    `server.cli.code_run._setup_cli_logging` configures the root logger once per
    process (a stderr handler, level INFO) behind a latch. That is product
    behaviour a CLI test triggers, not a leak to fail, but a configured root
    logger would follow every later test. The reset lets the next CLI test
    configure logging against its own stderr."""
    root = logging.getLogger()
    root.handlers[:] = handlers
    root.setLevel(level)
    cli = sys.modules.get("server.cli.code_run")
    if cli is not None:
        cli._LOGGING_CONFIGURED = latch


def _leaked_threads(before: set[threading.Thread]) -> list[str]:
    """Non-daemon threads the test started that are still running after a
    bounded join. Daemon threads die with the process; the session loop's
    executor threads and the bucket pool are shared by design."""
    leaked = [
        t
        for t in threading.enumerate()
        if t not in before and not t.daemon and not t.name.startswith(_SHARED_THREAD_PREFIXES)
    ]
    deadline = time.monotonic() + _THREAD_JOIN_SECONDS
    for t in leaked:
        t.join(timeout=max(0.0, deadline - time.monotonic()))
    return [t.name for t in leaked if t.is_alive()]


# Unit tests never reach the network. A connect or a datagram to a non-loopback address,
# a getaddrinfo lookup of anything but a local name, and any dnspython lookup at the
# system's nameservers (which may be a loopback stub that forwards) are refused and
# recorded, and the test fails at teardown naming the host: the code under test may
# swallow the refusal (as "tracker unavailable", say), so the raise alone proves nothing.
_LOCAL_NAMES = frozenset({"", "localhost", "localhost.localdomain", "testserver", "test"})
_network_attempts: list[str] = []
_real_connect = socket.socket.connect
_real_connect_ex = socket.socket.connect_ex
_real_sendto = socket.socket.sendto
_real_getaddrinfo = socket.getaddrinfo
_real_dns_resolve = dns.asyncresolver.Resolver.resolve


def _is_local(host: object) -> bool:
    if not isinstance(host, str) or host in _LOCAL_NAMES:
        return True
    try:
        addr = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return False
    return addr.is_loopback or addr.is_unspecified


def _refuse_remote(sock: socket.socket, address: Any) -> None:
    if sock.family == getattr(socket, "AF_UNIX", None):
        return
    host = address[0] if isinstance(address, tuple) else address
    if not _is_local(host):
        _network_attempts.append(f"connect {host}")
        raise OSError(f"unit tests may not reach the network (connect {host})")


def _guarded_connect(self: socket.socket, address: Any) -> None:
    _refuse_remote(self, address)
    _real_connect(self, address)


def _guarded_connect_ex(self: socket.socket, address: Any) -> int:
    _refuse_remote(self, address)
    return _real_connect_ex(self, address)


def _guarded_sendto(self: socket.socket, data: Any, *args: Any) -> int:
    _refuse_remote(self, args[-1])  # (data, address) or (data, flags, address)
    return _real_sendto(self, data, *args)


def _guarded_getaddrinfo(host: Any, *args: Any, **kwargs: Any) -> Any:
    name = host.decode() if isinstance(host, bytes) else host
    if not _is_local(name):
        _network_attempts.append(f"resolve {name}")
        raise socket.gaierror(socket.EAI_NONAME, f"unit tests may not resolve {name}")
    return _real_getaddrinfo(host, *args, **kwargs)


async def _guarded_dns_resolve(
    self: dns.asyncresolver.Resolver, qname: Any, *a: Any, **kw: Any
) -> Any:
    # Any name, `localhost` too: dnspython reads no /etc/hosts and would ask the system's
    # nameserver. A test's own nameserver is on another port.
    if self.port == 53:
        name = str(qname).rstrip(".")
        _network_attempts.append(f"resolve {name}")
        raise OSError(f"unit tests may not resolve {name}")
    return await _real_dns_resolve(self, qname, *a, **kw)


socket.socket.connect = _guarded_connect  # type: ignore[method-assign]
socket.socket.connect_ex = _guarded_connect_ex  # type: ignore[method-assign]
socket.socket.sendto = _guarded_sendto  # type: ignore[method-assign,assignment]
socket.getaddrinfo = _guarded_getaddrinfo
dns.asyncresolver.Resolver.resolve = _guarded_dns_resolve  # type: ignore[method-assign]


@pytest.fixture(autouse=True)
def _no_repo_job_sandbox() -> Iterator[None]:
    """Repository jobs run as plain children in unit tests, whether or not this
    host can run bubblewrap: the tests fake the child process. The tests of the
    real sandbox (test_repo_job_sandbox_hostile.py) switch it back on."""
    from server.code.app.index import sandbox

    before = sandbox._available
    sandbox._available = False
    sandbox._choom.cache_clear()  # _choom caches what a test's stubbed shutil.which returned
    yield
    sandbox._available = before
    sandbox._choom.cache_clear()


@pytest.fixture(autouse=True)
def org_registry_unread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit tests start as a CLI does: the process holds no org registry map and reads the
    one row it needs, here an empty registry that is not required, as a cell has before
    anything writes `loom.orgs`; with no router, the deployment's own directory suspends
    no org. The registry's own tests set its state themselves."""
    from server.core import cell, org_registry

    async def _no_row(org: str) -> org_registry.RegistryAnswer:
        return org_registry.RegistryAnswer(None, required=False)

    async def _none_suspended() -> dict[str, str]:
        return {}

    org_registry._reset_for_tests()
    # The directory copy's first read is due on any clock: a manual clock a test installs
    # as `time.monotonic` reads lower than the process clock did here.
    org_registry._local._reset_for_tests(None, read_age_s=None, due_in_s=-math.inf)
    cell._reset_for_tests()
    monkeypatch.setattr(org_registry, "_read_row", _no_row)
    monkeypatch.setattr(org_registry._local, "_read", _none_suspended)


@pytest.fixture(autouse=True)
def _code_registry_read() -> Iterator[None]:
    """Every reader of the configured repositories refuses until the self-service
    registry has been read; unit tests fake that read. A test of an unread registry
    sets `repos._registry_loaded` itself. A gate's refusal of the default namespace
    is one request's; no test inherits another's."""
    from server.code.app import common
    from server.code.domain.index import repos

    before = repos._registry_loaded
    repos._registry_loaded = True
    token = common._GATE_DEFAULT_REFUSED.set(None)
    yield
    common._GATE_DEFAULT_REFUSED.reset(token)
    repos._registry_loaded = before


@pytest.fixture(autouse=True)
def _one_clickhouse_server() -> Iterator[None]:
    """Each test starts as a process on one ClickHouse server, whose listing is read: no
    confirm and no unconfirmed marker. A test of a replicated one sets the listing."""
    from server.core import unconfirmed

    unconfirmed._listing = None
    yield
    unconfirmed._listing = None


@pytest.fixture(autouse=True)
def _tier_health_unheld() -> Iterator[None]:
    """A process remembers the tier records it holds and the fleet counts it read; each
    test starts as a fresh process, so a record one test wrote is not skipped in the
    next test's store."""
    from server.code.app.index import tier_health

    tier_health.reset_for_tests()
    yield
    tier_health.reset_for_tests()


@pytest.fixture(autouse=True)
def _no_coverage_gaps_read() -> Iterator[None]:
    """Each test starts as a process that has not read the out-of-date coverage gaps, so
    a refresh one test ran never adds problems to the next test's list."""
    from server.memory.app import event_coverage_gaps

    event_coverage_gaps.reset_for_tests()
    yield
    event_coverage_gaps.reset_for_tests()


@pytest.fixture(autouse=True)
def _no_copy_head_check(request: pytest.FixtureRequest) -> Iterator[None]:
    """A vector copy re-reads its keys' heads after its insert
    (`retire_copies_under_unembedded_heads`); unit fakes answer statements by
    count and shape, so that read (and `fence_high`'s re-check of the keys' live
    vectors, and the embed worker's pre-embed head read) is off unless a test is
    marked `copy_head_check`."""
    if request.node.get_closest_marker("copy_head_check"):
        yield
        return
    import server.memory.store as memory_repo
    from server.memory.app import high_fence
    from server.memory.store import embeddings, entities
    from server.memory.workers import embedding as embedding_worker

    async def _skip(*_a: object, **_k: object) -> int:
        return 0

    async def _skip_recheck(*_a: object, **_k: object) -> None:
        return None

    async def _all_served(rows: list[object], *_a: object) -> tuple[list[object], list[object]]:
        return rows, []

    async def _no_heads(_rows: list[object]) -> dict[object, object]:
        return {}

    targets = [
        (embeddings, "retire_copies_under_unembedded_heads", _skip),
        (entities, "retire_copies_under_unembedded_heads", _skip),
        (memory_repo, "retire_copies_under_unembedded_heads", _skip),
        (high_fence, "recheck_live_vectors", _skip_recheck),
        (embedding_worker, "_stub_heads", _no_heads),
        (embedding_worker, "_stubs_still_served", _all_served),
    ]
    before = [(mod, name, getattr(mod, name)) for mod, name, _ in targets]
    for mod, name, stub in targets:
        setattr(mod, name, stub)
    yield
    for mod, name, original in before:
        setattr(mod, name, original)


@pytest.fixture(autouse=True)
def _no_deleted_value_read(request: pytest.FixtureRequest) -> Iterator[None]:
    """An extraction write, and an instance import, read the refusal policy for the
    values they are about to write (`refusals.without_forgotten`). Their unit tests stub
    the writer and hold no policy, so the read finds nothing deleted unless a test is
    marked `deleted_value_check`. No `monkeypatch`: requesting it would set it up ahead of
    the settings guard."""
    if request.node.get_closest_marker("deleted_value_check"):
        yield
        return
    from server.memory.store import refusals

    async def _none_deleted(_ch: object, items: Any, _rows: object) -> tuple[list[Any], list[Any]]:
        return list(items), []

    before = refusals.without_forgotten
    refusals.without_forgotten = _none_deleted
    yield
    refusals.without_forgotten = before


@pytest.fixture(autouse=True)
def _no_suite_read(request: pytest.FixtureRequest) -> Iterator[None]:
    """Every memory commit reads the required regression suites for the rows it would
    serve (`suite_gate.read`). A unit test's client holds no suite, so the read answers
    every pair as covered by none unless a test is marked `suite_gate`. The cover a
    consolidation reads before it asks the model (`suite_holds.required_cover`) is
    empty under the same rule, and so is what a document write reads
    (`suite_checks.for_documents`, through `document_gate.admit`). No `monkeypatch`:
    requesting it would set it up ahead of the settings guard."""
    if request.node.get_closest_marker("suite_gate"):
        yield
        return
    from server.knowledge.app import suite_checks
    from server.memory.app import suite_holds
    from server.memory.domain.suite_gate import SuiteAnswer
    from server.memory.store import suite_gate

    async def _none_covered(org: str, namespace: str, pairs: Any, _ch: Any) -> SuiteAnswer:
        return SuiteAnswer(answered=frozenset((org, namespace, k, sha) for k, sha in pairs))

    async def _no_cover(_org: str, _namespace: str, *, ch: Any) -> suite_holds.Cover:
        return suite_holds.Cover()

    async def _no_document_covered(*_args: Any, **_kwargs: Any) -> dict[Any, Any]:
        return {}

    before, cover = suite_gate._reader, suite_holds.required_cover
    documents = suite_checks.for_documents
    suite_gate.use_reader(_none_covered)
    suite_holds.required_cover = _no_cover  # type: ignore[assignment]
    suite_checks.for_documents = _no_document_covered  # type: ignore[assignment]
    yield
    suite_gate.use_reader(before)
    suite_holds.required_cover = cover  # type: ignore[assignment]
    suite_checks.for_documents = documents  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_review_rule_read(request: pytest.FixtureRequest) -> Iterator[None]:
    """A memory commit by a writer who is not a person reads the review rule of the
    namespaces it brings shared content to (`review_gate.read`). A unit test's client
    holds no namespace row, so the read answers every namespace as off unless a test is
    marked `review_gate`."""
    if request.node.get_closest_marker("review_gate"):
        yield
        return
    from server.memory.store import review_gate

    async def _all_off(_ch: object, _org: str, namespaces: Any) -> dict[str, str]:
        return dict.fromkeys(namespaces, "")

    before = review_gate.read
    review_gate.read = _all_off  # type: ignore[assignment]
    yield
    review_gate.read = before  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_code_lead(request: pytest.FixtureRequest) -> Iterator[None]:
    """code.symbol and code.grep lead with three op reads per definition, each run
    in-process through its own handler and repository (`server.code.app.lead`). A unit
    fake stands in for one handler's repository, so those reads would reach a ClickHouse
    listening on this host: the block is empty unless a test is marked `code_lead`."""
    if request.node.get_closest_marker("code_lead"):
        yield
        return
    from server.code.app import lead

    async def _none(*_a: object, **_k: object) -> Any:
        return lead.Block([], ran=False)

    original = lead.definition_leads
    lead.definition_leads = _none  # type: ignore[assignment]
    yield
    lead.definition_leads = original


@pytest.fixture(autouse=True)
def _no_doctor_tier_read(request: pytest.FixtureRequest) -> Iterator[None]:
    """`loom doctor` reads the failing code-index tiers from ClickHouse with the server's
    client (`_doctor_tier_failures`): off in unit tests, which would otherwise reach a
    ClickHouse listening on this host and refresh process-wide snapshots from it, unless
    a test is marked `doctor_tier_read`."""
    if request.node.get_closest_marker("doctor_tier_read"):
        yield
        return
    from server.cli import doctor

    original = doctor._doctor_tier_failures
    doctor._doctor_tier_failures = lambda: None  # type: ignore[assignment]
    yield
    doctor._doctor_tier_failures = original


@pytest.fixture(autouse=True)
def _no_grant_rows(request: pytest.FixtureRequest) -> Iterator[None]:
    """The namespace gate caps a token's claim at the grant its subject holds
    there (`authz.claim_cap`), read through the grant cache. Unit fakes answer
    statements by shape, so the cache reads no grant rows (every claim stands)
    unless a test is marked `claim_cap`."""
    from server.auth import sharing
    from server.core import grant_cache

    grant_cache.clear()
    before = grant_cache._read
    before_tree, before_groups = sharing.load_tree, sharing._load_groups
    if not request.node.get_closest_marker("claim_cap"):

        async def _none(org: str, subject: str) -> grant_cache.GrantMap:
            return grant_cache.GrantMap(ranks={})

        grant_cache._read = _none  # type: ignore[assignment]

    # Likewise an org has no collections and no groups unless a test says so.
    async def _no_tree(org: str) -> sharing.Tree:
        return sharing.Tree()

    async def _no_groups(org: str) -> dict[str, list[str]]:
        return {}

    sharing.load_tree = _no_tree  # type: ignore[assignment]
    sharing._load_groups = _no_groups  # type: ignore[assignment]
    yield
    grant_cache._read = before  # type: ignore[assignment]
    sharing.load_tree, sharing._load_groups = before_tree, before_groups  # type: ignore[assignment]
    grant_cache.clear()


@pytest.fixture(autouse=True)
def _no_registry_rows(request: pytest.FixtureRequest) -> Iterator[None]:
    """Platform authority covers a check at writer or above only where the repository
    registry holds no active row for the namespace that is not a maintainer's access row
    (`repo_registry.registered`, read at the check, or `registered_namespaces` once per
    org for a rollup). Unit fakes answer statements by shape, so the registry holds no
    row beyond the configured entries unless a test is marked `registry_rows`."""
    from server.code.app.index import repo_registry

    before = repo_registry.registered, repo_registry.registered_namespaces
    if not request.node.get_closest_marker("registry_rows"):

        async def _none(org: str, namespace: str) -> bool:
            return False

        async def _no_namespaces(org: str) -> frozenset[str]:
            return frozenset()

        repo_registry.registered = _none  # type: ignore[assignment]
        repo_registry.registered_namespaces = _no_namespaces  # type: ignore[assignment]
    yield
    repo_registry.registered, repo_registry.registered_namespaces = before  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_assigned_sources(request: pytest.FixtureRequest) -> Iterator[None]:
    """A statement that reads documents or chunks first reads its namespaces' assigned
    sources and their stamps (`copy_freshness.stamps`), which a process keeps. Unit
    fakes answer statements by shape, so the read answers no source unless a test is
    marked `copy_stamps`, and no test sees the stamps another kept."""
    from server.knowledge.app import copy_freshness

    before = copy_freshness.store.assigned_in
    if not request.node.get_closest_marker("copy_stamps"):

        async def _none(org: str, namespaces: list[str], **_k: object) -> list[object]:
            return []

        copy_freshness.store.assigned_in = _none  # type: ignore[assignment]
    copy_freshness.reset()
    yield
    copy_freshness.reset()
    copy_freshness.store.assigned_in = before


@pytest.fixture(autouse=True)
def _no_overtaken_check(request: pytest.FixtureRequest) -> Iterator[None]:
    """A document write reads its sources' versions once its row is in, and retires its
    own chunks at a source a delete took meanwhile (`writes._retire_overtaken`); a
    delete reads its sources' live chunks once its row is in, and retires the ones such
    a write stored meanwhile (`writes._retire_late_chunks`). Unit fakes of the document
    store hold no such read, so both checks are off unless a test is marked
    `overtaken_check`."""
    if request.node.get_closest_marker("overtaken_check"):
        yield
        return
    from server.knowledge.app import writes

    async def _none_overtaken(*_a: object, **_k: object) -> None:
        return None

    async def _none_late(*_a: object, **_k: object) -> dict[str, int]:
        return {}

    original = writes._retire_overtaken, writes._retire_late_chunks
    writes._retire_overtaken, writes._retire_late_chunks = _none_overtaken, _none_late
    yield
    writes._retire_overtaken, writes._retire_late_chunks = original


@pytest.fixture(autouse=True)
def _no_document_anchors(request: pytest.FixtureRequest) -> Iterator[None]:
    """A document write records its sections and anchors once its row is in
    (`document_effects.after_publish_many`; a move and a restore first carry them,
    `anchoring.carry_code_state`, `anchoring.revive`), and `knowledge.outline` and
    `knowledge.list` read them back (`anchor_views.read`, the outline's marks,
    `document_parses.page_parses`), and a list row or a get of a deleted address its
    replacer (`links_read.replacers`). Unit fakes of the document store hold none of them,
    so writes record nothing and reads find none unless a test is marked `document_anchors`."""
    if request.node.get_closest_marker("document_anchors"):
        yield
        return
    from server.knowledge.app import (
        anchor_views,
        anchoring,
        document_effects,
        document_reads,
        links_read,
    )
    from server.knowledge.app.anchoring import AnchorOutcome
    from server.knowledge.store import document_parses

    async def _recorded(ctxs: Any) -> list[AnchorOutcome]:
        return [AnchorOutcome() for _ in ctxs]

    async def _none(*_a: object, **_k: object) -> anchor_views.DocumentAnchors:
        return anchor_views.DocumentAnchors()

    async def _no_parses(*_a: object, **_k: object) -> document_parses.PageParses:
        return document_parses.PageParses()

    async def _carried(*_a: object, **_k: object) -> None:
        return None

    async def _unmarked(*_a: object, **_k: object) -> list[object]:
        return []

    async def _unreplaced(*_a: object, **_k: object) -> dict[tuple[str, str], object]:
        return {}

    original = (
        document_effects.after_publish_many,
        anchor_views.read,
        document_reads._outline_marks,
        document_parses.page_parses,
        anchoring.carry_code_state,
        anchoring.revive,
        links_read.replacers,
    )
    document_effects.after_publish_many = _recorded  # type: ignore[assignment]
    anchor_views.read = _none  # type: ignore[assignment]
    document_reads._outline_marks = _unmarked  # type: ignore[assignment]
    document_parses.page_parses = _no_parses  # type: ignore[assignment]
    anchoring.carry_code_state = _carried  # type: ignore[assignment]
    anchoring.revive = _carried  # type: ignore[assignment]
    links_read.replacers = _unreplaced  # type: ignore[assignment]
    yield
    (
        document_effects.after_publish_many,
        anchor_views.read,
        document_reads._outline_marks,
        document_parses.page_parses,
        anchoring.carry_code_state,
        anchoring.revive,
        links_read.replacers,
    ) = original  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_relink_cursor(request: pytest.FixtureRequest) -> Iterator[None]:
    """A graph read (`facts.list`, `facts.related`, a walk, a path over pairs) reads the
    relink worker's cursor to learn whether a sweep that keys links has gone past its
    namespace (`server/memory/app/graph_support.py`), and fails when the read does. The
    unit fakes hold no status row, so here no sweep has gone past any namespace and the
    read serves every open pair and relation, unless a test is marked `relink_cursor`
    and answers the read."""
    from server.memory.app import graph_support

    if request.node.get_closest_marker("relink_cursor"):
        graph_support.forget()
        yield
        graph_support.forget()
        return

    async def _before_the_sweep(org: str, namespace: str) -> bool:
        return False

    original = graph_support.applies
    graph_support.applies = _before_the_sweep  # type: ignore[assignment]
    yield
    graph_support.applies = original  # type: ignore[assignment]


@pytest.fixture
def subjects_not_revoked(monkeypatch: pytest.MonkeyPatch) -> None:
    """Token-minting paths read the subject's revocations from ClickHouse;
    none is revoked here."""
    import server.auth.revocation as revocation

    async def _not_revoked(subjects: list[str], *, issued_at: int) -> bool:
        return False

    monkeypatch.setattr(revocation, "subjects_revoked", _not_revoked)


@pytest.fixture(autouse=True)
def _grant_claims_in_memory() -> Iterator[None]:
    """Grant changes claim in process memory: the unit fakes have no lease table.
    A test that drives the real claim patches `grant_claims.take` itself. No
    `monkeypatch` here: requesting it would set it up ahead of the settings guard."""
    from server.auth import grant_claims
    from tests.unit.claims_fake import MemoryClaims

    before = grant_claims.take
    grant_claims.take = MemoryClaims().take  # type: ignore[assignment]
    yield
    grant_claims.take = before


@pytest.fixture(autouse=True)
def _owed_dependents_claimed_in_memory() -> Iterator[None]:
    """The writers of the dependents record claim it in process memory: the unit fakes
    have no lease table. No `monkeypatch`, as above."""
    from server.code.app.index import dependents

    locks: dict[tuple[str, str], asyncio.Lock] = {}

    @asynccontextmanager
    async def claim(org: str, ns: str) -> AsyncIterator[None]:
        async with locks.setdefault((org, ns), asyncio.Lock()):
            yield

    before = dependents._owed_claim
    dependents._owed_claim = claim  # type: ignore[assignment]
    yield
    dependents._owed_claim = before


@pytest.fixture(autouse=True)
def _no_parent_revoked_in_the_store() -> Iterator[None]:
    """A mint reads the parent's revocations from ClickHouse; unit fakes have no
    such table. test_delegation.py drives the real read. No `monkeypatch`, as above."""
    from server.auth import delegation

    async def not_revoked(*_a: Any, **_k: Any) -> None:
        return None

    before = delegation._refuse_a_revoked_parent
    delegation._refuse_a_revoked_parent = not_revoked  # type: ignore[assignment]
    yield
    delegation._refuse_a_revoked_parent = before


@pytest.fixture(autouse=True)
def _nobody_deactivated_over_scim() -> Iterator[None]:
    """An SSO sign-in reads whether SCIM deactivated the email; unit fakes have
    no such table. test_scim.py drives the real read. No `monkeypatch`, as above."""
    from server.auth import scim

    async def not_deactivated(email: str) -> bool:
        return False

    from server.auth import authz

    before = scim.deactivated
    scim.deactivated = not_deactivated  # type: ignore[assignment]
    authz._READING.clear()  # the acted-for check's reads in flight, which a closed loop may leave
    yield
    scim.deactivated = before
    authz._READING.clear()


@pytest.fixture(autouse=True)
def _no_memory_webhooks() -> Iterator[None]:
    """A memory write reads the webhook registry once per refresh interval, and
    the unit fakes have no such table: every test starts with an empty copy that
    is never read again. test_memory_webhooks.py sets the copy itself. No
    `monkeypatch`: requesting it would set it up ahead of the settings guard."""
    from server.memory.app import webhooks

    webhooks._registry._reset_for_tests({}, read_age_s=0.0, due_in_s=float("inf"))
    yield
    webhooks._registry._reset_for_tests({}, read_age_s=None, due_in_s=0.0)


@pytest.fixture(autouse=True)
def _not_draining() -> Iterator[None]:
    """A test that ran an app's lifespan leaves the process marked draining,
    which the workers lease reads: every test starts serving."""
    from server.core import readiness

    readiness._draining = False
    yield
    readiness._draining = False


@pytest.fixture(autouse=True)
def _no_session_tool_observations() -> Iterator[None]:
    """A session capture reads its session's tool observations before it is extracted
    (`fix_records.session_steps`), and the unit fakes hold none: every test starts with
    a session that made no tool call. test_fix_record.py sets the steps itself. No
    `monkeypatch`: requesting it would set it up ahead of the settings guard."""
    from server.memory.app import fix_records

    async def _none(state: object) -> list[dict[str, Any]]:
        return []

    before = fix_records.session_steps
    fix_records.session_steps = _none
    yield
    fix_records.session_steps = before


@pytest.fixture(autouse=True)
def _no_quota_key() -> Iterator[None]:
    """A test that verifies a bearer sets the ClickHouse quota key in this
    context; clear it so the next test's queries carry none."""
    from server.core import ch

    ch.quota_key_var.set("")
    yield
    ch.quota_key_var.set("")


@pytest.fixture(autouse=True)
def _network_left_untouched() -> Iterator[None]:
    """Fail a test that tried to connect to or resolve a remote host."""
    _network_attempts.clear()
    yield
    if _network_attempts:
        tried = sorted(set(_network_attempts))
        _network_attempts.clear()
        pytest.fail("test tried to reach the network: " + ", ".join(tried))


@pytest.fixture(autouse=True)
def _process_state_left_as_found(request: pytest.FixtureRequest) -> Iterator[None]:
    """Fail a test that leaves the environment, the working directory,
    `logging.disable` or a running non-daemon thread behind. Use
    `monkeypatch.setenv/delenv/chdir` and join what you start. The drift is put
    back first, so one leak does not cascade into later tests. The root logger
    is reset without failing (see `_reset_root_logger`).

    `sys.path` is not checked: bench modules insert their directory when first
    imported, which would blame whichever test imported them first.
    """
    env = dict(os.environ)
    cwd = os.getcwd()
    root = logging.getLogger()
    cli = sys.modules.get("server.cli.code_run")
    log_state = (root.level, list(root.handlers), bool(cli and cli._LOGGING_CONFIGURED))
    disabled = logging.root.manager.disable
    threads = set(threading.enumerate())
    yield
    _reset_root_logger(*log_state)
    drift = []
    changed_env = _restore_env(env)
    if changed_env:
        drift.append("environment " + ", ".join(changed_env))
    if os.getcwd() != cwd:
        drift.append(f"working directory {os.getcwd()}")
        os.chdir(cwd)
    if logging.root.manager.disable != disabled:
        drift.append(f"logging.disable({logging.root.manager.disable})")
        logging.disable(disabled)
    alive = _leaked_threads(threads)
    if alive:
        drift.append("running threads " + ", ".join(alive))
    if drift and request.node.path.relative_to(_REPO).as_posix() not in _KNOWN_PROCESS_STATE_LEAKS:
        pytest.fail("test left process state changed: " + "; ".join(drift))


def _is_test_double(obj: object) -> bool:
    """A mock (an autospec'd function included), an instance of a class defined under
    tests/, or a function or class defined under tests/ (a lambda included). An
    instance's `__module__` is its class's."""
    if isinstance(obj, types.FunctionType) and isinstance(
        obj.__dict__.get("mock"), unittest.mock.NonCallableMock
    ):
        return True  # create_autospec(fn) returns a plain function carrying its mock
    module = getattr(obj, "__module__", None)
    return isinstance(module, str) and module.startswith(("tests.", "test_", "unittest.mock"))


@pytest.fixture(autouse=True)
def _provider_clients_left_as_found() -> Iterator[None]:
    """Put back the LLM and embedder singletons, and empty the embedding cache,
    after every test. Fail a test that left its own fake cached.

    `get_llm_client()` and `get_embedder()` cache one client per process. A test
    that assigns a fake to the cache instead of patching the getter serves that
    fake to every later test, and the embedding LRU would answer a later test's
    texts with vectors an earlier test's embedder produced. A client the
    getter built is product state and is dropped quietly; a test double left
    behind fails the test that left it.
    """
    from server.embedding import _cache as embed_cache
    from server.embedding import embedder
    from server.llm import client as llm_client

    llm_before = (
        llm_client._cached,
        dict(llm_client._override_cache),
        dict(llm_client._wrapped_cache),
    )
    emb_before = (embedder._cached, dict(embedder._secondary))
    yield
    left = [
        name
        for name, now, before in (
            ("server.llm.client._cached", llm_client._cached, llm_before[0]),
            ("server.embedding.embedder._cached", embedder._cached, emb_before[0]),
        )
        if now is not before and _is_test_double(now)
    ]
    llm_client._cached = llm_before[0]
    llm_client._override_cache = llm_before[1]
    llm_client._wrapped_cache = llm_before[2]
    embedder._cached = emb_before[0]
    embedder._secondary.clear()
    embedder._secondary.update(emb_before[1])
    embed_cache._cache.clear()
    embed_cache._INFLIGHT.clear()
    if left:
        pytest.fail(
            "test left a test double in a provider cache: "
            + ", ".join(left)
            + " — patch get_llm_client / get_embedder with monkeypatch instead"
        )


@pytest.fixture(autouse=True)
def _provider_keys_left_empty() -> Iterator[None]:
    """Start and end every test with no saved provider keys installed.

    Loading a model configuration (`provider_runtime.load_active_configuration`)
    installs the keys saved with it, and `provider_key` answers from the installed
    keys before it reads the environment, so keys a test leaves installed are the
    keys of every later test in the process. The process starts with none, so there
    is nothing to save and put back. Installed keys are product state, so they are
    dropped here rather than failing the test that installed them.
    """
    from server.core.provider_keys import install_provider_keys

    install_provider_keys({})
    yield
    install_provider_keys({})


def _is_repo_file(path: str, *, tests: bool) -> bool:
    """Whether `path` is a repository file outside a dot directory such as .venv, and,
    unless `tests`, outside tests/ (whose fakes are the doubles)."""
    resolved = Path(path).resolve()
    if not resolved.is_relative_to(_REPO):
        return False
    top = resolved.relative_to(_REPO).parts[0]
    return not top.startswith(".") and (tests or top != "tests")


def _source_modules_since(modules_before: set[str], *, tests: bool = False) -> list[str]:
    """The repository modules (tests/ helpers too when `tests`) imported since
    `modules_before`, skipping entries without a file: blocked imports (`None`), builtins
    and namespace packages."""
    return [
        name
        for name in sys.modules.keys() - modules_before
        if (path := getattr(sys.modules.get(name), "__file__", None))
        and _is_repo_file(path, tests=tests)
    ]


def _double_bound_at_import(modules_before: set[str]) -> bool:
    """Whether a source module imported since `modules_before` holds a test double.

    A module that runs `from pkg import Name` binds whatever `pkg.Name` is at that
    moment. When its first import in the process happens while a test patches
    `pkg.Name`, the module keeps the double after the patch ends, and every later
    test that uses it sees the double (an `isinstance(x, Name)` raises TypeError).
    """
    return any(
        _is_test_double(value)
        for name in _source_modules_since(modules_before)
        for value in vars(sys.modules[name]).values()
    )


@pytest.fixture(autouse=True)
def _test_double_bound_at_import_dropped() -> Iterator[None]:
    """After a test that left a test double bound in a source module it first imported, drop
    every repository module first imported during the test, tests/ helpers included (one may
    have bound a name from the poisoned module), from `sys.modules` and from its package, so
    the next import binds the real names. Teardown runs after the test's own patches are
    undone. A module first imported in a module-, class- or session-scoped fixture is
    outside the window.
    """
    before = set(sys.modules)
    yield
    if not _double_bound_at_import(before):
        return
    for name in _source_modules_since(before, tests=True):
        module = sys.modules.pop(name)
        # `from package import leaf` returns the package attribute when it is set,
        # without importing again.
        package, _, leaf = name.rpartition(".")
        parent = sys.modules.get(package)
        if parent is not None and getattr(parent, leaf, None) is module:
            delattr(parent, leaf)


@pytest.fixture(autouse=True)
def _process_caches_cold() -> Iterator[None]:
    """Every process cache (`server.core.ttl_cache.TtlCache`) empty before and after
    each test: a cache a test filled from one fake would answer the next test's reads
    (a person's spellings, a SCIM decision, a namespace's probe verdicts, a repository
    map), an order-dependent failure."""
    from server.core.ttl_cache import clear_all

    clear_all()
    yield
    clear_all()


@pytest.fixture(autouse=True)
def _corpus_stats_cache_left_empty() -> Iterator[None]:
    """The code-search corpus-statistics cache is module state behind a TTL
    (`code_index.corpus_stats`, keyed by org/namespace/term). Eighteen unit
    files count the `code_corpus_stats` reads their fake repos serve; a
    cache warmed by one would answer the next test's tokens without a read.
    Empty before and after every test."""
    from server.code.app.index import corpus_stats

    corpus_stats.reset_for_tests()
    yield
    corpus_stats.reset_for_tests()


@pytest.fixture(autouse=True)
def _auth_context_left_as_found() -> Iterator[None]:
    """Fail a test that leaves a principal in `current_auth_var`.

    A sync test calling `set_current_auth(...)` writes the main thread's
    context, which every later test inherits: `_actor()` in the lock handler
    then reports that principal instead of the requested one. The value is
    reset before failing so the leak stops at the test that caused it.
    """
    token = current_auth_var.set(None)
    yield
    leaked = current_auth_var.get()
    current_auth_var.reset(token)
    if leaked is not None:
        pytest.fail(
            f"test left current_auth_var set to {leaked.subject!r}@{leaked.org!r}: "
            "reset it with set_current_auth(None) in a finally or a fixture"
        )


@pytest.fixture(autouse=True)
def _request_repo_left_as_found() -> Iterator[None]:
    """Start every test with no request repository, client, lineage or branch, and put
    back what was there: a sync test that publishes one writes the main thread's context,
    and every later test's search, context.pack and for_file would then leave out what
    that repository's instruction file carries, or serve another line's scoped rows."""
    from server.memory.domain import request_repo

    tokens = [
        (var, var.set(""))
        for var in (
            request_repo._REQUEST_REPO,
            request_repo._REQUEST_CLIENT,
            request_repo._REQUEST_LINEAGE,
            request_repo._REQUEST_BRANCH,
        )
    ]
    yield
    for var, token in reversed(tokens):
        var.reset(token)


@pytest.fixture(autouse=True)
def _query_tag_left_as_found() -> Iterator[None]:
    """Restore `ch.query_tag_var` after every test.

    A sync test that runs a worker pass calls `set_worker_identity`, which tags
    the main thread's context `worker.<name>`; every later test inherits it, and
    the CLI-dispatch test that checks the tag it restores sees the leak (seen
    under random order in CI). A tag is attribution only, so it is reset here
    rather than failing the leaking test.
    """
    from server.core.ch import query_tag_var

    token = query_tag_var.set("")
    yield
    query_tag_var.reset(token)


@pytest.fixture(autouse=True)
def _genai_identity_left_as_found() -> Iterator[None]:
    """Start every test with no request identity and restore the previous one: a
    test that calls an MCP outcome helper outside a call would otherwise leave its
    capture level for the next test."""
    from server.observability import genai

    with genai.cleared_identity():
        yield


@pytest.fixture(autouse=True)
def _cost_accumulator_left_as_found() -> Iterator[None]:
    """Start every test with no cost accumulator, and put back what was there.

    `cost_accumulator.begin_op()` binds the op's tally to the current context, and a
    sync test that calls it binds the main thread's: every later test in the process
    then prices its rows into that tally, so a path that runs only inside a request
    ran (and was covered) only after such a test. A tally is accounting only, so it
    is reset here rather than failing the test that bound it.
    """
    from server.observability.cost_accumulator import _current

    token = _current.set(None)
    yield
    _current.reset(token)


@pytest.fixture(autouse=True)
def _degradation_notes_left_as_found() -> Iterator[None]:
    """Start every test with no degradation note list, and put back what was there:
    a sync test that calls `degradations.begin()` or `note()` binds the main thread's
    list, and every later test's responses would then carry its notes."""
    from server.observability.degradations import _notes

    token = _notes.set(None)
    yield
    _notes.reset(token)


@pytest.fixture(autouse=True)
def _request_work_left_as_found() -> Iterator[None]:
    """Start every test with no request work bag, and put back what was there: a sync
    test that binds one (`request_work.begin()`, an assistant answer's row) binds the
    main thread's, and every later test's `request_work.age_s()` then counts from that
    bag, so a `context.pack` deadline is spent before its test starts."""
    from server.core.request_work import _current

    token = _current.set(None)
    yield
    _current.reset(token)


@pytest.fixture(autouse=True)
def _trace_tasks_left_as_found() -> Iterator[None]:
    """Drain `code_common._TRACE_TASKS` after every test.

    The set holds the fire-and-forget `code_search_trace` writes of the
    running loop. A test that schedules one inside `asyncio.run()` and does
    not await it leaves a task bound to a loop that is now closed; the next
    test to `gather(*_TRACE_TASKS)` on its own loop then fails with "The future
    belongs to a different loop" — seen under pytest-randomly seed
    349018290131. `schedule_code_trace` prunes such tasks itself; this keeps a
    test that only reads the set from inheriting another test's leftovers.
    """
    yield
    code_common._TRACE_TASKS.clear()


@pytest.fixture(autouse=True)
def _pg_state_on_the_shared_loop(_shared_loop: asyncio.AbstractEventLoop) -> Iterator[None]:
    """Fail a test that leaves a Postgres pool, its close or its opening registered for an
    event loop other than the session's (one `asyncio.run` opened, or the test's own
    function loop, closed by now), and forget it: `pg.close_pool()` on another loop
    refuses while it is held (`tests/_loop_state.py`). Its name sorts before every
    autouse fixture that takes `monkeypatch`, so a registry a test patched in is put back
    before it reads them."""
    yield
    if forgotten := _loop_state.forget_state_off(_shared_loop):
        pytest.fail(forgotten, pytrace=False)


@pytest.fixture(autouse=True)
def _worker_cursors_left_empty() -> Iterator[None]:
    """A worker's next page must not depend on a previous test's pass."""
    if module := sys.modules.get("server.memory.workers.projection_repair"):
        module._after = None
    yield
    if module := sys.modules.get("server.memory.workers.projection_repair"):
        module._after = None


@pytest.fixture(autouse=True)
def _model_call_holds_left_empty() -> Iterator[None]:
    """Leave no job's held work, and no gateway hold, to the next test.

    A job that met a held identity (`server.workers.holds`) leaves that work out of
    its next selections, and the gateway holds an identity's job calls
    (`server.llm.gateway`): either, kept, would make a later test's selection or call
    depend on what an earlier test refused.
    """
    yield
    from server.llm import gateway
    from server.workers import holds

    holds._reset_for_tests()
    gateway._held.clear()
    from server.llm import customer

    customer._logged_at.clear()
    from server.core import errors

    errors._logged_at.clear()  # each test sees its own tokenless failures logged


@pytest.fixture(autouse=True)
def _cell_router_fresh() -> Iterator[None]:
    """`server.core.cell_router` keeps the directory's answer, a sticky `serving` and whether
    a background reader runs for the process's life: every test starts with none read."""
    from server.core import cell_router

    cell_router._reset_for_tests()
    yield
    cell_router._reset_for_tests()


@pytest.fixture(autouse=True)
def _repair_walks_fresh() -> Iterator[None]:
    """The embedding worker and the entity extractor keep their walk's exact position and
    the entity backlog as module state: every test starts with none. The walk's org read
    answers an empty table, and its reads within an agent no key, unless a test fakes
    them, so a pass that a test drives with fakes of the other reads sends no statement
    to the default client."""
    from server.memory import store as memory_repo
    from server.memory.workers import embedding, entity_extractor, repair_walk
    from server.observability import metrics_gauges

    async def no_org(after: str, **_: Any) -> None:
        return None

    async def no_keys(*_: Any, **__: Any) -> int:
        return 0

    async def no_key(*_: Any, **__: Any) -> None:
        return None

    reads = (memory_repo.next_memory_org, memory_repo.agent_keys_through, memory_repo.agent_key_at)
    memory_repo.next_memory_org = no_org  # type: ignore[assignment]
    memory_repo.agent_keys_through = no_keys  # type: ignore[assignment]
    memory_repo.agent_key_at = no_key  # type: ignore[assignment]
    walks = (embedding._walk, entity_extractor._walk)
    embedding._walk = repair_walk.Walk("embedding_worker")
    entity_extractor._walk = repair_walk.Walk("entity_extractor")
    entity_extractor._backlog_keys.clear()
    entity_extractor._queued = None
    yield
    (
        memory_repo.next_memory_org,
        memory_repo.agent_keys_through,
        memory_repo.agent_key_at,
    ) = reads  # type: ignore[assignment]
    embedding._walk, entity_extractor._walk = walks
    entity_extractor._backlog_keys.clear()
    entity_extractor._queued = None
    metrics_gauges._repair_walk_started.clear()


def _reset_deferred_ledgers() -> None:
    from server.core import namespace_write_marks
    from server.memory.app import drops, graph_write_marks, read_batch
    from server.memory.store import usage as memory_repo_usage

    memory_repo_usage._reset_for_tests()
    drops._reset_for_tests()
    namespace_write_marks._reset_for_tests()
    graph_write_marks._reset_for_tests()
    read_batch._reset_for_tests()


@pytest.fixture(autouse=True)
async def _tasks_left_as_found() -> Any:
    """Cancel the tasks a test started on the session loop and left pending.

    The unit suite runs every async test on one session loop, so a task a
    test creates and never awaits keeps running into the tests after it —
    and resolves `server.core.ch.get_client()` at that moment, which is then the
    NEXT test's fake client. `memory.ask` starts its knowledge lookup as a
    task at the top of the call and awaits it only on the synthesis path;
    an ask that abstains could leave the lookup pending, and its knowledge-chunk
    SELECT would land in a later test's statement-counting fake. The ask
    cancels the task on its early returns; this guard is the general rule:
    whatever a test leaves pending is cancelled and drained before the next
    test, so a leak stops at the test that caused it instead of failing a
    bystander. Tasks that existed before the test (session fixtures'
    servers, the loop's own) are left alone.

    Each pass first empties the deferred ledgers (usage, drops, namespace and
    graph write marks, the read batch) and stops their timers and flusher: a
    flush left armed would write into a later test's client and leave a
    deferred task that `drain_task_sets` counts.
    """
    before = set(asyncio.all_tasks())
    yield
    current = asyncio.current_task()

    def pending() -> list[asyncio.Task[Any]]:
        return [t for t in asyncio.all_tasks() - before if t is not current and not t.done()]

    # A cancelled task's done callback can re-arm a timer or spawn a graph-marks
    # end task, so the reset and the sweep repeat. A task still pending after
    # three passes is cancelled too, and fails the test unless something (the
    # ledger reset, for the usage flusher) was already cancelling it.
    unstopped: list[asyncio.Task[Any]] = []
    for last in (False, False, False, True):
        _reset_deferred_ledgers()
        leaked = pending()
        if not leaked:
            return
        if last:
            unstopped = [t for t in leaked if not t.cancelling()]
        for t in leaked:
            t.cancel()
        await asyncio.gather(*leaked, return_exceptions=True)
    _reset_deferred_ledgers()
    if unstopped:
        pytest.fail(f"cancelling the tasks a test left kept starting new ones: {unstopped}")


@pytest.fixture(autouse=True)
def _tracker_contract_not_enforced() -> Iterator[None]:
    """Before the first tracker read of a process the source's
    schema is compared with the record contract through the source's own
    credential. Unit tests fake the upstream one statement at a time, so the
    gate is off here unless a test turns it on (with monkeypatch); its cache
    is empty before and after every test."""
    from server.tracker.app import contract
    from server.tracker.store.source import contract_reports as reports

    contract._enforce = False
    reports.reset_for_tests()
    yield
    contract._enforce = True
    reports.reset_for_tests()


@pytest.fixture(autouse=True)
def _vector_read_state_not_probed() -> Iterator[None]:
    """`CHClient.connect()` probes the vector read state
    (replica check, coded columns, patch parts) and the replicas' versions for
    the condition cache. Unit clients are fakes, so both connect probes are
    replaced by no-ops here and the module state starts
    and ends empty — a test that wants a reading sets it
    (`vector_codes_state.set_coded`, `patch_parts.set_reading`). Set by hand
    for the reason given above."""
    from server.core import ch as ch_mod
    from server.core.vectors import codes_state as vector_codes_state
    from server.core.vectors import patch_parts

    async def _not_probed(_client: Any) -> None:
        return None

    before = ch_mod._probe_vector_state
    guard = ch_mod._turn_off_unsafe_condition_cache
    ch_mod._probe_vector_state = _not_probed  # type: ignore[assignment]
    ch_mod._turn_off_unsafe_condition_cache = _not_probed  # type: ignore[assignment]
    vector_codes_state.reset()
    patch_parts.reset()
    yield
    ch_mod._probe_vector_state = before  # type: ignore[assignment]
    ch_mod._turn_off_unsafe_condition_cache = guard  # type: ignore[assignment]
    vector_codes_state.reset()
    patch_parts.reset()


@pytest.fixture
def codes_first_reads(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A deployment with the codes switch on whose replicas know the codes setting, so a
    read of a coded table is codes first. The table readings start empty
    (`_vector_read_state_not_probed`); a test that wants a patch part or a plain column
    sets that reading."""
    from server.core.vectors import quantized_setting
    from server.settings import settings

    monkeypatch.setattr(settings, "vector_search_quantized_codes", True)
    quantized_setting.set_quantized_codes_supported(True)
    yield
    quantized_setting.set_quantized_codes_supported(None)


@pytest.fixture(autouse=True)
def _revocation_snapshot_loaded() -> Iterator[None]:
    """A unit test models a booted process: the revocation snapshot, the
    signing keyring, the model-call switch and the extraction policies have
    been read just now (all empty), and no creator's account state or
    service-account row is cached yet. Tests of the not-yet-loaded state set
    them back to not loaded. Saved and restored by hand, not through
    `monkeypatch`: requesting it here would set it up before
    `_settings_left_as_found` and so tear it down after that check."""
    import server.auth.delegation as delegation
    import server.auth.keyring as keyring
    import server.auth.revocation as rev
    import server.auth.service_accounts as service_accounts
    from tests.unit.switch_state import (
        policies_read_now,
        policies_unread,
        switch_off,
        switch_unread,
    )

    saved = rev._loaded, rev._loaded_at, keyring._view
    rev._loaded, rev._loaded_at = True, rev.time.monotonic()
    keyring._view = keyring._View(read_at=keyring.time.monotonic(), loaded=True)
    switch_off()
    policies_read_now({})
    delegation._account_active.clear()
    service_accounts._creators.clear()
    yield
    rev._loaded, rev._loaded_at, keyring._view = saved
    switch_unread()
    policies_unread()


# The scalar repository the code-plane fixtures model, with its repository-shaped
# settings (prefixes, release-branch globs, positive controls). The settings configure
# none by default, so a test that reads the scalar entry, the default code namespace or
# the repository's own prefixes and controls requests `scalar_code_repo`.
SCALAR_CODE_REPO: dict[str, Any] = {
    "code_org": "clickhouse",
    "code_namespace": "code-clickhouse",
    "code_repo": "ClickHouse/ClickHouse",
    "code_git_dir": "var/code_repos/clickhouse.git",
    "code_git_remote": "https://github.com/ClickHouse/ClickHouse.git",
    "code_git_branch": "master",
    "code_path_prefixes": "src/,base/,programs/,tests/,ci/",
    "code_git_extra_branches": "2[5-9].*",
    "code_summary_churn_prefixes": "src/",
    "code_summary_churn_exclude": "base/,contrib/",
    "code_search_pr_leg_path_prefixes": "src/",
    "code_coverage_control_symbol": "arrayJoin",
    "code_setting_control": "max_threads",
}


@pytest.fixture
def scalar_code_repo(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Configure `SCALAR_CODE_REPO` as the deployment's scalar code entry for one
    test; returns the values set."""
    for name, value in SCALAR_CODE_REPO.items():
        monkeypatch.setattr(settings, name, value)
    return dict(SCALAR_CODE_REPO)


@pytest.fixture(autouse=True)
def _clickhouse_preflight_passes() -> Iterator[None]:
    """Boot and `loom migrate` check a real ClickHouse before they connect
    (`server.core.schema.preflight`). Unit tests run against fakes, so the
    check answers ready; tests/unit/test_ch_preflight.py covers it. Set by
    hand, like the vector probe above, so it is undone after the settings
    guard has looked."""
    from server.core.schema import preflight

    ready = preflight.Server(version="26.5.1.882", keeper=True, lightweight_updates=True)
    before = preflight.require_ready
    preflight.require_ready = lambda **_: ready  # type: ignore[assignment]
    yield
    preflight.require_ready = before  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def _no_revocations_left_behind() -> Iterator[None]:
    """A test's revocations stay in it: the process snapshot and the recent
    local writes a later refresh would lay over its read."""
    from server.auth import revocation

    saved = (
        revocation._revoked_jtis,
        revocation._revoked_folded,
        revocation._revoked_before,
        revocation._cut_off,
    )
    revocation._recent.clear()
    yield
    (
        revocation._revoked_jtis,
        revocation._revoked_folded,
        revocation._revoked_before,
        revocation._cut_off,
    ) = saved
    revocation._recent.clear()


@pytest.fixture
def no_directory_ties(monkeypatch: pytest.MonkeyPatch) -> None:
    """A revoke reads the spellings the directory ties to its subject (none here),
    whether a verified account holds it (when another spelling is tied), and the
    rows stored under them (each as given, and none revoked). A tie an earlier test
    left in the alias cache is not read."""

    async def _alone(org: str, subject: str, ch: Any) -> list[str]:
        return [subject]

    async def _as_given(
        org: str, ns: str, spellings: list[str], *, rows: str = "live", **_: Any
    ) -> list[str]:
        return [] if rows == "all" else list(dict.fromkeys(spellings))  # no revoked rows

    async def _tie(org: str, subject: str, **_: Any) -> tuple[list[str], bool]:
        # Through whatever `read_aliases` a test sets: held when it ties another
        # spelling, so a handle that is itself the address is not represented here
        # (test_aliases_verified_email_sql.py runs that case on the real rows).
        from server.auth import aliases

        spellings = await aliases.read_aliases(org, subject, None)
        return spellings, len(spellings) > 1

    from server.auth import aliases

    aliases._CACHE.clear()
    monkeypatch.setattr("server.auth.aliases.read_aliases", _alone)
    monkeypatch.setattr("server.auth.aliases.verified_tie", _tie)
    monkeypatch.setattr("server.identity.store.grants.stored_spellings", _as_given)


@pytest.fixture
def off_code_repos(monkeypatch: pytest.MonkeyPatch) -> None:
    """An admin revoke reads neither the self-service registry nor a directory
    row to learn whether its namespace is a code index: it is not one."""

    async def _no_repo(*_a: object, **_k: object) -> None:
        return None

    monkeypatch.setattr("server.code.app.index.maintainers.read_repo", _no_repo)


@pytest.fixture
def no_mirrors(monkeypatch: pytest.MonkeyPatch) -> None:
    """The namespaces an erasure covers have no mirror, for a saga or census run without
    a ClickHouse."""

    async def _none(org: str, namespaces: list[str], **_: object) -> dict[str, str]:
        return {}

    monkeypatch.setattr("server.knowledge.app.mirrors.mirrors_of", _none)


@pytest.fixture(autouse=True)
def _no_code_erasure_running() -> Iterator[None]:
    """No erasure reaches a code namespace and no work holds one, for every test that
    does not say otherwise: unit fakes answer statements by shape, so the ledger read and
    the purge's in-use check would read rows nobody wrote. Not through `monkeypatch`, so a
    test's own monkeypatch is undone before the settings check."""
    from server.code.app.index import erasing

    async def _not_erased(org: str, namespace: str) -> bool:
        return False

    async def _free(*_a: object, **_k: object) -> str:
        return ""

    before = erasing.being_erased, erasing._holder
    erasing.being_erased, erasing._holder = _not_erased, _free  # type: ignore[assignment]
    yield
    erasing.being_erased, erasing._holder = before  # type: ignore[assignment]


@pytest.fixture(autouse=True)
def isolated_retirement_gate(monkeypatch):
    """Each test models a fresh process; permanent shutdown cannot leak between them."""
    from server.core import retirement

    monkeypatch.setattr(retirement, "_gate", retirement.RetirementGate())


@pytest.fixture(autouse=True)
def lease_row_table(monkeypatch):
    """Under Postgres a lease is a row of `loom.leases`: a test that switches to Postgres
    mode takes its leases in this table, as `memory_insert_keeper` plays the KeeperMap."""
    from tests.unit.claims_fake import install_lease_rows

    return install_lease_rows(monkeypatch)


@pytest.fixture(autouse=True)
def memory_insert_keeper(monkeypatch):
    """Memory inserts use real lease logic against a private control-plane fake.

    Business-domain ClickHouse fakes need no Keeper SQL implementation. Tests of
    contention and failure can change this store or replace the fence explicitly.
    """
    from server.memory.app import working_memory
    from server.memory.store import refusals, write_fence
    from tests.unit.claims_fake import FakeLockTable

    keeper = FakeLockTable()
    monkeypatch.setattr(write_fence, "_lease_client", lambda ch: keeper)
    monkeypatch.setattr(refusals, "_lease_client", lambda ch: keeper)
    monkeypatch.setattr(refusals, "_admission_wait_s", lambda: 0.0)
    monkeypatch.setattr(working_memory, "_lease_client", lambda ch: keeper)
    monkeypatch.setattr(working_memory, "_admission_wait_s", lambda: 0.0)
    # Domain tests fail fast on deliberate contention; waiting has explicit coverage.
    monkeypatch.setattr(write_fence, "_admission_wait_s", lambda: 0.0)
    # A forget's ordered take refuses a zero wait; uncontended it never waits.
    monkeypatch.setattr(write_fence, "_deletion_wait_s", lambda: 1.0)
    return keeper
