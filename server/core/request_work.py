"""Per-request work bag: what one request cost in ClickHouse and Postgres, where its
wall went, and which legs it could not run.

`agent_events` says how long a request took and what its LLM calls cost. This bag adds what
the request read from ClickHouse, the statements it ran on pooled Postgres connections and
its wait for them, its waits on model providers, the stages measured by code spans and
`memory.ask`, and which legs were skipped because the service lacks a table this build
reads. Those facts otherwise sit in `system.query_log` on whichever replica ran the
statement and in log lines, one of them not readable by the loom login.

This module is the request-scoped place those facts accumulate. The transport binds a fresh
bag at op start (next to the cost accumulator and the degradation notes); the ClickHouse
client, the Postgres pool, code spans, the ask service, the provider clients and the schema
guard write into it. `event_args` flattens it onto the ledger row. It also carries one
authorization outcome the row's `status_class` reads: `answered_unverified`, set by
`server.auth.fail_closed` when the request hid a row because a read the check needed failed.
Like the cost accumulator, nothing is recorded when no bag is bound (a publication lane, a
test) — a long-lived task never accumulates across requests. A worker pass binds a fresh bag
of its own (`server.workers.supervisor`). Accounting helpers are best effort. A new
marked-event claim refuses without a marked logical call and a live required request tail.
"""

from __future__ import annotations

import contextvars
import secrets
import time
from collections.abc import Iterable, Iterator, Mapping, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

from server.core.diagnostics import codes_only

_MAX_SKIPPED = 16
_MAX_MARKED = 10  # not a setting: marked sections one ledger row names
_MAX_DOCUMENT_SECTIONS = 3  # not a setting: the covering rows one file read prints
_SECTION_URI_CHARS = 160  # not a setting: a longer source URI is cut, its section key kept


@dataclass
class RequestWork:
    began: float = field(default_factory=time.perf_counter)
    last_mark: float = field(default_factory=time.perf_counter)
    # Ask-side stage partition: wall charged to named stages
    # from one origin, the way `StageClock` does for memory.search.
    stage_ms: dict[str, float] = field(default_factory=dict)
    # Exclusive time per observed code span, those of in-process calls included: a code
    # lead leg's time is under its name and again under its op's own spans. Concurrent
    # spans can overlap.
    code_stage_ms: dict[str, float] = field(default_factory=dict)
    # ClickHouse cost from the response summary header, summed per request.
    ch_statements: int = 0
    ch_read_rows: int = 0
    ch_read_bytes: int = 0
    ch_elapsed_ms: float = 0.0
    # Statements refused OVERLOADED before they were sent (no pool or share slot, a
    # best-effort lane full, which the request may still answer 200) or by ClickHouse short
    # of memory. A lower bound: the stream and heartbeat gates are not counted.
    ch_refused: int = 0
    # The pool's share (`ch.bulk_share()`): the longest one statement waited for a share
    # slot, a refused wait included (a maximum: a sum over a fan-out says nothing of the
    # queue), and the most share slots the request held at once.
    ch_share_wait_ms: float = 0.0
    ch_share_in_use: int = 0
    ch_share_peak: int = 0
    # For `query_id = <request_id>:<n>:<nonce>`: the nonce keeps two requests
    # with one caller id from sending a query_id ClickHouse is still running.
    ch_seq: int = 0
    ch_nonce: str = field(default_factory=lambda: secrets.token_hex(4))
    # Statements on pooled Postgres connections, their time, and the time spent getting
    # a connection (docs/architecture/storage-authority.md#pooled-connections).
    pg_statements: int = 0
    pg_elapsed_ms: float = 0.0
    pg_wait_ms: float = 0.0
    # Identifier injection: rows the exact reads put in the
    # synthesis pool, facts and verbatim chunks.
    injected_facts: int = 0
    injected_chunks: int = 0
    # Schema guard: tables a pending migration creates that a
    # leg of this request tried to read; the leg continued without them.
    schema_skipped: list[str] = field(default_factory=list)
    # Each hit a knowledge search render ranked, by its (namespace, source_uri,
    # chunk_idx): `namespace|source_uri#section_key` of the stored document and the
    # section whose open mark ranked it lower (the URI cut at _SECTION_URI_CHARS), None
    # when no mark did. A later render of a hit replaces an earlier one's.
    lowered_hits: dict[tuple[str, str, int], str | None] = field(default_factory=dict)
    # Those of them the reply served, at most _MAX_MARKED: the stale-hit joins read them
    # from the ledger.
    marked_sections: list[str] = field(default_factory=list)
    # The covering sections a memory.for_file answer's documents part printed, as
    # `namespace|source_uri#section_key` with the URI cut at _SECTION_URI_CHARS: the hook
    # metrics read them from the ledger.
    document_sections: list[str] = field(default_factory=list)
    # The request answered as if refused because a read the check needed
    # failed (`row_in_scope`'s found=False; server.auth.fail_closed): its
    # row is the server's.
    answered_unverified: bool = False
    # The (org, namespace) the gate admitted this call against, defaults
    # resolved (a code op naming none runs in the code namespace): the ledger
    # row's tenant where the request named none.
    admitted: tuple[str, str] | None = None
    # The call was answered from a stored idempotent result: no handler ran, so the usage
    # meter does not bill it again (`server.observability.usage_meter`).
    replayed: bool = False
    # Milliseconds the gates waited on what the op's budget does not price (the comment
    # above `OP_BUDGETS_P99_MS` lists them). The budget the request is judged by gains them
    # (`budgets.judged_budget_ms`).
    gate_wait_ms: float = 0.0
    # Waits on model providers (embedders, LLMs, rerankers), which the request's Loom time
    # leaves out (`budgets.loom_ms`): `provider_calls` are the calls in flight now,
    # `provider_since` is when the first of them started, and `provider_wait_ms` is the time
    # at least one was in flight, so calls that overlap count once.
    provider_calls: int = 0
    provider_since: float = 0.0
    provider_wait_ms: float = 0.0
    # Mutable with the bag: a child leg marks its parent request even when it admits
    # nothing. Diagnostic suppression must not hide this authorization state.
    mirror_marked: bool = False
    mirror_event_registered: bool = False

    def mark(self, name: str) -> float:
        now = time.perf_counter()
        ms = (now - self.last_mark) * 1000.0
        self.last_mark = now
        self.stage_ms[name] = round(float(self.stage_ms.get(name, 0.0)) + ms, 1)
        return ms

    def partition(self) -> dict[str, float]:
        """The stages marked so far plus `total` (wall since the bag was
        bound); empty when nothing was marked."""
        if not self.stage_ms:
            return {}
        out = dict(self.stage_ms)
        out["total"] = round((time.perf_counter() - self.began) * 1000.0, 1)
        return out


_current: contextvars.ContextVar[RequestWork | None] = contextvars.ContextVar(
    "loom_request_work", default=None
)


_http_owner: contextvars.ContextVar[RequestWork | None] = contextvars.ContextVar(
    "loom_http_request_work_owner", default=None
)
_HTTP_OWNER_KEY = "loom.request_work_owner"
# When the request's time began: what its budget and its ledger row's latency count from.
_request_began: contextvars.ContextVar[float | None] = contextvars.ContextVar(
    "loom_request_began", default=None
)


@contextmanager
def http_owner(scope: MutableMapping[str, Any]) -> Iterator[None]:
    """Own HTTP marks across middleware tasks and fresh logical operation bags. The
    outermost ASGI layer enters it, so the owner's start is the request's start."""
    owner = RequestWork()
    scope[_HTTP_OWNER_KEY] = owner
    owner_token = _http_owner.set(owner)
    began_token = _request_began.set(owner.began)
    local_token = _current.set(None)
    try:
        yield
    finally:
        _current.reset(local_token)
        _request_began.reset(began_token)
        _http_owner.reset(owner_token)


def request_began() -> float:
    """The `perf_counter()` a request's budget, its ledger row's `latency_ms` and its
    `budget.violated` row count from: the outermost ASGI layer's stamp (`http_owner`), or,
    in an MCP batch, where the last entry that wrote a timed row ended
    (`restart_request_clock`); now outside an HTTP request."""
    began = _request_began.get()
    return time.perf_counter() if began is None else began


def ms_since(began: float) -> int:
    """Whole milliseconds since the `perf_counter()` reading `began`."""
    return int((time.perf_counter() - began) * 1000)


def restart_request_clock() -> None:
    """Start the time of an MCP batch's next entries now, once an entry's row holds the time
    so far. Outside an HTTP request there is nothing to restart."""
    if _request_began.get() is not None:
        _request_began.set(time.perf_counter())


def http_mirror_marked(scope: Mapping[str, Any] | None = None) -> bool:
    owner = _http_owner.get() if scope is None else scope.get(_HTTP_OWNER_KEY)
    return isinstance(owner, RequestWork) and owner.mirror_marked


def begin() -> RequestWork:
    """Bind a fresh bag to the current context and return it."""
    bag = RequestWork()
    _current.set(bag)
    return bag


@contextmanager
def bind(bag: RequestWork) -> Iterator[None]:
    """Restore a logical owner's bag when a stream closes in another context."""
    token = _current.set(bag)
    try:
        yield
    finally:
        _current.reset(token)


def current() -> RequestWork | None:
    return None if codes_only() else _current.get()


def age_s() -> float:
    """Seconds since the transport bound this request's bag, which it does before the
    token check; 0 outside a request."""
    bag = _current.get()
    return time.perf_counter() - bag.began if bag is not None else 0.0


@contextmanager
def gate_wait() -> Iterator[None]:
    """Count the time inside as a gate's wait the op's budget does not price
    (`gate_wait_ms`), also when the awaited call raises."""
    bag, began = _current.get(), time.perf_counter()
    try:
        yield
    finally:
        if bag is not None:
            bag.gate_wait_ms += (time.perf_counter() - began) * 1000.0


def gate_wait_ms() -> int:
    """The gates' waits this request made that its op's budget does not price; 0 outside a
    request."""
    bag = _current.get()
    return int(bag.gate_wait_ms) if bag is not None else 0


# The bag of a request whose nested requests' provider waits are its own as well
# (`watch_provider_waits`).
_provider_watch: contextvars.ContextVar[RequestWork | None] = contextvars.ContextVar(
    "loom_provider_wait_watch", default=None
)


@contextmanager
def watch_provider_waits() -> Iterator[None]:
    """Count the provider waits of the requests made inside, each with a bag of its own, in
    the current bag too: an assistant answer's tool calls wait on models for the answer."""
    token = _provider_watch.set(_current.get())
    try:
        yield
    finally:
        _provider_watch.reset(token)


@contextmanager
def provider_wait() -> Iterator[None]:
    """Count the time inside as a wait on a model provider (an embedder, an LLM, a
    reranker), also when the call raises, in the request's bag and in the bag watching it
    (`watch_provider_waits`). Waits that overlap count once in each."""
    bags = [bag for bag in (_current.get(), _provider_watch.get()) if bag is not None]
    if len(bags) == 2 and bags[0] is bags[1]:
        bags.pop()
    began = time.perf_counter()
    for bag in bags:
        if bag.provider_calls == 0:
            bag.provider_since = began
        bag.provider_calls += 1
    try:
        yield
    finally:
        ended = time.perf_counter()
        for bag in bags:
            bag.provider_calls -= 1
            if bag.provider_calls == 0:
                bag.provider_wait_ms += (ended - bag.provider_since) * 1000.0


def provider_wait_ms() -> int:
    """The time this request has waited on model providers; 0 outside a request."""
    bag = _current.get()
    return int(bag.provider_wait_ms) if bag is not None else 0


def admitted_scope() -> tuple[str, str] | None:
    """Keep verified ledger attribution available when diagnostics hide the bag."""
    bag = _current.get()
    return bag.admitted if bag is not None else None


def mark_replayed() -> None:
    """Note that the call is answered from a stored idempotent result."""
    bag = _current.get()
    if bag is not None:
        bag.replayed = True


def replayed() -> bool:
    bag = _current.get()
    return bag is not None and bag.replayed


def bound() -> bool:
    """Whether a request bag is bound, so that `mark_mirrored` would mark it."""
    return _current.get() is not None


def mark_mirrored() -> bool:
    """Mark a leg; False means no outer request bag exists and it must serve no mirror."""
    bag = _current.get()
    if bag is None:
        return False
    bag.mirror_marked = True
    owner = _http_owner.get()
    if owner is not None:
        owner.mirror_marked = True
    return True


def mirror_marked() -> bool:
    bag = _current.get()
    return bag is not None and bag.mirror_marked


def flag_response(body: dict[str, Any]) -> dict[str, Any]:
    """Place the server-owned privacy flag before a marked logical call's fields."""
    if not mirror_marked():
        return body
    return {"mirrored": True, **{k: v for k, v in body.items() if k != "mirrored"}}


def marked_event_pending() -> bool:
    """A raw logical mark still owes its one required event registration."""
    bag = _current.get()
    return bag is not None and bag.mirror_marked and not bag.mirror_event_registered


def claim_marked_event() -> bool:
    """Claim once; a new claim requires a marked call and a live required tail.

    Raise RequiredTailError when a new claim lacks either lifetime.
    """
    from server.core import request_tail

    bag = _current.get()
    if bag is None or not bag.mirror_marked:
        raise request_tail.RequiredTailError()
    if bag.mirror_event_registered:
        return False
    if not request_tail.required_active():
        raise request_tail.RequiredTailError()
    bag.mirror_event_registered = True
    return True


def mark_stage(name: str) -> None:
    """Charge the wall since the previous mark (or the bag's start) to
    `name`. No bag bound: nothing happens."""
    bag = current()
    if bag is None:
        return
    try:
        bag.mark(str(name))
    except Exception:  # noqa: BLE001 — telemetry never fails a request
        pass


def note_ch_summary(summary: Any) -> dict[str, Any]:
    """Fold one statement's response summary (`X-ClickHouse-Summary`:
    `read_rows`, `read_bytes`, `elapsed_ns`, `query_id`) into the bound bag.
    Returns the parsed numbers (`read_rows`, `read_bytes`, `elapsed_ms`,
    `query_id`) for the caller's span, or {} when the summary is empty or
    unreadable — a Cloud response without the header is a null reading, not
    an error. Never raises."""
    if codes_only():
        return {}
    try:
        if not isinstance(summary, dict) or not summary:
            return {}
        rows = _int(summary.get("read_rows"))
        nbytes = _int(summary.get("read_bytes"))
        elapsed_ns = _int(summary.get("elapsed_ns"))
        qid = str(summary.get("query_id") or "")
        if rows is None and nbytes is None and elapsed_ns is None:
            return {}
        parsed: dict[str, Any] = {
            "read_rows": rows or 0,
            "read_bytes": nbytes or 0,
            "elapsed_ms": round((elapsed_ns or 0) / 1e6, 3),
        }
        if qid:
            parsed["query_id"] = qid
        bag = current()
        if bag is not None:
            bag.ch_statements += 1
            bag.ch_read_rows += parsed["read_rows"]
            bag.ch_read_bytes += parsed["read_bytes"]
            bag.ch_elapsed_ms += parsed["elapsed_ms"]
        return parsed
    except Exception:  # noqa: BLE001 — an unreadable summary is a null reading
        return {}


def note_ch_refused() -> None:
    """Count one of the request's statements refused OVERLOADED."""
    bag = current()
    if bag is not None:
        bag.ch_refused += 1


def note_share_wait(ms: float) -> None:
    """Keep the longest wait of one of the request's statements for a share slot."""
    bag = current()
    if bag is not None:
        bag.ch_share_wait_ms = max(bag.ch_share_wait_ms, round(ms, 1))


def note_share_held(delta: int) -> None:
    """A share slot taken (+1) or released (-1) by one of the request's statements."""
    bag = current()
    if bag is not None:
        bag.ch_share_in_use += delta
        bag.ch_share_peak = max(bag.ch_share_peak, bag.ch_share_in_use)


def note_pg_statement(ms: float) -> None:
    """Count one pooled Postgres statement that took `ms`."""
    bag = current()
    if bag is not None:
        bag.pg_statements += 1
        bag.pg_elapsed_ms += ms


def note_pg_wait(ms: float) -> None:
    """Add one wait for a pooled Postgres connection, whether or not it got one."""
    bag = current()
    if bag is not None:
        bag.pg_wait_ms += ms


def next_query_seq() -> tuple[int, str] | None:
    """The request's next statement number and its nonce, or None when no bag is
    bound (a publication lane, a test)."""
    bag = current()
    if bag is None:
        return None
    bag.ch_seq += 1
    return bag.ch_seq, bag.ch_nonce


def note_injected(*, facts: int = 0, chunks: int = 0) -> None:
    bag = current()
    if bag is None:
        return
    bag.injected_facts += max(0, int(facts))
    bag.injected_chunks += max(0, int(chunks))


def note_schema_skipped(table: str) -> None:
    bag = current()
    if bag is None or not table:
        return
    name = str(table)
    if name not in bag.schema_skipped and len(bag.schema_skipped) < _MAX_SKIPPED:
        bag.schema_skipped.append(name)


def _section_entry(namespace: str, source_uri: str, section_key: str) -> str:
    return f"{namespace}|{source_uri[:_SECTION_URI_CHARS]}#{section_key}"


def note_lowered_hit(
    served: tuple[str, str, int], stored: tuple[str, str], section_key: str | None
) -> None:
    """A knowledge search render ranked the hit `served` (namespace, source_uri,
    chunk_idx), whose document is stored at `stored`, lower for an open mark on
    `section_key`; None when no mark did. The reply names it only if it serves it
    (`note_served_hits`): a render can be discarded or trimmed."""
    bag = current()
    if bag is None:
        return
    bag.lowered_hits[served] = None if section_key is None else _section_entry(*stored, section_key)


def note_served_hits(served: Iterable[tuple[str, str, int]]) -> None:
    """The hits a knowledge reply serves, by (namespace, source_uri, chunk_idx): each one
    its last render ranked lower for an open mark is named once on the request's row."""
    bag = current()
    if bag is None:
        return
    for key in served:
        entry = bag.lowered_hits.get(key)
        if entry is None or entry in bag.marked_sections:
            continue
        if len(bag.marked_sections) == _MAX_MARKED:
            return
        bag.marked_sections.append(entry)


def note_document_section(namespace: str, source_uri: str, section_key: str) -> None:
    """A covering section a file read's documents part printed."""
    bag = current()
    if bag is None:
        return
    entry = _section_entry(namespace, source_uri, section_key)
    if entry not in bag.document_sections and len(bag.document_sections) < _MAX_DOCUMENT_SECTIONS:
        bag.document_sections.append(entry)


def _int(v: Any) -> int | None:
    if v is None or isinstance(v, bool):
        return None
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


__all__ = [
    "RequestWork",
    "admitted_scope",
    "begin",
    "current",
    "mark_stage",
    "next_query_seq",
    "note_ch_refused",
    "note_ch_summary",
    "note_document_section",
    "note_injected",
    "note_lowered_hit",
    "note_pg_statement",
    "note_pg_wait",
    "note_schema_skipped",
    "note_served_hits",
    "note_share_held",
    "note_share_wait",
]
