"""The scope values of erasure requests as `loom.erasure_requests` holds them, and the
placeholder a user erasure writes over what it scrubs.

Pure and I/O-free: the erasure plane validates and runs its sagas by them, and a plane
that waits for an erasure's scope judges by `may_cover` whether an unfinished erasure may
reach the namespace its work touches (memory intake by `may_cover_intake`, the one reader
a session scope fences). A one-time copy of the first Postgres-mode boot leaves out the
rows `Unfinished` covers (`server/core/mode_steps.py`).
"""

from __future__ import annotations

import json
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from server.core.naming import is_reserved_name, named
from server.knowledge.domain.session_refs import MAX_SESSION_ID, NO_SESSION

# What a user erasure writes in place of the identifiers it scrubs (a user id, a memory
# key, a usage label's principal and run). A client may name a run so too; the run form
# of `run.retract_credit` answers that run as not found.
ERASED = "<erased>"

# The migration that adds the session erasure's index and ledger TTL. A `session` scope is
# written only once every live replica runs it: a build before it refuses the scope type
# (rolling-upgrade rule 3). tests/unit/test_session_migrations.py ties it to the file.
SESSION_ERASURE_MIGRATION = 205

# The tables a session saga empties, and the column each keys the session by. The census
# and the rebuild-copy count both read it, so they cannot disagree on what a session holds.
SESSION_TABLES: dict[str, str] = {
    "loom.conversations": "thread_id",
    "loom.conversation_threads": "thread_id",
    "loom.conversation_embeddings": "thread_id",
    "loom.memory_evidence": "session_id",
    "loom.memory_extraction_queue": "session_id",
    "loom.memory_user_corrections": "session_id",
    "loom.run_state": "session_id",
    "loom.run_checks": "session_id",
    "loom.run_intents": "session_id",
    "loom.code_run_links": "session_id",
}
_SESSION_KEYS = frozenset({"namespace", "session_id"})


@dataclass(frozen=True, slots=True)
class SessionScope:
    """One session of one namespace: what a `session` scope erases."""

    namespace: str
    session_id: str


def parse_session_scope(scope_value: str) -> SessionScope:
    """The session a `session` scope names: a JSON object of exactly `namespace` and
    `session_id`, both strings. Raises ValueError, its message ready for the caller, for
    anything else, for an empty namespace, and for a session id that names no session
    ('' or '-') or is longer than any stored one."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        raise ValueError("session scope_value: not JSON") from None
    if not isinstance(parsed, dict) or set(parsed) != _SESSION_KEYS:
        raise ValueError(
            'session scope_value: expected a JSON object of "namespace" and "session_id"'
        )
    namespace, session_id = parsed["namespace"], parsed["session_id"]
    if not isinstance(namespace, str) or not isinstance(session_id, str) or not namespace:
        raise ValueError(
            "session scope_value: namespace and session_id must be strings, the namespace not empty"
        )
    if named(session_id) is None:
        raise ValueError(f"session scope_value: {NO_SESSION}")
    if len(session_id) > MAX_SESSION_ID:
        raise ValueError(
            f"session scope_value: session_id is longer than {MAX_SESSION_ID} characters"
        )
    return SessionScope(namespace, session_id)


def census_scope_type(scope_type: str) -> str:
    """The scope a saga's residue census counts: a user's or a session's as it is, and a
    namespace's for every namespace scope (one name or a list)."""
    return scope_type if scope_type in ("user_id", "session") else "namespace"


def parse_namespace_list(scope_value: str) -> list[str]:
    """The namespaces of a `namespace_list` scope: a JSON array of strings or
    an object with a `namespaces` array. Duplicates fold; order is kept."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError as e:
        raise ValueError(f"not JSON ({e.msg})") from None
    raw = parsed.get("namespaces") if isinstance(parsed, dict) else parsed
    if not isinstance(raw, list) or not all(isinstance(x, str) and x.strip() for x in raw):
        raise ValueError("expected a JSON array of non-empty strings")
    seen: dict[str, None] = {}
    for x in raw:
        seen.setdefault(x.strip(), None)
    return list(seen)


def _scope_namespaces(scope_type: str, scope_value: str) -> list[str]:
    """The namespaces a namespace or session scope names; none for any other scope, or a
    value it cannot read (which the saga refuses as unreadable)."""
    try:
        if scope_type == "namespace":
            return [scope_value]
        if scope_type == "namespace_list":
            return parse_namespace_list(scope_value)
        if scope_type == "session":
            return [parse_session_scope(scope_value).namespace]
    except ValueError:
        return []
    return []


def names_reserved(scope_type: str, scope_value: str) -> bool:
    """Whether a namespace scope names a mirror or a code store."""
    return any(is_reserved_name(ns) for ns in _scope_namespaces(scope_type, scope_value))


def only_reserved(scope_type: str, scope_value: str) -> bool:
    """Whether a namespace scope names mirrors and code stores and nothing else: such a saga
    is a platform admin's to see."""
    names = _scope_namespaces(scope_type, scope_value)
    return bool(names) and all(is_reserved_name(ns) for ns in names)


def shown_scope(scope_type: str, scope_value: str) -> str:
    """A saga's scope as it is answered or audited: a mirror's or a code store's name as
    `-`, a namespace list without them, every other scope as it is."""
    if scope_type == "namespace":
        return "-" if is_reserved_name(scope_value) else scope_value
    names = _scope_namespaces(scope_type, scope_value)
    kept = [ns for ns in names if not is_reserved_name(ns)]
    if kept == names:
        return scope_value
    parsed = json.loads(scope_value)
    return json.dumps({**parsed, "namespaces": kept} if isinstance(parsed, dict) else kept)


def names_namespace(scope_type: str, scope_value: str, namespace: str) -> bool | None:
    """Whether a namespace scope names `namespace`: None for a scope that is not a
    namespace's, or a list it cannot read."""
    if scope_type == "namespace":
        return scope_value == namespace
    if scope_type == "namespace_list":
        try:
            return namespace in parse_namespace_list(scope_value)
        except ValueError:
            return None
    return None


def may_cover(scope_type: str, scope_value: str, namespace: str) -> bool:
    """Whether an erasure of this scope may reach rows of `namespace`. A user scope always
    may (a caller narrows those by writer); an unreadable list or unknown scope does too.
    A session scope never does: it deletes one session's raw turns, which only memory
    intake waits for (`may_cover_intake`)."""
    if scope_type == "session":
        return False
    return names_namespace(scope_type, scope_value, namespace) is not False


def may_cover_intake(
    scope_type: str, scope_value: str, namespace: str, sessions: Collection[str]
) -> bool:
    """Whether an unfinished erasure may reach intake of rows of `namespace` whose session
    ids are `sessions`: a session scope only its own session's rows (an unreadable one
    every row), any other scope as `may_cover`."""
    if scope_type != "session":
        return may_cover(scope_type, scope_value, namespace)
    try:
        scope = parse_session_scope(scope_value)
    except ValueError:
        return True
    return scope.namespace == namespace and scope.session_id in sessions


def _scope_object(scope_value: str) -> dict[str, Any] | None:
    """A `namespace_list` scope_value written as an object; None for a bare array or
    text that is not JSON."""
    try:
        parsed = json.loads(scope_value or "")
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def parse_external_flag(scope_value: str, default: bool = True) -> bool:
    """The `external` flag a `namespace_list` object stores, so a resumed saga (the
    recovery worker re-reads the ledger row) keeps the requester's choice; `default`
    for a bare array or a missing key."""
    return bool((_scope_object(scope_value) or {}).get("external", default))


def names_purge(scope_value: str) -> bool:
    """Whether a `namespace_list` object still carries the removed `purge` key, which the
    request names in `ignored_args`: every erasure deletes."""
    return "purge" in (_scope_object(scope_value) or {})


@dataclass(frozen=True, slots=True)
class Unfinished:
    """The scopes of the sagas the erasure ledger has not completed, abandoned ones
    included: the rows a one-time copy of the first Postgres-mode boot leaves out, so a
    saga resumed after it meets none it brought back. An org whose scope cannot be read
    is left out whole."""

    orgs: frozenset[str] = frozenset()
    namespaces: frozenset[tuple[str, str]] = frozenset()
    users: frozenset[tuple[str, str]] = frozenset()
    sessions: frozenset[tuple[str, str, str]] = frozenset()

    def covers(self, org: str, namespace: str, user_id: str, session_id: str = "-") -> bool:
        """Whether a row of this identity is in one of the scopes."""
        return (
            org in self.orgs
            or (org, namespace) in self.namespaces
            or (org, user_id) in self.users
            or (org, namespace, session_id) in self.sessions
        )


def unfinished(rows: Iterable[Mapping[str, Any]]) -> Unfinished:
    """The scopes of these ledger rows (`org`, `scope_type`, `scope_value`)."""
    orgs: set[str] = set()
    namespaces: set[tuple[str, str]] = set()
    users: set[tuple[str, str]] = set()
    sessions: set[tuple[str, str, str]] = set()
    for row in rows:
        org, scope_type, value = str(row["org"]), row["scope_type"], str(row["scope_value"])
        try:
            if scope_type == "user_id":
                users.add((org, value))
            elif scope_type == "namespace":
                namespaces.add((org, value))
            elif scope_type == "namespace_list":
                namespaces.update((org, ns) for ns in parse_namespace_list(value))
            elif scope_type == "session":
                session = parse_session_scope(value)
                sessions.add((org, session.namespace, session.session_id))
            else:
                orgs.add(org)
        except ValueError:
            orgs.add(org)
    return Unfinished(frozenset(orgs), frozenset(namespaces), frozenset(users), frozenset(sessions))
