"""`loom instance`: the bundle refuses what its export did not write, and the plan never
lands a source name or subject on someone else's."""

from __future__ import annotations

import asyncio
import gzip
import json
import re
import stat
import threading
import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from server.cli.instance_bundle import (
    ORIGINALS,
    SECTIONS,
    Bundle,
    BundleError,
    BundleWriter,
    TransferRefused,
)
from server.cli.instance_export import export, select_namespaces
from server.cli.instance_import import merge_patterns
from server.cli.instance_plan import NsDecision, TargetOrg, plan
from server.core import org_quota
from server.core.naming import new_mirror_name
from server.identity.domain.instance_map import MapError, parse_map, quoted
from server.memory.app.blacklist_guard import match_value
from tests.unit.clickhouse_local import CLICKHOUSE, ddl, run

SOURCE = "dep-1"
EMPTY = TargetOrg({}, frozenset())
# A source row's created_at as the bundle holds it; its landed row reads back naive UTC.
AT = "2025-03-04T05:06:07Z"
LANDED = {"kind": "memory", "created_at": datetime(2025, 3, 4, 5, 6, 7)}


def _account(org: str, name: str, email: str) -> dict[str, Any]:
    return {
        "org": org,
        "namespace": name,
        "owner_email": name,
        "contact_email": email,
        "password_hash": "$argon2id$x",
        "created_at": AT,
    }


def _ns(org: str, name: str, owner: str) -> dict[str, Any]:
    return {"org": org, "namespace": name, "owner_email": owner, "created_at": AT}


def _cached(org: str, pattern: str, kind: str = "substring") -> Any:
    """An org-wide pattern of the target's blacklist, as its cache holds one."""
    from server.memory.app.blacklist_guard import BlacklistPattern, compile_regex

    return BlacklistPattern(
        pattern_id=str(uuid.uuid4()),
        org=org,
        namespace="*",
        pattern=pattern,
        pattern_type=kind,
        scope="org",
        reason="",
        compiled=compile_regex(pattern) if kind == "regex" else None,
    )


def _plan(
    rows: list[dict[str, Any]],
    *,
    subjects: dict[str, set[str]] | set[str] | None = None,
    target: TargetOrg | None = None,
    targets: dict[str, TargetOrg] | None = None,
    rules: Any = None,
    signs_in: dict[str, list[tuple[str, str]]] | None = None,
    revoked: set[str] | None = None,
    bundle: str = "b1",
    by_namespace: dict[str, dict[str, dict[str, set[str]]]] | None = None,
) -> Any:
    """`subjects` are grant subjects and end users of every namespace of their org;
    `by_namespace` names them per namespace and kind."""
    orgs = sorted({r["org"] for r in rows})
    by_org = subjects if isinstance(subjects, dict) else {"acme": subjects or set()}
    every = {
        o: {
            r["namespace"]: {
                "grant": {s for s in subs if not s.startswith("user:")},
                "user": {s for s in subs if s.startswith("user:")},
            }
            for r in rows
            if r["org"] == o
        }
        for o, subs in by_org.items()
    }
    return plan(
        bundle=bundle,
        source=SOURCE,
        rules=parse_map(rules),
        namespace_rows=rows,
        selected={o: sorted(r["namespace"] for r in rows if r["org"] == o) for o in orgs},
        subjects_by_namespace=every if by_namespace is None else by_namespace,
        revoked=revoked or set(),
        targets=targets or {"acme": target or EMPTY},
        signs_in=signs_in or {},
    )


def _finish(w: BundleWriter, meta: dict[str, Any]) -> dict[str, Any]:
    """`w` finished as an export finishes one: with every section, those the test does
    not write empty, every field an export writes (the namespaces of org `acme`, its
    content, unless the test says so), and nothing left behind unless the test says so."""
    for name in sorted(SECTIONS):
        if not (w.out / f"{name}.jsonl.gz").exists():
            with w.section(name):
                pass
    nothing = {"code_repos": [], "knowledge_sources": [], "rows": []}
    namespaces = meta.get("namespaces", {"acme": []})
    shaped = {
        "orgs": sorted(namespaces),
        "namespaces": namespaces,
        "content": namespaces,
        "exported_at": "2026-01-01T00:00:00+00:00",
        "left_behind": nothing,
    }
    return w.finish({**shaped, **meta})


def _in_use(monkeypatch: pytest.MonkeyPatch, *taken: tuple[str, str]) -> None:
    """The target's directory finds the (org, name) pairs `taken` in use, and no other."""
    from types import SimpleNamespace

    from server.auth import directory

    async def in_use(org: str, namespace: str, **_: Any) -> bool:
        return (org, namespace) in taken

    monkeypatch.setattr(directory, "directory", lambda: SimpleNamespace(in_use=in_use))


async def _no_org_limits() -> None:
    pass


async def _aiter(rows: list[dict[str, Any]]) -> AsyncIterator[dict[str, Any]]:
    """A bundle section as `Bundle.arecords` yields it."""
    for row in rows:
        yield row


async def test_an_export_of_an_org_no_cell_may_hold_is_refused_before_it_reads(
    tmp_path: Path,
) -> None:
    """A bundle naming one would be refused by every import: the export refuses it first,
    naming it, before any read of the source."""
    for org in ("-", "\U0001f600" * 513):
        with pytest.raises(TransferRefused, match="org name is (empty|2052 bytes)") as refused:
            await export(None, orgs=["acme", org], namespaces=None, out=tmp_path / "b")
        assert str(refused.value).startswith(quoted(org) + ": ")
    assert not (tmp_path / "b").exists()


def test_bundle_round_trip_and_tamper(tmp_path: Path) -> None:
    out = tmp_path / "b"
    w = BundleWriter(out)
    with w.section("memories") as sink:
        sink.write({"memory_id": "m1", "value": "ü"})
    digest = w.original(b"bytes")
    _finish(w, {"source": {"deployment_id": SOURCE}})
    b = Bundle.open(out)
    assert list(b.records("memories")) == [{"memory_id": "m1", "value": "ü"}]
    assert list(b.records("revoked")) == [] and b.rows("revoked") == 0
    assert b.rows("memories") == 1 and b.original(digest) == b"bytes"
    # It holds password hashes: owner-only whatever the umask.
    for f in [out, *out.rglob("*")]:
        assert stat.S_IMODE(f.stat().st_mode) == (0o700 if f.is_dir() else 0o600), f
    with pytest.raises(BundleError, match="not an empty directory"):
        BundleWriter(out)
    with pytest.raises(BundleError, match="not an empty directory"):
        BundleWriter(out / "manifest.json")

    (out / "originals" / digest).write_bytes(b"other")
    with pytest.raises(BundleError, match="differs from its name"):
        b.original(digest)
    with gzip.open(out / "memories.jsonl.gz", "wb") as fh:
        fh.write(b'{"memory_id":"m2"}\n')
    with pytest.raises(
        BundleError, match="^the bundle's memories.jsonl.gz differs from the manifest$"
    ):
        Bundle.open(out)
    # A bundle missing a section is refused, never read as empty: no export finishes one,
    # and a manifest that lacks one is no export's.
    w = BundleWriter(tmp_path / "partial")
    with w.section("memories"):
        pass
    with pytest.raises(BundleError, match="lacks sections an export writes: blacklist, bots"):
        w.finish({"source": {"deployment_id": SOURCE}})
    manifest = json.loads((out / "manifest.json").read_text())
    del manifest["sections"]["revoked"]
    (out / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(BundleError, match="^the bundle lacks sections an export writes: revoked$"):
        Bundle.open(out)
    # One a reader would fail on part way (no source, a section without its rows, nothing
    # left behind counted) is refused when it opens: an uploaded bundle's manifest is
    # anyone's. Another version's or format's is named as that, whatever its shape.
    shaped = json.loads((out / "manifest.json").read_text())
    for broken in (
        {k: v for k, v in shaped.items() if k != "source"},
        {**shaped, "sections": {**shaped["sections"], "bots": {"file": "bots.jsonl.gz"}}},
        {**shaped, "left_behind": {}},
        {**shaped, "left_behind": {**shaped["left_behind"], "rows": [{"kind": "memories"}]}},
    ):
        (out / "manifest.json").write_text(json.dumps(broken))
        with pytest.raises(
            BundleError, match="^the bundle's manifest.json is not shaped as an export writes it"
        ):
            Bundle.open(out)
    # An org no cell may hold, which the transfer's erasure read takes as a parameter, by name
    # (one holding a lone surrogate refuses the manifest first).
    for org in ("\U0001f600" * 513, "b\x00c", "-"):
        (out / "manifest.json").write_text(
            json.dumps({**shaped, "orgs": [org], "namespaces": {org: []}})
        )
        with pytest.raises(BundleError) as refused:
            Bundle.open(out)
        assert str(refused.value).startswith(f"the bundle's manifest.json names {quoted(org)}: ")
    for other, says in (
        # an older build's bundle, which carries no identity decisions
        ({"version": 1}, "^the bundle is version 1; this build reads 2$"),
        ({"version": 1, "source": None}, "^the bundle is version 1;"),
        ({"format": "x"}, "^the bundle is not a loom-instance-bundle$"),
    ):
        (out / "manifest.json").write_text(json.dumps({**shaped, **other}))
        with pytest.raises(BundleError, match=says):
            Bundle.open(out)
    (out / "manifest.json").write_text(json.dumps([shaped]))
    with pytest.raises(BundleError, match="is not a loom-instance-bundle"):
        Bundle.open(out)
    # Bytes that are not UTF-8, or past the parser's limits, are not JSON either.
    latin1 = json.dumps({**shaped, "orgs": ["caf\xe9"]}, ensure_ascii=False).encode("latin-1")
    for raw in (latin1, b"1" * 5000, b"[" * 100_000):
        (out / "manifest.json").write_bytes(raw)
        with pytest.raises(BundleError, match="^the bundle's manifest.json is not JSON: "):
            Bundle.open(out)
    # A section names the one file an export writes for it, the one `unpack` takes.
    revoked = {"file": "revoked.jsonl.gz", "rows": 0, "bytes": 0, "sha256": ""}
    for name in ("bots\x00.jsonl.gz", "x" * 300 + ".jsonl.gz", "memories.jsonl.gz"):
        bots = {**shaped["sections"]["bots"], "file": name}
        sections = {**shaped["sections"], "bots": bots, "revoked": revoked}
        (out / "manifest.json").write_text(json.dumps({**shaped, "sections": sections}))
        with pytest.raises(BundleError, match="^section 'bots' names a file an export does"):
            Bundle.open(out)
    extra = {**shaped["sections"], "revoked": revoked, "extra": {**revoked, "file": "../x"}}
    (out / "manifest.json").write_text(json.dumps({**shaped, "sections": extra}))
    with pytest.raises(BundleError, match="^the bundle holds sections no export writes: extra$"):
        Bundle.open(out)
    (out / "manifest.json").unlink()
    with pytest.raises(BundleError, match="^the bundle has no manifest.json: the export did not"):
        Bundle.open(out)
    # A failed export leaves nothing it wrote: a part bundle holds password hashes. The
    # writer removes it off the event loop, a file per original.
    failed = tmp_path / "failed"
    discarded_in: list[threading.Thread] = []
    discard = BundleWriter._discard

    def recorded(self: BundleWriter) -> None:
        discarded_in.append(threading.current_thread())
        discard(self)

    async def cut_off() -> None:
        async with BundleWriter(failed) as w:
            with w.section("namespaces") as sink:
                sink.write({"password_hash": "$argon2id$x"})
            w.original(b"bytes")
            with w.section("memories"):
                raise RuntimeError("cut off")

    with pytest.MonkeyPatch.context() as m, pytest.raises(RuntimeError, match="cut off"):
        m.setattr(BundleWriter, "_discard", recorded)
        asyncio.run(cut_off())
    assert list(failed.iterdir()) == []
    assert discarded_in and discarded_in[0] is not threading.main_thread()


def test_same_handle_two_people_lands_under_the_map_handle_only() -> None:
    """The target's alice is someone else: the source's alice and her grants land on the
    handle the map names, never on the target's alice, a grant spelled `Alice` too, which
    the source's gate reads as hers."""
    rows = [_account("acme", "alice", "alice@x"), _ns("acme", "team", "alice")]
    target = TargetOrg({"alice": {"kind": "memory"}}, frozenset({"alice"}))
    refused = _plan(rows, subjects={"alice", "Alice"}, target=target)
    assert any("already has namespace 'alice'" in p for p in refused.problems)
    assert refused.proposals == {"subjects": {"acme/alice": {"claim": "alice-legacy"}}}

    ok = _plan(rows, subjects={"alice", "Alice"}, target=target, rules=refused.proposals)
    assert ok.problems == []
    assert ok.subject_map()[("acme", "alice")] == "alice-legacy"
    assert ok.subject_map()[("acme", "Alice")] == "alice-legacy"
    assert {(d.source, d.target, d.account) for d in ok.namespaces} == {
        ("alice", "alice-legacy", "claim"),
        ("team", "team", ""),
    }
    landed = TargetOrg(
        {**target.namespaces, "alice-legacy": LANDED, "team": LANDED},
        target.subjects | {"alice-legacy"},
        landed=dict.fromkeys(
            [("alice-legacy", f"{SOURCE}/acme/alice"), ("team", f"{SOURCE}/acme/team")], AT
        ),
    )
    again = _plan(
        rows,
        subjects={"alice", "Alice"},
        target=landed,
        rules=refused.proposals,
        signs_in={"alice@x": [("acme", "alice-legacy")]},
    )
    assert again.problems == [] and again.digest == ok.digest


def test_a_subject_spelling_an_account_in_another_case_is_that_account() -> None:
    """The source's gate folds a grant's subject, so `ALICE` reaches the account `alice`:
    it lands with the account's decision, and a map entry for the spelling decides it."""
    rows = [_account("acme", "alice", "alice@x"), _ns("acme", "team", "x")]
    rules: dict[str, Any] = {"subjects": {"acme/x": "drop"}}
    p = _plan(rows, subjects={"ALICE", "x"}, rules=rules)
    assert p.problems == []
    assert p.subject_map()[("acme", "ALICE")] == p.subject_map()[("acme", "alice")] == "alice"
    rules["subjects"]["acme/ALICE"] = "drop"
    dropped = _plan(rows, subjects={"ALICE", "x"}, rules=rules)
    assert dropped.problems == [] and dropped.subject_map()[("acme", "ALICE")] is None
    # Any other entry for the spelling would split one person's grants: it refuses.
    for entry in ("keep", "claim", "alice"):
        rules["subjects"]["acme/ALICE"] = entry
        p = _plan(rows, subjects={"ALICE", "x"}, rules=rules)
        assert p.problems == [
            "acme: subjects.acme/ALICE: 'ALICE' spells the account 'alice' and takes its "
            "decision: remove the entry, or drop it"
        ], entry
    # A subject only str.lower() folds onto an account reaches no one: the gate folds a
    # stored subject's ASCII letters only, and leaves the Kelvin sign alone.
    kate = [_account("acme", "kate", "kate@x"), _ns("acme", "team", "x")]
    p = _plan(kate, subjects={"\u212aATE", "x"}, rules={"subjects": {"acme/x": "drop"}})
    assert any("'\u212aATE' holds grants" in x for x in p.problems), p.problems
    # A subject that keeps an account's non-ASCII capital reaches it by the account's tie.
    emile = [_account("acme", "Émile", "e@x"), _ns("acme", "team", "x")]
    p = _plan(emile, subjects={"ÉMILE", "x"}, rules={"subjects": {"acme/x": "drop"}})
    assert p.problems == []
    assert p.subject_map()[("acme", "ÉMILE")] == p.subject_map()[("acme", "Émile")] == "Émile"
    # Two accounts that fold alike leave the spelling to the map.
    two = [*rows, _account("acme", "Alice", "alice2@x")]
    p = _plan(two, subjects={"ALICE", "x"}, rules={"subjects": {"acme/x": "drop"}})
    assert any("'ALICE' holds grants" in x for x in p.problems), p.problems


def test_collisions_and_unknown_subjects_refuse_the_plan() -> None:
    rows = [_ns("acme", "team", "ci-bot"), _ns("acme", "u-ann-ab12cd34", "x")]
    target = TargetOrg({"team": {"kind": "memory"}}, frozenset())
    sa = ("sa:ci", "sa:ci@x-1a2b3c", "SA:ci-2b3c4d")  # a token's name may hold an `@`
    subjects = {"ci-bot", "group:eng", "agent:helper", "everyone", *sa, "bob@x"}
    p = _plan(rows, subjects=subjects, target=target)
    assert p.proposals["namespaces"]["acme/team"] == {"rename": "team-legacy"}
    assert "acme/u-ann-ab12cd34" in p.proposals["namespaces"]  # the form JIT gives a person
    # Groups, agents and everyone hold grants on collections only: no such grant moves.
    assert p.proposals["subjects"] == dict.fromkeys(
        ("acme/ci-bot", "acme/group:eng", "acme/agent:helper", "acme/everyone"), "drop"
    )
    decided = {s.subject: s.action for s in p.subjects}
    assert decided == {**dict.fromkeys(sa, "drop"), "bob@x": "keep"}
    # `keep` passes the same checks, and refuses a service account, whose token stays.
    kept = [f"acme/{s}" for s in sa]
    keep = {"subjects": dict.fromkeys([*p.proposals["subjects"], *kept], "keep")}
    again = _plan(rows, subjects=subjects, target=target, rules=keep)
    assert set(again.proposals["subjects"]) == {*p.proposals["subjects"], *kept}
    for s in sa:
        assert again.proposals["subjects"][f"acme/{s}"] == "drop"
        assert any(f"{s!r} is a service account" in x for x in again.problems), again.problems
    assert not set(sa) & {s.subject for s in again.subjects}


def test_end_users_of_a_shared_target_org_need_the_map() -> None:
    """`user:42` may name another person of a target org that serves others; in an org the
    import alone lands in, it stays."""
    rows = [_ns("acme", "team", "x")]
    rules = {"subjects": {"acme/x": "drop"}}
    assert _plan(rows, subjects={"x", "user:42"}, rules=rules).problems == []
    shared = TargetOrg({"theirs": {"kind": "memory"}}, frozenset())
    p = _plan(rows, subjects={"x", "user:42"}, target=shared, rules=rules)
    assert p.proposals["subjects"] == {"acme/user:42": "drop"}
    rules["subjects"]["acme/user:42"] = "keep"
    assert _plan(rows, subjects={"x", "user:42"}, target=shared, rules=rules).problems == []


def test_a_skipped_namespace_needs_no_subject_decided() -> None:
    """Its grants, owner and users move nowhere, so the map need not name them."""
    rows = [_ns("acme", "team", "x"), _ns("acme", "scratch", "x")]
    shared = TargetOrg({"theirs": {"kind": "memory"}}, frozenset())
    by_namespace = {
        "acme": {
            "team": {"grant": {"x"}},
            "scratch": {"grant": {"group:eng"}, "owner": {"sa:ci"}, "user": {"user:42"}},
        }
    }
    rules: dict[str, Any] = {"subjects": {"acme/x": "drop"}}
    p = _plan(rows, target=shared, rules=rules, by_namespace=by_namespace)
    assert p.proposals["subjects"] == {"acme/group:eng": "drop", "acme/user:42": "drop"}
    rules["namespaces"] = {"acme/scratch": "skip"}
    assert _plan(rows, target=shared, rules=rules, by_namespace=by_namespace).problems == []


def test_a_merge_needs_its_end_users_decided_and_its_grant_subjects_when_it_carries_them() -> None:
    """The target keeps its own owner, and a merge without its grants writes none."""
    rows = [_ns("acme", "team", "carol@x")]
    target = TargetOrg({"t": {"kind": "memory"}}, frozenset())
    by_namespace = {
        "acme": {"team": {"grant": {"group:eng"}, "owner": {"carol@x"}, "user": {"user:42"}}}
    }
    rules: dict[str, Any] = {"namespaces": {"acme/team": {"merge": "t"}}}
    p = _plan(rows, target=target, rules=rules, by_namespace=by_namespace)
    assert p.proposals == {"subjects": {"acme/user:42": "drop"}}, p.problems
    rules["namespaces"]["acme/team"]["grants"] = True
    p = _plan(rows, target=target, rules=rules, by_namespace=by_namespace)
    assert p.proposals == {"subjects": {"acme/group:eng": "drop", "acme/user:42": "drop"}}


def test_a_bundle_that_left_rows_behind_opens_and_its_plan_counts_them(tmp_path: Path) -> None:
    """What an export left behind, as it writes it, opens and is counted in the plan."""
    from server.cli.instance_import import plan_lines

    w = BundleWriter(tmp_path / "b")
    where = {"org": "acme", "namespace": "team"}
    left = {
        "code_repos": [{**where, "repo": "r", "git_remote": "https://example.com/r.git"}],
        "knowledge_sources": [{**where, "name": "wiki", "kind": "notion"}],
        "rows": [{"kind": "conversations", **where, "n": 3}],
    }
    _finish(w, {"source": {"deployment_id": SOURCE}, "left_behind": left})
    bundle = Bundle.open(tmp_path / "b")
    lines = plan_lines(bundle, _plan([]), {"acme": EMPTY})
    for line in (
        "  left behind: code_repos: 1 to register again",
        "  left behind: knowledge_sources: 1 to register again",
        "  left behind: conversations: 3 row(s)",
    ):
        assert line in lines, lines


def test_the_plan_says_who_owns_a_namespace_whose_owner_does_not_land() -> None:
    """The import owns a namespace no one of the bundle lands to own, whoever runs it: the
    plan reads the same under the CLI and under the transfer worker's requester."""
    from dataclasses import replace
    from types import SimpleNamespace

    from server.cli.instance_import import plan_lines
    from server.memory.domain.provenance import pipeline_actor

    rows = [_ns("acme", "team", "sa:ci"), _ns("acme", "notes", "bob@x")]
    p = _plan(rows, subjects={"sa:ci", "bob@x"})
    bundle: Any = SimpleNamespace(
        manifest={
            "content": {"acme": ["team", "notes"]},
            "source": {"deployment_id": SOURCE},
            "left_behind": {"code_repos": [], "knowledge_sources": [], "rows": []},
        },
        records=lambda name: rows if name == "namespaces" else [],
        rows=lambda name: 0,
    )

    def shown(target: TargetOrg) -> str:
        return "\n".join(plan_lines(bundle, p, {"acme": target})) + "\n"

    with pipeline_actor("human:ops"):  # as the transfer worker runs a requester's import
        lines = {ln.split()[1]: ln for ln in shown(EMPTY).splitlines() if " namespace " in ln}
    assert lines["acme/team"].endswith("(owned by the import: no owner lands)"), lines
    assert "owned by the import" not in lines["acme/notes"]
    for owner, ownerless in (("process:cli:instance", True), ("carol", False)):
        resumed = TargetOrg({"team": {"owner_email": owner}}, frozenset())  # its earlier row
        assert ("owned by the import" in shown(resumed)) is ownerless, owner
    finished = TargetOrg({}, frozenset(), done=frozenset({("team", f"{SOURCE}/acme/team")}))
    p.namespaces = [replace(d, approval=True) for d in p.namespaces]
    out = shown(finished)
    assert "finished it: skipped)\n" in out and "owned by the import" not in out, out
    assert [ln.split()[1] for ln in out.splitlines() if "self-join" in ln] == ["acme/notes"]
    # A resumed row takes approval only where it is open, not where its admins closed it.
    for policy, joins in (
        ({"join_policy": "closed"}, {"acme/notes"}),
        ({"visibility": "public"}, {"acme/team", "acme/notes"}),
    ):
        resumed = TargetOrg({"team": {"owner_email": "carol", **policy}}, frozenset())
        lines_shown = shown(resumed).splitlines()
        assert {ln.split()[1] for ln in lines_shown if "self-join" in ln} == joins, policy


def test_a_bundle_travels_as_one_tar_and_unpacks_only_its_own_files(tmp_path: Path) -> None:
    """`pack` writes a bundle as one tar, which `unpack` reads back into the same bundle, its
    files 0600; so does a tar `tar -C <bundle> -cf` made, on macOS with its AppleDouble
    members. A member that is no file of a bundle (another name, a link, a path out of the
    directory) or one that appears twice refuses the tar."""
    import io
    import tarfile

    from server.cli.instance_bundle import pack, unpack

    w = BundleWriter(tmp_path / "b")
    sha = w.original(b"# Runbook\n")
    _finish(w, {"source": {"deployment_id": SOURCE}})
    written = Bundle.open(tmp_path / "b")
    packed = io.BytesIO()
    pack(tmp_path / "b", packed)
    by_tar = io.BytesIO()
    with tarfile.open(fileobj=by_tar, mode="w") as tar:
        tar.add(tmp_path / "b", arcname=".")  # ./, ./manifest.json, ./originals/, ...
    # macOS tar adds an AppleDouble member of each file's extended attributes, unwritten.
    by_mac_tar = io.BytesIO()
    with tarfile.open(fileobj=by_mac_tar, mode="w") as tar:
        for name in ("._.", "./._manifest.json", f"./{ORIGINALS}/._{sha}"):
            apple = tarfile.TarInfo(name)
            apple.size = 4
            tar.addfile(apple, io.BytesIO(b"\x00\x05\x16\x07"))
        tar.add(tmp_path / "b", arcname=".")
    for n, stream in enumerate((packed, by_tar, by_mac_tar)):
        stream.seek(0)
        unpack(stream, tmp_path / f"u{n}")
        got = Bundle.open(tmp_path / f"u{n}")
        assert got.digest == written.digest and got.original(sha) == b"# Runbook\n"
        assert stat.S_IMODE((tmp_path / f"u{n}" / "manifest.json").stat().st_mode) == 0o600

    def tarred(*members: tarfile.TarInfo) -> io.BytesIO:
        out = io.BytesIO()
        with tarfile.open(fileobj=out, mode="w") as tar:
            for m in members:
                tar.addfile(m, io.BytesIO(b"x" * m.size) if m.isfile() else None)
        out.seek(0)
        return out

    def file(name: str) -> tarfile.TarInfo:
        m = tarfile.TarInfo(name)
        m.size = 1
        return m

    link = tarfile.TarInfo("memories.jsonl.gz")
    link.type, link.linkname = tarfile.SYMTYPE, "/etc/passwd"
    for n, bad in enumerate(
        (file("../memories.jsonl.gz"), file("notes.txt"), file(f"{ORIGINALS}/ab12"), link)
    ):
        with pytest.raises(BundleError, match="is not a file of a bundle"):
            unpack(tarred(bad), tmp_path / f"bad{n}")
    with pytest.raises(BundleError, match="^manifest.json appears twice in the tar$"):
        unpack(tarred(file("manifest.json"), file("./manifest.json")), tmp_path / "twice")
    with pytest.raises(BundleError, match="not a readable tar"):
        unpack(io.BytesIO(b"not a tar"), tmp_path / "junk")
    # A sparse member carries a few bytes and declares the size its holes are written out to.
    sparse = io.BytesIO()
    with tarfile.open(fileobj=sparse, mode="w", format=tarfile.PAX_FORMAT) as tar:
        holes = tarfile.TarInfo("memories.jsonl.gz")
        holes.size = 3
        holes.pax_headers = {"GNU.sparse.map": "0,3", "GNU.sparse.realsize": str(10 << 20)}
        tar.addfile(holes, io.BytesIO(b"abc"))
    sparse.seek(0)
    with pytest.raises(BundleError, match="'memories.jsonl.gz' is a sparse file"):
        unpack(sparse, tmp_path / "sparse")
    assert not (tmp_path / "sparse" / "memories.jsonl.gz").exists()


async def test_the_plan_runs_off_the_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """The plan scans every section of the bundle and holds no await."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    planned_in: list[threading.Thread] = []

    def build_plan(*_: Any) -> Any:
        planned_in.append(threading.current_thread())
        return SimpleNamespace()

    async def load_target(ch: Any, orgs: list[str]) -> Any:
        return {}, {}

    async def check(*_: Any) -> None:
        pass

    monkeypatch.setattr(imp, "build_plan", build_plan)
    monkeypatch.setattr(imp, "load_target", load_target)
    monkeypatch.setattr(imp, "check", check)
    monkeypatch.setattr(imp, "plan_lines", lambda *_: [])
    bundle: Any = SimpleNamespace(manifest={"namespaces": {}}, arecords=lambda _: _aiter([]))
    await imp.plan_import(None, bundle, parse_map(None))
    assert planned_in and planned_in[0] is not threading.main_thread()


def test_a_bundle_holding_a_lone_surrogate_is_refused(tmp_path: Path) -> None:
    """No row, plan line or response holds a lone surrogate, which a JSON escape gives, or
    bytes no UTF-8 holds: a record or a manifest holding either refuses the bundle, and an
    escaped pair is its character."""
    bundle = Bundle(tmp_path, {"sections": {"memories": {"file": "memories.jsonl.gz"}}}, "")
    for lone in ("\\ud800", "\\uDC00"):
        with gzip.open(tmp_path / "memories.jsonl.gz", "wt") as fh:
            fh.write('{"k": "ok"}\n{"user_id": "' + lone + '"}\n')
        with pytest.raises(BundleError, match="^section 'memories' holds a record with a lone"):
            list(bundle.records("memories"))
    # Raw bytes no UTF-8 holds, a lone surrogate's among them, which `json.loads` of bytes
    # would pass.
    with gzip.open(tmp_path / "memories.jsonl.gz", "wb") as fb:
        fb.write(b'{"k": "ok"}\n{"user_id": "\xed\xa0\x80"}\n')
    with pytest.raises(BundleError, match="^section 'memories' holds a record that is not UTF-8$"):
        list(bundle.records("memories"))
    with gzip.open(tmp_path / "memories.jsonl.gz", "wt") as fh:
        fh.write('{"k": "\\ud83d\\ude00"}\n{"k": "\\uD83D\\uDE00"}\n')
    assert list(bundle.records("memories")) == [{"k": "\U0001f600"}] * 2
    # A manifest's, before any refusal quotes its version; and one that is not UTF-8.
    for manifest in (
        {"format": "loom-instance-bundle", "version": 1, "source": {"x": "\ud800"}},
        {"format": "loom-instance-bundle", "version": "\ud800"},
    ):
        (tmp_path / "manifest.json").write_text(json.dumps(manifest))
        with pytest.raises(
            BundleError, match="^the bundle's manifest.json holds a lone surrogate$"
        ):
            Bundle.open(tmp_path)
    (tmp_path / "manifest.json").write_bytes(json.dumps({"format": "x"}).encode("utf-16"))
    with pytest.raises(BundleError, match="^the bundle's manifest.json is not JSON: "):
        Bundle.open(tmp_path)


def test_a_record_past_its_bound_or_not_an_object_refuses_the_bundle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A record is read whole: one past the bound would be held whole in memory."""
    from server.cli import instance_bundle

    monkeypatch.setattr(instance_bundle, "_RECORD_MAX", 16)
    bundle = Bundle(tmp_path, {"sections": {"memories": {"file": "memories.jsonl.gz"}}}, "")
    for body, why in (
        ('{"k": "ok"}\n{"k": "past the bound"}\n', "holds a record past 16 bytes"),
        ('{"k": "ok"}\n[1, 2]\n', "holds a record that is not a JSON object"),
        ('{"k": "ok"}\n{"k": \n', "holds a record that is not a JSON object"),
    ):
        with gzip.open(tmp_path / "memories.jsonl.gz", "wt") as fh:
            fh.write(body)
        read: list[dict[str, Any]] = []
        with pytest.raises(BundleError, match=f"^section 'memories' {re.escape(why)}$"):
            read.extend(bundle.records("memories"))
        assert read == [{"k": "ok"}]
    # An export refuses what no import reads, naming the record and what settles it.
    then = "an import reads; shorten or delete it on the source and export again$"
    for i, (big, which) in enumerate(
        (
            ({"org": "a", "namespace": "n", "memory_key": "k", "v": "x"}, "a/n/k"),
            ({"v": "past the bound"}, "record 2"),
        )
    ):
        said = rf"^section 'memories': {which} holds \d+ bytes, past the 16 {then}"
        with (
            pytest.raises(TransferRefused, match=said),
            BundleWriter(tmp_path / f"out-{i}").section("memories") as sink,
        ):
            sink.write({"k": "ok"})
            sink.write(big)


async def test_the_plan_reads_every_section_before_any_write() -> None:
    """A record the reader refuses in a section only the apply uses stops the plan, not an
    apply that already wrote: the plan reads each section the check does not."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    read: list[str] = []
    refuse = ""

    async def arecords(name: str) -> AsyncIterator[dict[str, Any]]:
        read.append(name)
        if name == refuse:
            raise BundleError(f"section {name!r} holds a record that is not a JSON object")
        yield {}

    async def nothing(*_: Any) -> Any:
        return {}, {}

    plan = SimpleNamespace(problems=[], digest="d1")
    bundle = SimpleNamespace(manifest={"namespaces": {"a": ["n"]}}, arecords=arecords)
    with pytest.MonkeyPatch.context() as mp:
        for name, fake in (("load_target", nothing), ("check", nothing)):
            mp.setattr(imp, name, fake)
        mp.setattr(imp, "build_plan", lambda *_: plan)
        mp.setattr(imp, "plan_lines", lambda *_: [])
        await imp.plan_import(None, bundle, parse_map(None))
        assert set(read) == SECTIONS - {"memories", "documents"}
        refuse = "connected_accounts"  # read by the apply alone
        with pytest.raises(BundleError, match="'connected_accounts' holds a record"):
            await imp.plan_import(None, bundle, parse_map(None))


async def test_a_coroutine_reading_a_section_lets_the_event_loop_run(tmp_path: Path) -> None:
    with gzip.open(tmp_path / "memories.jsonl.gz", "wt") as fh:
        fh.writelines(json.dumps({"i": i}) + "\n" for i in range(20))
    bundle = Bundle(tmp_path, {"sections": {"memories": {"file": "memories.jsonl.gz"}}}, "")
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0)

    ticker = asyncio.create_task(tick())
    seen: list[tuple[int, int]] = []
    async for r in bundle.arecords("memories"):
        seen.append((r["i"], ticks))
        end = time.monotonic() + 0.02  # work on each record that holds the loop
        while time.monotonic() < end:
            pass
    ticker.cancel()
    assert [i for i, _ in seen] == list(range(20))
    # 400 ms of held loop, cut into slices of at most 50 ms: the ticker ran between them.
    assert len({t for _, t in seen}) >= 6


def test_an_email_subject_is_no_principal_or_end_user_key() -> None:
    from server.cli.instance_plan import is_email

    assert is_email("Bob@X") and is_email("bob@x")
    for s in ("sa:ci@x-1a2b3c", "SA:ci@x-1a2b3c", "user:bob@x", "Group:eng@x", "acme/user:bob@x"):
        assert not is_email(s), s


def test_a_subject_the_source_revoked_maps_onto_no_one() -> None:
    """A revocation names a token subject or an email by itself and an end user by its
    org's key. Mapping one onto a target subject is refused, and so is keeping an end user
    the source revoked without saying so: the target does not carry its revocation."""
    from server.cli.instance_plan import revoked_subject

    revoked = {"bob", "acme/user:42"}
    assert revoked_subject(revoked, "acme", "Bob") and revoked_subject(revoked, "acme", "user:42")
    assert not revoked_subject(revoked, "other", "user:42")  # another org's end user
    assert not revoked_subject(revoked, "acme", "user:7")
    rows = [_ns("acme", "team", "x")]
    subjects = {"x", "bob", "user:42"}
    target = TargetOrg({}, frozenset({"robert"}))
    rules = {"subjects": {"acme/x": "drop", "acme/bob": "robert", "acme/user:42": "user:99"}}
    p = _plan(rows, subjects=subjects, target=target, rules=rules, revoked=revoked)
    assert sorted(x.split(": ", 2)[2] for x in p.problems) == [
        "the source revoked 'bob'; mapping it gives its content to 'robert', whose access "
        "stays: drop it",
        "the source revoked 'user:42'; mapping it gives its content to 'user:99', whose "
        "access stays: keep or drop it",
    ], p.problems
    rules["subjects"] |= {"acme/bob": "drop"}
    del rules["subjects"]["acme/user:42"]
    p = _plan(rows, subjects=subjects, target=target, rules=rules, revoked=revoked)
    assert p.proposals == {"subjects": {"acme/user:42": "drop"}}, p.problems
    rules["subjects"]["acme/user:42"] = "keep"
    p = _plan(rows, subjects=subjects, target=target, rules=rules, revoked=revoked)
    assert p.problems == []
    assert [(s.subject, s.action, s.note) for s in p.subjects if s.subject == "user:42"] == [
        ("user:42", "keep", "revoked on the source: its grants stay behind")
    ]
    # An end user's id may hold an `@`: it is revoked, not an address.
    odd = {"subjects": {"acme/x": "drop", "acme/user:bob@x": "user:98"}}
    p = _plan(rows, subjects={"x", "user:bob@x"}, rules=odd, revoked={"acme/user:bob@x"})
    assert any("the source revoked 'user:bob@x'; mapping" in x for x in p.problems), p.problems


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_the_export_reads_the_revocation_of_every_subject_it_brings() -> None:
    """Each namespace's name and owner, each grant's subject, each end user of the rows,
    an end user's under its org, whether it wrote rows or only holds a grant, and each
    subject that verified or locked a row or wrote a policy or guide revision: one the
    source revoked outright reaches the bundle, a lapsed revocation and a subject the
    bundle does not bring do not. Case folds beyond ASCII, as the server's check does."""
    from server.cli.instance_export import REVOKED, _revocation_keys

    rows = [
        {"org": "acme", "namespace": "Alice", "owner_email": "alice"},
        {"org": "acme", "namespace": "team", "owner_email": "Owner"},
    ]
    grants = [
        {"org": "acme", "subject": "Bob"},
        {"org": "acme", "subject": "Ölaf@x"},
        {"org": "beta", "subject": "user:9"},  # an end user with a grant and no rows
    ]
    keys = _revocation_keys(rows, grants, {("acme", "U42"), ("acme", "7")}, {("acme", "Vera")})
    assert keys == [
        "acme/user:7",
        "acme/user:u42",
        "alice",
        "beta/user:9",
        "bob",
        "owner",
        "team",
        "vera",
        "ölaf@x",
    ]
    setup = [
        ddl("revoked_tokens"),
        "INSERT INTO loom.revoked_tokens (jti, expires_at, reason) VALUES "
        "('Bob', now() + 3600, 'op'), ('acme/user:7', now() + 3600, 'op'), "
        "('beta/user:9', now() + 3600, 'op'), ('ÖLAF@X', now() + 3600, 'op'), "
        "('owner', now() - 3600, 'lapsed'), ('carl', now() + 3600, 'op'), "
        "('\\0scim:Zed', now() + 3600, 'scim')",  # SCIM's key, its prefix stripped
    ]
    revoked = run(setup, REVOKED, {"lowered": [*keys, "zed"]})
    assert sorted(r["subject"] for r in revoked) == [
        "acme/user:7",
        "beta/user:9",
        "bob",
        "zed",
        "ölaf@x",
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_an_email_the_source_refuses_for_a_revocation_or_scim_is_revoked() -> None:
    """Single sign-on on the source refuses an address SCIM deactivated, and takes any
    other to the active account naming it as its contact; with none, it makes one unless
    a row naming it, deleted ones too, is revoked by its name or owner. An email the
    bundle names that it refuses so, in an org the bundle does not bring too, counts as
    revoked. A live account's contact does not, beside a deleted revoked row naming it
    too, nor an address SCIM keeps active or an owner's."""
    from server.auth.scim import user_id
    from server.cli import instance_export as exp

    setup = [
        ddl("namespaces"),
        "INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email, active) "
        "VALUES ('a', 'carol', 'carol', 'C@x', true), ('a', 'dan', 'dan', 'dan@x', true), "
        "('a', 'eve', 'eve', 'eve@x', false), ('b', 'notes', 'own@x', '', true), "
        "('b', 'team', 'bob', 'team@x', true), ('c', 'fay', 'fay', 'fay@x', false), "
        "('s', 'fay-s', 'fay-s', 'fay@x', true)",
        ddl("revoked_tokens"),
        "INSERT INTO loom.revoked_tokens (jti, expires_at) VALUES ('carol', now() + 3600), "
        "('eve', now() + 3600), ('bob', now() + 3600), ('notes', now() + 3600), "
        "('fay', now() + 3600)",
        ddl("scim_users"),
        f"INSERT INTO loom.scim_users (id, active, deleted) VALUES ('{user_id('P@x')}', 0, 1), "
        f"('{user_id('q@x')}', 1, 0)",
    ]

    class Local:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return run(setup, sql, params)

    keys = [
        *("b/user:9", "c@x", "dan@x", "eve@x", "fay@x", "notes", "own@x"),
        *("p@x", "q@x", "team@x"),
    ]
    assert await exp.revocations(Local(), keys) == [
        {"subject": "notes", "reason": ""},
        {"subject": "c@x", "reason": "the contact of a revoked row"},
        {"subject": "eve@x", "reason": "the contact of a revoked row"},
        {"subject": "p@x", "reason": "deactivated by SCIM"},
        {"subject": "team@x", "reason": "the contact of a revoked row"},
    ]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_an_email_signs_in_as_the_owner_of_an_active_row() -> None:
    """The target's sign-in map holds, by contact email, the owner each active row signs in
    as, as sign-in reads them, a namespace that is no account too: not a deleted account,
    whose link stays linked."""
    from server.cli.instance_import import SIGNS_IN

    setup = [
        ddl("namespaces"),
        "INSERT INTO loom.namespaces (org, namespace, owner_email, contact_email, active) "
        "VALUES ('t', 'alice', 'alice', 'A@x', true), ('t', 'alice2', 'alice2', 'a@x', false), "
        "('t', 'team', 'alice', 'a@x', true)",
        ddl("sso_links"),
        "INSERT INTO loom.sso_links (email, org, namespace, linked) VALUES ('a@x', 't', 'alice2', 1)",
    ]
    assert run(setup, SIGNS_IN, {}) == [{"email": "a@x", "org": "t", "holder": "alice"}] * 2


async def test_the_lists_a_statement_binds_fit_one_form_field_each(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A list parameter travels as one HTTP form field, which ClickHouse caps: the
    revocations, the held keys and the stored refusals are read in parts that each fit,
    every value asked for once, and their answers joined."""
    from types import SimpleNamespace

    from server.cli import instance_export as exp
    from server.cli import instance_import as imp
    from server.core.ch_params import fits

    parts: list[tuple[str, list[str]]] = []

    async def query_all(sql: str, params: dict[str, Any]) -> Any:
        if "keys" in params:  # a held-key read: its namespace, and a part of the keys
            parts.append(("keys", params["keys"]))
            key = params["keys"][0]
            return [{"agent": "a", "user_id": "-", "session_id": "-", "memory_key": key}]
        ((name, values),) = params.items()
        parts.append((name, values))
        first = values[0]
        return [
            {
                "subject": first,
                "id": first,
                "email": first,
                "namespace": "",
                "owner_email": "",
                "active": 1,
            }
        ]

    ch: Any = SimpleNamespace(query_all=query_all)
    many = [f"subject-{i:06d}" for i in range(20_000)]
    long_keys = [f"{i:03d}" + "k" * 3000 for i in range(100)]  # a key has no length cap
    ids = [str(uuid.uuid4()) for _ in range(5000)]
    emails = [f"person-{i:06d}@x" for i in range(10_000)]
    for name, values, read in (
        ("lowered", many, lambda: exp.revoked_among(ch, many)),
        ("keys", long_keys, lambda: imp._held_keys(ch, "o", "n", long_keys)),
        ("ids", ids, lambda: imp._stored(ch, ids)),
        ("emails", emails, lambda: exp.revocations(ch, emails)),
    ):
        parts.clear()
        got = await read()
        mine = [part for kind, part in parts if kind == name]
        assert len(mine) > 1 and all(fits(part) for _, part in parts), name
        assert [v for part in mine for v in part] == values, name
        if name != "emails":
            assert len(got) == len(mine)  # one answer per part, all kept


def test_a_row_no_export_writes_refuses_the_plan() -> None:
    """A bundle row the export would not have written, a deleted one, a code index's, a
    mirror's or a collection's, refuses the plan: its checksum proves only that the files
    are the export's. It is no landing, so it and the subjects only it names (`y`) get no
    decision and no proposal."""
    mirror = new_mirror_name()
    rows = [
        _ns("acme", "team", "x"),
        {**_ns("acme", "code", "x"), "kind": "code"},
        {**_ns("acme", "gone", "x"), "active": False},
        _ns("acme", mirror, "x"),
        _ns("acme", "col-shared", "x"),
    ]
    named = {r["namespace"]: {"grant": {"y"}} for r in rows} | {"team": {"grant": {"x"}}}
    rules = {"subjects": {"acme/x": "drop"}}
    p = _plan(rows, rules=rules, by_namespace={"acme": named})
    assert [x.split("'")[1] for x in p.problems] == [mirror, "code", "col-shared", "gone"]
    assert all(x.endswith("import the bundle the export wrote") for x in p.problems)
    assert [d.source for d in p.namespaces] == ["team"]
    assert [s.subject for s in p.subjects] == ["x"] and p.proposals == {}
    team = {"acme": {"team": named["team"]}}
    assert _plan(rows[:1], rules=rules, by_namespace=team).problems == []
    # A manifest that names a namespace its section lacks.
    ghost = plan(
        bundle="b1",
        source=SOURCE,
        rules=parse_map(rules),
        namespace_rows=rows[:1],
        selected={"acme": ["ghost", "team"]},
        subjects_by_namespace=team,
        revoked=set(),
        targets={"acme": EMPTY},
        signs_in={},
    )
    assert [x.split("'")[1] for x in ghost.problems] == ["ghost"]
    assert "the bundle holds no row for it" in ghost.problems[0]


def test_end_users_map_to_end_users_and_never_land_as_one() -> None:
    rows = [_ns("acme", "team", "x")]
    rules = {"subjects": {"acme/x": "drop", "acme/user:a": "user:c", "acme/user:b": "user:c"}}
    p = _plan(rows, subjects={"x", "user:a", "user:b"}, rules=rules)
    assert any("both land as 'user:c'" in s for s in p.problems)
    rules["subjects"]["acme/user:b"] = "user:d"  # an end user the target has not seen yet
    assert _plan(rows, subjects={"x", "user:a", "user:b"}, rules=rules).problems == []
    rules["subjects"]["acme/user:b"] = "x"
    target = TargetOrg({}, frozenset({"x"}))
    p = _plan(rows, subjects={"x", "user:a", "user:b"}, target=target, rules=rules)
    assert any("an end user maps to an end user" in s for s in p.problems)
    for nobody in ("user:-", "user:"):  # beside the rows with no user
        rules["subjects"]["acme/user:b"] = nobody
        p = _plan(rows, subjects={"x", "user:a", "user:b"}, rules=rules)
        assert any("an end user maps to an end user" in s for s in p.problems), nobody
    rules["subjects"] |= {"acme/user:b": "user:d", "acme/x": "user:9"}
    p = _plan(rows, subjects={"x", "user:a", "user:b"}, rules=rules)
    assert any("only an end user maps to an end user" in s for s in p.problems), p.problems


def test_a_namespace_anyone_could_join_asks_for_approval_in_a_shared_org() -> None:
    rows = [{**_ns("acme", "team", "x"), "visibility": "public"}, _ns("acme", "notes", "x")]
    rules = {"subjects": {"acme/x": "drop"}}
    alone = _plan(rows, subjects={"x"}, rules=rules)
    assert not any(d.approval for d in alone.namespaces)
    shared = TargetOrg({"theirs": {"kind": "memory"}}, frozenset())
    p = _plan(rows, subjects={"x"}, target=shared, rules=rules)
    assert {d.source: d.approval for d in p.namespaces} == {"team": True, "notes": False}
    # A merge lands in the target's own namespace: it never makes the org this import's.
    merged = TargetOrg(
        {"theirs": {"kind": "memory"}},
        frozenset(),
        merged=frozenset({("theirs", f"{SOURCE}/acme/old")}),
    )
    p = _plan(rows, subjects={"x", "user:7"}, target=merged, rules=rules)
    assert p.proposals["subjects"] == {"acme/user:7": "drop"}
    # A name this import landed counts as its own only while the row is the one it wrote.
    marks = frozenset({("notes", f"{SOURCE}/acme/notes")})
    for row, opens in (
        ({"kind": "memory", "created_at": datetime(2026, 1, 1)}, True),
        (LANDED, False),
    ):
        p = _plan(
            rows,
            subjects={"x"},
            target=TargetOrg({"notes": row}, frozenset(), landed=dict.fromkeys(marks, AT)),
            rules=rules,
        )
        assert {d.source: d.approval for d in p.namespaces}["team"] is opens
    # So is one this bundle does not bring, an account an earlier `--namespace` bundle
    # landed as a row: its audit row records the created_at it was written with.
    earlier = {("alice", f"{SOURCE}/acme/alice"): AT}
    elsewhere = TargetOrg({"alice": LANDED}, frozenset(), earlier)
    p = _plan(rows, subjects={"x"}, target=elsewhere, rules=rules)
    assert p.problems == [] and not any(d.approval for d in p.namespaces)


def test_the_digest_names_whether_sign_on_links_land() -> None:
    rows = [_account("acme", "alice", "a@x")]
    off, on = _plan(rows), _plan(rows, rules={"sso_same_issuer": True})
    assert off.problems == on.problems == [] and off.digest != on.digest


def test_an_org_name_is_free_but_must_name_an_org() -> None:
    rows = [_ns("acme", "team", "x")]
    drop = {"acme/x": "drop"}
    for target in ("Acme_Corp", "a/b"):
        rules = {"orgs": {"acme": target}, "subjects": drop}
        p = _plan(rows, subjects={"x"}, targets={target: EMPTY}, rules=rules)
        assert p.problems == [], p.problems
    # A target that names no org is refused by the map, by its entry, as a bundle's org is
    # when it opens.
    for target in ("*", "-"):
        with pytest.raises(MapError, match="^orgs.'acme': names an org no cell may hold"):
            parse_map({"orgs": {"acme": target}, "subjects": drop})
    # A source org's name may hold a `/` too: an earlier landing of it is still found.
    rows = [_ns("x/y", "team", "x")]
    landed = TargetOrg({"team": LANDED}, frozenset(), {("team", f"{SOURCE}/x/y/team"): AT})
    rules = {"orgs": {"x/y": "t"}, "subjects": {"x/y/x": "drop"}}
    p = _plan(rows, subjects={"x/y": {"x"}}, targets={"t": landed}, rules=rules)
    assert p.problems == [] and [d.action for d in p.namespaces] == ["create"], p.problems


def test_two_source_orgs_into_one_target_org() -> None:
    """A name two source orgs both bring to one target org refuses the plan, and each
    org's end users may be the other's people."""
    rows = [_ns("a", "team", "x"), _ns("b", "team", "x")]
    rules = {"orgs": {"a": "t", "b": "t"}, "subjects": {"a/x": "drop", "b/x": "drop"}}
    p = _plan(rows, subjects={"a": {"x", "user:7"}, "b": {"x"}}, targets={"t": EMPTY}, rules=rules)
    assert any("b: team and a/team both land on namespace 'team'" in x for x in p.problems)
    assert p.proposals["subjects"] == {"a/user:7": "drop"}


def test_an_email_another_account_signs_in_with_refuses_the_claim() -> None:
    rows = [_account("acme", "bob", "Bob@X")]
    p = _plan(rows, signs_in={"bob@x": [("zeta", "bob")]})
    assert p.proposals == {"subjects": {"acme/bob": "drop"}}  # another org: never mapped
    # Nor named: a transfer keeps the plan, and the org index names no other org.
    assert "an account of another org" in p.problems[0] and "zeta" not in p.problems[0]
    # Nothing proves robert's contact email: the proposal hands bob's content to no one.
    p = _plan(rows, signs_in={"bob@x": [("acme", "robert")]})
    assert p.proposals == {"subjects": {"acme/bob": "drop"}} and "'acme/robert'" in p.problems[0]


def test_a_resumed_run_plans_the_same_digest() -> None:
    rows = [_account("acme", "alice", "alice@x"), _ns("acme", "team", "alice")]
    subjects = {"alice", "user:7"}
    first = _plan(rows, subjects=subjects)
    assert first.problems == []
    marks = frozenset({("alice", f"{SOURCE}/acme/alice"), ("team", f"{SOURCE}/acme/team")})
    names = {"alice": LANDED, "team": LANDED}
    landed = TargetOrg(names, frozenset({"alice"}), landed=dict.fromkeys(marks, AT))
    again = _plan(rows, subjects=subjects, target=landed, signs_in={"alice@x": [("acme", "alice")]})
    assert again.problems == [] and again.digest == first.digest
    other = _plan(rows, subjects=subjects, target=TargetOrg(landed.namespaces, landed.subjects))
    assert other.problems  # the same names, not landed by this source
    # A run stopped between its audit row and the namespace row; someone took the name since.
    taken = TargetOrg(
        {**names, "team": {"kind": "memory", "created_at": datetime(2026, 1, 1)}},
        landed.subjects,
        landed=dict.fromkeys(marks, AT),
    )
    # Its row is no longer the import's, so the org serves others: its end users are asked.
    renamed = {
        "namespaces": {"acme/team": {"rename": "team-legacy"}},
        "subjects": {"acme/user:7": "drop"},
    }
    p = _plan(rows, subjects=subjects, target=taken, signs_in={"alice@x": [("acme", "alice")]})
    assert p.proposals == renamed
    deleted = TargetOrg(
        {**names, "team": {**LANDED, "active": False}},
        landed.subjects,
        landed=dict.fromkeys(marks, AT),
    )
    p = _plan(rows, subjects=subjects, target=deleted, signs_in={"alice@x": [("acme", "alice")]})
    assert p.proposals == renamed
    # Someone signed up as alice since, with her email: it signs in to their account now.
    signed_up = TargetOrg(
        {**names, "alice": {"kind": "memory", "created_at": datetime(2026, 1, 1)}},
        landed.subjects,
        landed=dict.fromkeys(marks, AT),
    )
    p = _plan(rows, subjects=subjects, target=signed_up, signs_in={"alice@x": [("acme", "alice")]})
    assert p.proposals == {"subjects": {"acme/alice": "drop", "acme/user:7": "drop"}}
    # The landing is still the import's, but under another handle than the map's now.
    moved = {"acme/alice": {"claim": "alice-2"}}
    p = _plan(
        rows,
        subjects=subjects,
        target=landed,
        signs_in={"alice@x": [("acme", "alice")]},
        rules={"subjects": moved},
    )
    assert any("already signs in as 'acme/alice'" in s for s in p.problems), p.problems
    # A finished landing is the target's now, whatever its owners did to the row.
    done = TargetOrg(taken.namespaces, landed.subjects, landed=dict.fromkeys(marks, AT), done=marks)
    p = _plan(rows, subjects=subjects, target=done, signs_in={"alice@x": [("acme", "alice")]})
    assert p.problems == []
    assert _plan(rows, subjects=subjects, bundle="b2").digest != first.digest


def test_names_and_flags_the_map_refuses() -> None:
    p = _plan(
        [_ns("acme", "team", "x"), _ns("acme", "notes", "x")],
        subjects={"x"},
        rules={
            "namespaces": {"acme/team": {"merge": "t"}, "acme/notes": {"rename": "col-notes"}},
            "subjects": {"acme/x": "drop"},
        },
    )
    assert any("no memory namespace 't'" in s for s in p.problems)
    assert any("'col-notes' is a reserved name" in s for s in p.problems)
    with pytest.raises(MapError, match="namespaces.'acme/team'"):
        parse_map({"namespaces": {"acme/team": {"rename": "a", "merge": "b"}}})
    with pytest.raises(MapError, match="unknown map keys"):
        parse_map({"namespace": {}})
    with pytest.raises(MapError, match="sso_same_issuer: expected true or false"):
        parse_map({"sso_same_issuer": "false"})
    with pytest.raises(MapError, match="grants: expected true or false"):
        parse_map({"namespaces": {"acme/team": {"merge": "t", "grants": "no"}}})
    # A name the map gives is a name: empty or null names nothing.
    for entry, where in (
        ({"namespaces": {"acme/team": {"merge": ""}}}, "namespaces.'acme/team'.merge"),
        ({"namespaces": {"acme/team": {"rename": None}}}, "namespaces.'acme/team'.rename"),
        ({"subjects": {"acme/x": {"claim": None}}}, "subjects.'acme/x'.claim"),
    ):
        with pytest.raises(MapError, match=f"{re.escape(where)}: expected a name"):
            parse_map(entry)


async def test_a_resumed_run_leaves_a_guide_the_target_holds() -> None:
    """A guide's highest revision is the guide: where the namespace holds any revision,
    say one its owner saved after an earlier run wrote the row, the run writes none, so
    that one stays current. Per-type settings, policies and identity decisions skip only
    the keys it holds; a decision's principals land mapped and case-folded."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    held: dict[str, list[str]] = {}
    inserted: dict[str, list[Any]] = {}

    async def query_all(sql: str, params: dict[str, Any]) -> Any:
        return [{"k": k} for k in held[sql.split("FROM loom.", 1)[1].split()[0]]]

    async def insert(table: str, rows: list[Any], **_: Any) -> None:
        inserted[table.removeprefix("loom.")] = rows

    src = {"org": "s", "namespace": "n"}
    records = {
        "namespace_types": [{**src, "memory_type": "fact"}],
        "namespace_policies": [{**src, "policy_id": p, "created_by": ""} for p in ("p1", "p2")],
        "namespace_guides": [{**src, "revision": r, "updated_by": ""} for r in (1, 2, 3)],
        "entity_decisions": [
            {**src, "decision_id": "d1", "actor": "human:ana", "revoked_by": "human:gone"},
            {**src, "decision_id": "d2", "actor": "human:ana", "revoked_by": ""},
        ],
    }
    mapped = {"ana": "Ana@Target.test"}  # `gone` maps to no one
    run: Any = SimpleNamespace(
        ch=SimpleNamespace(query_all=query_all, insert=insert),
        bundle=SimpleNamespace(records=lambda t: iter(records[t])),
        types={t: dict.fromkeys(rows[0], "String") for t, rows in records.items()},
        subject=lambda org, s: mapped.get(s, s if s != "gone" else None),
        count=lambda *_: None,
    )
    d = NsDecision("s", "n", "t", "team", "create")
    held.update(
        namespace_types=[],
        namespace_policies=["p1"],
        namespace_guides=["1"],
        entity_decisions=["d2"],
    )
    await imp._carry(run, d)
    decisions = inserted.pop("entity_decisions")
    assert [(r["decision_id"], r["actor"], r["revoked_by"]) for r in decisions] == [
        ("d1", "human:ana@target.test", "")
    ]
    assert {
        t: [r.get("policy_id", r.get("memory_type")) for r in v] for t, v in inserted.items()
    } == {
        "namespace_types": ["fact"],
        "namespace_policies": ["p2"],
    }
    inserted.clear()
    held.update(
        namespace_types=["fact"],
        namespace_policies=["p1", "p2"],
        namespace_guides=[],
        entity_decisions=["d1", "d2"],
    )
    await imp._carry(run, d)
    assert {t: [r["revision"] for r in v] for t, v in inserted.items()} == {
        "namespace_guides": [1, 2, 3]
    }


async def test_a_run_reads_a_tables_column_types_once() -> None:
    """The typed insert reads a table's columns once a run, and gives each row the columns
    the table has, a DateTime read back from its ISO text."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    reads: list[str] = []

    async def query_all(sql: str, params: dict[str, Any]) -> Any:
        reads.append(params["t"])
        return [{"name": "org", "type": "String"}, {"name": "at", "type": "DateTime64(3)"}]

    run: Any = SimpleNamespace(ch=SimpleNamespace(query_all=query_all), types={})
    row = {"org": "o", "at": "2026-01-01T00:00:00", "gone": 1}
    for _ in range(2):
        assert await imp._typed(run, "t1", [row]) == [{"org": "o", "at": datetime(2026, 1, 1)}]
    assert reads == ["t1"]


def test_a_single_sign_on_account_keeps_a_handle_of_its_form() -> None:
    """With no password, a single sign-on account's row stays an account only under a
    name of the form single sign-on gives a person: a handle the target holds is replaced
    by one of that form, a refused proposal yields another, and a handle of another form
    is refused with one proposed. A password account takes no handle of single sign-on's
    prefix, even one whose own name has it. Each proposal is a namespace name, never the
    refused name nor another's proposal."""
    from server.cli.instance_plan import legacy_name
    from server.core.naming import (
        SSO_NAMESPACE_PREFIX,
        is_sso_namespace_name,
        validate_namespace_name,
    )

    name = "u-alice-1a2b3c4d"
    for h in (name, f"{name}-2", f"u-{'a' * 40}-1a2b3c4d-deadbeef"):
        assert is_sso_namespace_name(legacy_name(h, account="sso")), h
    sso_name = legacy_name(name, account="sso")
    assert legacy_name(sso_name, account="sso") != sso_name
    # JIT keeps any letter in a handle; the proposal is one a namespace name takes.
    jit = "u-émile-1a2b3c4d"
    jit_claim = legacy_name(jit, account="sso")
    assert is_sso_namespace_name(jit_claim) and validate_namespace_name(jit_claim) == jit_claim
    jit_rows = [{**_account("acme", jit, "émile@x"), "password_hash": ""}]
    jit_held = TargetOrg({jit: {"kind": "memory"}}, frozenset())
    sso: dict[str, Any] = {"sso_same_issuer": True}
    first = _plan(jit_rows, target=jit_held, rules=sso)
    assert first.proposals == {"subjects": {f"acme/{jit}": {"claim": jit_claim}}}
    assert _plan(jit_rows, target=jit_held, rules=sso | first.proposals).problems == []
    assert legacy_name("bob") == legacy_name("bob", account="claim") == "bob-legacy"
    assert legacy_name("u-bob") == "u-bob-legacy"  # a namespace may have the prefix
    # A doubled prefix, a bare one, names that differ by the prefix or past the limit,
    # and a proposal at the limit, itself taken.
    names = ["team", "u-team", "u-u-team", "u-", "u--x", "a" * 128, "a" * 127 + "b"]
    names.append(legacy_name("a" * 121))
    for account in ("", "claim"):
        proposed = [legacy_name(n, account=account) for n in names]
        assert len(set(names + proposed)) == 2 * len(names), proposed
        for p in proposed:
            assert validate_namespace_name(p) == p
            assert not (account and p.startswith(SSO_NAMESPACE_PREFIX)), p
    rows = [{**_account("acme", name, "alice@x"), "password_hash": ""}]
    target = TargetOrg({name: {"kind": "memory"}}, frozenset())
    refused = _plan(rows, target=target, rules={"sso_same_issuer": True})
    proposals = {"subjects": {f"acme/{name}": {"claim": sso_name}}}
    assert refused.proposals == proposals
    ok = _plan(rows, target=target, rules={"sso_same_issuer": True, **proposals})
    assert ok.problems == []
    assert [(d.target, d.account) for d in ok.namespaces] == [(sso_name, "sso")]
    other = {"subjects": {f"acme/{name}": {"claim": f"{name}-legacy"}}}
    wrong = _plan(rows, target=target, rules={"sso_same_issuer": True, **other})
    assert wrong.problems == [
        f"acme: subjects.acme/{name}: '{name}-legacy' is not a handle for this kind of account"
    ]
    assert wrong.proposals == proposals
    # A password account named with the prefix twice: its taken name, which the proposal
    # settles, and a map's prefixed handle.
    bob = [_account("acme", "u-u-bob", "bob@x")]
    held = TargetOrg({"u-u-bob": {"kind": "memory"}}, frozenset())
    taken = _plan(bob, target=held)
    claim = legacy_name("u-u-bob", account="claim")
    assert taken.proposals == {"subjects": {"acme/u-u-bob": {"claim": claim}}}
    assert _plan(bob, target=held, rules=taken.proposals).problems == []
    prefixed = _plan(bob, rules={"subjects": {"acme/u-u-bob": {"claim": "u-bob-2"}}})
    assert prefixed.problems == [
        "acme: subjects.acme/u-u-bob: 'u-bob-2' is not a handle for this kind of account"
    ]
    assert prefixed.proposals == taken.proposals


def test_an_accounts_namespace_follows_its_subjects_entry() -> None:
    """A claimed or dropped account's namespace goes with it: a namespaces entry for it
    refuses the plan. A mapped one is no longer an account, so its entry decides."""
    rows = [_account("acme", "alice", "alice@x")]
    entry = {"acme/alice": {"rename": "notes"}}
    problem = "acme: namespaces.acme/alice: an account's namespace follows its subjects entry"
    for rule in (None, "drop", {"claim": "al"}):
        subjects = {"subjects": {"acme/alice": rule}} if rule else {}
        assert problem in _plan(rows, rules={"namespaces": entry, **subjects}).problems, rule
    rules = {"namespaces": entry, "subjects": {"acme/alice": "al"}}
    mapped = _plan(rows, target=TargetOrg({}, frozenset({"al"})), rules=rules)
    assert problem not in mapped.problems
    assert [(d.source, d.target, d.action) for d in mapped.namespaces] == [
        ("alice", "notes", "create")
    ]


def test_one_namespace_brings_the_accounts_its_grants_name() -> None:
    rows = [
        _account("acme", "alice", "a@x"),
        _account("acme", "bob", "b@x"),
        _account("acme", "carol", "c@x"),
        _ns("acme", "team", "alice"),
        _ns("acme", "acl-reviews", "alice"),  # only a mirror's own form is reserved
        _ns("acme", new_mirror_name(), "alice"),
        _ns("acme", "col-shared", "alice"),
    ]
    grants = [{"org": "acme", "namespace": "team", "subject": "bob"}]
    assert select_namespaces(rows, grants, ["team"]) == {"acme": ["alice", "bob", "team"]}
    assert select_namespaces(rows, grants, None) == {
        "acme": ["acl-reviews", "alice", "bob", "carol", "team"]
    }
    # A grant to an email brings the account whose contact it is.
    by_email = [{"org": "acme", "namespace": "team", "subject": "C@x"}]
    assert select_namespaces(rows, by_email, ["team"]) == {"acme": ["alice", "carol", "team"]}
    # A grant or owner in another case of an account's ASCII letters brings the account.
    upper = [{"org": "acme", "namespace": "notes", "subject": "BOB"}]
    owned = [*rows, _ns("acme", "notes", "ALICE")]
    assert select_namespaces(owned, upper, ["notes"]) == {"acme": ["alice", "bob", "notes"]}
    # A subject the gate folds onto no account brings none: it folds ASCII letters only.
    kelvin = [{"org": "acme", "namespace": "team", "subject": "\u212aATE"}]
    kate = [*rows, _account("acme", "kate", "k@x")]
    assert select_namespaces(kate, kelvin, ["team"]) == {"acme": ["alice", "team"]}
    # An owner stored as an account with a non-ASCII capital spells it: the account's tie.
    emile = [*rows, _account("acme", "Émile", "e@x"), _ns("acme", "notes", "Émile")]
    assert select_namespaces(emile, [], ["notes"]) == {"acme": ["notes", "Émile"]}


def test_an_account_the_source_revoked_lands_with_no_email_to_check() -> None:
    """Its email never lands, so another account signing in with it is no collision; its
    content may still move, but never onto a target account by a mapping."""
    rows = [_account("acme", "carol", "c@x")]
    p = _plan(rows, signs_in={"c@x": [("acme", "carla")]}, revoked={"carol"})
    assert p.problems == []
    assert [s.note for s in p.subjects] == ["revoked on the source: lands with no way to sign in"]
    mapped = _plan(
        rows,
        target=TargetOrg({}, frozenset({"carla"})),
        rules={"subjects": {"acme/carol": "carla"}},
        revoked={"carol"},
    )
    assert any("the source revoked 'carol'" in s for s in mapped.problems)
    # No one signs in by its contact email on the source; with it not landing, a grant to
    # it would admit whoever proves it on the target. The bundle lists it as revoked
    # (`instance_export.revocations`); any other address is an email grant.
    gone = {"carol", "c@x"}
    p = _plan(rows, subjects={"C@x", "carol@y"}, revoked=gone)
    assert {s.subject: (s.action, s.note) for s in p.subjects if "@" in s.subject} == {
        "C@x": ("drop", "the source refuses sign-in by it"),
        "carol@y": ("keep", "email"),
    }
    mapped = _plan(
        rows,
        subjects={"c@x"},
        target=TargetOrg({}, frozenset({"carla"})),
        rules={"subjects": {"acme/c@x": "carla"}},
        revoked=gone,
    )
    assert any("the source refuses sign-in by 'c@x'; mapping" in s for s in mapped.problems)
    kept = _plan(rows, subjects={"c@x"}, rules={"subjects": {"acme/c@x": "keep"}}, revoked=gone)
    assert any("refuses sign-in by 'c@x' (revoked" in s for s in kept.problems), kept.problems


def test_an_account_revoked_since_an_earlier_landing_is_revoked_on_the_target_first() -> None:
    """An earlier bundle landed it as one that signs in: a later plan says so until the
    target revokes it, whose revocation also ends what it signed in to since."""
    rows = [_account("acme", "carol", "c@x")]
    marks = dict.fromkeys([("carol", f"{SOURCE}/acme/carol")], AT)
    claimable = {"carol": {**LANDED, "password_hash": True}}
    target = TargetOrg(claimable, frozenset({"carol"}), landed=marks)
    p = _plan(rows, target=target, signs_in={"c@x": [("acme", "carol")]}, revoked={"carol"})
    assert any("revoke-token --subject carol" in s for s in p.problems), p.problems
    # Dropped now, or claimed under another handle: the earlier landing still signs in.
    for rule in ("drop", {"claim": "carol-2"}):
        p = _plan(rows, target=target, revoked={"carol"}, rules={"subjects": {"acme/carol": rule}})
        assert any("still signs in" in s for s in p.problems), (rule, p.problems)
    mapped = TargetOrg(claimable, frozenset({"carol", "carla"}), landed=marks)
    p = _plan(rows, target=mapped, revoked={"carol"}, rules={"subjects": {"acme/carol": "carla"}})
    assert any("still signs in" in s for s in p.problems), p.problems
    # A finished landing the target's owners deleted signs nobody in.
    gone = {"carol": {**LANDED, "password_hash": True, "active": False}}
    deleted = TargetOrg(gone, frozenset({"carol"}), landed=marks, done=frozenset(marks))
    assert _plan(rows, target=deleted, revoked={"carol"}).problems == []
    revoked = TargetOrg(claimable, frozenset({"carol"}), landed=marks, revoked=frozenset({"carol"}))
    assert _plan(rows, target=revoked, revoked={"carol"}).problems == []
    # A run resumed on a landing of the revoked account: it signs nobody in.
    resumed = TargetOrg({"carol": LANDED}, frozenset({"carol"}), landed=marks)
    assert _plan(rows, target=resumed, revoked={"carol"}).problems == []


def test_a_merge_refuses_what_the_source_refuses_as_the_guard_does() -> None:
    d = NsDecision("acme", "notes", "acme", "team", "merge")
    patterns = [
        {"org": "acme", "namespace": "*", "pattern": r"tok-\d{4}", "pattern_type": "regex"},
        {"org": "*", "namespace": "*", "pattern": "SECRET", "pattern_type": "substring"},
        {"org": "acme", "namespace": "vault", "pattern": "deploys", "pattern_type": "substring"},
        {"org": "other", "namespace": "*", "pattern": "x", "pattern_type": "substring"},
    ]
    held = merge_patterns([{**b, "pattern_id": str(uuid.uuid4())} for b in patterns], d)
    assert len(held) == 2  # its org's and the deployment's; not another namespace's
    assert match_value(held, '"the tok-1234 key"') and match_value(held, '"a SECRET"')
    assert match_value(held, '"a secret on deploys, tok-12"') is None


def test_two_accounts_of_the_bundle_never_land_with_one_email() -> None:
    """Single sign-on refuses an email two accounts hold, in any org."""
    rows = [_account("a", "alice", "Alice@X"), _account("b", "alice", "alice@x")]
    rules: dict[str, Any] = {
        "orgs": {"a": "t", "b": "t"},
        "subjects": {"b/alice": {"claim": "alice-b"}},
    }
    p = _plan(rows, targets={"t": EMPTY}, rules=rules, subjects={})
    assert any("its email is also 'a/alice''s" in s for s in p.problems)
    assert p.proposals == {"subjects": {"b/alice": "drop"}}
    rules["subjects"]["b/alice"] = "drop"
    assert _plan(rows, targets={"t": EMPTY}, rules=rules, subjects={}).problems == []


def test_the_map_names_only_what_the_bundle_holds_and_whom_a_namespace_can_name() -> None:
    rows = [_account("acme", "alice", "a@x"), _ns("acme", "team", "alice")]
    target = TargetOrg({}, frozenset({"group:eng", "everyone", "carla", "user:9"}))
    typo = _plan(rows, target=target, rules={"namespaces": {"acme/teem": "skip"}})
    assert typo.problems == ["namespaces.acme/teem: names nothing in this bundle"]
    # A namespace is no subject: its entry belongs under namespaces.
    wrong = _plan(rows, target=target, rules={"subjects": {"acme/team": "skip"}})
    assert wrong.problems == ["subjects.acme/team: names nothing in this bundle"]
    for rules, named in (
        ({"subjects": {"acme/alice": "group:eng"}}, "group:eng"),  # an account onto one
        ({"subjects": {"acme/alice": "user:9"}}, "user:9"),  # nor onto an end user
        ({"subjects": {"acme/bob@x": "everyone"}}, "everyone"),
    ):
        p = _plan(rows, subjects={"bob@x"}, target=target, rules=rules)
        assert len(p.problems) == 1 and repr(named) in p.problems[0], p.problems
    fine = {"subjects": {"acme/bob@x": "carla"}}
    assert _plan(rows, subjects={"bob@x"}, target=target, rules=fine).problems == []


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_a_map_names_only_a_live_account_or_owner_of_the_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A deleted account signs no one in, whatever grants and namespaces it keeps, nor
    does a subject the target revoked outright, an address SCIM deactivated or one whose
    account the target revoked, and a deleted namespace's owner is no one by it: none is
    a subject of the target org a map may name. A live grant's subject is. Each target
    org names only its own. Of the accounts earlier imports landed, the revoked ones are
    read for the plan to check."""
    from server.auth.scim import user_id
    from server.cli import instance_import as imp
    from tests.unit.clickhouse_local import KeptCH

    ch = KeptCH(
        tmp_path,
        ddl("namespaces"),
        ddl("namespace_grants"),
        ddl("audit_log"),
        ddl("revoked_tokens"),
        ddl("scim_users"),
    )
    await ch.execute(
        "INSERT INTO loom.revoked_tokens (jti, expires_at) VALUES ('Mallory', now() + 3600), "
        "('cy', now() + 3600), ('wes', now() + 3600)"
    )
    await ch.execute(f"INSERT INTO loom.scim_users (id, active) VALUES ('{user_id('dan@x')}', 0)")
    landed = {n: {"source": f"s/o/{n}", "created_at": "2026-01-01"} for n in ("cy", "alice")}
    await ch.execute(
        "INSERT INTO loom.audit_log (event_type, org, namespace, subject) VALUES "
        + ", ".join(
            f"('instance.import', 't', '{n}', '{json.dumps(s)}')" for n, s in landed.items()
        )
        # A merge into the target's own namespace lands no account: mallory is not landed.
        + """, ('instance.import.merge', 't', 'mallory', '{"source": "s/o/m"}')"""
    )
    await ch.execute(
        "INSERT INTO loom.namespaces (org, namespace, kind, active, owner_email, "
        "password_hash, contact_email) VALUES ('t', 'cy', 'memory', 1, 'cy', 'h', 'cy@x')"
    )
    await ch.execute(
        "INSERT INTO loom.namespaces (org, namespace, kind, active, owner_email, "
        "password_hash) VALUES ('t', 'alice', 'memory', 1, 'alice', 'h'), "
        "('t', 'mallory', 'memory', 1, 'mallory', 'h'), "
        "('t', 'shared', 'memory', 1, 'MALLORY', ''), "
        "('t', 'bob', 'memory', 0, 'bob', 'h'), ('t', 'team', 'memory', 1, 'dave', ''), "
        "('t', 'old', 'memory', 0, 'carol', ''), ('t', 'proj', 'memory', 1, 'bob', ''), "
        "('t', 'Émile', 'memory', 0, 'Émile', 'h'), "  # deleted, however its row spells it
        "('u', 'zed', 'memory', 1, 'zed', 'h')"
    )
    await ch.execute(
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, version) "
        "VALUES ('t', 'team', 'bob', 'viewer', 'active', 1), "
        "('t', 'team', 'Bob', 'viewer', 'active', 1), "  # the gate folds it onto bob
        "('t', 'team', 'émile', 'viewer', 'active', 1), "  # the gate admits Émile by it
        "('t', 'Émile', 'Émile', 'admin', 'active', 1), "  # and by its own tie
        "('t', 'team', 'eve@x', 'viewer', 'active', 1), "
        "('t', 'team', 'dan@x', 'viewer', 'active', 1), "  # SCIM deactivated, no account
        "('t', 'team', 'cy@x', 'viewer', 'active', 1), "  # the contact of a revoked account
        "('u', 'docs', 'yan', 'viewer', 'active', 1), ('u', 'docs', 'wes', 'viewer', 'active', 1)"
    )

    async def stream_rows(ch: Any, sql: str, params: Any, **_: Any) -> Any:
        for r in await ch.query_all(sql, params):
            yield r

    monkeypatch.setattr(imp, "stream_rows", stream_rows)
    targets, _ = await imp.load_target(ch, ["t", "u"])
    assert targets["t"].subjects == {"alice", "dave", "eve@x"}
    assert targets["u"].subjects == {"zed", "yan"}
    assert targets["t"].revoked == targets["u"].revoked == {"cy"}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_target_rows_carry_the_join_policy_a_resume_narrows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The dry run reads each target row's join policy from the table, as the resume
    narrows it (`takes_approval`): an inherited public row is open; one that requires
    approval, or that its admins closed, is not."""
    from server.cli import instance_import as imp
    from server.identity.domain.join_policy import OPEN, effective_join_policy
    from tests.unit.clickhouse_local import KeptCH

    tables = ("namespaces", "namespace_grants", "audit_log", "revoked_tokens", "scim_users")
    ch = KeptCH(tmp_path, *(ddl(t) for t in tables))
    await ch.execute(
        "INSERT INTO loom.namespaces (org, namespace, kind, active, owner_email, visibility, "
        "requires_approval, join_policy) VALUES "
        "('t', 'pub', 'memory', 1, 'dave', 'public', 0, 'inherit'), "
        "('t', 'gated', 'memory', 1, 'dave', 'public', 1, 'inherit'), "
        "('t', 'shut', 'memory', 1, 'dave', 'public', 0, 'closed')"
    )

    async def stream_rows(ch: Any, sql: str, params: Any, **_: Any) -> Any:
        for r in await ch.query_all(sql, params):
            yield r

    monkeypatch.setattr(imp, "stream_rows", stream_rows)
    targets, _ = await imp.load_target(ch, ["t"])
    held = targets["t"].namespaces
    assert {n: effective_join_policy(dict(row)) for n, row in held.items()} == {
        "pub": OPEN,
        "gated": "approval",
        "shut": "closed",
    }


async def test_a_resume_counts_what_the_postgres_authority_holds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Under the Postgres authority a head committed since its last publication is in the
    authority only, deleted ones too: a resumed import counts them as written."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core import pg
    from server.knowledge.store import pg_documents
    from server.memory.store import pg_memory

    heads = [(("-", "-", "-", "k3"), True)]  # a definition, in the authority only
    heads += [(("a", "-", "-", f"k{i}"), False) for i in range(3)]  # in key order

    async def held_in(
        org: str, ns: str, *, keys: list[str], after: Any = None, limit: int = 5000
    ) -> Any:
        return [h for h in heads if (after is None or h[0] > after) and h[0][3] in keys][:limit]

    async def query_all(sql: str, params: Any) -> list[dict[str, Any]]:
        return [
            {
                "agent": agent,
                "user_id": "-",
                "session_id": "-",
                "memory_key": key,
                "memory_type": kind,
                "source_uri": uri,
            }
            for agent, key, uri, kind in (
                ("a", "k-ch", "ch.md", "fact"),
                ("a", "k1", "held.md", "fact"),
                ("-", "k-def", "def.md", "definition"),
            )
            if key in params.get("keys", [key]) and uri == params.get("uri", uri)
        ]

    async def document_heads(
        org: str, ns: str, uris: list[str], *, columns: tuple[str, ...]
    ) -> dict[str, Any]:
        return {u: object() for u in uris if u == "pg-only.md"}

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_memory, "held_in", held_in)
    monkeypatch.setattr(imp, "PG_PAGE", 2)  # a full page reads on; a short one is the last
    monkeypatch.setattr(pg_documents, "heads", document_heads)
    ch: Any = SimpleNamespace(query_all=query_all)
    every = ["k-ch", "k-def", "k0", "k1", "k2", "k3", "k-none"]
    held = await imp._held_keys(ch, "o", "n", keys=every)
    assert {k[3] for k in held} == {"k-ch", "k-def", "k0", "k1", "k2", "k3"}
    assert {k[3] for k, definition in held.items() if definition} == {"k-def", "k3"}
    assert {k[3] for k in await imp._held_keys(ch, "o", "n", keys=["k1"])} == {"k1"}
    held = [u for u in ("held.md", "pg-only.md", "new.md") if await imp._held_uri(ch, "o", "n", u)]
    assert held == ["held.md", "pg-only.md"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_export_refuses_before_it_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An erasure of a selected org that has not completed, an org or a namespace that
    selects nothing, and under the Postgres authority a namespace whose document
    publications are owed each refuse the export before it writes a bundle; an export that
    fails after its first section, or that an erasure appearing while it read refuses at
    its end, however early it was stamped, leaves `--out` empty. Every read is
    sequentially consistent."""
    from server.cli import instance_export as exp
    from server.core import pg
    from server.core.ch import sequential_reads, sequential_reads_active
    from server.knowledge.store import pg_documents

    # A literal id: clickhouse-local runs the setup again for every query. Each is
    # stamped an hour ago, before the export starts.
    def erasure(org: str, status: str) -> str:
        return (
            "INSERT INTO loom.erasure_requests (id, org, scope_type, status, requested_at, "
            f"version) VALUES ('{uuid.uuid4()}', '{org}', 'org', '{status}', now() - 3600, 1)"
        )

    setup = [
        ddl("erasure_requests"),
        erasure("held", "queued"),
        erasure("held", "failed"),
        erasure("acme", "completed"),
        ddl("storage_authority"),
        "INSERT INTO loom.storage_authority (authority, epoch, deployment_id) "
        "VALUES ('clickhouse', 1, 'src')",
        ddl("namespaces"),
        "INSERT INTO loom.namespaces (org, namespace, owner_email) VALUES ('acme', 'team', 'al')",
        ddl("namespace_grants"),
    ]

    class Local:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            assert sequential_reads_active()
            return run(setup, sql, params)

        async def query_one(self, sql: str, params: Any = None) -> Any:
            assert sequential_reads_active()
            return next(iter(run(setup, sql, params)), None)

    async def stream_rows(ch: Any, sql: str, params: Any, **_: Any) -> Any:
        assert sequential_reads_active()
        for r in run(setup, sql, params):
            yield r

    async def unpublished(org: str, ns: str) -> tuple[int, int]:
        return 2, 1

    monkeypatch.setattr(exp, "stream_rows", stream_rows)
    out = tmp_path / "bundle"
    with pytest.raises(TransferRefused, match="erasures that have not completed") as refused:
        await exp.export(Local(), orgs=["held", "acme"], namespaces=None, out=out)
    assert "queued" in str(refused.value) and "failed" in str(refused.value)
    assert "acme" not in str(refused.value)  # its erasure completed
    with pytest.raises(TransferRefused, match="no memory namespace to export: ghost$"):
        await exp.export(Local(), orgs=["acme", "ghost"], namespaces=None, out=out)
    with pytest.raises(TransferRefused, match="no memory namespace to export: nope$"):
        await exp.export(Local(), orgs=["acme"], namespaces=["team", "nope"], out=out)
    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "unpublished", unpublished)
    owed = r"document publications have not finished: acme/team \(2 owed, 1 parked\)"
    with pytest.raises(TransferRefused, match=owed):
        await exp.export(Local(), orgs=["acme"], namespaces=None, out=out)
    assert not out.exists()
    # A write the Postgres authority holds is not in the bundle: refused until decided.
    from server.memory.store import pg_held

    async def published(org: str, ns: str) -> tuple[int, int]:
        return 0, 0

    async def undecided(org: str, ns: str) -> int:
        return 3

    monkeypatch.setattr(pg_documents, "unpublished", published)
    monkeypatch.setattr(pg_held, "undecided", undecided)
    with pytest.raises(
        TransferRefused, match=r"held writes wait for their verdict: acme/team \(3\)"
    ):
        await exp.export(Local(), orgs=["acme"], namespaces=None, out=out)
    assert not out.exists()
    monkeypatch.setattr(pg, "enabled", lambda: False)

    # A failure after the first section removes what the export wrote, password hashes
    # included.
    async def cut_off(*_: Any) -> Any:
        assert (out / "namespaces.jsonl.gz").exists()
        raise RuntimeError("cut off")

    monkeypatch.setattr(exp, "_identity_sections", cut_off)
    with pytest.raises(RuntimeError, match="cut off"):
        await exp.export(Local(), orgs=["acme"], namespaces=None, out=out)
    assert list(out.iterdir()) == []
    # An erasure that appears while the export reads refuses it at its end, which removes
    # the bundle: it may hold what the erasure deletes. One seen before it read does not.
    with sequential_reads():
        seen = await exp.refuse_unfinished_erasures(Local(), ["acme"])
        assert len(seen) == 1
        await exp.refuse_new_erasures(Local(), ["acme"], seen)

    async def no_writers(*_: Any) -> Any:
        return set()

    async def no_users(*_: Any) -> Any:
        return set(), set()

    async def nothing(*_: Any) -> Any:
        return []

    async def erased_meanwhile(*_: Any) -> Any:  # during the export's last read
        setup.append(erasure("acme", "completed"))  # stamped before the export started
        return {}

    for name, fake in (
        ("_identity_sections", no_writers),
        ("_memories", no_users),
        ("_documents", nothing),
        ("_deletion_refusals", nothing),
        ("revocations", nothing),
        ("_left_behind", erased_meanwhile),
    ):
        monkeypatch.setattr(exp, name, fake)
    with pytest.raises(TransferRefused, match="erasures requested while the export read"):
        await exp.export(Local(), orgs=["acme"], namespaces=None, out=out)
    assert list(out.iterdir()) == []


async def test_an_account_brought_for_its_row_brings_no_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An account a bundle brings only for the grants it holds (`alice`) brings its
    blacklist entries and single sign-on link, not its per-type settings, policies or
    guide: the bundle that brings its content lands them, a guide its highest revision
    included."""
    from server.cli import instance_export as exp

    def rows(*names: str, **row: Any) -> list[dict[str, Any]]:
        return [{"org": "acme", "namespace": n, **row} for n in (*names, "other")]

    tables = {
        "namespace_types": rows("team", "alice", memory_type="fact"),
        "namespace_policies": [
            *rows("team", policy_id="p", created_by="human:pat"),
            *rows("alice", policy_id="p", created_by="human:al"),
        ],
        "namespace_guides": rows("team", "alice", revision=1, updated_by="human:gus"),
        "entity_decisions": rows("team", "alice", actor="human:dee", revoked_by="human:rex"),
        "sso_links": rows("team", "alice", email="a@x"),
        "blacklist": rows("team", "alice", pattern="x"),
    }

    async def stream_rows(ch: Any, sql: str, params: Any, **_: Any) -> Any:
        for r in tables.get(sql.split("FROM loom.", 1)[1].split()[0], []):
            yield r

    monkeypatch.setattr(exp, "stream_rows", stream_rows)
    w = BundleWriter(tmp_path / "b")
    writers = await exp._identity_sections(
        w, None, ["acme"], {"acme": ["alice", "team"]}, {"acme": ["team"]}
    )
    # of what the bundle carries
    assert writers == {("acme", "pat"), ("acme", "gus"), ("acme", "dee"), ("acme", "rex")}
    _finish(w, {"source": {"deployment_id": SOURCE}})
    b = Bundle.open(tmp_path / "b")
    got = {t: sorted(r["namespace"] for r in b.records(t)) for t in tables}
    assert got == {
        "namespace_types": ["team"],
        "namespace_policies": ["team"],
        "namespace_guides": ["team"],
        "entity_decisions": ["team"],
        "sso_links": ["alice", "team"],
        "blacklist": ["alice", "team"],
    }


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
def test_a_synced_copy_stays_behind_only_while_a_source_writes_it_again() -> None:
    """A copy whose source is registered there, or retiring its copies, stays behind; one
    of a source removed with its copies kept, which no source writes again, moves, as do a
    recording's transcript and the copies no source of their own namespace marks."""
    from server.cli import instance_export as exp
    from server.knowledge.domain.sources import SYNC_WORKER_ACTOR

    sources = [
        "INSERT INTO loom.knowledge_sources (org, namespace, name, kind, active, "
        f"pending_delete) VALUES ('o', 'n', '{name}', 'gdrive', {active}, {retiring})"
        for name, active, retiring in (
            ("drive", "true", "false"),
            ("old-drive", "false", "false"),  # removed, its copies kept
            ("gone", "false", "true"),  # removed, its copies retiring
        )
    ]
    docs = [
        "INSERT INTO loom.documents (org, namespace, source_uri, actor, tags, metadata) VALUES "
        f"('o', '{ns}', '{uri}', '{actor}', ['{tag}'], '{{\"source_kind\": \"{kind}\"}}')"
        for ns, uri, actor, tag, kind in (
            ("n", "synced.md", SYNC_WORKER_ACTOR, "source:drive", "gdrive"),
            ("n", "retiring.md", SYNC_WORKER_ACTOR, "source:gone", "gdrive"),
            ("n", "kept.md", SYNC_WORKER_ACTOR, "source:old-drive", "gdrive"),
            ("n", "meeting.md", SYNC_WORKER_ACTOR, "source:drive", "recording"),
            ("n", "mine.md", "human:alice", "source:drive", "gdrive"),
            ("other", "elsewhere.md", SYNC_WORKER_ACTOR, "source:drive", "gdrive"),
        )
    ]
    setup = [ddl("knowledge_sources"), *sources, ddl("documents"), *docs]
    stays = run(
        setup,
        f"SELECT source_uri FROM loom.documents WHERE {exp._RESYNCED} ORDER BY source_uri",
        {"sync": SYNC_WORKER_ACTOR, "orgs": ["o"]},
    )
    assert [r["source_uri"] for r in stays] == ["retiring.md", "synced.md"]


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_left_behind_counts_take_each_namespaces_live_rows() -> None:
    """On the production tables each count takes a namespace's live rows, never a deleted
    one; with `--namespace`, the exported namespaces' and the org's own (namespace '')."""
    from server.cli import instance_export as exp

    # A column of each kind's rows, its value in a live row and in a deleted one (none
    # for ontology entries, which have no deleted state). An entity type's row is live
    # while the memory row that gave it is.
    held, gone = (f"toUUID('00000000-0000-0000-0000-00000000000{n}')" for n in (1, 2))
    marks = {
        "tasks": ("is_deleted", "0", "1"),
        "memory_webhooks": ("is_deleted", "0", "1"),
        "extraction_policies": ("deleted", "0", "1"),
        "namespace_ontology": ("name", "'x'", ""),
        "entity_types": ("memory_id", held, gone),
        "dataset_approvals": ("approved_at", "now64(3)", "NULL"),
    }

    def create(name: str) -> str:  # an empty embedding fits no Quantized column's size
        return re.sub(r" CODEC\(Quantized\([^)]*\)\)", "", ddl(name))

    setup = [create(t) for t in ("code_repos", "knowledge_sources", "documents", "memory")]
    # The memory row of each namespace's type row, which names it by its identity.
    setup.append(
        "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
        "memory_id, content_sha256, tombstoned_at) VALUES "
        f"('o', 'n', 'a', 'u', 's', 'kn', {held}, '', NULL), "
        f"('o', 'other', 'a', 'u', 's', 'kother', {held}, '', NULL), "
        f"('o', 'gone', 'a', 'u', 's', 'kgone', {gone}, '', now())"
    )
    counted = [k for k in exp._LEFT_BEHIND if not k[0].startswith("documents_")]
    for kind, table, _ in counted:
        name = table.removesuffix(" FINAL")
        setup.append(create(name.removeprefix("loom.")))
        col, live, dead = marks.get(kind, ("tombstoned_at", "NULL", "now()"))
        rows = [("n", live), ("other", live)] + ([("gone", dead)] if dead else [])
        if kind == "extraction_policies":
            rows.append(("", live))  # the org's own
        extra, more = {
            # A task's key is its inbox, not its namespace.
            "tasks": (", inbox", "'{ns}'"),
            "entity_types": (", agent, user_id, session_id, memory_key", "'a', 'u', 's', 'k{ns}'"),
        }.get(kind, ("", ""))
        values = ", ".join(
            f"('o', '{ns}', {v}" + (", " + more.format(ns=ns) if more else "") + ")"
            for ns, v in rows
        )
        setup.append(f"INSERT INTO {name} (org, namespace, {col}{extra}) VALUES {values}")

    class Local:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            # A count as the server's client reads it, a number: JSON quotes 64-bit ones.
            return run(setup, f"{sql} SETTINGS output_format_json_quote_64bit_integers = 0", params)

    def got(only: dict[str, list[str]] | None) -> list[tuple[str, str, int]]:
        return [(r["kind"], r["namespace"], r["n"]) for r in left[str(only)]["rows"]]

    left = {str(o): await exp._left_behind(Local(), ["o"], o) for o in (None, {"o": ["n"]})}
    own = [("extraction_policies", "", 1)]
    assert got(None) == sorted(
        own + [(k, ns, 1) for k, _, _ in counted for ns in ("n", "other")]
    ), got(None)
    assert got({"o": ["n"]}) == sorted(own + [(k, "n", 1) for k, _, _ in counted])


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_deletion_refusals_an_export_carries_and_the_import_finds_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The export takes every refusal a write into an exported namespace checks: the
    namespace's, its users' there and its org's user erasures, none of another namespace
    or org. The import reads back which of them the target holds."""
    from server.cli import instance_export as exp
    from server.cli import instance_import as imp
    from server.core import pg

    def refusal(org: str, ns: str, user: str, kind: str, value: str, digest: str) -> str:
        return (
            "INSERT INTO loom.memory_refusals (org, namespace, user_id, scope_kind, "
            f"scope_value, actor, kind, units, digest) VALUES ('{org}', '{ns}', '{user}', "
            f"'{kind}', '{value}', 'human:a', 'literal', 3, '{digest * 64}')"
        )

    setup = [
        ddl("memory_refusals"),
        refusal("o", "team", "u7", "identity", "team", "a"),
        refusal("o", "team", "-", "namespace", "team", "b"),
        refusal("o", "notes", "u7", "user_id", "u7", "c"),  # erased across the org
        refusal("o", "other", "-", "identity", "other", "d"),
        refusal("p", "team", "-", "identity", "team", "e"),
    ]

    async def stream_rows(ch: Any, sql: str, params: Any, **_: Any) -> Any:
        for r in run(setup, sql, params):
            yield r

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(exp, "stream_rows", stream_rows)
    w = BundleWriter(tmp_path / "b")
    await exp._deletion_refusals(w, None, {"o": ["team"]})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    got = list(Bundle.open(tmp_path / "b").records("memory_refusals"))
    assert sorted((r["scope_kind"], r["scope_value"], r["digest"][0]) for r in got) == [
        ("identity", "team", "a"),
        ("namespace", "team", "b"),
        ("user_id", "u7", "c"),
    ]
    assert set(got[0]) == set(exp.REFUSAL_COLUMNS)

    class Local:
        async def query_all(self, sql: str, params: Any = None) -> list[dict[str, Any]]:
            return run(setup, sql, params)

    held = imp._refusal_key(got[0])
    other = (*held[:5], "f" * 64)
    assert await imp._held_refusals(Local(), "o", [held, other]) == {held}


def test_the_end_users_only_deletion_refusals_name_are_decided(tmp_path: Path) -> None:
    """An erased user has no rows left: the users the bundle's deletion refusals name are
    decided as any end user's, a user erasure's for the whole org, so `keep` lands them."""
    from server.cli import instance_import as imp

    w = BundleWriter(tmp_path / "b")
    with w.section("namespaces") as sink:
        sink.write(_ns("acme", "team", "x"))
    with w.section("memory_refusals") as sink:
        for ns, user, kind, value in (
            ("team", "u1", "identity", "team"),
            ("gone", "-", "user_id", "u2"),  # erased from a namespace the bundle lacks
            ("team", "u3", "namespace", "team"),  # binds the namespace, not its writer
            ("team", "-", "identity", "team"),
        ):
            sink.write(
                {
                    "org": "acme",
                    "namespace": ns,
                    "user_id": user,
                    "scope_kind": kind,
                    "scope_value": value,
                }
            )
    _finish(w, {"source": {"deployment_id": SOURCE}, "namespaces": {"acme": ["team"]}})
    rules = parse_map({"subjects": {"acme/x": "drop"}})
    p = imp.build_plan(Bundle.open(tmp_path / "b"), rules, {"acme": EMPTY}, {})
    assert p.problems == []
    users = [(s.subject, s.action) for s in p.subjects if s.subject.startswith("user:")]
    assert users == [("user:u1", "keep"), ("user:u2", "keep")]


def test_who_verified_locked_or_wrote_settings_is_decided(tmp_path: Path) -> None:
    """A created namespace's rows name their verifier and locker, and its policies and
    guide revisions their writer, under the subject the plan maps (`_actor`): each is
    decided as an owner is, so the map, not the run, drops one. A pipeline's actor names
    no one to decide, and a skipped namespace's are not asked about."""
    from server.cli import instance_import as imp

    def row(ns: str, **cols: str) -> dict[str, Any]:
        return {"org": "acme", "namespace": ns, "user_id": "-", **cols}

    w = BundleWriter(tmp_path / "b")
    with w.section("namespaces") as sink:
        sink.write(_ns("acme", "team", "x"))
        sink.write(_ns("acme", "old", "x"))
    with w.section("memories") as sink:
        sink.write(row("team", verified_by="human:vera", locked_by="process:sa:ci"))
        sink.write(row("team", verified_by="process:consolidation", locked_by=""))
        sink.write(row("old", verified_by="human:nobody", locked_by=""))
        sink.write(row("team", verified_by="human:Carol@x.test", locked_by=""))
    with w.section("revoked") as sink:  # SCIM deactivated her on the source
        sink.write({"subject": "carol@x.test", "reason": "deactivated by SCIM"})
    with w.section("namespace_policies") as sink:
        sink.write(row("team", created_by="human:pol@x.test"))
    with w.section("namespace_guides") as sink:
        sink.write(row("team", updated_by="human:gus"))
    _finish(w, {"source": {"deployment_id": SOURCE}, "namespaces": {"acme": ["old", "team"]}})
    rules: dict[str, Any] = {"subjects": {"acme/x": "drop"}, "namespaces": {"acme/old": "skip"}}
    p = imp.build_plan(Bundle.open(tmp_path / "b"), parse_map(rules), {"acme": EMPTY}, {})
    assert p.proposals == {"subjects": {"acme/gus": "drop", "acme/vera": "drop"}}, p.problems
    rules["subjects"] |= p.proposals["subjects"]
    p = imp.build_plan(Bundle.open(tmp_path / "b"), parse_map(rules), {"acme": EMPTY}, {})
    assert p.problems == []
    assert sorted((s.subject, s.action) for s in p.subjects) == [
        ("Carol@x.test", "drop"),
        ("gus", "drop"),
        ("pol@x.test", "keep"),
        ("sa:ci", "drop"),
        ("vera", "drop"),
        ("x", "drop"),
    ]


async def test_each_deletion_refusal_is_written_once_and_counted_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refusal the bundle holds twice, in one batch or in two, is written once, and the
    receipt counts each source row of a landing the run writes once: landed, held by the
    target before the run, or left out. One of a namespace the run does not land is
    counted nowhere."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.cli.instance_export import REFUSAL_COLUMNS

    def refusal(digest: str, user: str = "-") -> dict[str, Any]:
        return dict.fromkeys(REFUSAL_COLUMNS, "") | {
            "org": "o",
            "namespace": "team",
            "user_id": user,
            "scope_kind": "identity",
            "scope_value": "team",
            "kind": "literal",
            "units": 3,
            "digest": digest * 64,
        }

    w = BundleWriter(tmp_path / "b")
    with w.section("memory_refusals") as sink:
        for digest, user in (
            ("a", "-"),
            ("a", "-"),
            ("b", "-"),
            ("a", "-"),
            ("c", "-"),
            ("d", "gone"),
        ):
            sink.write(refusal(digest, user))
        sink.write(refusal("e") | {"namespace": "scratch", "scope_value": "scratch"})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    stored = {("identity", "t", "-", "literal", "3", "c" * 64)}  # the target's before the run
    wrote: list[str] = []

    async def held(ch: Any, org: str, keys: list[tuple[str, ...]]) -> set[tuple[str, ...]]:
        return {k for k in keys if k in stored}

    async def write(run: Any, rows: list[dict[str, Any]]) -> None:
        wrote.extend(r["digest"][0] for r in rows)
        stored.update(imp._refusal_key(r) for r in rows)

    monkeypatch.setattr(imp, "_held_refusals", held)
    monkeypatch.setattr(imp, "_write_refusals", write)
    monkeypatch.setattr(imp, "_BATCH", 2)  # [a, a] [b, a] [c, d]
    counts: dict[str, int] = {}
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        by_source={("o", "team"): NsDecision("o", "team", "o", "t", "create")},
        user_id=lambda org, u: None if u == "gone" else u,
        actor="process:cli:instance",
        ch=None,
        count=lambda d, what, n=1: counts.__setitem__(what, counts.get(what, 0) + n),
    )
    await imp._deletion_refusals(run)
    assert wrote == ["a", "b"]
    assert counts == {
        "deletion_refusals": 4,
        "deletion_refusals_the_target_holds": 1,
        "deletion_refusals_left_out": 1,
    }


async def test_the_refusal_reads_bind_lists_in_parts_one_form_field_carries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The held-refusal read and the export's namespaces each go in parts that fit one
    form field, every value asked for once, and every answer kept."""
    from types import SimpleNamespace

    from server.cli import instance_export as exp
    from server.cli import instance_import as imp
    from server.core import pg
    from server.core.ch_params import fits

    monkeypatch.setattr(pg, "enabled", lambda: False)
    parts: list[list[Any]] = []
    columns = ("scope_kind", "scope_value", "user_id", "kind", "units", "digest")

    async def query_all(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        parts.append(params["keys"])
        return [dict(zip(columns, params["keys"][0], strict=True))]

    keys = [("identity", f"namespace-{i:05d}", "-", "literal", "3", "a" * 64) for i in range(2000)]
    got = await imp._held_refusals(SimpleNamespace(query_all=query_all), "o", keys)
    assert len(parts) > 1 and all(fits(part) for part in parts)
    assert [tuple(map(str, k)) for part in parts for k in part] == keys
    assert len(got) == len(parts)

    names: list[list[str]] = []

    async def stream_rows(ch: Any, sql: str, params: dict[str, Any], **_: Any) -> Any:
        if "names" in params:
            names.append(params["names"])
        for r in ():
            yield r

    monkeypatch.setattr(exp, "stream_rows", stream_rows)
    many = [f"namespace-{i:05d}-" + "n" * 40 for i in range(5000)]
    await exp._deletion_refusals(BundleWriter(tmp_path / "b"), None, {"o": many})
    assert len(names) > 1 and all(fits(part) for part in names)
    assert [n for part in names for n in part] == many


def test_a_deletion_refusal_lands_where_the_writes_it_refuses_land() -> None:
    """A namespace's refusals land with it under the mapped user, a user erasure's in the
    target org; a dropped user's do not, nor, in a merge, a namespace erasure's."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.cli.instance_export import REFUSAL_COLUMNS

    team = NsDecision("o", "team", "t", "team-legacy", "create")
    notes = NsDecision("o", "notes", "t", "team", "merge")
    users = {"u7": "v7", "gone": None}
    run: Any = SimpleNamespace(
        by_source={("o", "team"): team, ("o", "notes"): notes},
        user_id=lambda org, u: users.get(u, u),
        actor="process:cli:instance",
    )
    firsts = {"o": team}

    def refusal(ns: str, user: str, kind: str, value: str) -> dict[str, Any]:
        return dict.fromkeys(REFUSAL_COLUMNS, "") | {
            "org": "o",
            "namespace": ns,
            "user_id": user,
            "scope_kind": kind,
            "scope_value": value,
            "actor": "human:a",
            "source_class": "derived",
        }

    def lands(r: dict[str, Any]) -> tuple[str, str, str, str] | str | None:
        got = imp._deletion_refusal(run, firsts, r)
        if got is None:
            return None
        d, row = got
        if row is None:
            return f"left out of {d.target}"
        assert (row["org"], row["actor"], row["source_class"]) == (
            "t",
            "process:cli:instance",
            "imported",
        )
        return d.target, row["namespace"], row["scope_value"], row["user_id"]

    assert lands(refusal("team", "u7", "identity", "team")) == (
        "team-legacy",
        "team-legacy",
        "team-legacy",
        "v7",
    )
    assert lands(refusal("notes", "u7", "erased_identity", "notes")) == (
        "team",
        "team",
        "team",
        "v7",
    )
    assert lands(refusal("team", "-", "namespace", "team")) == (
        "team-legacy",
        "team-legacy",
        "team-legacy",
        "-",
    )
    # A merge leaves the target's to refuse for: the namespace, and its rows with no user.
    assert lands(refusal("notes", "-", "namespace", "notes")) == "left out of team"
    assert lands(refusal("notes", "-", "identity", "notes")) == "left out of team"
    assert lands(refusal("team", "gone", "identity", "team")) == "left out of team-legacy"
    assert lands(refusal("elsewhere", "-", "identity", "elsewhere")) is None
    # A user erasure: org-wide under the mapped user, with its namespace's landing, else
    # the org's first.
    assert lands(refusal("notes", "u7", "user_id", "u7")) == ("team", "team", "v7", "v7")
    # A user erasure's row of a summary or chunk with no user still binds its user.
    assert lands(refusal("notes", "-", "user_id", "u7")) == ("team", "team", "v7", "-")
    assert lands(refusal("elsewhere", "gone", "user_id", "u7")) == (
        "team-legacy",
        "team-legacy",
        "v7",
        "-",
    )
    assert lands(refusal("notes", "u7", "user_id", "gone")) == "left out of team"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_the_held_reads_run_on_the_production_tables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """On the production tables a key's latest version says whether it is a namespace
    definition, and each read answers only for the keys or the address asked about, in its
    own namespace."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core import pg

    def memory(ns: str, agent: str, key: str, kind: str, version: int) -> str:
        return (
            "INSERT INTO loom.memory (org, namespace, agent, user_id, session_id, memory_key, "
            f"memory_type, version) VALUES ('o', '{ns}', '{agent}', '-', '-', '{key}', "
            f"'{kind}', {version})"
        )

    setup = [
        ddl("memory"),
        memory("n", "-", "k-was", "definition", 1),
        memory("n", "-", "k-was", "semantic", 2),  # no longer one
        memory("n", "-", "k-def", "semantic", 1),
        memory("n", "-", "k-def", "definition", 2),
        memory("n", "a", "k-def", "definition", 3),  # under an agent: not namespace-wide
        memory("other", "-", "k-x", "definition", 1),
        ddl("documents"),
        "INSERT INTO loom.documents (org, namespace, source_uri) VALUES ('o', 'n', 'held.md'), "
        "('o', 'other', 'new.md')",
    ]

    async def query_all(sql: str, params: Any) -> list[dict[str, Any]]:
        return run(setup, sql, params)

    monkeypatch.setattr(pg, "enabled", lambda: False)
    ch: Any = SimpleNamespace(query_all=query_all)
    assert await imp._held_keys(ch, "o", "n", keys=["k-was", "k-def", "k-x"]) == {
        ("-", "-", "-", "k-was"): False,
        ("-", "-", "-", "k-def"): True,
        ("a", "-", "-", "k-def"): False,
    }
    assert await imp._held_keys(ch, "o", "n", keys=["k-was"]) == {("-", "-", "-", "k-was"): False}
    assert await imp._held_uri(ch, "o", "n", "held.md")
    assert not await imp._held_uri(ch, "o", "n", "new.md")  # another namespace's


async def test_an_original_changed_after_the_dry_run_stops_its_document(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The apply reads each original again as it writes its document: one changed since
    the dry run read it raises before anything is written."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    w = BundleWriter(tmp_path / "b")
    sha = w.original(b"# Runbook\n")
    with w.section("documents") as sink:
        sink.write({"org": "a", "namespace": "n", "source_uri": "r.md", "blob_path": sha})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    bundle = Bundle.open(tmp_path / "b")
    (tmp_path / "b" / ORIGINALS / sha).write_bytes(b"# Runbook, changed\n")

    async def nothing(*_: Any) -> bool:
        return False

    monkeypatch.setattr(imp, "_held_uri", nothing)
    d = NsDecision("a", "n", "t", "n", "create")
    run: Any = SimpleNamespace(bundle=bundle, ch=None, by_source={("a", "n"): d})
    with pytest.raises(BundleError, match="differs from its name"):
        await imp._documents(run)


def test_an_original_changed_since_the_dry_run_stops_the_apply(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A plan that changed since its review writes nothing. The dry run reads every
    original back; one changed before the apply reads it stops the run with a line that
    says to run it again. The run checks a value past the regex work budget whole
    against the blacklist."""
    import argparse
    import asyncio
    from types import SimpleNamespace

    from server.cli import _ch, instance
    from server.cli import instance_import as imp
    from server.memory.app import blacklist_guard

    async def nothing(*_: Any, **__: Any) -> Any:
        return {}, {}

    loaded: list[Any] = []
    over = "x" * 100  # past the regex work budget below for the target's one regex

    async def load(ch: Any, orgs: list[str]) -> Any:
        loaded.append(orgs)
        assert await blacklist_guard.find_match(org="t", namespace="n", value=over) is None
        return {}, {}

    async def cached(*_: Any) -> None:
        return None

    monkeypatch.setattr(blacklist_guard, "_ensure_loaded", cached)
    monkeypatch.setattr(blacklist_guard, "_cache", [_cached("t", "z+q", "regex")])
    monkeypatch.setattr(blacklist_guard, "REGEX_WORK_BUDGET", 10)

    async def changed(*_: Any, **__: Any) -> Any:
        raise BundleError("original ab12: its bytes are not the manifest's")

    accepted: list[Any] = []

    async def accept(**kw: Any) -> None:
        accepted.append(kw)

    plan = SimpleNamespace(problems=[], digest="d1")
    # The orgs the plan reads are the manifest's namespaces', whatever its orgs list says.
    manifest = {"orgs": ["a"], "namespaces": {"a": ["n"], "b": ["m"]}}
    opened = SimpleNamespace(manifest=manifest, arecords=lambda _: _aiter([]))
    monkeypatch.setattr(Bundle, "open", lambda _: opened)
    monkeypatch.setattr(_ch, "run_connected", lambda run, orgs: asyncio.run(run(None)))
    monkeypatch.setattr(org_quota, "load_once", _no_org_limits)  # no limit to read
    monkeypatch.setattr(_ch, "check_acceptance", accept)
    for name, fake in (("load_target", load), ("check", nothing), ("apply", changed)):
        monkeypatch.setattr(imp, name, fake)
    monkeypatch.setattr(imp, "build_plan", lambda *_: plan)
    monkeypatch.setattr(imp, "plan_lines", lambda *_: ["plan d1"])
    stale = argparse.Namespace(bundle="b", map=None, dry_run=False, expect_plan="d0")
    assert instance._cmd_import(stale) == 2 and accepted == []  # `apply` would raise
    assert loaded == [["a", "b"]]
    # Outside the run the value is refused as too long to check, without the regex run.
    assert asyncio.run(blacklist_guard.find_match(org="t", namespace="n", value=over))
    said = capsys.readouterr()
    assert said.out == "plan d1\n" and "--expect-plan 'd0' is not this plan (d1)" in said.err
    args = argparse.Namespace(bundle="b", map=None, dry_run=False, expect_plan="d1")
    with pytest.raises(SystemExit, match="ab12.*the import stopped part way; run it again"):
        instance._cmd_import(args)


def test_the_import_command_names_the_bundle_whose_record_it_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import argparse
    from types import SimpleNamespace

    from server.cli import _ch, instance
    from server.cli import instance_import as imp

    async def refused(*_: Any) -> Any:
        raise BundleError("section 'memories' holds a record that is not a JSON object")

    monkeypatch.setattr(Bundle, "open", lambda _: SimpleNamespace(manifest={}))
    monkeypatch.setattr(_ch, "run_connected", lambda run, orgs: asyncio.run(run(None)))
    monkeypatch.setattr(org_quota, "load_once", _no_org_limits)  # no limit to read
    monkeypatch.setattr(imp, "plan_import", refused)
    args = argparse.Namespace(bundle="b", map=None, dry_run=True, expect_plan="")
    said = "^b: section 'memories' holds a record that is not a JSON object$"
    with pytest.raises(SystemExit, match=said):
        instance._cmd_import(args)


def test_the_import_command_names_the_bundle_it_could_not_open(tmp_path: Path) -> None:
    import argparse

    from server.cli import instance

    args = argparse.Namespace(bundle=tmp_path, map=None, dry_run=True, expect_plan="")
    said = f"^{re.escape(str(tmp_path))}: the bundle has no manifest.json: "
    with pytest.raises(SystemExit, match=said):
        instance._cmd_import(args)


async def test_a_landing_holds_to_its_recorded_created_at_and_its_resume_to_the_plan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The source row was created again since an earlier run recorded the landing: the
    apply tests the target's row, and writes the one it still owes, by the recorded
    created_at, as the plan does. A resume under a plan that changed since narrows the row
    its earlier run wrote: approval where it is open, and the owner the map now names in
    place of the import's; nothing else on it changes, and no decision opens it."""
    from contextlib import asynccontextmanager, nullcontext
    from types import SimpleNamespace

    from server.auth import grant_claims
    from server.cli import instance_import as imp
    from server.core import grant_cache
    from server.identity.store import namespaces as repo

    held: list[Any] = []
    written: list[dict[str, Any]] = []

    @asynccontextmanager
    async def change(*_: Any, **__: Any) -> Any:
        yield

    async def fetch_row(*_: Any, **__: Any) -> Any:
        return held[0] if held else None

    async def nothing(*_: Any, **__: Any) -> Any:
        return False

    async def typed(run: Any, table: str, rows: list[Any]) -> Any:
        return rows

    async def insert(table: str, rows: list[Any], **_: Any) -> None:
        written.extend(rows)

    monkeypatch.setattr(grant_claims, "account_change", change)
    monkeypatch.setattr(repo, "fetch_row", fetch_row)
    _in_use(monkeypatch)
    monkeypatch.setattr(grant_cache, "changed", nothing)
    monkeypatch.setattr(imp, "_typed", typed)
    monkeypatch.setattr(imp, "_identity", nullcontext)
    target = TargetOrg({}, frozenset(), landed={("team", f"{SOURCE}/acme/team"): AT})
    run: Any = SimpleNamespace(
        key=lambda o, n: f"{SOURCE}/{o}/{n}",
        targets={"acme": target},
        audit=nothing,
        subject=lambda o, s: s,
        actor="process:cli:instance",
        now=datetime(2026, 2, 1),
        ch=SimpleNamespace(insert=insert),
        count=lambda *_: None,
    )
    d = NsDecision("acme", "team", "acme", "team", "create")
    again = {**_ns("acme", "team", "alice"), "created_at": "2026-01-01T00:00:00Z"}
    await imp._land(run, d, again)  # the row it still owes
    assert [r["created_at"] for r in written] == [AT]
    held.append(LANDED)
    await imp._land(run, d, again)  # the row it wrote
    assert len(written) == 1
    held[0] = {**LANDED, "created_at": datetime(2026, 1, 1)}
    with pytest.raises(TransferRefused, match="in use on the target"):
        await imp._land(run, d, again)  # a row someone registered since
    # The target org serves others since, and the map names the owner now. The new
    # version is later than the row it replaces, even one written after this host's now.
    monkeypatch.setattr(imp, "naive_utc_now_seconds", lambda: datetime(2026, 2, 1))
    since = NsDecision("acme", "team", "acme", "team", "create", approval=True)
    for was, at in (
        (datetime(2026, 1, 1), datetime(2026, 2, 1)),
        (datetime(2026, 3, 1), datetime(2026, 3, 1, 0, 0, 1)),
    ):
        open_row = {**LANDED, "visibility": "public", "owner_email": run.actor, "updated_at": was}
        held[0] = {**open_row, "description": "set since"}
        await imp._land(run, since, again)
        assert written[-1] == {
            **held[0],
            "join_policy": "approval",
            "owner_email": "alice",
            "updated_at": at,
        }
    for row in (written[-1], {**held[0], "join_policy": "closed", "owner_email": "carol"}):
        held[0] = row  # replanned already; a row its admins closed and gave an owner
        await imp._land(run, since, again)
    assert len(written) == 3


async def test_a_landed_row_keeps_a_hash_and_email_only_on_an_account_the_source_kept(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A created namespace's row is the source's, less the settings naming its services.
    A claimed account keeps its password hash and email, so its person can claim it; one
    the source revoked keeps neither, nor does an account the map turned into a plain
    namespace, which lands owned by the subject it maps to. Where the plan asks approval,
    the row lands with it."""
    from contextlib import asynccontextmanager, nullcontext
    from types import SimpleNamespace

    from server.auth import grant_claims, self_signup
    from server.cli import instance_import as imp
    from server.core import grant_cache
    from server.core.retention_stamps import EPOCH
    from server.identity.store import namespaces as repo

    written: list[dict[str, Any]] = []

    @asynccontextmanager
    async def change(*_: Any, **__: Any) -> Any:
        yield

    async def nothing(*_: Any, **__: Any) -> None:
        return None

    async def typed(run: Any, table: str, rows: list[Any]) -> Any:
        return rows

    async def insert(table: str, rows: list[Any], **_: Any) -> None:
        written.extend(rows)

    monkeypatch.setattr(grant_claims, "account_change", change)
    monkeypatch.setattr(repo, "fetch_row", nothing)
    monkeypatch.setattr(self_signup, "refuse_empowered", nothing)
    _in_use(monkeypatch)
    monkeypatch.setattr(grant_cache, "changed", nothing)
    monkeypatch.setattr(imp, "_typed", typed)
    monkeypatch.setattr(imp, "_identity", nullcontext)
    now = datetime(2026, 2, 1)
    run: Any = SimpleNamespace(
        key=lambda o, n: f"{SOURCE}/{o}/{n}",
        targets={"acme": EMPTY},
        audit=nothing,
        subject=lambda o, s: {"alice": "carla"}.get(s),
        actor="process:cli:instance",
        now=now,
        revoked={"cy"},
        ch=SimpleNamespace(insert=insert),
        count=lambda *_: None,
    )
    for name, account, approval in (
        ("alice", "", True),
        ("bob", "claim", False),
        ("cy", "claim", False),
    ):
        row = _account("acme", name, f"{name}@x") | {
            "rerank_endpoint": "http://src/rerank",
            "classify_endpoint": "http://src/classify",
            "released_aliases": [f"{name}-old"],
            "budget_alert_inbox": "ops",
            "reminder_inbox": "reviews",
        }
        d = NsDecision("acme", name, "acme", name, "create", account=account, approval=approval)
        await imp._land(run, d, row)

    def landed(name: str, owner: str, hashed: str, email: str, **more: Any) -> dict[str, Any]:
        return {
            # The settings that name the source's services, cleared.
            "rerank_endpoint": "",
            "classify_endpoint": "",
            "released_aliases": [],
            "budget_alert_inbox": "",
            "reminder_inbox": "",
            "org": "acme",
            "namespace": name,
            "owner_email": owner,
            "contact_email": email,
            "password_hash": hashed,
            "created_at": AT,
            "updated_at": now,
            "tags": [],
            # No retention of its own: nothing changed it.
            "retention_days": 0,
            "warm_days": 0,
            "retention_changed_at": EPOCH,
            "retention_lowered_at": EPOCH,
            "retention_lengthened_at": EPOCH,
            **more,
        }

    assert written == [
        landed("alice", "carla", "", "", join_policy="approval"),  # mapped: carla's
        landed("bob", "bob", "$argon2id$x", "bob@x"),
        landed("cy", "cy", "", ""),  # revoked on the source
    ]


async def test_a_resumed_run_writes_no_key_the_created_namespace_held(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Someone wrote a key into the created namespace before the rerun: its source head,
    whose memory id differs, is not written over it. A created namespace is written as a
    restore, so the same key under another agent is written, under newest_wins too."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.memory.app import blacklist_guard, conflicts

    w = BundleWriter(tmp_path / "b")
    with w.section("memories") as sink:
        for agent, k in (("a", "k1"), ("b", "k1"), ("a", "k2")):
            sink.write(_head("n", k, agent=agent))
    _finish(w, {"source": {"deployment_id": SOURCE}})
    written: list[str] = []
    counted: list[str] = []

    async def held_keys(ch: Any, org: str, ns: str, keys: list[str]) -> Any:
        return {("a", "-", "-", "k1"): False}

    async def write(run: Any, d: Any, rows: list[Any]) -> None:
        written.extend(r.memory_key for r in rows)

    async def newest_wins(*_: Any, **__: Any) -> str:
        return "newest_wins"

    async def nothing(**_: Any) -> None:
        return None

    monkeypatch.setattr(imp, "_held_keys", held_keys)
    monkeypatch.setattr(imp, "_write_memories", write)
    monkeypatch.setattr(conflicts, "namespace_conflict_policy", newest_wins)
    monkeypatch.setattr(blacklist_guard, "find_match", nothing)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=None,
        held={},
        reach={},
        refusals={},
        now=datetime(2026, 2, 1),
        by_source={("acme", "n"): NsDecision("acme", "n", "acme", "n", "create")},
        user_id=lambda o, u: u,
        count=lambda d, what, n=1: counted.append(what),
    )
    await imp._memories(run)
    assert written == ["k1", "k2"] and counted == ["memories_the_target_holds"]


async def test_a_refused_row_is_counted_on_the_text_its_writer_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row the target's blacklist or the source's refusals refuse is left out and
    counted as refused, matched on the text its writer checks: a created namespace's
    restore its stored text, `memory.bulk_set` a merged entry's JSON, which escapes the
    ü, so the target's own writers admit that value there and neither the target's
    pattern nor the source's refusal of it refuses the merged row."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.memory.app import blacklist_guard, conflicts

    new = NsDecision("acme", "new", "acme", "new", "create")
    old = NsDecision("acme", "old", "acme", "team", "merge")

    def pattern(text: str, kind: str = "substring") -> dict[str, Any]:  # a source refusal
        return {
            "pattern_id": str(uuid.uuid4()),
            "org": "acme",
            "namespace": "*",
            "pattern": text,
            "pattern_type": kind,
            "scope": "org",
        }

    w = BundleWriter(tmp_path / "b")
    with w.section("memories") as sink:
        for ns in ("new", "old"):
            for k, value in (("name", "Herr Müller"), ("token", "tok-1234"), ("plain", "ok")):
                sink.write(_head(ns, k, value=json.dumps(value, ensure_ascii=False)))
    _finish(w, {"source": {"deployment_id": SOURCE}})
    written: list[tuple[str, str]] = []
    counted: list[tuple[str, str]] = []

    async def held_keys(*_: Any, **__: Any) -> Any:
        return {}

    async def write(run: Any, d: Any, rows: list[Any]) -> None:
        written.extend((d.target, r.memory_key) for r in rows)

    async def policy(*_: Any, **__: Any) -> str:
        return "keep_both"

    async def loaded(*_: Any) -> None:
        return None

    monkeypatch.setattr(imp, "_held_keys", held_keys)
    monkeypatch.setattr(imp, "_write_memories", write)
    monkeypatch.setattr(conflicts, "namespace_conflict_policy", policy)
    monkeypatch.setattr(blacklist_guard, "_ensure_loaded", loaded)
    monkeypatch.setattr(blacklist_guard, "_cache", [_cached("acme", "Müller")])
    refusals = merge_patterns([pattern(r"tok-\d{4}", "regex"), pattern("Müller")], old)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=None,
        held={},
        reach={},
        refusals={("acme", "old"): refusals},
        now=datetime(2026, 2, 1),
        by_source={("acme", "new"): new, ("acme", "old"): old},
        user_id=lambda o, u: u,
        count=lambda d, what, n=1: counted.append((d.target, what)),
    )
    await imp._memories(run)
    assert sorted(written) == [
        ("new", "plain"),
        ("new", "token"),
        ("team", "name"),
        ("team", "plain"),
    ]
    assert sorted(counted) == [("new", "memories_refused"), ("team", "memories_refused")]


async def test_two_merges_into_one_namespace_land_an_address_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two source namespaces merged into one target both hold an address: the first copy
    lands and the second is counted as present, as a key both hold would be. An address
    the target's owners write while the run goes on is read just before its write. A
    document committed with its publication owed counts as written, and the run goes on."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core.pg_lease import PublicationPending
    from server.knowledge.app import writes

    w = BundleWriter(tmp_path / "b")
    with w.section("documents") as sink:
        for ns, uri in (
            ("notes", "runbook.md"),
            ("scratch", "runbook.md"),
            ("notes", "own.md"),
            ("notes", "new.md"),
        ):
            sink.write({"org": "acme", "namespace": ns, "source_uri": uri, "content": ns})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    landed: list[str] = []
    counted: list[str] = []

    async def held(ch: Any, org: str, ns: str, uri: str) -> bool:
        return bool(landed) and uri == "own.md"  # the owners wrote it since; not one asked

    async def upsert(body: Any, *, review_route: str = "", hidden: Any = None) -> None:
        assert review_route == "instance.import"
        landed.append(body.content)
        if body.source_uri == "runbook.md":
            raise PublicationPending()  # committed; the worker publishes it

    monkeypatch.setattr(imp, "_held_uri", held)
    monkeypatch.setattr(imp, "_for", lambda d: nullcontext())
    monkeypatch.setattr(writes, "handle_knowledge_upsert", upsert)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=None,
        by_source={
            ("acme", ns): NsDecision("acme", ns, "acme", "team", "merge")
            for ns in ("notes", "scratch")
        },
        count=lambda d, what, n=1: counted.append(what),
    )
    await imp._documents(run)
    assert landed == ["notes", "notes"]
    assert counted == ["documents", "documents_present", "documents_present", "documents"]


def _head(namespace: str, key: str, **row: Any) -> dict[str, Any]:
    """A source memory head as the export writes it."""
    return {
        "org": "acme",
        "namespace": namespace,
        "memory_id": str(uuid.uuid4()),
        "agent": "a",
        "user_id": "-",
        "session_id": "-",
        "run_id": "",
        "memory_key": key,
        "memory_type": "semantic",
        "value": '"v"',
        "confidence": 1.0,
        "source_trace": "",
        "pinned": False,
        **row,
    }


async def test_a_merge_writes_the_newest_of_the_rows_that_would_retire_each_other(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A row the merge does not carry claims no key, so a live row of its key lands. Of rows
    a write of one would retire the newest lands: one key under one agent, user and session,
    across two merged namespaces too, and under newest_wins one user's key in any agent and
    session, and the rows of a key with no user. There a row with no user, written first,
    lands beside a named one of its key, and a key the target holds that far is held; a run
    resumed after the rows with no user writes the rest."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.memory.app import blacklist_guard, conflicts

    heads: list[tuple[str, ...]] = [  # "" for no valid_at
        ("n", "b", "alice", "s2", "k1", "", "active"),  # alice holds k1 on the target
        ("n", "a", "bob", "s1", "k1", "2024", "active"),
        ("n", "a", "-", "-", "k1", "", "active"),  # alice's target row has the key
        ("n", "a", "carol", "s1", "k3", "2024", "active"),
        ("n", "a", "carol", "s2", "k3", "2025", "active"),  # later in the bundle, and newer
        ("n", "b", "-", "-", "k3", "2023", "active"),  # after carol's, written before it
        ("n", "a", "dave", "s1", "k4", "2026", "superseded"),  # not carried
        ("n", "a", "dave", "s2", "k4", "2024", "active"),
        ("m", "a", "bob", "s1", "k1", "2025", "active"),  # the second namespace's is newer
        ("n", "a", "erin", "s1", "k5", "2026", "active", "2026-01-01T00:00:00"),  # expired
        ("n", "a", "erin", "s2", "k5", "2024", "active", "2026-06-01T00:00:00"),
        ("n", "a", "fay", "s1", "k6", "2025", "active", "", "2025-06-01T00:00:00"),  # redacted
        ("n", "a", "fay", "s2", "k6", "2024", "active"),
        ("n", "a", "gus", "s1", "k8", "2025", "conflicted"),  # served, judged again
        ("n", "-", "-", "-", "k7", "2023", "active", "", "", "definition"),  # namespace-wide
        ("n", "a", "-", "-", "k7", "2025", "active"),  # leaves the definition be
        ("n", "-", "-", "-", "k9", "2023", "active", "", "", "definition"),
        ("m", "-", "-", "-", "k9", "2024", "active"),  # its identity, newer: written over it
        ("n", "-", "-", "-", "k10", "2023", "active"),  # older than the definition at its identity
        ("m", "-", "-", "-", "k10", "2024", "active", "", "", "definition"),
    ]
    w = BundleWriter(tmp_path / "b")
    with w.section("memories") as sink:
        for i, (ns, agent, user, session, key, year, status, *more) in enumerate(heads):
            identity = {"agent": agent, "user_id": user, "session_id": session}
            at = f"{year}-01-01T00:00:00" if year else None
            row = {"valid_at": at, "status": status}
            extra = zip(("expires_at", "redacted_at", "memory_type"), more, strict=False)
            row |= {k: v for k, v in extra if v}
            sink.write(_head(ns, key, memory_id=str(uuid.UUID(int=i)), **row, **identity))
    _finish(w, {"source": {"deployment_id": SOURCE}})
    policy = ""
    written: list[int] = []
    counted: dict[tuple[str, str], int] = {}

    held = {("a", "alice", "s1", "k1"): False}
    reads: list[list[str]] = []

    async def held_keys(ch: Any, org: str, ns: str, keys: list[str]) -> Any:
        reads.append(keys)
        return {k: v for k, v in held.items() if k[3] in keys}

    async def current(*_: Any, **__: Any) -> str:
        return policy

    async def write(run: Any, d: Any, rows: list[Any]) -> None:
        written.extend(uuid.UUID(r.memory_id).int for r in rows)

    async def nothing(**_: Any) -> None:
        return None

    def count(d: Any, what: str, n: int = 1) -> None:
        counted[(d.source, what)] = counted.get((d.source, what), 0) + n

    monkeypatch.setattr(imp, "_held_keys", held_keys)
    monkeypatch.setattr(imp, "_write_memories", write)
    monkeypatch.setattr(conflicts, "namespace_conflict_policy", current)
    monkeypatch.setattr(imp, "_KEYS_PER_READ", 2)
    monkeypatch.setattr(blacklist_guard, "find_match", nothing)
    for policy, expected, counts in (
        (
            "newest_wins",
            [14, 19, 5, 15, 17, 4, 7, 10, 12, 13, 8],  # the definitions, no user, the rest
            {"memories_the_target_holds": 2, "memories_not_live": 3, "memories_superseded": 4},
        ),
        (
            "auto_reinforce",
            [0, 2, 3, 4, 5, 7, 10, 12, 13, 14, 15, 8, 17, 19],
            {"memories_not_live": 3, "memories_superseded": 3},
        ),
    ):
        written.clear()
        counted.clear()
        reads.clear()
        run: Any = SimpleNamespace(
            bundle=Bundle.open(tmp_path / "b"),
            ch=None,
            held={},
            reach={},
            refusals={},
            now=datetime(2026, 2, 1),
            by_source={
                ("acme", ns): NsDecision("acme", ns, "acme", "team", "merge") for ns in "nm"
            },
            user_id=lambda o, u: u,
            count=count,
        )
        await imp._memories(run)
        assert written == expected, policy
        # The bundle's nine keys in chunks of two, never the whole namespace, those under
        # three characters first.
        assert [len(k) for k in reads] == [2, 2, 2, 2, 1], policy
        assert [k for chunk in reads for k in chunk] == [f"k{i}" for i in (1, *range(3, 11))]
        assert counted == {("n", what): n for what, n in counts.items()}, policy
    # Resumed after the run's first two calls, which wrote the definition and row 5: the
    # definition reaches no row, so row 15 of its key still lands, and so does the rest.
    policy = "newest_wins"
    held = {("a", "alice", "s1", "k1"): False, ("-", "-", "-", "k7"): True}
    held[("b", "-", "-", "k3")] = False  # k7 in a later chunk than k1 and k3
    written.clear()
    run.held, run.reach = {}, {}
    await imp._memories(run)
    assert written == [19, 17, 15, 8, 4, 7, 10, 12, 13]  # m's batch began first


@pytest.mark.deleted_value_check
async def test_a_merge_writes_as_memory_import_does(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every entry checked, oldest first, with no update detection, no reinforcement and
    no pin; an entry admission declines is counted, one a required regression suite of
    the target holds is counted apart from it, and one whose value the target's
    writers deleted is left out, counted, so the fence does not refuse the call. A value
    is read as the server reads it: one stored as raw text, as `namespace.restore` keeps
    it, is written as that text."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core.pg_lease import PublicationPending
    from server.identity.api.models import _SnapshotMemoryRow
    from server.memory.api.models_bulk import MAX_BULK_ENTRIES
    from server.memory.app import bulk_set

    calls: list[tuple[Any, dict[str, Any]]] = []
    counts: dict[str, int] = {}
    checked = _deleted_on_target(monkeypatch)

    async def bulk(body: Any, **kw: Any) -> Any:
        if body.agent == "c":
            raise PublicationPending()  # committed; its answer is lost
        calls.append((body, kw))
        left_out = ("k-old", "k-held")
        return SimpleNamespace(
            written=[
                SimpleNamespace(version=int(e.memory_key not in left_out)) for e in body.entries
            ],
            # The target's required suite holds k-held; k-old is close to a pinned row.
            skipped_checks_required=[e for e in body.entries if e.memory_key == "k-held"],
        )

    def count(d: Any, what: str, n: int = 1) -> None:
        counts[what] = counts.get(what, 0) + n

    async def held_keys(ch: Any, org: str, ns: str, keys: list[str]) -> Any:
        asked.append(keys)
        if calls:  # the owners wrote k-late after the first call
            return {("b", "-", "s2", "k-late"): False}
        # k-undated written since, in another session; the target's definition of k-new
        # reaches no row.
        return {("b", "alice", "s9", "k-undated"): False, ("-", "-", "-", "k-new"): True}

    asked: list[Any] = []
    monkeypatch.setattr(bulk_set, "handle_memory_bulk_set", bulk)
    monkeypatch.setattr(imp, "_held_keys", held_keys)
    monkeypatch.setattr(imp, "utc_now", lambda: datetime(2026, 2, 1, tzinfo=UTC))
    rows = [
        _SnapshotMemoryRow.model_validate(
            _head("n", key, valid_at=at, expires_at=expires, pinned=True, value=value)
        )
        for key, at, expires, value in (
            ("k-undated", None, None, '"v"'),
            # since the run began
            ("k-new", "2025-03-01T00:00:00Z", "2026-01-15T00:00:00", '{"a": 1}'),
            ("k-old", "2025-01-01T00:00:00", "2026-02-01T01:00:00", "Alice likes coffee"),
            ("k-held", "2025-02-01T00:00:00", None, '"deploys go out on Friday"'),
        )
    ]
    rows.append(_SnapshotMemoryRow.model_validate(_head("n", "k-gone", value=f'"{DELETED}"')))
    rows.append(_SnapshotMemoryRow.model_validate(_head("n", "k-late", agent="b", session_id="s2")))
    rows.append(_SnapshotMemoryRow.model_validate(_head("n", "k-pending", agent="c")))
    # k-new live at the run's start; the target uses newest_wins, where a write with no
    # user reaches the key in every session.
    run: Any = SimpleNamespace(
        now=datetime(2026, 1, 1), ch=None, reach={("acme", "team"): set()}, count=count
    )
    await imp._merge_memories(run, NsDecision("acme", "n", "acme", "team", "merge"), rows)
    assert imp._BATCH <= MAX_BULK_ENTRIES  # so a group of a batch is one call
    assert asked == [
        ["k-gone", "k-held", "k-new", "k-old", "k-undated"],
        ["k-late"],
        ["k-pending"],
    ]
    # One ledger read per call with entries to write.
    assert checked == [4, 1]
    [(body, kw)] = calls
    assert [e.memory_key for e in body.entries] == ["k-old", "k-held", "k-new"]
    assert [e.value for e in body.entries] == [
        "Alice likes coffee",
        "deploys go out on Friday",
        {"a": 1},
    ]
    assert kw == {"conflict_check_cap": 3, "reinforce": False}
    assert body.detect_updates is False and not any(e.pinned for e in body.entries)
    assert [e.ttl_seconds for e in body.entries] == [3600, None, 1]  # from the write
    assert counts == {
        "memories": 1,
        "memories_checks_required": 1,
        "memories_not_admitted": 1,
        "memories_the_target_holds": 2,
        "memories_publication_pending": 1,
        "memories_forgotten": 1,
    }


DELETED = "deploys go through Jenkins"


def _deleted_on_target(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The target's ledger refuses DELETED (`refusals.refused_rows`); the sizes of the
    reads."""
    from server.core.hashing import served_row_value
    from server.memory.store import refusals

    checked: list[int] = []

    async def refused_rows(ch: Any, rows: list[Any]) -> list[int]:
        checked.append(len(rows))
        return [at for at, r in enumerate(rows) if served_row_value(r) == DELETED]

    monkeypatch.setattr(refusals, "refused_rows", refused_rows)
    return checked


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
@pytest.mark.deleted_value_check
async def test_a_created_namespace_leaves_out_a_value_the_target_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fence refuses a whole batch for one value the target's writers deleted, here an
    end user the shared target org erased: the landing writes the rest and counts that
    row. The policy read the fence makes, on the production table definitions."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core import pg
    from server.identity.api.models import _SnapshotMemoryRow
    from server.memory.app import snapshot_rows as snap
    from server.memory.store import refusals
    from tests.unit.clickhouse_local import KeptCH

    monkeypatch.setattr(refusals, "_writer", lambda: "process:test")
    ch = KeptCH(tmp_path, ddl("memory_refusals"), ddl("erasure_requests"))
    erased = {"org": "acme", "namespace": "elsewhere", "user_id": "u7"}
    await refusals.record_clickhouse(
        ch, [refusals.content_policy_row(erased, DELETED)], scope_kind="user_id", scope_value="u7"
    )
    inserted: list[str] = []
    counts: dict[str, int] = {}

    async def insert(rows: list[Any], *, ch: Any) -> bool:
        inserted.extend(r["memory_key"] for r in rows)
        return False

    def count(d: Any, what: str, n: int = 1) -> None:
        counts[what] = counts.get(what, 0) + n

    async def held_keys(*_: Any, **__: Any) -> dict[Any, bool]:
        return {}

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(snap, "insert_version_rows", insert)
    monkeypatch.setattr(imp, "_for", lambda d: nullcontext())
    monkeypatch.setattr(imp, "_held_keys", held_keys)

    def built(user: str) -> list[Any]:
        return [
            _SnapshotMemoryRow.model_validate(_head("n", key, user_id=user, value=f'"{value}"'))
            for key, value in (("k1", "v"), ("k2", DELETED), ("k3", "w"))
        ]

    rows = built("u7")
    run: Any = SimpleNamespace(
        ch=ch, version=0, next_version=lambda: 1, actor="process:cli:instance", count=count
    )
    await imp._write_memories(run, NsDecision("src", "n", "acme", "team", "create"), rows)
    assert inserted == ["k1", "k3"]
    assert counts == {"memories_erased": 0, "memories_forgotten": 1, "memories": 2}
    # Another org, or another user, is not refused.
    for target_org, user in (("other", "u7"), ("acme", "u8")):
        counts.clear()
        inserted.clear()
        d = NsDecision("src", "n", target_org, "team", "create")
        await imp._write_memories(run, d, built(user))
        assert inserted == ["k1", "k2", "k3"], (target_org, user)
        assert counts == {"memories_erased": 0, "memories": 3}


async def test_a_created_namespace_leaves_a_key_written_since_to_its_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The namespace's grants land first, so its writers may write a key the run has not
    reached: each batch reads its keys again just before its write and leaves that one."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core import pg
    from server.identity.api.models import _SnapshotMemoryRow
    from server.memory.app import snapshot_rows as snap

    inserted: list[str] = []
    counts: dict[str, int] = {}
    asked: list[tuple[str, str, list[str]]] = []

    async def held_keys(ch: Any, org: str, ns: str, keys: list[str]) -> dict[Any, bool]:
        asked.append((org, ns, keys))
        return {("a", "-", "-", "k2"): False, ("b", "-", "-", "k3"): False}

    async def insert(rows: list[Any], *, ch: Any) -> bool:
        inserted.extend(r["memory_key"] for r in rows)
        return False

    def count(d: Any, what: str, n: int = 1) -> None:
        counts[what] = counts.get(what, 0) + n

    monkeypatch.setattr(pg, "enabled", lambda: False)
    monkeypatch.setattr(snap, "insert_version_rows", insert)
    monkeypatch.setattr(imp, "_for", lambda d: nullcontext())
    monkeypatch.setattr(imp, "_held_keys", held_keys)
    rows = [_SnapshotMemoryRow.model_validate(_head("n", k)) for k in ("k3", "k1", "k2")]
    run: Any = SimpleNamespace(
        ch=None, version=0, next_version=lambda: 1, actor="process:cli:instance", count=count
    )
    await imp._write_memories(run, NsDecision("src", "n", "acme", "team", "create"), rows)
    assert asked == [("acme", "team", ["k1", "k2", "k3"])]
    assert inserted == ["k3", "k1"]  # k3 is held under another agent only
    assert counts == {"memories_erased": 0, "memories_the_target_holds": 1, "memories": 2}


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_a_grant_answers_or_keeps_a_request_pending_on_its_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As `grants.create` writes one: a request the grant's role meets is answered, one
    for a higher role stays pending, and one under another spelling is left alone. Each
    row outranks the one it read and the run's own earlier write of it. Case folds as
    the gate folds it: a revocation under the subject it would write holds in any case
    of its ASCII letters, so does one under a spelling the directory ties to it, folded
    as ClickHouse folds the tie (`Ünal@z.test`), and a live row the gate matches to no
    one does not hold the grant back."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.auth import aliases
    from server.cli import instance_import as imp
    from server.identity.store import grants as grants_repo
    from tests.unit.clickhouse_local import KeptCH

    ch = KeptCH(tmp_path, ddl("namespace_grants"))
    since = "2026-01-02 03:04:05"
    newer = 9 * 10**18  # cy's row was written after the run drew its versions
    await ch.execute(
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, "
        "pending_role, pending_since, version) VALUES "
        f"('t', 'team', 'bob', 'viewer', 'active', 'admin', '{since}', 1), "
        f"('t', 'team', 'cy', 'viewer', 'active', 'writer', '{since}', {newer}), "
        "('t', 'team', 'Dee@x.test', 'admin', 'pending', NULL, NULL, 1), "
        "('t', 'team', 'eve', 'writer', 'pending', NULL, NULL, 1)"
    )
    await ch.execute(
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, "
        "revoked_at, version) VALUES ('t', 'team', 'ÉMILE@X.TEST', 'writer', 'active', "
        f"'{since}', 1), ('t', 'team', 'ÉMILE@Y.TEST', 'writer', 'active', NULL, 1), "
        f"('t', 'team', 'Ünal@z.test', 'writer', 'active', '{since}', 1)"
    )
    written: list[dict[str, Any]] = []

    async def insert_rows(rows: list[dict[str, Any]], *, ch: Any) -> None:
        written.extend(rows)

    async def same(org: str, subject: str) -> str:
        return subject

    async def own(org: str, subject: str) -> list[str]:
        return [subject]

    async def tied(org: str, subject: str) -> list[str]:
        # gil's account has the contact Ünal@z.test, which the gate holds as ClickHouse
        # lowers it: the target revoked that spelling.
        return [subject, "Ünal@z.test"] if subject == "gil" else [subject]

    monkeypatch.setattr(aliases, "canonical_subject", same)
    monkeypatch.setattr(aliases, "verified_spellings", own)
    monkeypatch.setattr(aliases, "spellings", tied)
    monkeypatch.setattr(grants_repo, "insert_rows", insert_rows)
    monkeypatch.setattr(imp, "_identity", nullcontext)
    grants = [
        {"org": "s", "namespace": "n", "subject": s, "role": role}
        for s, role in (("bob", "writer"), ("cy", "writer"), ("dee", "writer"), ("eve", "viewer"))
    ]
    grants.append({"org": "s", "namespace": "m", "subject": "cy", "role": "admin"})
    grants.append({"org": "s", "namespace": "n", "subject": "Émile@X.test", "role": "writer"})
    grants.append({"org": "s", "namespace": "n", "subject": "émile@y.test", "role": "writer"})
    grants.append({"org": "s", "namespace": "n", "subject": "gil", "role": "writer"})
    counted: Counter[str] = Counter()
    run: Any = SimpleNamespace(
        ch=ch,
        bundle=SimpleNamespace(arecords=lambda section: _aiter(grants)),
        by_source={
            ("s", "n"): NsDecision("s", "n", "t", "team", "create"),
            ("s", "m"): NsDecision("s", "m", "t", "team", "merge"),
        },
        subject=lambda org, s: s,
        revoked=set(),
        now=datetime(2026, 2, 1),
        actor="process:cli:instance",
        next_version=lambda: 7,
        count=lambda _d, name, n=1: counted.update({name: n}),
    )
    await imp._grants(run)
    assert counted == {"grants": 6, "grants_revoked_on_target": 2}
    assert written[0] == {
        "org": "t",
        "namespace": "team",
        "subject": "bob",
        "role": "writer",
        "granted_at": datetime(2026, 2, 1),
        "granted_by": "process:cli:instance",
        "revoked_at": None,
        "version": 7,
        "status": "active",
        "pending_role": "admin",
        "pending_since": datetime(2026, 1, 2, 3, 4, 5),
    }
    pending = {r["subject"]: (r["pending_role"], r["pending_since"]) for r in written}
    assert pending == {
        "bob": ("admin", datetime(2026, 1, 2, 3, 4, 5)),  # above writer: still asked for
        "cy": (None, None),  # writer answers it
        "dee": (None, None),  # Dee@x.test's request is another row
        "eve": (None, None),  # a request to join, answered by the grant
        "émile@y.test": (None, None),  # ÉMILE@Y.TEST's live row admits no one
    }
    # Above each row the run read, whenever that row was written, and cy's admin grant
    # from the second namespace above its writer grant from the first.
    assert [(r["subject"], r["role"], r["version"]) for r in written] == [
        ("bob", "writer", 7),
        ("cy", "writer", newer + 1),
        ("dee", "writer", 7),
        ("eve", "viewer", 7),
        ("cy", "admin", newer + 2),
        ("émile@y.test", "writer", 7),
    ]


async def test_a_raising_grant_watermark_leaves_the_next_org_to_the_rerun(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each target org's grants are one statement: when its watermark move raises, the
    next org's rows are not written yet, so the rerun writes them and moves that org's
    watermark rather than finding them held and announcing nothing."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.auth import aliases
    from server.cli import instance_import as imp
    from server.identity.store import grants as grants_repo

    written: list[list[str]] = []

    async def insert_rows(rows: list[dict[str, Any]], *, ch: Any) -> None:
        written.append(sorted({r["org"] for r in rows}))
        raise RuntimeError("the authority's policy bump failed")  # after the rows landed

    async def query_all(sql: str, params: Any) -> list[dict[str, Any]]:
        return []

    async def same(org: str, subject: str) -> str:
        return subject

    async def own(org: str, subject: str) -> list[str]:
        return [subject]

    monkeypatch.setattr(aliases, "canonical_subject", same)
    monkeypatch.setattr(aliases, "verified_spellings", own)
    monkeypatch.setattr(aliases, "spellings", own)
    monkeypatch.setattr(grants_repo, "insert_rows", insert_rows)
    monkeypatch.setattr(imp, "_identity", nullcontext)
    grants = [{"org": o, "namespace": "n", "subject": "bob", "role": "writer"} for o in "rs"]
    run: Any = SimpleNamespace(
        ch=SimpleNamespace(query_all=query_all),
        bundle=SimpleNamespace(arecords=lambda section: _aiter(grants)),
        by_source={
            ("r", "n"): NsDecision("r", "n", "u", "team", "create"),
            ("s", "n"): NsDecision("s", "n", "t", "team", "create"),
        },
        subject=lambda org, s: s,
        revoked=set(),
        now=datetime(2026, 2, 1),
        actor="process:cli:instance",
        next_version=lambda: 7,
        count=lambda *_: None,
    )
    with pytest.raises(RuntimeError):
        await imp._grants(run)
    assert written == [["t"]]


@pytest.mark.claim_cap
@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse binary not installed")
async def test_gate_fold_matches_a_person_as_the_grant_map_does(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`gate_fold` is the gate's fold of a stored subject: in the grant map the gate
    reads, a live row admits a spelling exactly when the row's subject, folded, is the
    spelling lowered."""
    from server.cli.instance_plan import gate_fold
    from server.core import ch as ch_module
    from server.core import grant_cache
    from tests.unit.clickhouse_local import KeptCH

    names = ["alice", "Alice", "ÉMILE@X.TEST", "émile@x.test", "\u212aATE", "kate"]
    ch = KeptCH(tmp_path, ddl("namespace_grants"), ddl("namespaces"), ddl("sso_links"))
    await ch.execute(
        "INSERT INTO loom.namespace_grants (org, namespace, subject, role, status, version) "
        "VALUES "
        + ", ".join(f"('t', 'n{i}', '{s}', 'writer', 'active', 1)" for i, s in enumerate(names))
    )
    monkeypatch.setattr(ch_module, "get_client", lambda: ch)
    for spelling in names:
        ranks = (await grant_cache._read("t", spelling.lower())).ranks
        admitted = {ns for ns, rank in ranks.items() if rank > 0}
        folded = {f"n{i}" for i, s in enumerate(names) if gate_fold(s) == spelling.lower()}
        assert admitted == folded, spelling


async def test_a_landed_link_moves_its_org_grant_watermark(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A link verifies its account's email, which the gate's grant map reads: landing links
    moves each target org's watermark, as the link writer does, even when the insert's
    reply is lost and another org's move raises."""
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core import grant_cache

    w = BundleWriter(tmp_path / "b")
    with w.section("sso_links") as sink:
        sink.write({"email": "a@x", "org": "a", "namespace": "alice", "linked": 1})
        sink.write({"email": "b@x", "org": "b", "namespace": "bob", "linked": 1})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    moved: list[str] = []

    async def changed(org: str, *_: Any, **__: Any) -> None:
        moved.append(org)
        raise RuntimeError("the authority's policy bump failed")

    async def typed(run: Any, table: str, rows: list[dict[str, Any]]) -> Any:
        return rows

    async def query_all(sql: str, params: Any) -> list[dict[str, Any]]:
        return []

    async def insert(table: str, rows: Any) -> None:
        raise ConnectionError("the reply was lost")

    monkeypatch.setattr(grant_cache, "changed", changed)
    monkeypatch.setattr(imp, "_typed", typed)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=SimpleNamespace(query_all=query_all, insert=insert),
        by_source={
            ("a", "alice"): NsDecision("a", "alice", "t", "alice", "create", account="sso"),
            ("b", "bob"): NsDecision("b", "bob", "u", "bob", "create", account="sso"),
        },
        revoked=set(),
        actor="human:op",
        next_version=lambda: 1,
        count=lambda *_: None,
    )
    with pytest.raises(RuntimeError):
        await imp._links(run)
    assert sorted(moved) == ["t", "u"]


async def test_the_dry_run_names_a_memory_the_target_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The apply would stop at the same row at every run: the dry run builds each row it
    writes and names the ones the target refuses, but not a row it leaves out. A value
    stored as raw text is read as the server reads it, and fits its limit as written."""
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan
    from server.settings import settings

    monkeypatch.setattr(imp, "naive_utc_now_seconds", lambda: datetime(2026, 1, 1))
    monkeypatch.setattr(imp, "utc_now", lambda: datetime(2026, 1, 1, tzinfo=UTC))
    # The target's sensitive retention window expires a medium row by anonymizing it.
    monkeypatch.setattr(settings, "memory_sensitive_retention_days", 30)
    monkeypatch.setattr(settings, "memory_sensitive_on_expire", "anonymize")

    late = "2200-01-01T00:00:00"  # past what a DateTime column holds
    w = BundleWriter(tmp_path / "b")
    with w.section("memories") as sink:
        sink.write(_head("notes", "late", valid_at=late))
        sink.write(_head("notes", "fine"))
        sink.write(_head("team", "odd", valid_at=late))
        # memory.bulk_set measures json.dumps of the value, which escapes the é
        sink.write(_head("team", "long", value='"héllo"', char_limit=7))
        sink.write(_head("team", "raw", value="Alice likes coffee", char_limit=20))  # with quotes
        sink.write(_head("team", "demoted", on_expire="demote", expires_at="2099-01-01T00:00:00"))
        sink.write(_head("team", "never", on_expire="demote"))  # never expires: nothing lost
        # The target's window, on a row the source never expires or deletes at its expiry.
        sink.write(_head("team", "window", sensitivity="medium"))
        sink.write(_head("team", "deleted", sensitivity="medium", expires_at="2026-03-01T00:00:00"))
        sink.write(_head("team", "gone", valid_at=late, status="tombstoned"))  # left out
        sink.write(_head("team", "scrubbed", valid_at=late, redacted_at="2025-01-01T00:00:00"))
        sink.write(_head("team", "theirs", valid_at=late, user_id="alice"))  # a dropped user
        sink.write(_head("old", "skipped", valid_at=late))
    _finish(w, {"source": {"deployment_id": SOURCE}})
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[
            NsDecision("acme", "notes", "acme", "notes", "create"),
            NsDecision("acme", "team", "acme", "team", "merge"),
            NsDecision("acme", "old", "acme", "old", "skip"),
        ],
        subjects=[],
        problems=[],
        proposals={},
    )
    _in_use(monkeypatch)
    await imp.check(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert [x.split(":")[0] for x in p.problems] == [
        "acme/notes memory 'late'",
        "acme/team memory 'odd'",
        "acme/team memory 'long'",
        "acme/team memory 'demoted'",
    ], p.problems
    assert "a merge expires it by 'tombstone', not its own 'demote'" in p.problems[-1]


async def test_the_dry_run_names_a_memory_whose_value_is_nested_deeper_than_a_read_parses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the dry run of a merge parses a value before the target's check: the
    plan ends in a RecursionError where a created and a merged landing each name the
    memory. A value nested one level deeper than a write accepts is named too. A row the
    merge leaves out is not named, and a value nested as deep as a write accepts lands."""
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan

    monkeypatch.setattr(imp, "naive_utc_now_seconds", lambda: datetime(2026, 1, 1))
    monkeypatch.setattr(imp, "utc_now", lambda: datetime(2026, 1, 1, tzinfo=UTC))

    deep = "[" * 20_000 + "]" * 20_000
    past = "[" * 101 + "]" * 101
    shallow = "[" * 100 + "]" * 100
    w = BundleWriter(tmp_path / "b")
    with w.section("memories") as sink:
        sink.write(_head("notes", "deep", value=deep))
        sink.write(_head("notes", "past", value=past))
        sink.write(_head("notes", "shallow", value=shallow))
        sink.write(_head("team", "deep", value=deep))
        sink.write(_head("team", "past", value=past))
        sink.write(_head("team", "shallow", value=shallow))
        sink.write(_head("team", "gone", value=deep, status="tombstoned"))  # left out
    _finish(w, {"source": {"deployment_id": SOURCE}})
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[
            NsDecision("acme", "notes", "acme", "notes", "create"),
            NsDecision("acme", "team", "acme", "team", "merge"),
        ],
        subjects=[],
        problems=[],
        proposals={},
    )
    _in_use(monkeypatch)
    await imp.check(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert [x.split(":")[0] for x in p.problems] == [
        "acme/notes memory 'deep'",
        "acme/notes memory 'past'",
        "acme/team memory 'deep'",
        "acme/team memory 'past'",
    ], p.problems
    assert all("its value is nested deeper than Loom reads" in x for x in p.problems)


async def test_a_merge_lands_a_cited_fact_without_its_grade_and_references() -> None:
    """Fails when the dry run names an accepted fact that cites a document as one the
    target refuses, or a merge writes its references into the target's namespace:
    `memory.bulk_set` takes no `cited` grade, and the references name documents of the
    source."""
    from server.cli import instance_import as imp
    from server.identity.api.models import _SnapshotMemoryRow
    from server.knowledge.domain import citation_pointer
    from server.memory.api.models_bulk import _BulkSetEntry
    from server.memory.domain.grounding import CITED, VERBATIM

    reference = {
        "kind": "document",
        "namespace": "team",
        "key": "handbook",
        "version": 1,
        "sha256": "a" * 64,
        "doc_sha256": "d" * 64,
        "recheck": [f"21:32:{'b' * 64}"],
        "missed": 0,
    }
    stored = citation_pointer.wrap([reference])
    cited = _SnapshotMemoryRow.model_validate(
        _head("team", "cited", grounding=CITED, evidence=stored)
    )
    assert citation_pointer.parse(cited.grounding, cited.evidence, "team") == [reference]
    merge = NsDecision("acme", "team", "acme", "team", "merge")
    assert await imp._landing_problem(merge, cited, datetime(2026, 1, 1)) is None
    landed = _BulkSetEntry.model_validate(imp._bulk_entry(cited))
    assert (landed.grounding, landed.evidence) == ("", "")
    # Another grade's evidence lands as the source holds it.
    quoted = _SnapshotMemoryRow.model_validate(
        _head("team", "quoted", grounding=VERBATIM, evidence="we said so")
    )
    kept = _BulkSetEntry.model_validate(imp._bulk_entry(quoted))
    assert (kept.grounding, kept.evidence) == (VERBATIM, "we said so")


async def test_the_dry_run_names_a_document_address_postgres_cannot_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority `knowledge.upsert` refuses a document whose address holds
    a NUL character, which a ClickHouse source can hold: the apply would stop at it, in a
    created namespace or a merged one, but not in one it skips."""
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan
    from server.core import pg

    w = BundleWriter(tmp_path / "b")
    with w.section("documents") as sink:
        for ns, uri in (
            ("notes", "file:///ok"),
            *((ns, "file:///bad\x00name") for ns in ("notes", "team", "old")),
        ):
            sink.write({"org": "acme", "namespace": ns, "source_uri": uri, "user_id": "-"})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[
            NsDecision("acme", "notes", "acme", "notes", "create"),
            NsDecision("acme", "team", "acme", "team", "merge"),
            NsDecision("acme", "old", "acme", "old", "skip"),
        ],
        subjects=[],
        problems=[],
        proposals={},
    )
    _in_use(monkeypatch)
    await imp.check(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert p.problems == []  # the ClickHouse authority stores it
    monkeypatch.setattr(pg, "enabled", lambda: True)
    await imp.check(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert [x.split(" document ")[0] for x in p.problems] == ["acme/notes", "acme/team"]
    assert all("'file:///bad\\x00name'" in x for x in p.problems), p.problems
    assert all("source_uri holds a NUL character" in x for x in p.problems)


async def test_the_dry_run_names_the_refusals_the_target_cannot_take(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A source refusal this deployment cannot compile is named for each namespace it
    reaches, and a created namespace whose refusals would pass the target's regex budget
    is named too; a merge stores none of them, so it has no budget to pass."""
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan
    from server.memory.app import blacklist_guard

    async def stored(ch: Any, ids: list[str]) -> set[str]:
        return set()

    async def nearly_full(*_: Any) -> int:
        return blacklist_guard.REGEX_PROGRAM_PER_SCOPE - 1  # what the target already runs

    monkeypatch.setattr(imp, "_stored", stored)
    monkeypatch.setattr(blacklist_guard, "scope_program", nearly_full)
    w = BundleWriter(tmp_path / "b")
    with w.section("blacklist") as sink:
        for pattern in ("(a)\\1", "tok-[0-9]+"):  # a backreference: not RE2
            sink.write(
                {
                    "org": "acme",
                    "namespace": "*",
                    "pattern_id": str(uuid.uuid4()),
                    "pattern": pattern,
                    "pattern_type": "regex",
                }
            )
    with w.section("memories"):
        pass
    _finish(w, {"source": {"deployment_id": SOURCE}})
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[
            NsDecision("acme", "notes", "acme", "notes", "create"),
            NsDecision("acme", "team", "acme", "team", "merge"),
        ],
        subjects=[],
        problems=[],
        proposals={},
    )
    _in_use(monkeypatch)
    await imp.check(None, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert [x.split(": ", 1)[0] for x in p.problems] == ["acme/notes", "acme/notes", "acme/team"]
    assert "'(a)\\\\1' does not compile on the target" in p.problems[0], p.problems
    assert f"would pass {blacklist_guard.REGEX_PROGRAM_PER_SCOPE} RE2" in p.problems[1]
    assert "does not compile" in p.problems[2]


async def test_a_handle_the_target_revoked_is_refused_unless_the_source_revoked_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A revocation spans orgs: an account claimed under a handle the target revoked
    outright would land with no token that signs in. One the source revoked lands with none
    either way, and still takes no handle that holds access there."""
    from types import SimpleNamespace

    from fastapi import HTTPException

    from server.auth import self_signup
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan

    async def query_all(sql: str, params: dict[str, Any]) -> Any:
        return [{"subject": s, "reason": "operator"} for s in ("alice", "carol")]

    async def empowered(ch: Any, org: str, name: str) -> None:
        if name in ("bob", "dan"):
            raise HTTPException(409)

    async def stored(ch: Any, ids: list[str]) -> set[str]:
        return set()

    monkeypatch.setattr(self_signup, "refuse_empowered", empowered)
    monkeypatch.setattr(imp, "_stored", stored)
    w = BundleWriter(tmp_path / "b")
    with w.section("revoked") as sink:
        for name in ("Carol", "dan"):  # the source revoked them; read case-folded
            sink.write({"subject": name, "reason": "operator"})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    names = ("alice", "bob", "carol", "dan")
    p = Plan(
        bundle="b",
        orgs={"acme": "acme"},
        namespaces=[NsDecision("acme", n, "acme", n, "create", account="claim") for n in names],
        subjects=[],
        problems=[],
        proposals={},
    )
    ch: Any = SimpleNamespace(query_all=query_all)
    _in_use(monkeypatch)
    await imp.check(ch, Bundle.open(tmp_path / "b"), p, {"acme": EMPTY})
    assert [x.split("'")[1] for x in p.problems] == ["alice", "bob", "dan"], p.problems
    assert "'alice' is revoked on the target, in every org" in p.problems[0]
    assert all("already holds access" in x for x in p.problems[1:])
    assert p.proposals == {
        "subjects": {f"acme/{n}": {"claim": f"{n}-legacy"} for n in "alice bob dan".split()}
    }


async def test_the_dry_run_refuses_a_created_name_in_use_on_the_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The apply refuses a name the target holds data or state of with no namespace row, at
    every run: the dry run names it, with a name to land under instead, keyed by the source
    name. It reads the target org, as does the access check of a handle. A name with a row
    is this import's own (the plan refused any other), and a finished landing is not
    tested again."""
    from types import SimpleNamespace

    from fastapi import HTTPException

    from server.auth import self_signup
    from server.cli import instance_import as imp
    from server.cli.instance_plan import Plan

    async def query_all(sql: str, params: dict[str, Any]) -> Any:
        return []

    async def empowered(ch: Any, org: str, name: str) -> None:
        if (org, name) == ("corp", "fay"):
            raise HTTPException(409)

    monkeypatch.setattr(self_signup, "refuse_empowered", empowered)
    taken = ("notes", "docs-x", "eve", "u-gil-1a2b3c4d", "old", "kept")
    # The source org's names are free: only the target org's count.
    _in_use(monkeypatch, *(("corp", n) for n in taken), ("acme", "team"), ("acme", "fay"))
    w = BundleWriter(tmp_path / "b")
    _finish(w, {"source": {"deployment_id": SOURCE}})
    p = Plan(
        bundle="b",
        orgs={"acme": "corp"},
        namespaces=[
            NsDecision("acme", "notes", "corp", "notes", "create"),
            NsDecision("acme", "docs", "corp", "docs-x", "create"),  # the map renamed it
            NsDecision("acme", "team", "corp", "team", "create"),
            NsDecision("acme", "eve", "corp", "eve", "create", account="claim"),
            NsDecision("acme", "fay", "corp", "fay", "create", account="claim"),
            NsDecision("acme", "u-gil-1a2b3c4d", "corp", "u-gil-1a2b3c4d", "create", account="sso"),
            NsDecision("acme", "old", "corp", "old", "create"),
            NsDecision("acme", "kept", "corp", "kept", "create"),
        ],
        subjects=[],
        problems=[],
        proposals={},
    )
    target = TargetOrg(
        {"kept": {"kind": "memory", "active": True}},
        frozenset(),
        done=frozenset({("old", f"{SOURCE}/acme/old")}),
    )
    ch: Any = SimpleNamespace(query_all=query_all)
    await imp.check(ch, Bundle.open(tmp_path / "b"), p, {"corp": target})
    why = (
        "is in use on the target with no namespace row (it holds data, or a grant, a "
        "source, an erasure or a setting names it)"
    )
    assert p.problems == [
        f"acme: namespace 'notes': 'notes' {why}",
        f"acme: namespace 'docs': 'docs-x' {why}",
        f"acme: account 'eve': 'eve' {why}",
        "acme: account 'fay': 'fay' already holds access on the target (a grant, a namespace, "
        "a token, a task or a setting names it)",
        f"acme: account 'u-gil-1a2b3c4d': 'u-gil-1a2b3c4d' {why}",
    ]
    assert p.proposals == {
        "namespaces": {
            "acme/notes": {"rename": "notes-legacy"},
            "acme/docs": {"rename": "docs-x-legacy"},
        },
        "subjects": {
            "acme/eve": {"claim": "eve-legacy"},
            "acme/fay": {"claim": "fay-legacy"},
            "acme/u-gil-1a2b3c4d": {"claim": imp.legacy_name("u-gil-1a2b3c4d", account="sso")},
        },
    }


def test_a_landed_row_names_its_verifier_and_locker_as_the_plan_maps_them() -> None:
    from types import SimpleNamespace

    from server.cli import instance_import as imp

    subjects = {("acme", "alice"): "alice-legacy", ("acme", "sa:ci"): None}
    run: Any = SimpleNamespace(user_id=lambda o, u: u, subject=lambda o, s: subjects.get((o, s)))
    d = NsDecision("acme", "notes", "acme", "notes-legacy", "create")
    for verified, locked, want in (
        ("human:alice", "process:sa:ci", ("human:alice-legacy", "")),
        ("human:bob", "", ("", "")),  # no decision: no one
        ("process:consolidation", "", ("process:consolidation", "")),  # a pipeline's own
        ("a note", "human:alice", ("a note", "human:alice-legacy")),  # no subject named
    ):
        row = imp._row(
            run,
            d,
            _head("notes", "k", verified_by=verified, locked_by=locked, capture_origin="codex"),
        )
        assert (row.verified_by, row.locked_by) == want, verified
        assert "capture_origin" not in row.model_dump()


async def test_a_document_a_required_suite_holds_is_counted_and_the_import_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A required regression suite of the target holds one document: nothing of it is
    stored, the receipt counts it `documents_checks_required`, and the documents after
    it are written."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core.errors import ChecksRequiredError
    from server.knowledge.app import writes
    from server.knowledge.domain.document_gate import HeldDocument

    w = BundleWriter(tmp_path / "b")
    with w.section("documents") as sink:
        for uri in ("policy.md", "runbook.md"):
            sink.write({"org": "acme", "namespace": "notes", "source_uri": uri, "content": uri})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    landed: list[str] = []
    counted: list[str] = []

    async def held(ch: Any, org: str, ns: str, uri: str) -> bool:
        return False

    async def upsert(body: Any, *, review_route: str = "", hidden: Any = None) -> None:
        assert review_route == "instance.import"
        if body.source_uri == "policy.md":
            raise ChecksRequiredError(
                [HeldDocument(body.source_uri, "billing", 1, "missing", 0, 0, 0, "a" * 64)]
            )
        landed.append(body.source_uri)

    monkeypatch.setattr(imp, "_held_uri", held)
    monkeypatch.setattr(imp, "_for", lambda d: nullcontext())
    monkeypatch.setattr(writes, "handle_knowledge_upsert", upsert)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=None,
        by_source={("acme", "notes"): NsDecision("acme", "notes", "acme", "team", "merge")},
        count=lambda d, what, n=1: counted.append(what),
    )
    await imp._documents(run)
    assert landed == ["runbook.md"]
    assert counted == ["documents_checks_required", "documents"]


async def test_a_held_document_leaves_its_address_to_a_later_copy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two source namespaces merged into one target both hold an address and a required
    suite holds the first copy: nothing of it is stored, so the second copy is tried
    and written, and neither is counted as present."""
    from contextlib import nullcontext
    from types import SimpleNamespace

    from server.cli import instance_import as imp
    from server.core.errors import ChecksRequiredError
    from server.knowledge.app import writes
    from server.knowledge.domain.document_gate import HeldDocument

    w = BundleWriter(tmp_path / "b")
    with w.section("documents") as sink:
        for ns in ("notes", "scratch"):
            sink.write({"org": "acme", "namespace": ns, "source_uri": "policy.md", "content": ns})
    _finish(w, {"source": {"deployment_id": SOURCE}})
    landed: list[str] = []
    counted: list[str] = []

    async def held(ch: Any, org: str, ns: str, uri: str) -> bool:
        return bool(landed)

    async def upsert(body: Any, *, review_route: str = "", hidden: Any = None) -> None:
        assert review_route == "instance.import"
        if body.content == "notes":
            raise ChecksRequiredError(
                [HeldDocument(body.source_uri, "billing", 1, "missing", 0, 0, 0, "a" * 64)]
            )
        landed.append(body.content)

    monkeypatch.setattr(imp, "_held_uri", held)
    monkeypatch.setattr(imp, "_for", lambda d: nullcontext())
    monkeypatch.setattr(writes, "handle_knowledge_upsert", upsert)
    run: Any = SimpleNamespace(
        bundle=Bundle.open(tmp_path / "b"),
        ch=None,
        by_source={
            ("acme", ns): NsDecision("acme", ns, "acme", "team", "merge")
            for ns in ("notes", "scratch")
        },
        count=lambda d, what, n=1: counted.append(what),
    )
    await imp._documents(run)
    assert landed == ["scratch"]
    assert counted == ["documents_checks_required", "documents"]
