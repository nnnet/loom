"""Instance transfers over the API: the `instance.*` handlers and the worker that runs
what they queue, over an in-memory ledger and part store."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import io
import json
import os
import tarfile
import tempfile
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import timedelta
from itertools import pairwise
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pydantic
import pytest
from clickhouse_connect.driver.binding import format_bind_value

from server.auth.authz import UNWIELDED_NOTE
from server.cli import instance_jobs
from server.cli.instance_bundle import SECTIONS, BundleWriter, TransferRefused, pack
from server.core import org_registry
from server.core.ch_params import FIELD_BYTES
from server.core.datetimes import naive_utc_now
from server.core.errors import (
    AuthInsufficientError,
    NotFoundError,
    OrgSuspendedError,
    OverloadedError,
    PreconditionFailedError,
    ValidationError,
)
from server.identity.api.models_instance import (
    BundleGetPartInput,
    BundlePutPartInput,
    InstanceExportInput,
    InstanceImportInput,
    TransferDeleteInput,
    TransferGetInput,
    TransferListInput,
)
from server.identity.app import instance_transfers as h
from server.identity.domain.instance_map import (
    DELETED_VERSION,
    MAP_ORGS_MAX,
    MapError,
    load_map,
    named_orgs,
    parse_map,
    quoted,
)
from server.identity.store import instance_transfers as store
from server.observability.event_args import bounded_error
from server.operations.base import Role
from server.settings import settings
from tests.unit.ch_fake import RecordingCH
from tests.unit.clickhouse_local import CLICKHOUSE, KeptCH, ddl
from tests.unit.principals import acting_as, principal

ADMIN = principal(
    Role.PLATFORM_ADMIN, org="ops", namespaces=(), subject="root@example.com", service_account=False
)


class _Store:
    """The ledger's latest version per id, the parts and the org index, in memory."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        self.parts: dict[tuple[str, int], bytes] = {}
        self.orgs: set[tuple[str, str]] = set()
        self.erased: dict[str, Any] = {}  # erasure id: (when it was requested, its orgs)
        self.unfinished: set[str] = set()  # the erasures that have not completed
        self.fleet = h.TRANSFERS_MIGRATION  # the lowest schema a live replica runs
        self.held: set[str] = set()  # the leases another process holds
        self.pruned: dict[str, int] = {}  # each transfer's last older-version delete bound
        self.mapped: set[str] = set()  # transfers with an older version holding a map
        self.retired: set[str] = set()  # the orgs deleted here

    async def write(self, row: dict[str, Any]) -> None:
        assert set(row) == set(store.COLUMNS)
        held = self.rows.get(row["id"])
        if held is not None and held["map_yaml"]:
            self.mapped.add(row["id"])
        if held is None or row["version"] >= held["version"]:  # a tie: the last insert
            self.rows[row["id"]] = dict(row)

    async def get(self, transfer_id: str) -> dict[str, Any] | None:
        row = self.rows.get(transfer_id)
        return dict(row) if row else None

    async def recent(self, limit: int) -> list[dict[str, Any]]:
        listed = [r for r in self.rows.values() if r["status"] != "deleted"][:limit]
        return [{**r, "map_yaml": "", "result": ""} for r in listed]

    async def open_transfers(
        self, limit: int, idle_before: Any, *, refused: list[str]
    ) -> list[dict[str, Any]]:
        waiting = {t for o, t in self.orgs if o in refused}  # the org index's
        rows = [
            r
            for r in self.rows.values()
            if (
                r["status"] in ("queued", "running")
                or (r["status"] == "receiving" and r["updated_at"] < idle_before)
            )
            and (r["kind"] == "upload" or r["id"] not in waiting)
        ]
        return sorted(rows, key=lambda r: r["created_at"])[:limit]

    async def put_part(self, transfer_id: str, seq: int, data: bytes, expires_at: Any) -> None:
        self.parts[(transfer_id, seq)] = data

    async def part(self, transfer_id: str, seq: int) -> bytes:
        return self.parts.get((transfer_id, seq), b"")

    async def held_parts(self, transfer_id: str) -> list[int]:
        return sorted(seq for t, seq in self.parts if t == transfer_id)

    async def index_orgs(self, transfer_id: str, orgs: list[str], expires_at: Any) -> None:
        self.orgs |= {(o, transfer_id) for o in orgs}

    async def drop_parts(self, transfer_id: str) -> None:
        self.parts = {k: v for k, v in self.parts.items() if k[0] != transfer_id}

    async def drop_older_versions(self, transfer_id: str, below: int = DELETED_VERSION) -> None:
        self.pruned[transfer_id] = below
        held = self.rows.get(transfer_id)
        if held is not None and held["version"] < below:
            del self.rows[transfer_id]
        self.mapped.discard(transfer_id)

    async def leftovers(self, limit: int) -> list[dict[str, Any]]:
        held = {t for t, _seq in self.parts}
        left = [
            r
            for r in self.rows.values()
            if (r["status"] in ("deleted", "failed") and r["id"] in held)
            or (
                r["status"] == "failed"
                and r["kind"] == "import"
                and not r["map_yaml"]
                and r["id"] in self.mapped
            )
        ]
        return [{k: r[k] for k in ("id", "kind", "status", "version")} for r in left][:limit]

    async def erased_since(
        self, orgs: list[str], since: Any, *, unfinished: bool = False
    ) -> list[str]:
        after = since - timedelta(minutes=5)
        return sorted(
            e
            for e, (at, of) in self.erased.items()
            if (at >= after or (unfinished and e in self.unfinished))
            and (of is None or set(of) & set(orgs))
        )

    def erase(
        self, erasure_id: str, ago: timedelta = timedelta(), orgs: list[str] | None = None
    ) -> None:
        """An erasure requested `ago`, of `orgs` (by default, of whatever org is asked)."""
        self.erased[erasure_id] = (naive_utc_now() - ago, orgs)


@pytest.fixture
def ledger(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[_Store]:
    fake = _Store()
    # A run's scratch: no test sweeps or writes the system temp dir.
    monkeypatch.setattr(settings, "instance_transfer_work_dir", str(tmp_path / "scratch"))
    for name in (
        "write",
        "get",
        "recent",
        "open_transfers",
        "put_part",
        "part",
        "held_parts",
        "index_orgs",
        "drop_parts",
        "drop_older_versions",
        "leftovers",
        "erased_since",
    ):
        monkeypatch.setattr(store, name, getattr(fake, name))
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: True)
    from server.erasure.store import org_deletions

    async def retired_orgs(orgs: list[str]) -> list[str]:
        return [o for o in orgs if o in fake.retired]

    monkeypatch.setattr(org_deletions, "retired_orgs", retired_orgs)

    class _Lease:
        def __init__(self, name: str) -> None:
            self.name = name
            self.renewed_at = time.monotonic()

        @asynccontextmanager
        async def renewed(self) -> AsyncIterator[None]:
            yield

        async def release(self) -> None:
            pass

    async def take(name: str, **_: Any) -> _Lease | None:
        return None if name in fake.held else _Lease(name)

    async def fleet_at(ch: Any, migration: int) -> bool:
        return fake.fleet >= migration

    from server.auth import machines
    from server.core import leases

    monkeypatch.setattr(leases, "take", take)
    monkeypatch.setattr(machines, "fleet_at", fleet_at)
    with acting_as(ADMIN):
        yield fake


def _bundle(out: Path, orgs: list[str], held: list[str] | None = None) -> dict[str, Any]:
    """A bundle as an export writes one, every section empty, holding namespaces of `held`
    (its `orgs` unless given)."""
    w = BundleWriter(out)
    w.original(b"# Runbook\n")
    for name in sorted(SECTIONS):
        with w.section(name):
            pass
    return w.finish(
        {
            "source": {"deployment_id": "dep-1", "authority": "clickhouse"},
            "exported_at": "2026-01-01T00:00:00+00:00",
            "orgs": orgs,
            "namespaces": {o: ["n"] for o in (orgs if held is None else held)},
            "content": {o: ["n"] for o in orgs},
            "counts": {},
            "left_behind": {"code_repos": [], "knowledge_sources": [], "rows": []},
        }
    )


def _tar(tmp_path: Path, orgs: list[str], held: list[str] | None = None) -> bytes:
    src = tmp_path / uuid.uuid4().hex
    _bundle(src, orgs, held)
    out = io.BytesIO()
    pack(src, out)
    return out.getvalue()


async def _pass() -> int:
    """One worker pass, which runs with no request's auth: as the transfer's admin."""
    with acting_as(None):
        return await instance_jobs.run_pass()


async def _upload(data: bytes, part: int, *, sha256: bool = True) -> str:
    """Upload `data` in parts of `part` bytes, the last naming the tar's SHA-256 unless
    `sha256` is false (a browser cannot hash a large file in parts); the transfer id."""
    chunks = [data[i : i + part] for i in range(0, len(data), part)]
    tid = ""
    for seq, chunk in enumerate(chunks):
        last = seq == len(chunks) - 1
        t = await h.handle_put_part(
            BundlePutPartInput(
                transfer_id=tid,
                seq=seq,
                data_b64=base64.b64encode(chunk).decode(),
                last=last,
                sha256=hashlib.sha256(data).hexdigest() if last and sha256 else "",
            )
        )
        tid = t.id
    return tid


async def _download(tid: str) -> bytes:
    first = await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=0))
    parts = [first] + [
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=s))
        for s in range(1, first.parts)
    ]
    return b"".join(base64.b64decode(p.data_b64) for p in parts)


@pytest.mark.parametrize(
    "auth",
    [
        None,
        principal(Role.ORG_ADMIN, org="ops", namespaces=()),
        # Only a token that wields platform_admin: never a delegated token, the subject a
        # trusted caller acts for or a third-party client's session.
        principal(Role.PLATFORM_ADMIN, org="ops", namespaces=(), creator="root@example.com"),
        principal(
            Role.PLATFORM_ADMIN, org="ops", namespaces=(), impersonated_by="root@example.com"
        ),
        principal(Role.PLATFORM_ADMIN, org="ops", namespaces=(), session_id="family-1"),
    ],
)
async def test_only_a_platform_admins_own_token_reaches_a_transfer(
    ledger: _Store, auth: Any
) -> None:
    with acting_as(auth), pytest.raises(AuthInsufficientError, match="wields platform_admin") as e:
        await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert ledger.rows == {}
    # A token holding the role it does not wield is told why it counts as writer.
    held = auth is not None and Role.PLATFORM_ADMIN in auth.roles
    assert e.value.message.endswith(UNWIELDED_NOTE) is held


async def test_no_transfer_runs_with_auth_off(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(type(settings), "auth_actually_required", lambda self: False)
    with pytest.raises(AuthInsufficientError, match="auth on"):
        await h.handle_get(TransferGetInput(transfer_id="x"))


async def test_an_export_runs_as_its_admin_and_downloads_as_the_tar_it_stored(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The worker runs the engine as the admin who asked, names the bundle's orgs before
    it stores a part, and stores the tar in parts a download joins back, byte for byte,
    kept for LOOM_INSTANCE_BUNDLE_RETENTION_HOURS from when they are stored."""
    from server.cli import instance_export
    from server.memory.app.provenance import writer_actor
    from server.settings import settings

    seen: dict[str, Any] = {}

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        seen.update(orgs=orgs, namespaces=namespaces, actor=writer_actor())
        return _bundle(out, orgs)

    async def put_part(tid: str, seq: int, data: bytes, expires_at: Any) -> None:
        assert ("acme", tid) in ledger.orgs  # named first
        ledger.parts[(tid, seq)] = data
        seen.setdefault("expiries", set()).add(expires_at)

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(store, "put_part", put_part)
    monkeypatch.setattr(instance_jobs, "BUNDLE_PART_BYTES", 1024)
    monkeypatch.setattr(settings, "instance_bundle_retention_hours", 5)
    t = await h.handle_export(InstanceExportInput(orgs=["acme", "acme"]))
    assert (t.kind, t.status, t.orgs) == ("export", "queued", ["acme"])
    assert t.requested_by == "human:root@example.com"
    stored_at = naive_utc_now()
    assert await _pass() == 1
    (expires,) = seen.pop("expiries")
    assert seen == {"orgs": ["acme"], "namespaces": None, "actor": t.requested_by}
    assert timedelta(0) <= expires - stored_at - timedelta(hours=5) < timedelta(minutes=1)
    assert ledger.rows[t.id]["expires_at"] == expires
    done = await h.handle_get(TransferGetInput(transfer_id=t.id))
    assert done.status == "ready" and done.parts > 1 and done.attempts == 1
    assert done.result["namespaces"] == {"acme": ["n"]} and done.result["originals"] == 1
    data = await _download(t.id)
    assert (len(data), hashlib.sha256(data).hexdigest()) == (done.size, done.sha256)
    assert await _pass() == 0  # nothing left open


async def test_an_erasure_since_the_export_drops_its_bundle(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        ledger.erase("e1")  # requested while the export ran
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    await _pass()
    failed = ledger.rows[t.id]
    assert failed["status"] == "failed" and "erasures of its orgs" in failed["error"]
    # The bundle is gone; the row naming its org stays for the erasure's step to find.
    assert "e1" in failed["error"] and ledger.parts == {} and ledger.orgs == {("acme", t.id)}


async def test_an_export_the_engine_refuses_is_named_by_its_orgs_before_the_engine_runs(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The engine refuses the export (an original it cannot read back): the refusal names
    the document, and an erasure finds the transfer by the org index, written when it was
    queued, and by its run before the engine when the queue's write failed."""
    from server.cli import instance_export

    async def export(ch: Any, **_: Any) -> dict[str, Any]:
        raise TransferRefused("acme/n document 's3://b/plan.pdf': its original cannot be read")

    monkeypatch.setattr(instance_export, "export", export)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert ledger.orgs == {("acme", t.id)}  # from its queuing
    # One whose queue-time write of its orgs failed is named by its run before the engine.
    index_orgs = store.index_orgs

    async def lost(*_: Any) -> None:
        raise OSError("the org index cannot be written")

    monkeypatch.setattr(store, "index_orgs", lost)
    with pytest.raises(OSError):
        await h.handle_export(InstanceExportInput(orgs=["beta"]))
    monkeypatch.setattr(store, "index_orgs", index_orgs)
    (unnamed,) = (i for i, r in ledger.rows.items() if r["orgs"] == ["beta"])
    assert await _pass() + await _pass() == 2  # one transfer a pass
    for tid, org in ((t.id, "acme"), (unnamed, "beta")):
        failed = ledger.rows[tid]
        assert failed["status"] == "failed" and "plan.pdf" in failed["error"]
        assert (org, tid) in ledger.orgs


async def test_an_export_waits_out_an_erasure_requested_moments_ago(ledger: _Store) -> None:
    """An export queued within the clock margin of an erasure would fail at its end."""
    ledger.erase("e0", ago=timedelta(minutes=2))
    with pytest.raises(OverloadedError, match="e0") as refused:
        await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert refused.value.extra["retry_after_s"] == 300 and ledger.rows == {}
    ledger.erased = {"e0": (naive_utc_now() - timedelta(minutes=11), None)}
    assert (await h.handle_export(InstanceExportInput(orgs=["acme"]))).status == "queued"


async def test_a_transfer_waits_for_an_erasure_that_has_not_completed(
    ledger: _Store, tmp_path: Path
) -> None:
    """An erasure requested long ago and still running may yet find a transfer by the org
    index and blank it: the export and the import wait until it completes, and an upload,
    whose orgs only its run reads, is refused with the erasure named, and no index row."""
    ledger.erase("e1", timedelta(hours=1), orgs=["a"])
    ledger.unfinished.add("e1")
    held_back = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    failed = ledger.rows[held_back]
    assert failed["status"] == "failed" and "e1" in failed["error"]
    assert not {tid for _, tid in ledger.orgs} & {held_back}
    assert not any(tid == held_back for tid, _ in ledger.parts)  # dropped as it failed
    ledger.unfinished.discard("e1")  # it completed
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    assert ledger.rows[bundle]["status"] == "ready"
    ledger.erase("e0", timedelta(hours=1), orgs=["t"])
    ledger.unfinished.add("e0")
    imp = InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}")
    for queue in (h.handle_export(InstanceExportInput(orgs=["t"])), h.handle_import(imp)):
        with pytest.raises(OverloadedError, match="e0") as refused:
            await queue
        assert refused.value.extra["retry_after_s"] == 300
    assert [r["kind"] for r in ledger.rows.values()] == ["upload", "upload"]
    ledger.unfinished.clear()
    assert (await h.handle_export(InstanceExportInput(orgs=["t"]))).status == "queued"
    assert (await h.handle_import(imp)).status == "queued"


async def test_a_stored_bundle_an_erasure_reached_since_is_never_served(
    ledger: _Store, tmp_path: Path
) -> None:
    """An erasure the step did not reach (a build that predates it) still drops the bundle
    the next time it is read."""
    tid = await _upload(_tar(tmp_path, ["acme"]), 700)
    await _pass()
    assert ledger.rows[tid]["status"] == "ready"
    ledger.erase("e2")
    with pytest.raises(PreconditionFailedError, match="e2"):
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=0))
    assert ledger.rows[tid]["status"] == "failed" and ledger.parts == {}
    with pytest.raises(PreconditionFailedError, match="not a stored bundle"):
        await h.handle_import(InstanceImportInput(bundle_id=tid))


async def test_an_upload_is_checked_and_named_by_its_manifests_orgs(
    ledger: _Store, tmp_path: Path
) -> None:
    data = _tar(tmp_path, ["b", "a"])
    tid = await _upload(data, 700)
    row = ledger.rows[tid]
    assert (row["kind"], row["status"], row["orgs"]) == ("upload", "queued", [])
    await _pass()
    ready = await h.handle_get(TransferGetInput(transfer_id=tid))
    assert (ready.status, ready.orgs, ready.size) == ("ready", ["a", "b"], len(data))
    assert ledger.orgs == {("a", tid), ("b", tid)}
    assert await _download(tid) == data
    unnamed = await _upload(data, 700, sha256=False)
    await _pass()
    assert ledger.rows[unnamed]["sha256"] == ready.sha256 == hashlib.sha256(data).hexdigest()


async def test_an_upload_naming_a_deleted_org_fails_and_keeps_nothing(
    ledger: _Store, tmp_path: Path
) -> None:
    ledger.retired = {"b"}
    tid = await _upload(_tar(tmp_path, ["a", "b"]), 4096)
    await _pass()
    row = ledger.rows[tid]
    assert (row["status"], ledger.parts, ledger.orgs) == ("failed", {}, set())
    assert "orgs it names were deleted here (b)" in row["error"]


async def test_an_upload_whose_bytes_are_not_its_sha256_fails_and_keeps_nothing(
    ledger: _Store, tmp_path: Path
) -> None:
    data = _tar(tmp_path, ["a"])
    tid = await _upload(data, 700)
    ledger.parts[(tid, 1)] = b"x" * 700  # another part 1
    await _pass()
    assert ledger.rows[tid]["status"] == "failed" and ledger.parts == {}
    assert "not the bytes its sha256 names" in ledger.rows[tid]["error"]
    # The last part again, its answer lost: the failure, not the upload as stored.
    chunks = [data[i : i + 700] for i in range(0, len(data), 700)]
    end = BundlePutPartInput(
        transfer_id=tid,
        seq=len(chunks) - 1,
        data_b64=base64.b64encode(chunks[-1]).decode(),
        last=True,
        sha256=hashlib.sha256(data).hexdigest(),
    )
    with pytest.raises(PreconditionFailedError, match="failed: .*not the bytes its sha256 names"):
        await h.handle_put_part(end)
    assert ledger.parts == {}


async def test_an_upload_whose_manifest_holds_namespaces_of_another_org_fails(
    ledger: _Store, tmp_path: Path
) -> None:
    """The plan reads the manifest's namespaces and the index names its orgs: a bundle
    whose two differ, which no export writes, is refused before it is named. An org the
    manifest lists twice is one org."""
    tid = await _upload(_tar(tmp_path, ["a"], held=["a", "b"]), 4096)
    await _pass()
    row = ledger.rows[tid]
    assert (row["status"], ledger.parts, ledger.orgs) == ("failed", {}, set())
    # The refusal names the bundle's file, never the worker's temporary directory.
    assert row["error"].startswith("the bundle's manifest.json is not shaped as an export")
    twice = await _upload(_tar(tmp_path, ["a", "a"]), 4096)
    await _pass()
    assert (ledger.rows[twice]["status"], ledger.rows[twice]["orgs"]) == ("ready", ["a"])


async def test_an_upload_refused_for_a_long_member_name_keeps_its_first_2000_characters(
    ledger: _Store,
) -> None:
    member = tarfile.TarInfo("x" * 3000)
    member.size = 1
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w", format=tarfile.PAX_FORMAT) as tar:
        tar.addfile(member, io.BytesIO(b"x"))
    tid = await _upload(out.getvalue(), 4096)
    await _pass()
    row = ledger.rows[tid]
    assert row["status"] == "failed" and row["error"] == f"'{'x' * 3000}'"[:2000]


async def test_a_part_that_lands_after_its_upload_ended_does_not_revert_it(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A part slow to land, or retried, writes its row from a read taken before the upload's
    last part, or from the row the last part read: the queued row stays, whatever the
    clocks and whichever insert lands last."""
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    reads = [dict(ledger.rows[t.id])]  # what a slow part 1 read
    await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one))
    reads.append(dict(ledger.rows[t.id]))  # what the last part, and a stalled part 1, read
    sha = hashlib.sha256(b"xxx").hexdigest()
    end = BundlePutPartInput(transfer_id=t.id, seq=2, data_b64=one, last=True, sha256=sha)
    await h.handle_put_part(end)
    for read in reads:

        async def stale(transfer_id: str, read: dict[str, Any] = read) -> dict[str, Any]:
            return read

        monkeypatch.setattr(h, "_get", stale)
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one))
        row = ledger.rows[t.id]
        assert (row["status"], row["parts"], row["sha256"]) == ("queued", 3, sha)


async def test_parts_come_in_order_and_the_last_names_the_tars_sha256(ledger: _Store) -> None:
    one = base64.b64encode(b"x").decode()
    with pytest.raises(ValidationError, match="starts at part 0"):
        await h.handle_put_part(BundlePutPartInput(seq=1, data_b64=one))
    with pytest.raises(ValidationError, match="not base64"):
        await h.handle_put_part(BundlePutPartInput(seq=0, data_b64="x"))
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    with pytest.raises(ValidationError, match="skips part 1"):
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=2, data_b64=one))
    again = await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=0, data_b64=one))
    assert again.parts == 1  # a retried part
    sha = hashlib.sha256(b"xx").hexdigest()
    end = BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one, last=True, sha256=sha)
    queued = await h.handle_put_part(end)
    assert queued.status == "queued"
    # The last part again, its answer lost: the upload as it stands, nothing written.
    assert await h.handle_put_part(end) == queued
    with pytest.raises(PreconditionFailedError, match="not an upload taking parts"):
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=0, data_b64=one))


async def test_a_part_stored_as_its_upload_is_deleted_is_dropped(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delete that lands between a part's read of its upload and its write wins: the
    deleted version is the last, and the part is dropped."""
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    stored = ledger.put_part

    async def put_part(tid: str, seq: int, data: bytes, expires_at: Any) -> None:
        await stored(tid, seq, data, expires_at)
        await h.handle_delete(TransferDeleteInput(transfer_id=tid))

    monkeypatch.setattr(store, "put_part", put_part)
    with pytest.raises(NotFoundError):
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one))
    assert ledger.rows[t.id]["status"] == "deleted" and ledger.parts == {}


async def test_a_part_stored_after_a_delete_dropped_the_parts_is_refused(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A delete writes the deleted version before it drops the parts: a part that comes
    after the drop finds the upload deleted."""
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    dropped = ledger.drop_parts
    answers: list[Any] = []

    async def drop_parts(tid: str) -> None:
        await dropped(tid)
        if not answers:  # the part, sent while the delete runs
            try:
                answers.append(
                    await h.handle_put_part(
                        BundlePutPartInput(transfer_id=tid, seq=1, data_b64=one)
                    )
                )
            except NotFoundError as e:
                answers.append(e)

    monkeypatch.setattr(store, "drop_parts", drop_parts)
    await h.handle_delete(TransferDeleteInput(transfer_id=t.id))
    assert isinstance(answers[0], NotFoundError) and ledger.parts == {}
    assert ledger.rows[t.id]["status"] == "deleted" and t.id in ledger.pruned


async def test_a_delete_retried_after_a_failed_drop_drops_what_is_left(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    dropped = ledger.drop_parts

    async def timeout(transfer_id: str) -> None:
        raise ConnectionError("the delete timed out waiting for its replicas")

    monkeypatch.setattr(store, "drop_parts", timeout)
    with pytest.raises(ConnectionError):
        await h.handle_delete(TransferDeleteInput(transfer_id=tid))
    assert ledger.rows[tid]["status"] == "deleted" and ledger.parts
    monkeypatch.setattr(store, "drop_parts", dropped)
    ledger.pruned.clear()
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=tid))).status == "deleted"
    assert ledger.parts == {} and tid in ledger.pruned


async def test_a_leftover_whose_drop_fails_does_not_stop_the_queue(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    dropped = ledger.drop_parts

    async def drop_parts(tid: str) -> None:
        if tid == "left":
            raise ConnectionError("the delete timed out waiting for its replicas")
        await dropped(tid)

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(store, "drop_parts", drop_parts)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    ledger.rows["left"] = {**ledger.rows[t.id], "id": "left", "status": "deleted"}
    ledger.parts[("left", 0)] = b"x"
    assert await _pass() == 1
    assert ledger.rows[t.id]["status"] == "ready" and ("left", 0) in ledger.parts


async def test_a_part_past_its_uploads_retention_fails_the_upload(ledger: _Store) -> None:
    """The parts of an upload expire by TTL at the retention from its first part: a part
    after it ends the upload, which would hold only its later parts, and names why."""
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    ledger.rows[t.id]["expires_at"] = naive_utc_now() - timedelta(seconds=1)
    with pytest.raises(PreconditionFailedError, match="RETENTION_HOURS\\); upload it again"):
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one))
    row = ledger.rows[t.id]
    assert row["status"] == "failed" and "ran past the retention" in row["error"]
    assert ledger.parts == {}


async def test_a_part_stored_as_the_idle_check_fails_its_upload_is_refused(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The idle check's failed version wins over a part's row written meanwhile: the part
    is answered with the failure, not stored as if the upload took it."""
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    stored = ledger.put_part

    async def put_part(tid: str, seq: int, data: bytes, expires_at: Any) -> None:
        await stored(tid, seq, data, expires_at)
        ledger.rows[tid]["updated_at"] -= timedelta(hours=2)  # as the idle scan read it
        assert await _pass() == 1

    monkeypatch.setattr(store, "put_part", put_part)
    with pytest.raises(PreconditionFailedError, match="failed: the upload took no part"):
        await h.handle_put_part(BundlePutPartInput(transfer_id=t.id, seq=1, data_b64=one))
    assert ledger.rows[t.id]["status"] == "failed" and ledger.parts == {}


async def test_an_upload_that_stops_taking_parts_is_failed_and_dropped(ledger: _Store) -> None:
    one = base64.b64encode(b"x").decode()
    t = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    assert await _pass() == 0  # still taking parts
    ledger.rows[t.id]["updated_at"] -= timedelta(hours=2)
    assert await _pass() == 1
    assert ledger.rows[t.id]["status"] == "failed" and ledger.parts == {}
    assert "took no part" in ledger.rows[t.id]["error"]


def _planned(problems: list[str], digest: str = "d1" * 8) -> Any:
    plan = SimpleNamespace(problems=problems, digest=digest)
    return SimpleNamespace(
        plan=plan, targets={}, orgs=["t"], lines=["  namespace a/n → create t/n"]
    )


async def _imported(
    ledger: _Store,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    planned: Any,
    *,
    erase: bool = False,
    erase_org: str = "t",
    suspend_at_hold: bool = False,
    **inp: Any,
) -> dict[str, Any]:
    """The import transfer of an uploaded bundle once the worker ran it; with `erase`, an
    erasure of `erase_org` (by default the target org) is requested while the run plans;
    with `suspend_at_hold`, the target org is suspended as the run holds it."""
    from server.auth import tenancy
    from server.cli import instance_import

    held: list[Any] = []

    async def plan_import(ch: Any, bundle: Any, rules: Any) -> Any:
        assert bundle.manifest["orgs"] == ["a"] and rules.orgs == {"a": "t"}
        if erase:
            ledger.erase("e1", orgs=[erase_org])
        return planned

    async def apply(ch: Any, bundle: Any, p: Any, targets: Any) -> dict[str, Any]:
        assert held == ["t"]  # the target orgs are admitted first
        return {"namespaces": 1}

    async def ensure_held(org: str, auth: Any) -> None:
        if suspend_at_hold:
            raise OrgSuspendedError(org, "suspended")
        held.append(org)

    monkeypatch.setattr(instance_import, "plan_import", plan_import)
    monkeypatch.setattr(instance_import, "apply", apply)
    monkeypatch.setattr(tenancy, "ensure_held", ensure_held)
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    t = await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}", **inp))
    assert t.orgs == ["a"] and t.bundle_id == bundle
    # The map names the source's subjects and the target's, from when it is queued.
    assert {("a", t.id), ("t", t.id)} <= ledger.orgs
    await _pass()
    return ledger.rows[t.id]


async def test_a_map_is_parsed_off_the_event_loop(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A map runs to 1,000,000 characters, which PyYAML parses for about a second and
    whose keys' prefixes take a third of one to name: the handler that queues the import
    and the worker that runs it do both in a thread."""
    ran_in: dict[str, list[threading.Thread]] = {"load_map": [], "named_orgs": []}
    for name in ran_in:
        real = getattr(h, name)

        def traced(*args: Any, _real: Any = real, _name: str = name) -> Any:
            ran_in[_name].append(threading.current_thread())
            return _real(*args)

        monkeypatch.setattr(h, name, traced)
        monkeypatch.setattr(instance_jobs, name, traced)
    assert (await _imported(ledger, monkeypatch, tmp_path, _planned([])))["status"] == "done"
    for threads in ran_in.values():
        assert len(threads) == 2 and threading.main_thread() not in threads


async def test_an_import_plans_first_and_writes_only_the_plan_reviewed(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    digest, other = "d1" * 8, "d0" * 8  # a plan's digest: 16 hex characters
    for shape in ("d1", digest.upper(), digest + "0"):
        with pytest.raises(pydantic.ValidationError, match="expect_plan"):
            InstanceImportInput(bundle_id="b", expect_plan=shape)
    dry = await _imported(ledger, monkeypatch, tmp_path, _planned([]))
    assert dry["status"] == "done"
    assert json.loads(dry["result"]) == {"plan": ["  namespace a/n → create t/n"], "digest": digest}
    stale = await _imported(
        ledger, monkeypatch, tmp_path, _planned([]), apply=True, expect_plan=other
    )
    assert (
        stale["status"] == "failed" and f"'{other}' is not this plan ({digest})" in stale["error"]
    )
    ran = await _imported(
        ledger, monkeypatch, tmp_path, _planned([]), apply=True, expect_plan=digest
    )
    assert ran["status"] == "done" and json.loads(ran["result"])["receipt"] == {"namespaces": 1}
    refused = await _imported(ledger, monkeypatch, tmp_path, _planned(["x"]), apply=True)
    assert refused["status"] == "failed" and "1 problem(s)" in refused["error"]
    assert json.loads(refused["result"])["plan"]
    # Only the bundle an import applied is named by the target org: an erasure there
    # drops it, as it holds what landed there.
    named = {
        r["bundle_id"] for r in (dry, stale, ran, refused) if ("t", r["bundle_id"]) in ledger.orgs
    }
    assert named == {ran["bundle_id"]}


async def test_an_import_is_not_applied_after_an_erasure_in_its_orgs(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An erasure in an org the import names, requested while it plans, ends it unapplied,
    with no map or plan: the bundle may carry what it deletes."""
    row = await _imported(
        ledger, monkeypatch, tmp_path, _planned([]), erase=True, apply=True, expect_plan="d1" * 8
    )
    assert (row["status"], row["map_yaml"], row["result"]) == ("failed", "", "")
    assert "requested since the import was queued (e1)" in row["error"]
    # Nor an older version holding the map; the outcome itself stays.
    assert ledger.pruned[row["id"]] == row["version"] and row["id"] not in ledger.mapped
    assert ledger.rows[row["bundle_id"]]["status"] == "ready"  # it holds no target org


async def test_an_import_an_erasure_of_its_source_ended_drops_the_bundle_too(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An erasure run by a build without the step that drops bundles leaves the bundle
    stored: the import it ends drops it."""
    row = await _imported(
        ledger,
        monkeypatch,
        tmp_path,
        _planned([]),
        erase=True,
        erase_org="a",
        apply=True,
        expect_plan="d1" * 8,
    )
    assert (row["status"], row["map_yaml"]) == ("failed", "")
    bundle = ledger.rows[row["bundle_id"]]
    assert bundle["status"] == "failed" and "(e1)" in bundle["error"]
    assert not [k for k in ledger.parts if k[0] == bundle["id"]]


async def test_an_erased_imports_older_map_goes_at_the_next_pass_if_its_run_could_not(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The run that ends an import an erasure reached cannot delete the older versions that
    hold its map (a timeout, a crash between the two): the next pass does."""
    pruned = ledger.drop_older_versions

    async def timeout(transfer_id: str, below: int = DELETED_VERSION) -> None:
        raise ConnectionError("the delete timed out waiting for its replicas")

    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    t = await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}"))
    ledger.erase("e1")
    monkeypatch.setattr(store, "drop_older_versions", timeout)
    with pytest.raises(ConnectionError):
        await _pass()
    row = ledger.rows[t.id]
    assert (row["status"], row["map_yaml"]) == ("failed", "") and t.id in ledger.mapped
    monkeypatch.setattr(store, "drop_older_versions", pruned)
    assert await _pass() == 0
    assert t.id not in ledger.mapped and ledger.pruned[t.id] == ledger.rows[t.id]["version"]


def test_a_map_reads_a_yaml_alias_as_its_one_value() -> None:
    """PyYAML reads an alias as a reference to its anchor's value. One a rule takes as a
    list is refused like any list, however it refers to itself or chains, before any read
    of the whole tree; one string named in every entry is read once."""
    chain = "".join(f"  acme/u{i}: &a{i} [*a{i - 1}]\n" for i in range(1, 2000))
    for text in ("subjects:\n  acme/x: &a [*a]\n", f"subjects:\n  acme/u0: &a0 [x]\n{chain}"):
        with pytest.raises(MapError, match="^subjects.'acme/(x|u0)': expected a target subject"):
            load_map(text)
    shared = "\n".join(f"  acme/u{i}: *s" for i in range(1, 1000))
    checked: list[str] = []

    def valid_unicode(text: str) -> bool:
        checked.append(text)
        return True

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr("server.identity.domain.instance_map.valid_unicode", valid_unicode)
        rules = load_map(f"subjects:\n  acme/u0: &s {'x' * 10_000}\n{shared}")
    assert {r.target for r in rules.subjects.values()} == {"x" * 10_000}
    assert len(checked) == 1001  # the 1000 keys, and the one string their targets name


@pytest.mark.parametrize(
    ("text", "shown", "kept_out"),
    [
        (
            "subjects:\n  acme/alice@example.com: {claim: ''}",
            "subjects.'acme/alice@example.com'.claim: expected a name",
            "alice@example.com",
        ),
        ("subjects:\n  bob@example.com: drop", "subjects.'bob@example.com': keys are", "bob@"),
        (
            'namespaces:\n  "acme/it\'s": {rename: a, merge: b}',
            "namespaces.'acme/it\"s': give one of",
            "acme/it",
        ),
        # A number among the keys: named as a refusal, not a 500 from sorting them.
        ("carol@example.com: 1\n2: x", "unknown map keys: '2', 'carol@example.com'", "carol@"),
        # A line break in a key, which the log row would cut the message at, inside its
        # quotes: YAML's \L is U+2028, and its \n a newline.
        (
            'subjects:\n  "acme/dave@example.com\\L": 1',
            "subjects.'acme/dave@example.com': expected a target subject",
            "dave@",
        ),
        (
            'subjects:\n  "acme/erin@\\nexample.com": 1',
            "subjects.'acme/erin@ example.com'",
            "erin@",
        ),
        # A lone surrogate, from YAML's \u escape, in a key or a value: refused by the entry,
        # shown as its escape, as no plan line or response holds it.
        (
            'subjects:\n  "acme/frank@example.com\\ud800": keep',
            "subjects.'acme/frank@example.com\\ud800': holds a lone surrogate",
            "frank@",
        ),
        (
            'subjects:\n  acme/hal@example.com: "x\\ud800"',
            "subjects.'acme/hal@example.com': holds a lone surrogate",
            "hal@",
        ),
        (
            'orgs:\n  acme: "ivy@example.com\\ud800"',
            "orgs.'acme': names an org no cell may hold: ",
            "ivy@",
        ),
        (
            'orgs:\n  gina@example.com: "-"',
            "orgs.'gina@example.com': names an org no cell may hold: an org name is empty",
            "gina@",
        ),
    ],
)
def test_a_map_refusal_names_its_key_to_the_admin_and_not_to_the_request_log(
    text: str, shown: str, kept_out: str
) -> None:
    """The 422 names the entry's key, often an email, for the admin to fix it; the failed
    request's log row, filed under the admin's org where no erasure of the key's org or
    subject reaches, keeps every quoted span out, so it never holds the key."""
    with pytest.raises(MapError) as refused:
        load_map(text)
    assert shown in str(refused.value)
    str(refused.value).encode()  # no lone surrogate: a response encodes the message
    _, logged = bounded_error(refused.value)
    assert kept_out not in logged and logged


async def test_an_export_names_an_org_the_cell_does_not_hold_and_not_to_the_request_log(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The 422 names the org the cell does not hold for the admin; the failed request's
    log row, which keeps quoted spans out, does not."""
    from server.auth import tenancy

    async def is_held(org: str) -> bool:
        return org != "elsewhere"

    monkeypatch.setattr(tenancy, "is_held", is_held)
    with pytest.raises(ValidationError) as refused:
        await h.handle_export(InstanceExportInput(orgs=["acme", "elsewhere"]))
    assert "this cell does not hold 'elsewhere'" in str(refused.value) and ledger.rows == {}
    assert "elsewhere" not in bounded_error(refused.value)[1]


async def test_an_import_refuses_a_map_that_does_not_parse_and_names_every_org_one_may(
    ledger: _Store, tmp_path: Path
) -> None:
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    bad = "namespaces: {a/n: {rename: x, merge: y}}"
    with pytest.raises(ValidationError, match="namespaces.'a/n': give one of rename or merge"):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml=bad))
    # Where the parser stopped, and where the bracket left open starts.
    unclosed = "orgs: [a\n"
    at = "not YAML: line 2, column 1, in what starts at line 1, column 7"
    with pytest.raises(ValidationError, match=at):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml=unclosed))
    assert [r["kind"] for r in ledger.rows.values()] == ["upload"]
    # Entries for orgs the bundle does not hold, which the plan refuses, still name their
    # subjects: an org's name may hold `/`, so a key names each of its prefixes.
    other = (
        "orgs: {a: t, b: u}\nnamespaces: {c/n: create}\n"
        "subjects: {acme/eu/bob@corp.com: bob@new.com}"
    )
    t = await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml=other))
    named = {org for org, tid in ledger.orgs if tid == t.id}
    assert named == {"a", "t", "b", "u", "c", "acme", "acme/eu"}
    # Not the bundle it reads, whose rows land nowhere until an import applies them.
    assert {org for org, tid in ledger.orgs if tid == bundle} == {"a"}
    # A character YAML reads nowhere has no line: its place in the text instead.
    with pytest.raises(ValidationError, match="not YAML: character 7"):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: \x07"))
    # One nested deeper than the parser reads is refused, not a server error.
    with pytest.raises(ValidationError, match="not YAML: it nests deeper than the parser"):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="[" * 100_000))
    # A value the parser cannot convert: a number past 4300 digits, a 13th month.
    for value in ("1" * 5000, "2026-13-45"):
        with pytest.raises(ValidationError, match="holds a number or a date it cannot read"):
            await h.handle_import(
                InstanceImportInput(bundle_id=bundle, map_yaml=f"orgs: {{a: {value}}}")
            )


def test_a_maps_orgs_are_bounded_by_an_orgs_name_and_by_their_count() -> None:
    """A key may name an org as long as an org's name, and a map naming more orgs than one
    import's index takes is refused: the set stays small whatever the keys."""
    slashes = "a" + "/x" * 1024  # longer than a YAML key: as `parse_map` takes it
    named = named_orgs(["a"], parse_map({"subjects": {slashes: "keep"}}))
    assert max(len(o) for o in named) == 2047 and len(named) == 1024
    with pytest.raises(ValidationError, match="names an org longer than 2048 bytes"):
        named_orgs(["a"], parse_map({"subjects": {slashes + "/x": "keep"}}))
    # The longest org a cell records is named; one character more is refused.
    assert "a" * 2048 in named_orgs(["a"], parse_map({"subjects": {"a" * 2048 + "/bob": "keep"}}))
    with pytest.raises(ValidationError, match="names an org longer than 2048 bytes"):
        named_orgs(["a"], parse_map({"subjects": {"a" * 2049 + "/bob": "keep"}}))
    many = "\n".join(f"  o{i}/bob: keep" for i in range(MAP_ORGS_MAX))
    with pytest.raises(ValidationError, match=f"names more than {MAP_ORGS_MAX} orgs"):
        named_orgs(["a"], load_map(f"subjects:\n{many}"))
    # Bytes, not characters: 2048 of a 4-byte character are 8192 bytes. An `orgs` entry,
    # source or target, is measured too, and no cell holds an org that names no tenant or
    # holds a NUL.
    wide = "\U0001f600" * 2048
    for rules, entry in (
        ({"subjects": {wide + "/bob": "keep"}}, "subjects.'\U0001f600"),
        ({"orgs": {wide: "a"}}, "orgs.'\U0001f600"),
        ({"orgs": {"a": wide}}, "orgs.'a'"),
        ({"orgs": {"a": "b\x00c"}}, "orgs.'a'"),
        ({"orgs": {"-": "a"}}, "orgs.'-'"),
        ({"subjects": {"b\x00c/bob": "keep"}}, "subjects.'b\x00c/bob'"),
    ):
        with pytest.raises(ValidationError, match="': names an org no cell may hold: ") as refused:
            named_orgs(["a"], parse_map(rules))
        assert str(refused.value).startswith(entry)
    assert named_orgs(["a"], parse_map({"orgs": {"a": "\U0001f600" * 512}}))[0] == "a"
    # A prefix that names no tenant, which no erasure is of, is passed over: an org whose
    # name starts with `/` takes entries.
    rules = parse_map({"namespaces": {"/acme/notes": "skip"}, "subjects": {"-/bob": "drop"}})
    assert named_orgs(["a"], rules) == ["/acme", "a"]


@pytest.mark.parametrize("orgs", ["false", "no", "0", "''", "[]"])
def test_a_map_whose_orgs_is_not_a_mapping_is_refused(orgs: str) -> None:
    """Only a missing or empty `orgs` renames nothing: `false` is no mapping of orgs."""
    with pytest.raises(ValidationError, match="orgs: expected <source org>: <target org>"):
        load_map(f"orgs: {orgs}")
    assert load_map("orgs:").orgs == load_map("orgs: {}").orgs == {}


async def test_a_ledger_row_holding_a_lone_surrogate_is_written_with_a_mark_for_it() -> None:
    """A row's text may hold a lone surrogate, which no insert encodes: the row is written
    with a `?` for it, every other column as given, so the transfer still ends with its
    cause rather than failing its write."""
    written: list[dict[str, Any]] = []

    class _CH:
        async def insert(self, table: str, rows: list[dict[str, Any]], **_: Any) -> None:
            written.extend(rows)

    row = store.new_row("upload", "failed", "admin", 72, error="the bundle's \ud800 is twice")
    await store.write(row, ch=_CH())  # type: ignore[arg-type]
    assert written == [{**row, "error": "the bundle's ? is twice"}]


async def test_an_export_of_an_org_no_cell_may_hold_is_refused(ledger: _Store) -> None:
    """Outside cell mode every name is held: one no cell may hold is refused, by its size
    or its kind, before it is a query's parameter; one of 2048 bytes is exported."""
    for org, says in (
        ("\U0001f600" * 513, "org name is 2052 bytes, longer than the 2048 bytes"),
        ("\ud800", "a lone surrogate"),
        ("b\x00c", "holds a NUL"),
        ("-", "is empty, '-'"),
    ):
        with pytest.raises(ValidationError, match=says) as refused:
            await h.handle_export(InstanceExportInput(orgs=["acme", org]))
        assert str(refused.value).startswith(quoted(org) + ": ")
    with pytest.raises(ValidationError) as refused:
        await h.handle_export(InstanceExportInput(orgs=["acme"], namespaces=["ok", "n\ud800"]))
    assert str(refused.value) == "namespaces 'n\\ud800': holds a lone surrogate"
    assert ledger.rows == {}
    queued = await h.handle_export(InstanceExportInput(orgs=["\U0001f600" * 512]))
    assert queued.status == "queued"


async def test_the_erasure_read_takes_its_orgs_in_parts_that_each_fit_a_field() -> None:
    """A map may name thousands of orgs: each read binds what one form field carries, and
    the ids of every part are merged, the first ten in order kept."""

    class _Ch:
        def __init__(self) -> None:
            self.parts: list[list[str]] = []

        async def query_all(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            self.parts.append(params["orgs"])
            # A later part's ids sort before an earlier one's.
            return [
                {"id": f"e{9 - len(self.parts)}-{i}", "scope_type": "user_id"} for i in range(6)
            ]

    ch = _Ch()
    orgs = [f"org-{i:05d}-" + "x" * 40 for i in range(3000)]  # about 150 KB
    ids = await store.erased_since(orgs, naive_utc_now(), ch=ch)  # type: ignore[arg-type]
    assert len(ch.parts) > 1 and sorted(o for part in ch.parts for o in part) == orgs
    assert all(len(format_bind_value(part).encode()) <= FIELD_BYTES for part in ch.parts)
    every = sorted(f"e{9 - n}-{i}" for n in range(1, len(ch.parts) + 1) for i in range(6))
    assert ids == every[:10] and ids[0] == f"e{9 - len(ch.parts)}-0"


@pytest.mark.skipif(CLICKHOUSE is None, reason="clickhouse not installed")
async def test_session_delete_refuses_running_bundle(tmp_path: Path) -> None:
    """A session delete fails a running transfer as any erasure does, named by its
    namespace and time; an unfinished one only for the 6 days its row is read."""
    ch = KeptCH(tmp_path, ddl("erasure_requests"))
    for status, hours in (("completed", 0), ("in_progress", 6 * 24 + 1)):
        await ch.execute(
            "INSERT INTO loom.erasure_requests"
            " (id, org, scope_type, scope_value, requester, status, requested_at)"
            " VALUES (generateUUIDv4(), 'acme', 'session',"
            ' \'{"namespace": "team", "session_id": "s1"}\', \'r\', {s:String},'
            " toStartOfMinute(now()) - toIntervalHour({h:UInt32}))",
            {"s": status, "h": hours},
        )
    since = naive_utc_now() - timedelta(minutes=1)
    [label] = await store.erased_since(["acme"], since, unfinished=True, ch=ch)  # type: ignore[arg-type]
    assert label.startswith("a session delete in team at ") and label.endswith(" UTC")


async def test_an_import_waits_out_an_erasure_just_requested_in_an_org_it_names(
    ledger: _Store, tmp_path: Path
) -> None:
    """The worker counts erasures from a clock margin before the import was queued: one in
    an org the map names, requested just before, is waited out, not failed later."""
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    ledger.erase("e0", orgs=["t"])
    imp = InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}")
    with pytest.raises(OverloadedError, match="e0") as refused:
        await h.handle_import(imp)
    assert refused.value.extra["retry_after_s"] == 300
    assert [r["kind"] for r in ledger.rows.values()] == ["upload"]
    ledger.erase("e0", timedelta(minutes=6), orgs=["t"])
    t = await h.handle_import(imp)
    assert ledger.rows[t.id]["status"] == "queued"


async def test_an_import_refused_before_its_plan_is_ended_by_an_erasure_of_its_target_org(
    ledger: _Store, tmp_path: Path
) -> None:
    """The map names the target org's subjects: an erasure there finds the import from when
    it is queued, and a worker run after one ends it with no map, whatever else refuses
    it (here its bundle, deleted meanwhile)."""
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    mapping = "orgs: {a: t}\nsubjects: {a/alice: u-alice-1a2b3c4d}"
    t = await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml=mapping))
    assert {("a", t.id), ("t", t.id)} <= ledger.orgs
    await h.handle_delete(TransferDeleteInput(transfer_id=bundle))
    ledger.erase("e1", orgs=["t"])
    assert await _pass() == 1
    row = ledger.rows[t.id]
    assert (row["status"], row["map_yaml"], row["result"]) == ("failed", "", "")
    assert "(e1)" in row["error"]


async def test_an_import_whose_index_write_failed_is_named_and_ended_by_the_worker(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The queue-time write naming the import's source orgs failed, and an erasure of one
    was requested before the worker ran it: its step could not find the import, so the
    worker names it and ends it with no map."""
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    indexed = ledger.index_orgs

    async def timeout(transfer_id: str, orgs: list[str], expires_at: Any) -> None:
        raise ConnectionError("the insert timed out")

    monkeypatch.setattr(store, "index_orgs", timeout)
    with pytest.raises(ConnectionError):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}"))
    (tid,) = [i for i, r in ledger.rows.items() if r["kind"] == "import"]
    assert not any(t == tid for _org, t in ledger.orgs)
    monkeypatch.setattr(store, "index_orgs", indexed)
    ledger.erase("e1", orgs=["a"])
    assert await _pass() == 1
    row = ledger.rows[tid]
    assert (row["status"], row["map_yaml"], row["result"]) == ("failed", "", "")
    assert ("a", tid) in ledger.orgs and ledger.pruned[tid] == row["version"]
    assert ("t", bundle) not in ledger.orgs  # ended unapplied: nothing of it landed in t


async def test_a_transfer_that_keeps_stopping_fails_after_three_runs(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    async def outage(ch: Any, **_: Any) -> dict[str, Any]:
        raise ConnectionError("ClickHouse went away")

    async def refused(ch: Any, **_: Any) -> dict[str, Any]:
        raise TransferRefused("erasures that have not completed reach the selected orgs")

    monkeypatch.setattr(instance_export, "export", outage)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    for n in (1, 2, 3):
        await _pass()
        row = ledger.rows[t.id]
        assert (row["status"], row["attempts"]) == ("running", n)
        assert row["error"] == "ConnectionError"  # the API serves it: no driver text
    await _pass()
    assert ledger.rows[t.id]["status"] == "failed"
    assert ledger.rows[t.id]["error"] == (
        "stopped 3 times before it ended, the last time with ConnectionError"
    )
    monkeypatch.setattr(instance_export, "export", refused)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    await _pass()
    assert ledger.rows[t.id]["status"] == "failed" and ledger.rows[t.id]["attempts"] == 1


async def test_a_transfer_stopped_three_times_names_only_an_error_its_last_run_recorded(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from server.cli import instance_export

    runs = 0

    async def export(ch: Any, **_: Any) -> dict[str, Any]:
        nonlocal runs
        runs += 1
        if runs == 1:
            raise ConnectionError("ClickHouse went away")
        raise asyncio.CancelledError  # cut off: the pass's deadline

    monkeypatch.setattr(instance_export, "export", export)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    await _pass()
    assert ledger.rows[t.id]["error"] == "ConnectionError"
    for _ in range(2):
        with pytest.raises(asyncio.CancelledError):
            await _pass()
        assert ledger.rows[t.id]["error"] == ""  # the outage was not this run's
    await _pass()
    row = ledger.rows[t.id]
    assert (row["status"], row["error"]) == ("failed", "stopped 3 times before it ended")


def _hold(seconds: float) -> None:
    """Work that holds the thread it runs on, as a scan or a hash of a large bundle does."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        pass


@pytest.mark.parametrize("step", ["unpack", "pack"])
async def test_a_run_keeps_its_lease_through_a_step_longer_than_half_of_it(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, step: str
) -> None:
    """Unpacking and checking a bundle, and packing one, run off the event loop: a step
    longer than half the lease's TTL leaves the renewals landing, and the run its lease."""
    from server.cli import instance_export
    from server.core import leases

    renewals: list[float] = []

    class _Lease(leases.Lease):
        async def _try_renew(self) -> bool:
            renewals.append(time.monotonic())
            return True

    taken: list[leases.Lease] = []

    async def take(name: str, **_: Any) -> leases.Lease:
        lease = _Lease(name, ttl_s=0.6, ch=object())  # lost 0.3 s after a renewal lands
        await lease.renew()
        taken.append(lease)
        return lease

    real = getattr(instance_jobs, step)
    held: list[float] = []

    def slow(*args: Any) -> None:
        held.append(time.monotonic())
        _hold(0.45)
        held.append(time.monotonic())
        real(*args)

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    if step == "unpack":
        tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    else:
        tid = (await h.handle_export(InstanceExportInput(orgs=["acme"]))).id
    monkeypatch.setattr(leases, "take", take)
    monkeypatch.setattr(instance_jobs, step, slow)
    assert await _pass() == 1
    assert ledger.rows[tid]["status"] == "ready"
    assert taken and not any(lease.lost for lease in taken)
    # Renewed every TTL/6 while the step held its thread: never 0.3 s without one.
    start, end = held
    during = [start, *(t for t in renewals if start < t < end), end]
    assert max(b - a for a, b in pairwise(during)) < 0.3


@pytest.mark.parametrize("cancel", ["once", "twice", "every task"])
async def test_a_run_cancelled_in_a_thread_step_removes_its_scratch_once_the_step_ends(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cancel: str
) -> None:
    """A thread cannot be stopped: a cancelled run (its lease lost, then its pass's deadline,
    or every task, as a loop's shutdown cancels them) waits for the step before it removes
    the scratch the step writes."""
    started, ended = threading.Event(), threading.Event()
    real = instance_jobs.unpack

    def unpack(stream: Any, dest: Path) -> None:
        started.set()
        _hold(0.3)
        real(stream, dest)
        ended.set()

    monkeypatch.setattr(instance_jobs, "unpack", unpack)
    await _upload(_tar(tmp_path, ["a"]), 4096)
    before = asyncio.all_tasks()
    run = asyncio.create_task(_pass())
    await asyncio.to_thread(started.wait)
    if cancel == "every task":
        for task in asyncio.all_tasks() - before:
            task.cancel()
    for _ in range({"once": 1, "twice": 2}.get(cancel, 0)):
        run.cancel()
        await asyncio.sleep(0.05)
    with pytest.raises(asyncio.CancelledError):
        await run
    assert ended.is_set()
    assert not os.listdir(settings.instance_transfer_work_dir)


@pytest.mark.parametrize("configured", [True, False])
async def test_a_run_writes_its_bundle_in_the_work_dir_and_each_pass_clears_dead_runs_there(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, configured: bool
) -> None:
    """In LOOM_INSTANCE_TRANSFER_WORK_DIR, else in the system temp dir. A run holds a lock
    on its scratch while it runs: each pass removes the scratch no run holds, however
    young, and one with no lock yet once it is older than any run."""
    import fcntl

    work = tmp_path / "work"
    monkeypatch.setattr(settings, "instance_transfer_work_dir", str(work) if configured else "")
    monkeypatch.setattr(tempfile, "tempdir", None if configured else str(work))
    names = ("dead", "live", "unlocked-old", "unlocked-new")
    for name in (*(f"loom-transfer-{n}" for n in names), "other"):
        (work / name).mkdir(parents=True)
    for name in ("dead", "live"):
        (work / f"loom-transfer-{name}" / ".held").touch()
    old = time.time() - settings.instance_transfer_max_pass_seconds - 7200
    for name in ("loom-transfer-live", "loom-transfer-unlocked-old", "other"):
        os.utime(work / name, (old, old))
    live = os.open(work / "loom-transfer-live" / ".held", os.O_RDONLY)  # another process's run
    fcntl.flock(live, fcntl.LOCK_EX)
    into: list[Path] = []
    real = instance_jobs.unpack

    def unpack(stream: Any, dest: Path) -> None:
        into.append(dest.parent.parent)
        real(stream, dest)

    monkeypatch.setattr(instance_jobs, "unpack", unpack)
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    try:
        await _pass()
    finally:
        os.close(live)
    assert ledger.rows[tid]["status"] == "ready" and into == [work]
    # The run's own scratch goes after it, and the scratch of a run that died before it.
    left = ["loom-transfer-live", "loom-transfer-unlocked-new", "other"]
    assert sorted(p.name for p in work.iterdir()) == left


def test_a_sweep_leaves_what_is_not_this_accounts_scratch_and_never_blocks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """In a shared temp dir anyone may plant a scratch's name: a FIFO as its lock, whose
    open for writing would wait for a reader, a link as its lock, or a link as the
    directory. The sweep returns at once and removes none of them, nor what a link names."""
    monkeypatch.setattr(settings, "instance_transfer_work_dir", str(tmp_path))
    fifo, linked = tmp_path / "loom-transfer-fifo", tmp_path / "loom-transfer-linked"
    elsewhere = tmp_path / "elsewhere"
    for d in (fifo, linked, elsewhere):
        d.mkdir()
    os.mkfifo(fifo / ".held")
    (linked / ".held").symlink_to(elsewhere / "kept")  # followed, it locks and goes
    (elsewhere / "kept").touch()
    (tmp_path / "loom-transfer-link").symlink_to(elsewhere, target_is_directory=True)
    old = time.time() - settings.instance_transfer_max_pass_seconds - 7200
    os.utime(elsewhere, (old, old))  # a directory with no lock, old enough to go: not by a link
    done = threading.Event()
    threading.Thread(target=lambda: (instance_jobs._sweep(), done.set()), daemon=True).start()
    try:
        assert done.wait(5), "the sweep is blocked opening a FIFO"
    finally:
        if not done.is_set():  # a reader lets the blocked open return
            os.close(os.open(fifo / ".held", os.O_RDONLY | os.O_NONBLOCK))
    left = ["elsewhere", "loom-transfer-fifo", "loom-transfer-link", "loom-transfer-linked"]
    assert sorted(p.name for p in tmp_path.iterdir()) == left
    assert (elsewhere / "kept").exists()


async def test_a_sweep_between_a_scratch_and_its_lock_leaves_the_scratch(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Another process's pass sweeps the work dir after a run made its scratch and before
    the run locked it: the run keeps its scratch."""
    import fcntl

    real = fcntl.flock

    def flock(fd: int, op: int) -> None:
        if op == fcntl.LOCK_EX:  # a run's lock; a sweep's does not wait
            instance_jobs._sweep()
        real(fd, op)

    monkeypatch.setattr(fcntl, "flock", flock)
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    assert ledger.rows[tid]["status"] == "ready", ledger.rows[tid]["error"]


async def test_a_work_dir_the_sweep_cannot_list_is_logged_and_stops_nothing_else(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Listing the work dir is refused (its mode, a mount): the pass logs it, clears the
    leftovers and runs the transfer, whose own scratch it can still make."""
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    work = Path(settings.instance_transfer_work_dir)  # absolute: under tmp_path
    real = os.scandir

    def scandir(path: Any = ".") -> Any:
        if isinstance(path, (str, os.PathLike)) and Path(path) == work:
            raise PermissionError(13, "Permission denied", str(work))
        return real(path)

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(os, "scandir", scandir)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    ledger.rows["left"] = {**ledger.rows[t.id], "id": "left", "status": "deleted"}
    ledger.parts[("left", 0)] = b"x"
    assert await _pass() == 1
    assert ledger.rows[t.id]["status"] == "ready" and ("left", 0) not in ledger.parts
    assert "cannot clear their work dir" in caplog.text


async def test_a_delete_drops_the_bundle_and_ends_a_run_cut_off(
    ledger: _Store, tmp_path: Path
) -> None:
    """A run renews the worker's claim while it runs: a `running` row read under the claim
    is a run cut off (its process died), deleted as a queued one is, and no pass runs it
    again; while a run holds the claim the delete is refused."""
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    ledger.held.add(h.lease_name(tid))
    with pytest.raises(PreconditionFailedError, match="is running"):
        await h.handle_delete(TransferDeleteInput(transfer_id=tid))
    ledger.held.clear()
    ledger.rows[tid]["status"] = "running"  # its run's process died
    before = dict(ledger.rows[tid])  # a read made before the delete
    gone = await h.handle_delete(TransferDeleteInput(transfer_id=tid))
    assert gone.status == "deleted" and ledger.parts == {} and gone.result == {}
    assert ledger.orgs == {("a", tid)}  # for an erasure of the org to find the row
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=tid))).status == "deleted"
    with pytest.raises(NotFoundError):
        await h.handle_get(TransferGetInput(transfer_id=tid))
    # A write made from a read before the delete never brings it back.
    await store.write(store.next_row(before, status="failed"))
    assert ledger.rows[tid]["status"] == "deleted"


async def test_a_delete_waits_out_a_run_the_worker_just_claimed(ledger: _Store) -> None:
    """The worker's claim, taken before it writes `running`, refuses the delete: a queued
    import deleted is never applied, and one being applied is never deleted."""
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    ledger.held.add(h.lease_name(t.id))
    with pytest.raises(PreconditionFailedError, match="is running"):
        await h.handle_delete(TransferDeleteInput(transfer_id=t.id))
    assert ledger.rows[t.id]["status"] == "queued"
    ledger.held.clear()
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=t.id))).status == "deleted"
    assert await _pass() == 0  # nothing left to run


async def test_a_run_whose_transfer_an_erasure_ended_writes_no_outcome(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An erasure's step leaves the transfer deleted while it runs: the run ends with no
    outcome and no stored bundle."""
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        await store.write(store.next_row(ledger.rows[t.id], status="deleted", map_yaml=""))
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert await _pass() == 1
    assert ledger.rows[t.id]["status"] == "deleted" and ledger.parts == {}


async def test_a_run_an_erasure_ended_keeps_no_part_when_it_then_fails(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An erasure's step ends the export while it stores parts, and the run then meets an
    outage: the parts stored since the step are dropped, and nothing runs again."""
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    stored = ledger.put_part

    async def put_part(tid: str, seq: int, data: bytes, expires_at: Any) -> None:
        await store.write(store.next_row(ledger.rows[tid], status="deleted"))  # the step
        await stored(tid, seq, data, expires_at)
        raise ConnectionError("ClickHouse went away")

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(store, "put_part", put_part)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert await _pass() == 1
    assert ledger.rows[t.id]["status"] == "deleted" and ledger.parts == {}
    assert t.id in ledger.pruned and await _pass() == 0


async def test_a_run_cut_off_after_an_erasure_ended_it_leaves_nothing_after_a_pass(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An erasure's step ends the export while it stores parts, and the run is cut off (a
    crash, the pass's deadline) before it ends: the next pass drops what it stored."""
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    stored = ledger.put_part

    async def put_part(tid: str, seq: int, data: bytes, expires_at: Any) -> None:
        await store.write(store.next_row(ledger.rows[tid], status="deleted"))  # the step
        await stored(tid, seq, data, expires_at)
        raise asyncio.CancelledError

    monkeypatch.setattr(instance_export, "export", export)
    monkeypatch.setattr(store, "put_part", put_part)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    with pytest.raises(asyncio.CancelledError):
        await _pass()
    assert ledger.parts  # what the run stored since the step
    assert await _pass() == 0
    assert ledger.parts == {} and t.id in ledger.pruned


async def test_an_import_deleted_keeps_no_map_or_plan(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    row = await _imported(ledger, monkeypatch, tmp_path, _planned([]))
    gone = await h.handle_delete(TransferDeleteInput(transfer_id=row["id"]))
    assert (gone.map_yaml, gone.result, ledger.rows[row["id"]]["result"]) == ("", {}, "")


async def test_a_bundle_past_its_retention_is_expired_and_never_served(
    ledger: _Store, tmp_path: Path
) -> None:
    tid = await _upload(_tar(tmp_path, ["a"]), 700)
    await _pass()
    ledger.rows[tid]["expires_at"] = naive_utc_now() - timedelta(seconds=1)
    assert (await h.handle_get(TransferGetInput(transfer_id=tid))).status == "expired"
    with pytest.raises(PreconditionFailedError, match="expired upload.*upload it again"):
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=0))
    with pytest.raises(PreconditionFailedError, match="expired"):
        await h.handle_import(InstanceImportInput(bundle_id=tid))


async def test_a_part_the_ttl_took_is_not_found_rather_than_empty(
    ledger: _Store, tmp_path: Path
) -> None:
    tid = await _upload(_tar(tmp_path, ["a"]), 700)
    await _pass()
    del ledger.parts[(tid, 1)]
    with pytest.raises(NotFoundError, match="part 1 .* is gone"):
        await h.handle_get_part(BundleGetPartInput(transfer_id=tid, seq=1))


def test_no_transfer_answer_is_kept_in_the_replay_cache() -> None:
    """`loom.idempotency` is filed under the admin's org, which an erasure of the orgs a
    transfer names never reaches: only the ops that queue a transfer are idempotent=False,
    and every other keeps no replay."""
    from server.identity.api.ops_instance import OPERATIONS

    by_name = {o.name: o for o in OPERATIONS}
    assert {n for n, o in by_name.items() if not o.idempotent} == {
        "instance.export",
        "instance.import",
    }
    assert all(not o.replays for o in OPERATIONS if o.idempotent)


def test_every_op_that_queues_drops_or_serves_a_bundle_is_audited() -> None:
    """A part's bytes hold password hashes and high memories: each write or read of one
    names its admin, by the transfer and the part, an upload's first part by the transfer
    it started."""
    from server.identity.api.ops_instance import OPERATIONS

    by_name = {o.name: o for o in OPERATIONS}
    assert {n for n, o in by_name.items() if o.audit} == {
        "instance.export",
        "instance.import",
        "instance.transfer.delete",
        "instance.bundle.put_part",
        "instance.bundle.get_part",
    }
    get, put = by_name["instance.bundle.get_part"], by_name["instance.bundle.put_part"]
    assert get.audit_subject is not None and put.audit_subject is not None
    inp = BundleGetPartInput(transfer_id="t1", seq=3)
    assert get.audit_subject(inp, {"data_b64": "x"}) == {"transfer_id": "t1", "seq": 3}
    first = BundlePutPartInput(seq=0, data_b64="x")
    assert put.audit_subject(first, {"id": "t2"}) == {"transfer_id": "t2", "seq": 0}
    later = BundlePutPartInput(transfer_id="t2", seq=4, data_b64="x")
    assert put.audit_subject(later, {"id": "t2"}) == {"transfer_id": "t2", "seq": 4}


async def test_a_stored_bundle_is_read_one_part_a_statement(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`FINAL` over a whole bundle merges every data part its inserts made, a block of each
    held at once: an upload's check reads its parts one a statement, in order, so a read
    holds one part however large the bundle."""
    read: list[int] = []
    real = ledger.part

    async def part(transfer_id: str, seq: int) -> bytes:
        read.append(seq)
        return await real(transfer_id, seq)

    monkeypatch.setattr(store, "part", part)
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    assert await _pass() == 1
    parts = ledger.rows[tid]["parts"]
    assert ledger.rows[tid]["status"] == "ready" and parts > 1 and read == list(range(parts))


async def test_every_process_clears_a_dead_runs_scratch_without_running_a_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Only the workers leader runs passes: every process's boot loop clears the scratch a
    dead run left, so a process restarted after a crash that never leads again keeps no
    bundle copy, and it leaves a live run's."""
    import fcntl

    from server import boot

    work = tmp_path / "work"
    monkeypatch.setattr(settings, "instance_transfer_work_dir", str(work))
    for name in ("dead", "live"):
        (work / f"loom-transfer-{name}").mkdir(parents=True)
        (work / f"loom-transfer-{name}" / ".held").touch()
    live = os.open(work / "loom-transfer-live" / ".held", os.O_RDONLY)  # another process's run
    fcntl.flock(live, fcntl.LOCK_EX)
    swept, real = asyncio.Event(), instance_jobs.clear_scratch

    async def clear_scratch() -> None:
        await real()
        swept.set()

    monkeypatch.setattr(instance_jobs, "clear_scratch", clear_scratch)
    task = boot.start_transfer_scratch_sweep()
    try:
        async with asyncio.timeout(5):
            await swept.wait()
    finally:
        task.cancel()
        os.close(live)
    assert [p.name for p in work.iterdir()] == ["loom-transfer-live"]
    import inspect

    from server import main

    assert "track(boot.start_transfer_scratch_sweep())" in inspect.getsource(main.lifespan)


class _Agent:
    """The SDK's `call`, answered in process by the op's handler."""

    async def call(self, op: str, body: dict[str, Any]) -> Any:
        from server.operations.registry import OPERATIONS_BY_NAME

        o = OPERATIONS_BY_NAME[op]
        out = await o.handler(o.input_model.model_validate(body))
        return out.model_dump(mode="json")


async def test_the_sdk_uploads_waits_for_and_downloads_a_bundle_whole(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from loom import instance as sdk

    data = _tar(tmp_path, ["a"])
    (tmp_path / "in.tar").write_bytes(data)
    monkeypatch.setattr(sdk, "PART_BYTES", 1000)
    client = sdk.InstanceClient(_Agent())  # type: ignore[arg-type]
    up = await client.upload(tmp_path / "in.tar")
    assert up["status"] == "queued" and up["parts"] == -(-len(data) // 1000)

    waited, _ = await asyncio.gather(client.wait(up["id"], poll_s=0), _pass())
    assert waited["status"] == "ready"
    await client.download(up["id"], tmp_path / "out.tar")
    assert (tmp_path / "out.tar").read_bytes() == data
    ledger.parts[(up["id"], 0)] = b"x" * 1000
    with pytest.raises(ValueError, match="arrived damaged"):
        await client.download(up["id"], io.BytesIO())
    with pytest.raises(ValueError, match="empty"):
        await client.upload(io.BytesIO())
    queued = await client.upload(io.BytesIO(data))
    with pytest.raises(ValueError, match="is queued, not a stored bundle"):
        await client.download(queued["id"], io.BytesIO())


def test_the_rollout_gate_waits_for_the_migration_that_adds_the_tables() -> None:
    migrations = Path(__file__).resolve().parents[2] / "schemas" / "migrations"
    assert (migrations / f"{h.TRANSFERS_MIGRATION:03d}_instance_transfers.sql").exists()


async def test_no_transfer_is_queued_while_a_replica_predates_the_erasure_step(
    ledger: _Store, tmp_path: Path
) -> None:
    """An older replica's erasure saga has no step for the transfer tables: no bundle is
    stored, and no import's map is."""
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    held = dict(ledger.parts)
    ledger.fleet = h.TRANSFERS_MIGRATION - 1
    one = base64.b64encode(b"x").decode()
    with pytest.raises(OverloadedError, match="rollout"):
        await h.handle_export(InstanceExportInput(orgs=["acme"]))
    with pytest.raises(OverloadedError, match="rollout"):
        await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    with pytest.raises(OverloadedError, match="rollout"):
        await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}"))
    assert set(ledger.rows) == {bundle} and ledger.parts == held


async def test_a_rollback_during_a_run_puts_it_back_and_the_queue_moves_on(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """While a replica older than the tables serves, a transfer waits with no run counted,
    and the pass moves on to an upload left behind it; a rollback that appears while an
    export runs puts it back in the queue with its attempt undone, where a delete can
    reach it."""
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        ledger.fleet = h.TRANSFERS_MIGRATION - 1  # a rollback, mid-run
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    one = base64.b64encode(b"x").decode()
    left = await h.handle_put_part(BundlePutPartInput(seq=0, data_b64=one))
    ledger.rows[left.id]["updated_at"] -= timedelta(hours=2)
    ledger.fleet = h.TRANSFERS_MIGRATION - 1
    assert await _pass() == 1  # the upload, behind the export the rollout holds
    assert ledger.rows[left.id]["status"] == "failed"
    assert (ledger.rows[t.id]["status"], ledger.rows[t.id]["attempts"]) == ("queued", 0)
    ledger.fleet = h.TRANSFERS_MIGRATION
    ledger.rows[t.id]["error"] = "ConnectionError"  # what an earlier run stopped with
    assert await _pass() == 0  # the export ran into the rollback and went back
    row = ledger.rows[t.id]
    assert (row["status"], row["attempts"], row["error"]) == ("queued", 0, "ConnectionError")
    assert ledger.parts == {}
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=t.id))).status == "deleted"


async def test_an_import_a_rollback_reaches_after_its_plan_goes_back_to_the_queue(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An N-1 replica has no erasure step for an import's map and plan: an import whose plan
    a rollback reaches stores no plan."""
    from server.cli import instance_import

    async def plan_import(ch: Any, bundle: Any, rules: Any) -> Any:
        ledger.fleet = h.TRANSFERS_MIGRATION - 1  # a rollback, mid-run
        return _planned([])

    monkeypatch.setattr(instance_import, "plan_import", plan_import)
    bundle = await _upload(_tar(tmp_path, ["a"]), 4096)
    await _pass()
    t = await h.handle_import(InstanceImportInput(bundle_id=bundle, map_yaml="orgs: {a: t}"))
    assert await _pass() == 0
    row = ledger.rows[t.id]
    assert (row["status"], row["attempts"], row["result"]) == ("queued", 0, "")


async def test_a_run_cut_off_before_a_rollback_goes_back_to_the_queue(ledger: _Store) -> None:
    """A transfer a dead process left running, which the rollout then holds, goes back to
    the queue with that run counted, where a delete can reach it before the rollback."""
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    await store.write(store.next_row(ledger.rows[t.id], status="running", attempts=1))
    ledger.fleet = h.TRANSFERS_MIGRATION - 1
    assert await _pass() == 0
    assert (ledger.rows[t.id]["status"], ledger.rows[t.id]["attempts"]) == ("queued", 1)
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=t.id))).status == "deleted"


async def test_the_worker_holds_a_bundle_while_a_replica_predates_the_erasure_step(
    ledger: _Store, tmp_path: Path
) -> None:
    """A rollback after the transfer was queued: it waits, no attempt counted, and runs
    once every replica serves the tables."""
    tid = await _upload(_tar(tmp_path, ["a"]), 4096)
    ledger.fleet = h.TRANSFERS_MIGRATION - 1
    await _pass()
    assert (ledger.rows[tid]["status"], ledger.rows[tid]["attempts"]) == ("queued", 0)
    assert ledger.orgs == set()
    ledger.fleet = h.TRANSFERS_MIGRATION
    await _pass()
    assert (ledger.rows[tid]["status"], ledger.rows[tid]["attempts"]) == ("ready", 1)


def _suspend(monkeypatch: pytest.MonkeyPatch, *orgs: str) -> set[str]:
    """`orgs` suspended on this cell, as `org_registry.work_refused` lists them."""
    suspended = set(orgs)

    async def work_refused() -> list[str]:
        return sorted(suspended)

    monkeypatch.setattr(org_registry, "work_refused", work_refused)
    return suspended


async def test_an_import_into_a_suspended_org_waits_queued_until_it_is_active(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    suspended = _suspend(monkeypatch, "t")
    row = await _imported(
        ledger, monkeypatch, tmp_path, _planned([]), apply=True, expect_plan="d1" * 8
    )
    assert (row["status"], row["attempts"], row["result"]) == ("queued", 0, "")
    # Taken by id, as one whose queue-time index write failed: the run's check holds it.
    with acting_as(None):
        assert not await instance_jobs._run(row["id"])
    assert (ledger.rows[row["id"]]["status"], ledger.rows[row["id"]]["attempts"]) == ("queued", 0)
    suspended.clear()
    await _pass()
    row = ledger.rows[row["id"]]
    assert row["status"] == "done" and json.loads(row["result"])["receipt"] == {"namespaces": 1}


async def test_an_import_whose_target_is_suspended_after_the_check_goes_back_to_the_queue(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Suspended between the run's check and its hold: nothing of the bundle is written yet,
    and the run's attempt is undone."""
    _suspend(monkeypatch)
    row = await _imported(
        ledger,
        monkeypatch,
        tmp_path,
        _planned([]),
        suspend_at_hold=True,
        apply=True,
        expect_plan="d1" * 8,
    )
    assert (row["status"], row["attempts"], row["error"]) == ("queued", 0, "")


async def test_an_export_of_a_suspended_org_waits_and_an_upload_naming_one_does_not(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from server.cli import instance_export

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    suspended = _suspend(monkeypatch, "acme")
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    await _pass()
    assert (ledger.rows[t.id]["status"], ledger.rows[t.id]["attempts"]) == ("queued", 0)
    # An upload writes no org's rows: it stores the bundle, whose import is checked.
    tid = await _upload(_tar(tmp_path, ["acme"]), 700)
    await _pass()
    assert ledger.rows[tid]["status"] == "ready"
    suspended.clear()
    await _pass()
    assert ledger.rows[t.id]["status"] == "ready"


async def test_a_pass_with_its_cell_gate_shut_takes_no_transfer(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def shut() -> None:
        return None

    monkeypatch.setattr(org_registry, "work_refused", shut)
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert await _pass() == 0
    assert ledger.rows[t.id]["status"] == "queued"


async def test_a_clickhouse_only_deployment_sends_transfers_no_postgres_statement(
    ledger: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ledger and its KeeperMap lease serve every path: no transfer job is read."""
    from server.cli import instance_export
    from server.core import pg

    def refused(*_: Any, **__: Any) -> Any:
        raise AssertionError("a ClickHouse-only deployment sent a Postgres statement")

    for name in ("fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refused)

    async def export(ch: Any, *, orgs: list[str], namespaces: Any, out: Path) -> dict[str, Any]:
        return _bundle(out, orgs)

    monkeypatch.setattr(instance_export, "export", export)
    assert not pg.enabled()
    t = await h.handle_export(InstanceExportInput(orgs=["acme"]))
    assert await _pass() == 1
    assert (await h.handle_get(TransferGetInput(transfer_id=t.id))).status == "ready"
    assert [r.id for r in (await h.handle_list(TransferListInput(limit=5))).transfers] == [t.id]
    assert (await h.handle_delete(TransferDeleteInput(transfer_id=t.id))).status == "deleted"
    assert await _pass() == 0


async def test_a_clickhouse_only_boot_carries_no_transfer_and_sends_no_statement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The ledger stays the transfers' store: the boot sends ClickHouse nothing, through the
    client it was given or the default one, and opens no Postgres session."""
    from server.core import pg
    from server.identity.app import transfers_boot

    def refused(*_: Any, **__: Any) -> Any:
        raise AssertionError("a ClickHouse-only boot sent a Postgres statement")

    for name in ("migration_session", "fetch", "fetchrow", "fetchval", "execute", "transaction"):
        monkeypatch.setattr(pg, name, refused)
    ch = RecordingCH().install(monkeypatch)
    assert not pg.enabled()
    assert await transfers_boot.carry_at_boot(ch) == 0
    assert ch.calls == []
