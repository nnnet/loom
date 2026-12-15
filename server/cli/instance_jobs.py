"""Runs the exports, uploads and imports a platform admin queues over the API, one a pass.

The `instance_transfers` worker takes each transfer `server.identity.app.instance_transfers`
queues and runs it with the engine the `loom instance` commands run, as the admin who asked
for it: a ledger transfer under its own lease, and under the Postgres authority, where
every transfer is a job, under the job's claim, whose token each of the run's changes
names. An export's bundle is stored as a tar in `loom.instance_transfer_parts`, where
`instance.bundle.put_part` stores an upload's parts as they arrive; the worker checks an
upload once its last part lands."""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import shutil
import tempfile
import time
from contextlib import suppress
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from server.cli.instance_bundle import (
    Bundle,
    BundleError,
    TransferRefused,
    pack,
    unpack,
)
from server.core import jobs, org_registry, pg, rmt_carry
from server.core.datetimes import naive_utc_now, to_naive_utc
from server.core.errors import (
    LoomServerError,
    OrgSuspendedError,
    PreconditionFailedError,
    caller_text,
)
from server.core.shielded import in_thread
from server.identity.api.models_instance import BUNDLE_PART_BYTES
from server.identity.app.instance_transfers import (
    BUNDLES,
    fleet_ready,
    lease_name,
    read,
    refuse_erased,
    status_of,
)
from server.identity.domain.instance_map import load_map, named_orgs
from server.identity.store import instance_transfers as store
from server.identity.store import pg_transfers
from server.memory.domain.provenance import pipeline_actor
from server.settings import settings

log = logging.getLogger("server.cli.instance_jobs")

_LEASE_S = 120.0  # not a setting: renewed while the transfer runs
# A transfer stopped this often before it ended (its process died, its pass ran out of
# time) is failed rather than run again; a run a rollback held is not counted.
_ATTEMPTS = 3  # not a setting: a bound on the runs of one admin's request
_SCAN = 20  # not a setting: open transfers are a platform admin's few


class _Held(Exception):
    """A replica predates the erasure step for a transfer's rows: the transfer waits, with
    no run counted, for the rollout."""


async def _hold_for_rollout() -> None:
    if not await fleet_ready():
        raise _Held


class _OrgWaits(Exception):
    """An org the transfer acts on is not active on this cell (suspended, or in a state
    this build does not know): the transfer waits, with no run counted, until it is."""


async def _wait_for_orgs(orgs: list[str]) -> None:
    """Raise `_OrgWaits` while the cell gate is shut or `orgs` holds an org that
    `org_registry.work_refused` lists. An org with no row, or a deleted one, is not
    listed: the run's own refusals end such a transfer rather than holding it for ever."""
    refused = await org_registry.work_refused()
    if refused is None or not set(orgs).isdisjoint(refused):
        raise _OrgWaits


async def _checked_orgs(row: dict[str, Any]) -> tuple[Any, list[str]]:
    """An import's map and the orgs it names, parsed off the event loop, once
    `_wait_for_orgs` passed them; an export's orgs are checked the same way. An upload
    writes no org's rows and is not checked: the import of its bundle is."""
    if row["kind"] == "import":
        rules = await in_thread(load_map, row["map_yaml"])
        named = await in_thread(named_orgs, row["orgs"], rules)
        await _wait_for_orgs(named)
        return rules, named
    if row["kind"] == "export":
        await _wait_for_orgs(row["orgs"])
    return None, []


def _idle_before() -> datetime:
    return naive_utc_now() - store.UPLOAD_IDLE


async def run_pass() -> int:
    """Run one open transfer no other process runs and the rollout does not hold: the
    oldest ledger transfer, or under the Postgres authority the oldest due job; how many
    ran (0 or 1)."""
    from server.core import leases

    await clear_scratch()
    await _clear_leftovers()
    refused = await org_registry.work_refused()
    if refused is None:
        return 0
    if pg.enabled():
        return await _run_jobs()
    for row in await store.open_transfers(_SCAN, _idle_before(), refused=refused):
        lease = await leases.take(lease_name(row["id"]), ttl_s=_LEASE_S)
        if lease is None:
            continue
        async with lease.renewed():
            ran = await _run(row["id"])
        if ran:
            return 1
    return 0


async def _clear_leftovers() -> None:
    """Drop what a run or a delete left behind when it was cut off (a crash, the pass's
    deadline) after its transfer ended: nothing else reaches it."""
    if pg.enabled():
        await _clear_job_leftovers()
        return
    for left in await store.leftovers(_SCAN):
        try:
            if left["status"] == "deleted" or left["kind"] == "import":
                await store.drop_older_versions(left["id"], left["version"])
            if left["kind"] in BUNDLES:
                await store.drop_parts(left["id"])
        except Exception:  # one leftover must not stop the queue: the next pass retries it
            log.exception("instance transfer %s keeps its leftovers for now", left["id"])


async def _clear_job_leftovers() -> None:
    """Under the Postgres authority: the parts a failed or deleted job's drop left, and the
    jobs the ledger's TTL would have dropped."""
    retention = timedelta(hours=settings.instance_bundle_retention_hours)
    for left_id in await store.holding_parts(await pg_transfers.ended_bundles(retention)):
        try:
            await store.drop_parts(left_id)
        except Exception:  # one leftover must not stop the queue: the next pass retries it
            log.exception("instance transfer %s keeps its leftovers for now", left_id)
    await pg_transfers.sweep(limit=_SCAN)


async def _run_jobs() -> int:
    """Claim the transfer jobs due, oldest first, until one runs; how many ran (0 or 1).
    One an org or the rollout holds back is due again a pass later."""
    for _ in range(_SCAN):
        job = await pg_transfers.claim(_LEASE_S)
        if job is None:
            return 0
        try:
            async with jobs.renewed(job, _LEASE_S) as held:
                ran = await _settle(pg_transfers.row_of(job), _JobRun(held))
        except jobs.JobLost:  # it ran as far as it got
            log.info("instance transfer %s lost its claim (taken, or its renewals failed)", job.id)
            return 1
        if ran:
            return 1
    return 0


async def _run(transfer_id: str) -> bool:
    """Run or end the ledger transfer; False when it was left as it was: gone, deleted,
    still taking parts, or held by the rollout."""
    row = await store.get(transfer_id)  # after the claim: a delete before it is seen
    if row is None:
        return False
    if row["status"] == "receiving" and to_naive_utc(row["updated_at"]) >= _idle_before():
        return False  # a part came since the scan
    return await _settle(row, _LedgerRun())


def _started(row: dict[str, Any]) -> dict[str, Any]:
    # The error a run records is its own: a run cut off records none.
    return {"status": "running", "attempts": row["attempts"] + 1, "error": ""}


def _undone(claimed: dict[str, Any]) -> dict[str, Any]:
    return {"status": "queued", "attempts": claimed["attempts"], "error": claimed["error"]}


class _LedgerRun:
    """How a run changes a ledger transfer, under the transfer's lease."""

    async def start(self, row: dict[str, Any]) -> dict[str, Any]:
        row = store.next_row(row, **_started(row))
        await store.write(row)
        return row

    async def hold_back(self, row: dict[str, Any], claimed: dict[str, Any]) -> None:
        # A rollback since this run began undoes its attempt; one cut off before it goes
        # back to the queue too, so a transfer the rollout holds reads `queued`.
        if row is not claimed or claimed["status"] == "running":
            await self.end(row, _undone(claimed))

    async def end(self, row: dict[str, Any], changes: dict[str, Any]) -> None:
        """Write the transfer's outcome; a failed one, or one deleted meanwhile (by
        `instance.transfer.delete` or an erasure), keeps no bundle and gets no outcome."""
        current = await store.get(row["id"])
        if current is not None and current["status"] != "deleted":
            written = store.next_row(current, **changes)
            await store.write(written)
            if changes.get("map_yaml") == "":  # an outcome that keeps no map, nor its versions
                await store.drop_older_versions(row["id"], written["version"])
            # An erasure takes no claim: one that ended the transfer since the read finds
            # this version when it drops the older ones, or this read finds its deleted one.
            current = await store.get(row["id"])
        gone = current is None or current["status"] == "deleted"
        if current is not None and gone:
            await store.drop_older_versions(row["id"])
        if (gone or changes.get("status") == "failed") and row["kind"] in BUNDLES:
            await store.drop_parts(row["id"])

    async def put_part(self, transfer_id: str, seq: int, chunk: bytes, expires: datetime) -> None:
        await store.put_part(transfer_id, seq, chunk, expires)


class _JobRun:
    """How a run changes a transfer job, under its claim: each change names its token."""

    def __init__(self, held: jobs.Held) -> None:
        self.held = held

    async def start(self, row: dict[str, Any]) -> dict[str, Any]:
        row = {**row, **_started(row), "updated_at": naive_utc_now()}
        await pg_transfers.save(self.held.job, row)
        return row

    async def hold_back(self, row: dict[str, Any], claimed: dict[str, Any]) -> None:
        await self.end(row, _undone(claimed))  # its claim took it, whatever it read

    async def end(self, row: dict[str, Any], changes: dict[str, Any]) -> None:
        """Write the outcome. One held back (`queued`) is due again a pass later, and one
        an outage stopped at once; a failed one keeps no bundle."""
        ended = {**row, **changes, "updated_at": naive_utc_now()}
        wait = settings.instance_transfer_interval_seconds if ended["status"] == "queued" else 0
        try:
            await pg_transfers.finish(self.held, ended, retry_after_s=wait)
        except jobs.JobLost:
            # Deleted meanwhile: drop the parts again, as this run may have stored one since
            # the delete dropped them. An erasure drops them itself, and a run that claimed
            # the job since owns them.
            current = await pg_transfers.get(row["id"])
            if current is not None and current["status"] == "deleted" and row["kind"] in BUNDLES:
                await store.drop_parts(row["id"])
            return
        if changes.get("status") == "failed" and row["kind"] in BUNDLES:
            await store.drop_parts(row["id"])

    async def put_part(self, transfer_id: str, seq: int, chunk: bytes, expires: datetime) -> None:
        """Renew first, which checks the token, and send before the lease ends: an erasure
        that took the job waits that long before it drops the parts."""
        self.held.job = await jobs.renew(self.held.job, _LEASE_S)
        with rmt_carry.under_lease(self.held.job.deadline):
            await store.put_part(transfer_id, seq, chunk, expires)


async def _settle(row: dict[str, Any], run: _LedgerRun | _JobRun) -> bool:
    """Run or end a claimed transfer; False when it was left as it was (deleted, or run by
    another process since the scan read it) or held back."""
    transfer_id = row["id"]
    if row["status"] == "receiving":  # claimed only once idle
        await run.end(row, {"status": "failed", "error": "the upload took no part for an hour"})
        return True
    if row["status"] not in ("queued", "running"):
        return False
    claimed = row
    try:
        rules, named = await _checked_orgs(row)
        await _hold_for_rollout()
        if row["attempts"] >= _ATTEMPTS:
            error = f"stopped {_ATTEMPTS} times before it ended"
            if row["error"]:
                error = f"{error}, the last time with {row['error']}"[:2000]
            await run.end(row, {"status": "failed", "error": error})
            return True
        row = await run.start(row)
        tmp, lock = _scratch()  # inline: a cancel between its lock and the try would keep both
        try:
            with pipeline_actor(row["requested_by"]):
                if row["kind"] == "import":
                    changes = await _import(row, tmp, rules, named)
                elif row["kind"] == "export":
                    changes = await _export(row, tmp, run)
                else:
                    changes = await _upload(row, tmp)
        finally:
            try:  # a file per document original: off the event loop
                await in_thread(shutil.rmtree, tmp, ignore_errors=True)
            finally:
                os.close(lock)
    except (_Held, _OrgWaits) as e:
        why = "an org it acts on" if isinstance(e, _OrgWaits) else "every replica to run its tables"
        log.info("instance transfer %s waits for %s", transfer_id, why)
        await run.hold_back(row, claimed)
        return False
    except jobs.JobLost:
        raise
    except Exception as e:  # one failing transfer must not stop the others
        # A refusal is settled only by the admin; anything else (an outage) runs again.
        if not (
            isinstance(e, TransferRefused)
            or (isinstance(e, LoomServerError) and e.status_code < 500)
        ):
            log.exception("instance transfer %s failed; it runs again", transfer_id)
            await run.end(row, {"error": caller_text(e)[:2000]})
            return True
        changes = {"status": "failed", "error": str(e)[:2000]}  # may echo an upload's text
    await run.end(row, changes)
    return True


_SCRATCH = "loom-transfer-"
# A run holds a lock on this file in its scratch until it ends; the kernel drops the lock
# when the run's process dies.
_HELD = ".held"


def _work_dir() -> Path:
    """`instance_transfer_work_dir`, else the system temp dir, made if missing."""
    path = Path(settings.instance_transfer_work_dir or tempfile.gettempdir()).absolute()
    path.mkdir(parents=True, exist_ok=True)
    return path


def _scratch() -> tuple[Path, int]:
    """A new scratch directory, and the open lock that keeps every sweep from it. The lock
    file is named `_HELD` once locked, so no sweep finds it unlocked."""
    tmp = Path(tempfile.mkdtemp(prefix=_SCRATCH, dir=_work_dir()))
    held = os.open(tmp / "lock", os.O_CREAT | os.O_WRONLY, 0o600)
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        os.rename(tmp / "lock", tmp / _HELD)
    except OSError:
        os.close(held)
        raise
    return tmp, held


async def clear_scratch() -> None:
    """Remove the scratch no run holds (`_sweep`), at each pass and in every process (its
    boot loop): only the workers leader runs passes, and a process restarted after a crash
    that never leads again would keep a dead run's bundle copy past an erasure."""
    try:
        await in_thread(_sweep)
    except OSError:  # a pass's leftovers still go, and a run records why it cannot start
        log.exception("instance transfers cannot clear their work dir")


def _sweep() -> None:
    """Remove the scratch no run holds (a run whose process died), whichever process's it
    was: a run's bundle copy outlives a container restart in either directory. One with no
    lock yet goes once older than any run, as a crash between its creation and its lock
    leaves it so. A work dir it cannot list raises, which `Path.glob` would not."""
    cutoff = time.time() - settings.instance_transfer_max_pass_seconds - 3600
    with os.scandir(_work_dir()) as entries:
        for entry in entries:
            if not entry.name.startswith(_SCRATCH):
                continue
            old = Path(entry.path)
            with suppress(OSError):  # BlockingIOError: a live run holds it
                # This account's directories only: in a shared temp dir, a link or another
                # account's directory is not this process's to remove.
                if not entry.is_dir(follow_symlinks=False):
                    continue
                if entry.stat(follow_symlinks=False).st_uid != os.getuid():
                    continue
                try:
                    # For writing, as flock on NFS needs; a FIFO or a link planted as the
                    # lock fails here (ENXIO, ELOOP) rather than blocking the sweep.
                    lock = os.open(old / _HELD, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
                except FileNotFoundError:
                    if old.stat().st_mtime < cutoff:
                        shutil.rmtree(old, ignore_errors=True)
                    continue
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    shutil.rmtree(old, ignore_errors=True)
                finally:
                    os.close(lock)


def _summary(manifest: dict[str, Any]) -> str:
    return json.dumps(
        {
            "source": manifest["source"],
            "exported_at": manifest["exported_at"],
            "namespaces": manifest["namespaces"],
            "sections": {name: s["rows"] for name, s in manifest["sections"].items()},
            "originals": manifest["originals"],
        }
    )


async def _fetch(row: dict[str, Any], tmp: Path) -> tuple[Bundle, str]:
    """The stored bundle, unpacked into `tmp`, and its tar's SHA-256; refused when the row
    names another. Opening the bundle checks each of its files against its manifest."""
    tar, digest = tmp / "bundle.tar", hashlib.sha256()
    with tar.open("wb") as fh:
        # One part a read: `FINAL` over the whole bundle merges every data part its inserts
        # made, a block of each held at once, so its memory grows with the bundle.
        for seq in range(row["parts"]):
            chunk = await store.part(row["id"], seq)
            fh.write(chunk)
            digest.update(chunk)
    if row["sha256"] and digest.hexdigest() != row["sha256"]:
        raise TransferRefused(
            f"the bundle of transfer {row['id']} is not the bytes its sha256 names: "
            "upload or export it again"
        )
    return await in_thread(_opened, tar, tmp / "bundle"), digest.hexdigest()


def _opened(tar: Path, dest: Path) -> Bundle:
    """The bundle `tar` holds, unpacked into `dest` and checked: a read and a hash of every
    file, run off the event loop."""
    with tar.open("rb") as fh:
        unpack(fh, dest)
    return Bundle.open(dest)


async def _export(row: dict[str, Any], tmp: Path, run: _LedgerRun | _JobRun) -> dict[str, Any]:
    from server.cli.instance_export import export
    from server.core.ch import get_client

    await store.drop_parts(row["id"])  # an earlier attempt's parts
    # Named before the engine may refuse it (a queue-time write that failed): a refusal
    # names the orgs' rows, and an erasure finds the transfer only by the org index.
    await store.index_orgs(row["id"], row["orgs"], row["expires_at"])
    manifest = await export(
        get_client(), orgs=row["orgs"], namespaces=row["namespaces"] or None, out=tmp / "bundle"
    )
    await _hold_for_rollout()  # a rollback since the run began: it runs after the rollout
    # The bundle is kept for its retention from when it is stored, and the orgs are named
    # again first, to that expiry: an erasure of one, from now on, drops whatever parts
    # are stored.
    expires = naive_utc_now() + timedelta(hours=settings.instance_bundle_retention_hours)
    await store.index_orgs(row["id"], row["orgs"], expires)
    await in_thread(_pack, tmp / "bundle", tmp / "bundle.tar")
    digest, size, seq = hashlib.sha256(), 0, 0
    with (tmp / "bundle.tar").open("rb") as fh:
        while chunk := fh.read(BUNDLE_PART_BYTES):
            await run.put_part(row["id"], seq, chunk, expires)
            digest.update(chunk)
            size, seq = size + len(chunk), seq + 1
    # An erasure requested before the orgs were named may have run past the parts.
    await refuse_erased(row)
    return {
        "status": "ready",
        "parts": seq,
        "size": size,
        "sha256": digest.hexdigest(),
        "result": _summary(manifest),
        "expires_at": expires,
    }


def _pack(src: Path, tar: Path) -> None:
    with tar.open("wb") as fh:
        pack(src, fh)


async def _upload(row: dict[str, Any], tmp: Path) -> dict[str, Any]:
    if (held := await store.held_parts(row["id"])) != list(range(row["parts"])):
        raise TransferRefused(
            f"the upload holds {len(held)} of parts 0 to {row['parts'] - 1}: upload it again"
        )
    bundle, sha256 = await _fetch(row, tmp)
    orgs = sorted(set(bundle.manifest["orgs"]))  # the manifest's shape is checked on open
    await _refuse_retired(orgs)
    await _hold_for_rollout()
    # Its orgs are known only now, so no queue waited for their erasures: one that has not
    # completed, however old, may yet find the bundle by the org index and end it unrun.
    if erased := await store.erased_since(orgs, row["created_at"], unfinished=True):
        raise TransferRefused(
            f"erasures in orgs the bundle holds have not completed or were requested since "
            f"the upload began ({', '.join(erased)}): upload it again once each completes "
            "and is a few minutes old "
            "(loom erasure-re-verify lists the failed ones; --resume runs them again)"
        )
    await store.index_orgs(row["id"], orgs, row["expires_at"])
    # One requested between the read above and the index row, whose step read the index
    # before it, would miss the bundle: read again.
    await refuse_erased({**row, "orgs": orgs})
    size = (tmp / "bundle.tar").stat().st_size
    return {
        "status": "ready",
        "orgs": orgs,
        "size": size,
        "sha256": sha256,
        "result": _summary(bundle.manifest),
    }


async def _refuse_retired(orgs: list[str]) -> None:
    """Refuse a bundle or a map naming an org deleted here, or being deleted, whatever it
    is mapped to: no import brings a deleted org's rows back. The erasure checks read
    erasure requests, which an org's deletion writes none of."""
    from server.erasure.store.org_deletions import retired_orgs

    if retired := await retired_orgs(sorted(set(orgs))):
        raise TransferRefused(
            f"orgs it names were deleted here ({', '.join(retired[:10])}): their rows are "
            "not imported again"
        )


async def _erased(erased: list[str], bundle_id: str) -> dict[str, Any]:
    """The end of an import an erasure in its orgs reached: unapplied, keeping no map or
    plan, as the bundle may carry what the erasure deletes. The bundle goes too when the
    erasure reached its orgs, for one run by a build without the step that drops bundles.
    The erasures are named by id: the orgs the import names include prefixes of its map's
    keys."""
    source = await read(bundle_id)
    if source is not None and status_of(source) == "ready":
        with suppress(PreconditionFailedError):  # raised once it has dropped the bundle
            await refuse_erased(source)
    error = (
        "erasures in orgs it names were requested since the import was queued "
        f"({', '.join(erased)}): import it again once they complete"
    )
    return {"status": "failed", "error": error, "map_yaml": "", "result": ""}


async def _import(row: dict[str, Any], tmp: Path, rules: Any, named: list[str]) -> dict[str, Any]:
    """`rules` and `named`: the row's map and the orgs it names, which `_run` read to
    check them."""
    from server.auth import tenancy
    from server.cli.instance_import import apply, plan_import
    from server.core.ch import get_client, sequential_reads
    from server.memory.app.blacklist_guard import whole_checks

    # Named again, as the write at queue time may have failed: an erasure of an org the
    # map names finds the import from now on, and one requested since it was queued,
    # whose step may not have, ends it with no map. `instance.import` checked the map.
    await store.index_orgs(row["id"], named, row["expires_at"])
    if erased := await store.erased_since(named, row["created_at"]):
        return await _erased(erased, row["bundle_id"])
    source = await read(row["bundle_id"])
    if source is None or status_of(source) != "ready":
        state = "gone" if source is None else status_of(source)
        raise TransferRefused(f"bundle {row['bundle_id']} is {state}, not a stored bundle")
    await refuse_erased(source)
    await _refuse_retired([*named, *(source.get("orgs") or [])])
    bundle, _ = await _fetch(source, tmp)
    ch = get_client()
    # As the CLI runs it: every read sees the target's latest writes, and the blacklist
    # checks each value whole (no request waits on the run).
    with sequential_reads(), whole_checks():
        planned = await plan_import(ch, bundle, rules)
        await _hold_for_rollout()  # a rollback since the run began: it plans again after
        # An erasure asked for while it planned, whose step found the import but cannot
        # stop a run under way: the transfer ends before it applies, keeping no map or plan.
        if erased := await store.erased_since(named, row["created_at"]):
            return await _erased(erased, row["bundle_id"])
        p = planned.plan
        result: dict[str, Any] = {"plan": planned.lines, "digest": p.digest}
        if p.problems:
            error = f"the plan is refused: {len(p.problems)} problem(s)"
            return {"status": "failed", "error": error, "result": json.dumps(result)}
        if not row["apply"]:
            return {"status": "done", "result": json.dumps(result)}
        if row["expect_plan"] != p.digest:
            error = f"expect_plan {row['expect_plan']!r} is not this plan ({p.digest}): review it"
            return {"status": "failed", "error": error, "result": json.dumps(result)}
        # From here the bundle's rows land in the orgs the map names: an erasure in one drops
        # the bundle too, or fails its census when its step read the index before this.
        await store.index_orgs(source["id"], named, source["expires_at"])
        for org in planned.orgs:  # each target org held here, or placed as the cell allows
            try:
                await tenancy.ensure_held(org, None)
            except OrgSuspendedError:  # suspended since `_run` checked: nothing applied yet
                raise _OrgWaits from None
        try:
            result["receipt"] = await apply(ch, bundle, p, planned.targets)
        except BundleError as e:
            raise TransferRefused(f"{e}: the import stopped part way; import it again") from None
        # One asked for while it ran ends the transfer, but what it wrote after the
        # erasure's census stays, as any write after an erasure does: say so.
        if erased := await store.erased_since(named, row["created_at"]):
            log.warning(
                "instance import %s ran while erasures in its orgs were requested (%s): "
                "request them again to erase what it wrote after their census",
                row["id"],
                ", ".join(erased),
            )
    return {"status": "done", "result": json.dumps(result, default=str)}
