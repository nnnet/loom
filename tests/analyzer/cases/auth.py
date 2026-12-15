"""The auth plane's own reads and writes (server/auth/): the grants a token's
claim is capped at, the subject revocations a mint reads, the sign-in state's
compare-and-set in Keeper and the copy's drop of its keys, the signing keyring's
copy and its delete, the JIT registry reads, SCIM's user, subject and
revocation reads, and the ClickHouse statements of the Postgres authority's paths for the
tokens and bots. The OAuth exchange and grant change claims are leases
(`server.core.leases`), whose statements are recorded with the leases."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from server.core.versions import next_version
from server.identity.app import me_service_accounts
from tests.analyzer.cases._common import NS, ORG
from tests.analyzer.corpus import Case, RecordingCH


async def _auth(ch: RecordingCH, c: dict[str, Any]) -> None:
    import contextlib

    from server.auth import claims, jit, keyring, revocation, service_accounts
    from server.core import grant_cache

    await grant_cache._read(ORG, "alice@x.io")
    await revocation._read_revocations(["alice"])
    await revocation.list_active()
    await jit.registry_row(ORG, NS)
    await jit.accounts_naming(ORG, "alice@x.io")
    await jit._ever_granted(ORG, {"namespace": NS, "owner": "alice"})
    await service_accounts.inheriting_tokens_of(ORG, "alice@x.io")
    # Sign-in state: a new key (its insert, then the undo of one whose read-back
    # never showed it), and a swap from a known value.
    with contextlib.suppress(claims.Busy):
        await claims.swap(ch, "code:abc", None, "v1", 0)
    await claims.swap(ch, "code:abc", "v1", "v2", 0)
    # The copy into Postgres at the upgrade's boot: a copied page's drop from Keeper, and
    # the read of the keys a stopped boot left.
    await claims._forget(ch, [{"claim_key": "code:abc"}])
    await claims._forget_left(ch)
    # The signing keyring's copy: a page by kid, and the delete of the copied rows.
    await keyring._copy_page(ch, "k1", 5000)
    await keyring._delete_rows(ch, ["default", "k1"])


async def _scim(ch: RecordingCH, c: dict[str, Any]) -> None:
    from server.auth import revocation, scim, service_accounts

    await scim.find("alice@x.io")
    await scim.page(1, 10)
    await scim.page(1, 10, email="alice@x.io")  # the emails filters
    await scim.page(1, 10, email="alice@x.io", work=True)
    await scim.deactivated("alice@x.io")  # every SSO sign-in reads it, SCIM on or off
    await scim._row(scim.user_id("alice@x.io"))
    await scim._subjects("alice@x.io")
    await scim._orgs_beyond("alice", {ORG})
    await scim._orgs_beyond("alice", set())  # a subject the email no longer reaches: NOT IN []
    await scim._held_by_another_inactive("id", "alice")
    await scim.deleted_subjects(["alice"])  # a restore's read of who was deleted
    await revocation.refresh()
    await revocation.revoked_outright("alice")
    await revocation.stored("alice")
    await revocation._next_version("alice")
    await service_accounts.revoke_created_by(["alice"], revoked_by="scim")
    # A new token's version, past every row its name held, and the ancestry its
    # former holder hands down first.
    await next_version(ch, "loom.service_accounts", {"org": ORG, "name": "bot"})
    await service_accounts.hand_down_lineage(ORG, "bot")


async def _postgres_mode(ch: RecordingCH, c: dict[str, Any]) -> None:
    """Under the Postgres authority: the copy's pages of the tokens, bots, revocations,
    OAuth state and SCIM users at the upgrade's boot, and the ClickHouse leg of each read
    split beside a Postgres one."""
    from server.auth import machines, oauth_store, revocation, scim, self_signup, service_accounts
    from server.insights.store import adoption_telemetry as adoption
    from server.insights.store import mentor
    from server.observability import otel_probes

    await machines._copy_page(ch, "b1", 5000)
    await service_accounts._copy_page(ch, [ORG, "t1"], 5000)
    await revocation._copy_page(ch, "00", 5000)
    await oauth_store._copy_page(ch, ["client", "loom-a"], 5000)
    await scim._copy_page(ch, "", 5000)
    # The addresses that reach an account, whose inactive SCIM users Postgres then reads.
    await ch.query_all(scim._REACHING, params={"s": "alice@x.io"})
    # The registered pairs, and those of a chunk of SCIM-revoked owners read from Postgres.
    await ch.query_all(adoption._REGISTERED_PAIRS + adoption._PAIRS_SETTINGS)
    await ch.query_all(
        adoption._REGISTERED_PAIRS_OF + adoption._PAIRS_SETTINGS, params={"owners": ["a@x.io"]}
    )
    await ch.query_all(otel_probes._AGENT_MARKS_SQL, params={"window": 600})
    subs = {"org": ORG, "subs": ["alice@x.io"]}
    await ch.query_all(me_service_accounts._ADMIN_NAMESPACES, params=subs)
    await ch.query_all(me_service_accounts._LAST_USED, params={"org": ORG, "subjects": ["sa:t1-1"]})
    await ch.query_all(
        mentor.GRANTED_NAMESPACES, params={"org": ORG, "subjects": ["sa:t1-1", "alice@x.io"]}
    )
    # The name-in-use read less its token leg, with and without the org admins' leg.
    held = self_signup._HELD_ACCOUNTS + self_signup._HELD_TASKS
    for admins in ("", self_signup._LIVE_ORG_ADMIN):
        await ch.query_one(held + admins, params={"org": ORG, "name": "alice@x.io"})


def _scim_rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    # The one-row answers a count and `next_version` read, and one live token
    # the person made, so its name's re-read under the claim runs too.
    if "AS live FROM loom.service_accounts" in sql and "alice" in params.get("subs", []):
        made = datetime(2026, 1, 1)
        token = {"org": ORG, "name": "bot", "sa_subject": "sa:bot-1", "created_by": "alice"}
        return [{**token, "created_at": made, "lineage": ["alice"], "live": 1}]
    if "SELECT sa_subject, created_by, lineage FROM" in sql:
        return [{"sa_subject": "sa:bot-1", "created_by": "alice", "lineage": ["alice"]}]
    if "SELECT name FROM loom.service_accounts" in sql:
        return [{"name": "child"}]
    if "count() AS n" in sql:
        return [{"n": 0}]
    if "max(version)" in sql:
        return [{"v": 1}]
    return []


def cases() -> list[Case]:
    return [
        Case("auth_reads_and_claims", "server.auth", _auth, {}),
        Case("scim_reads", "server.auth", _scim, {"scim_token": ["s" * 32]}, rows=_scim_rows),
        Case("postgres_mode_token_reads", "server.auth", _postgres_mode, {}),
    ]
