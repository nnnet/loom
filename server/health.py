"""`GET /v1/health`: the multi-tier health answer; `/v1/health/live` and
`/v1/health/ready`: the probes a load balancer or orchestrator reads.

A composition module beside `server.main`: the answer reads ClickHouse, the
providers, the boot snapshot, calibration, the rate limiter and, on request,
the worker supervisor and the observability subsystems.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections.abc import Awaitable
from typing import TYPE_CHECKING, Any, cast

from fastapi import APIRouter, Request
from fastapi.responses import Response

from server import __version__, boot
from server.core.errors import shown_unauthenticated
from server.operations.capabilities import SCHEMA_VERSION
from server.settings import settings

if TYPE_CHECKING:
    from server.auth.jwt import AuthInfo
    from server.identity.domain.read_scope import ReadFilters

log = logging.getLogger(__name__)


def _shown_error(e: BaseException, where: str) -> str:
    """An error as `/v1/health` shows it: `/v1/health` answers without a token."""
    return shown_unauthenticated(log, f"health: {where}", e)


health_router = APIRouter()


async def _otel_unindexed_for_health(ch_ok: bool) -> tuple[str, ...] | None:
    """The metrics tables the erasure leg full-scans, for the
    `problems` list — cached an hour in the erasure store; `None` when the leg is
    off, ClickHouse is down or the read fails (the banner then says nothing)."""
    if not ch_ok or not settings.clickstack_database:
        return None
    try:
        from server.erasure.store import health as erasure_health

        return await erasure_health.otel_metrics_unindexed(settings.clickstack_database)
    except Exception:  # noqa: BLE001 — health never fails on a probe
        return None


async def _platform_admin(request: Request) -> AuthInfo | None:
    """The caller's auth when its bearer token verifies as a platform admin's, who reads
    each code-index entry that is not restricted. No token, or one that does not
    verify, is an anonymous caller (None): `/v1/health` refuses no one."""
    from server.auth.bearer import bearer_token
    from server.auth.jwt import TokenError, authenticate_token
    from server.operations.base import Role

    try:
        token = bearer_token(request.headers.get("Authorization"))
        if token is None:
            return None
        info = await authenticate_token(token)
    except TokenError:
        return None
    return info if info.has_role(Role.PLATFORM_ADMIN) else None


def _health_provider_fields(
    ch_ok: bool,
    otel_metrics_unindexed: tuple[str, ...] | None = None,
    *,
    platform_admin: bool = False,
) -> dict[str, object]:
    """The provider block of `/v1/health` plus the shared problem list and the
    `status` derived from it.

    `fake_embedding` / `fake_llm` say a fake is configured (or a keyed
    provider's key is missing); `providers_degraded` also folds in the
    observed outcome of real calls (the `provider_health` breaker), because a
    total embedding outage leaves both fakes false. `problems` is the same
    list `loom doctor` prints and the dashboard banner renders, each entry with a
    fix; `status` is `degraded` when ClickHouse is down or any entry outside
    `NOT_DEPLOYMENT_FAULTS` is an error — a configured fake is a warn unless
    LOOM_REQUIRE_REAL_PROVIDERS.
    """
    from server.assistant.app.service import assistant_state
    from server.auth import attempts, keyring, revocation
    from server.auth import claims as signin_claims
    from server.code.app.index import ingest_trigger, tier_health
    from server.code.app.index.sandbox import LAYOUT_REFUSED, layout_refusal, sandbox_state
    from server.code.domain.index.repos import known_repo_count
    from server.core.ch import reader_user_error, reader_user_state
    from server.core.vectors import codes_state
    from server.embedding.embedder import effective_embedding_dim, embedder_is_fake
    from server.insights.app import provider_runtime
    from server.insights.app.analysis import analysis_state
    from server.knowledge.app import anchor_lag, extractors
    from server.llm.client import llm_is_fake
    from server.memory.app import code_link_lag, event_coverage_gaps
    from server.observability import audit, provider_health
    from server.observability import instance as _instance
    from server.observability.problems import HealthState, collect_problems, derive_status
    from server.workers import leader as _leader

    fake_embedding = embedder_is_fake()
    fake_llm = llm_is_fake()
    provider_status = provider_health.status()
    probed_dim = effective_embedding_dim()
    width_mismatches = codes_state.width_mismatches(probed_dim)
    lease = _leader.current()
    analysis_ok, analysis_error, analysis_fix = analysis_state()
    assistant_ok, assistant_error = assistant_state()
    from server.core import deployment_config, rmt_carry
    from server.insights.app import provider_barrier

    problems = collect_problems(
        settings,
        HealthState(
            probed_dim=probed_dim,
            width_mismatches=width_mismatches,
            provider_status=provider_status,
            pending_migrations=boot.skipped_migrations(),
            worker_lease_held=bool(lease.held) if lease else None,
            worker_lease_error=lease.error if lease else "",
            worker_lease_given_up=lease.given_up if lease else "",
            worker_lease_holder_live=_leader.holder_live(),
            instance_label=_instance.instance_label(),
            otel_metrics_unindexed=otel_metrics_unindexed,
            revocation_age_s=revocation.snapshot_age_seconds(),
            keyring=keyring.status(),
            config_drift=tuple(deployment_config.drift()),
            repo_sandbox=sandbox_state(),
            # The refusal names a host path; `/v1/health` answers without a token, so it
            # says what is wrong and `loom doctor` names the path.
            repo_sandbox_refusal=LAYOUT_REFUSED if layout_refusal() else "",
            ch_reader_ok=reader_user_state(),
            ch_reader_error=reader_user_error(),
            analysis_ok=analysis_ok,
            analysis_error=analysis_error,
            analysis_fix=analysis_fix,
            assistant_ok=assistant_ok,
            assistant_error=assistant_error,
            oauth_signin_state_full=signin_claims.full(),
            # The device starts' bound is sign-in state's: reported above.
            auth_attempts_full=tuple(
                k for k in attempts.full_kinds() if k != signin_claims.DEVICE_STARTS
            ),
            stale_participants=provider_barrier.stale_participants(),
            carry_pinned=tuple(rmt_carry.pinned_overdue()),
            refused_configuration=provider_runtime.refused_configuration(),
            code_tier_failures=tier_health.problem_rows(),
            code_tier_names="unrestricted" if platform_admin else "none",
            code_repos=known_repo_count(),
            code_repos_untriggered=ingest_trigger.untriggered(),
            memory_links_behind=code_link_lag.behind(),
            document_anchors_behind=anchor_lag.behind(),
            audit_dropped=audit.stats()["by_event_type"],
            extractor_hidden_text_missing=extractors.hidden_text_missing(),
            out_of_date_gaps=event_coverage_gaps.gaps(),
        ),
    )
    return {
        "status": derive_status(ch_ok, problems),
        "embedding_model": settings.embedding_model,
        "embedding_dim_configured": settings.embedding_dim,
        "embedding_dim_probed": probed_dim,
        "embedding_dim_mismatch": probed_dim != settings.embedding_dim,
        "llm_provider": settings.llm_provider,
        "llm_model": settings.llm_model,
        "providers_degraded": fake_embedding or fake_llm or provider_status["degraded"],
        "fake_embedding": fake_embedding,
        "fake_llm": fake_llm,
        # The deferred extraction worker writes the turns a client sends with `defer`, the
        # only past-session turns a namespace keeps with recording off.
        "extraction_queue_enabled": settings.extraction_queue_enabled,
        "providers": provider_status["providers"],
        "problems": [p.as_dict() for p in problems],
    }


def health_problems() -> list[dict[str, object]]:
    """This process's `/v1/health` problems without a ClickHouse round trip,
    for the `loom.health.problems` gauge."""
    return cast("list[dict[str, object]]", _health_provider_fields(ch_ok=True)["problems"])


async def _ping_clickhouse() -> tuple[bool, str | None]:
    """(answered, error): `SELECT 1`, the only liveness-load-bearing check."""
    from server.core.ch import get_client

    try:
        row = await get_client().query_one("SELECT 1 AS one")
        return bool(row and row["one"] == 1), None
    except Exception as e:  # noqa: BLE001 — health reports any CH failure
        return False, _shown_error(e, "the ClickHouse ping")


def _mode() -> str:
    """This deployment's tier: CH always; other integrations only when
    configured. Rendered by operators and the dashboard."""
    parts = ["ch"]
    if settings.langfuse_url and settings.langfuse_admin_token:
        parts.append("langfuse")
    if settings.clickstack_database or settings.otel_exporter:
        parts.append("clickstack")
    return "+".join(parts)


def _calibration_block(fake_embedding: bool) -> dict[str, object]:
    """The boot calibration's percentiles and derived thresholds, or why the
    gates fell back to the scalar settings. Calibration probes the embedder,
    so only the embedder can be the cause."""
    from server.memory.app.embedder_calibration import (
        calibration_ready,
        calibration_source,
        current_calibration_hash,
        get_calibration,
    )

    calibration = get_calibration()
    if calibration is None:
        return {
            "calibration_hash": None,
            "ready": calibration_ready(),
            "status": "calibration unavailable; using scalar settings",
            "likely_cause": (
                "fake embedder" if fake_embedding else "probe error — check boot logs"
            ),
        }
    return {
        "enabled": True,
        # Equal on every replica serving the same gates; "source" is "shared"
        # (loom.embedder_calibration) or "probe" (this replica's own).
        "calibration_hash": current_calibration_hash(),
        "source": calibration_source(),
        "ready": True,
        "embedder_model": calibration.embedder_model,
        "similar_p25": round(calibration.similar_p25, 4),
        "similar_p50": round(calibration.similar_p50, 4),
        "similar_p75": round(calibration.similar_p75, 4),
        "distractor_p90": round(calibration.distractor_p90, 4),
        "noise_floor": round(calibration.noise_floor, 4),
        "rerank_skip_above": round(calibration.rerank_skip_above, 4),
        "hyde_fallback_threshold": round(calibration.hyde_fallback_threshold, 4),
        "query_rewrite_threshold": round(calibration.query_rewrite_threshold, 4),
        "abstain_threshold": round(calibration.abstain_threshold, 4),
        "conflict_threshold": round(calibration.conflict_threshold, 4),
        "duplicate_threshold": round(calibration.duplicate_threshold, 4),
        "rule_paraphrase_p10": round(calibration.rule_paraphrase_p10, 4),
        "rule_distractor_p90": round(calibration.rule_distractor_p90, 4),
        "instruction_close_threshold": round(calibration.instruction_close_threshold, 4),
    }


def _ratelimit_block() -> dict[str, Any]:
    """Which backend holds the rate buckets: "shared" means the web workers of
    this server draw from one table; "per-process" means the rate is divided by
    replicas × workers and a keep-alive client sees 1/N."""
    try:
        from server.core.ratelimit import get_limiter

        return dict(get_limiter().backend_status())
    except Exception as e:  # noqa: BLE001 — health must not fail on the limiter
        return {"error": _shown_error(e, "the rate limiter's status")}


def _workers_blocks() -> dict[str, object]:
    from server.workers import leader as _leader

    out: dict[str, object] = {}
    try:
        from server.workers import child as _workers_child
        from server.workers.status import shown_worker_row

        # Without a token: a pass's text and outcome strings can name another org.
        out["workers"] = [shown_worker_row(r) for r in _workers_child.current_runner().status()]
    except Exception as e:  # noqa: BLE001 — health must not fail on workers
        out["workers"] = {"error": _shown_error(e, "the workers' status")}
    lease = _leader.current()
    out["workers_leader"] = {
        "held": bool(lease.held) if lease else True,
        "reason": lease.reason if lease else "lifespan not run",
        "pid": os.getpid(),
    }
    return out


def _langfuse_block() -> dict[str, object]:
    from server.observability import langfuse_scores, retrieval_judge
    from server.observability.otel import langfuse_processor_status

    return {
        "configured": bool(settings.langfuse_url and settings.langfuse_admin_token),
        "circuit": langfuse_scores.circuit_status(),
        # `span_processor.errors > 0` means telemetry is degraded while requests
        # are fine: every processor method swallows its exceptions so
        # observability never fails a request, so a silently broken processor
        # is the failure mode to watch for.
        "span_processor": langfuse_processor_status(),
        # What was posted, what failed, and what was dropped (queue full, breaker open).
        "scores": langfuse_scores.status(),
        "retrieval_judge": retrieval_judge.status(),
    }


def _events_block() -> dict[str, object]:
    from server.observability import audit, events_stream, get_emitter

    return {
        "agent_events": get_emitter().stats(),
        "stream": events_stream.stats(),
        "audit": audit.stats(),
    }


def _embedding_cache_block() -> object:
    from server.embedding._cache import stats

    return stats()


def _llm_cache_block() -> object:
    from server.llm.cache import stats

    return stats()


def _otel_block() -> dict[str, object]:
    return {
        "mode": settings.otel_exporter
        or ("ch" if not settings.otel_exporter_otlp_endpoint else "otlp"),
        "endpoint": settings.otel_exporter_otlp_endpoint or "(direct-CH)",
    }


def _included_blocks(requested: set[str]) -> dict[str, object]:
    """The opt-in subsystems `?include=` names, each reported on its own."""
    out: dict[str, object] = {}
    if "workers" in requested:
        out.update(_workers_blocks())
    if "langfuse" in requested:
        out["langfuse"] = _langfuse_block()
    if "events" in requested:
        out["events"] = _events_block()
    if "embedding_cache" in requested:
        out["embedding_cache"] = _embedding_cache_block()
    if "llm_cache" in requested:
        out["llm_cache"] = _llm_cache_block()
    if "otel" in requested:
        out["otel"] = _otel_block()
    return out


async def _mirrors_block() -> dict[str, object]:
    """This host's git mirrors (ClickHouse's bootstrap_stage is deployment-wide).
    Walks every mirror's directory, so it is opt-in."""
    from server.code.app.index.mirrors import mirror_status
    from server.code.domain.index.repos import RegistryUnread

    try:
        return await asyncio.to_thread(mirror_status)
    except RegistryUnread:  # the state an operator reads this block to diagnose
        return {"registry": "unread"}


@health_router.get("/v1/health/live")
async def health_live() -> dict[str, object]:
    """Liveness: the process is up and its event loop answers. No ClickHouse
    call, so a ClickHouse outage never gets a healthy replica restarted."""
    return {"status": "ok"}


@health_router.get("/v1/health/deployment")
async def health_deployment(response: Response) -> dict[str, object]:
    """The deployment id this process verified at boot ('' before), from memory: no
    store is read and no credential asked, so `loom cell prepare` and attach can check
    which deployment a host or probe address reaches (`server.core.cell_probe`)."""
    from server.core import cell_probe

    response.headers["Cache-Control"] = "no-store"
    return cell_probe.answer()


@health_router.get("/v1/health/ready")
async def health_ready(response: Response) -> dict[str, object]:
    """Readiness: 200 only when every required check passes (ClickHouse,
    migrations, token state, warm-up loads, calibration, config drift, the
    sandbox, not draining); 503 with the failing checks otherwise. The ClickHouse
    and migrations checks are startup gates: read until they first pass, then not
    again in this process. Each check reads in-memory state or a cached answer, so
    a probe a second is cheap."""
    from server.core import readiness

    state = await readiness.evaluate()
    if not state.ready:
        response.status_code = 503
    response.headers["Cache-Control"] = "no-store"
    return state.as_dict()


@health_router.get("/v1/health")
async def health(
    request: Request,
    response: Response,
    include: str = "",
    capacity_org: str | None = None,
    capacity_namespace: str | None = None,
) -> dict[str, object]:
    """Multi-tier health.

    Default response (lightweight; safe for high-frequency liveness
    probes): pings CH (SELECT 1) and reports overall status. The JSON
    body always carries the detail; the status code says whether the
    data plane can serve: 200 when ClickHouse answers, **503 when it
    does not**, so a probe that reads only the code (Docker's healthcheck,
    a load balancer, an uptime monitor) sees the outage.

    `?include=workers,langfuse,events,embedding_cache,llm_cache,otel,mirrors,postgres,capacity`
    opts in to per-subsystem checks, each reported independently: only `clickhouse` makes
    the whole response degraded. `capacity` answers only an unscoped platform admin.
    """
    from server.core import pg
    from server.core.provider_process import process_identity
    from server.observability import instance as _instance

    requested = {s.strip() for s in include.split(",") if s.strip()}
    ch_ok, ch_error = await _ping_clickhouse()
    admin = await _platform_admin(request)
    platform_admin = admin is not None
    prov = _health_provider_fields(
        ch_ok, await _otel_unindexed_for_health(ch_ok), platform_admin=platform_admin
    )
    if platform_admin:
        # the answer names entries a caller without the token may not read
        response.headers["Cache-Control"] = "no-store"
    if not ch_ok:
        response.status_code = 503
    out: dict[str, object] = {
        # The server's release, which a coding-agent plugin compares with its
        # MIN_SERVER_VERSION (lib/server-version.mjs).
        "version": __version__,
        "schema_version": SCHEMA_VERSION,
        "build_commit": settings.build_commit or "unknown",
        # The process (hostname:pid) and the launcher's label, the same
        # stamps every ledger row and OTel resource from it carry.
        "instance": _instance.instance_id(),
        "instance_label": _instance.instance_label(),
        # What `loom participant retire --participant` takes if this process
        # dies without shutting down.
        "participant_id": str(process_identity()),
        "boot_migrate": bool(settings.boot_migrate),
        "pending_migrations": list(boot.skipped_migrations()),
        "ch_ok": ch_ok,
        "mode": _mode(),
        # Which store holds live memory; under postgres, whether it answers.
        "storage_authority": pg.authority(),
        # Whether the coding plugins call run.intent before a file's first edit; a
        # plugin reads a missing key (an older server) as off.
        "run_intent_hook": bool(settings.run_intent_hook_enabled),
        # Who sees a run's presence outside its namespace (`maintainers`, `readers`,
        # `off`), for a coding plugin's notice; a plugin reads a missing key as `off`.
        "run_presence_scope": settings.run_presence_scope,
        **prov,
    }
    if pg.enabled():
        out["pg_ok"] = await _pg_ok()
        # The detail is opt-in: the default answer stays one ping for a liveness probe.
        if out["pg_ok"] and "postgres" in requested:
            out["postgres"] = await _postgres_block()
    out["deployment_config"] = _deployment_config_block()
    if ch_error:
        out["ch_error"] = ch_error
    if ch_ok:
        # Repo migrations the ledger lacks and ledger entries no file carries;
        # one ledger read per minute per process, fail-quiet.
        from server.core.schema.status import schema_status

        out["schema"] = await schema_status()
    from server.core import readiness

    # The same answer /v1/health/ready gives, with the reason for each check.
    out["readiness"] = (await readiness.evaluate()).as_dict()
    out["adaptive_thresholds"] = _calibration_block(bool(prov["fake_embedding"]))
    out["ratelimit"] = _ratelimit_block()
    if "mirrors" in requested and settings.code_intel_enabled:
        out["mirrors"] = await _mirrors_block()
    if "capacity" in requested and admin is not None:
        out["capacity"] = await _capacity_block(admin, capacity_org, capacity_namespace)
    out.update(_included_blocks(requested))
    return out


async def _capacity_block(
    auth: AuthInfo,
    org: str | None,
    namespace: str | None,
) -> dict[str, object]:
    from server.core import cell_router

    return {
        "placement": await cell_router.placement_capacity(),
        **await _capacity_observation(auth, org, namespace),
    }


async def _capacity_observation(
    auth: AuthInfo,
    org: str | None,
    namespace: str | None,
) -> dict[str, object]:
    """`auth` is the verified, unscoped platform admin `_platform_admin` returned; this
    optional diagnostic observes at most one scope."""
    from server.auth import authz, tenancy
    from server.auth.context import set_current_auth
    from server.identity.app.restricted_access import note_restricted_access
    from server.identity.domain.read_scope import resolve_read_filters
    from server.memory.app import capacity
    from server.operations.base import Role

    # As a transport binds its caller before any statement: one quota key for every
    # read, and the audit row's credential.
    set_current_auth(auth)
    if org is None and namespace is None:
        return await capacity.observe()
    # No enumeration, wildcard, arbitrary-size selector or implicit scope selection.
    if not capacity.selection_valid(org, namespace):
        return await capacity.observe(org, namespace)
    assert org is not None and namespace is not None

    async def authorized_scope() -> ReadFilters:
        # Called inside the single-observer guard, before any scope count. It
        # never places or records an org, even while the cell is recording.
        if not await tenancy.is_held(org):
            raise PermissionError("scope unavailable")
        await authz.check_authorized(auth, Role.VIEWER, org, namespace)
        scope = resolve_read_filters(requested=None, user_id=None, session_id=None, auth=auth)
        # The row the op gate writes for an admitted restricted namespace.
        await note_restricted_access(
            auth, op="health.capacity", org=org, namespace=namespace, transport="http"
        )
        return scope

    return await capacity.observe(org, namespace, authorize=authorized_scope)


async def _pg_ok() -> bool:
    from server.core import pg

    return bool(await _bounded(pg.fetchval("SELECT 1"), 0) == 1)


async def _postgres_block() -> dict[str, object]:
    """How commits are acknowledged (`pg_profile.standby_now`); the deliveries, audit
    rows and knowledge document deliveries ClickHouse kept refusing past the attempt cap;
    and each source's backlog (`_backlog`); each None when unread."""
    from server.core import pg_profile
    from server.knowledge.store import pg_documents
    from server.memory.store import pg_memory

    standby, deliveries, audits, documents, backlog = await asyncio.gather(
        _bounded(pg_profile.standby_now(), None),
        _bounded(pg_memory.parked_count(), None),
        _bounded(pg_memory.parked_audits_count(), None),
        _bounded(pg_documents.parked_count(), None),
        _bounded(_backlog(), None),
    )
    return {
        "standby": standby,
        "parked_deliveries": deliveries,
        "parked_audits": audits,
        "parked_knowledge_deliveries": documents,
        "backlog": backlog,
    }


_backlog_cache: dict[str, Any] = {"at": None, "value": None}


async def _backlog() -> dict[str, dict[str, Any]]:
    """Each source's delivery backlog (`pg_pipeline`) with the reading's age: this
    process's own reading, kept LOOM_PG_BACKLOG_HEALTH_CACHE_SECONDS (the delivery
    workers' readings live in the process that runs them, by default not this one).
    Its counts stop at LOOM_PG_BACKLOG_COUNT_CAP (`capped`); the block's `parked_*`
    fields count in full."""
    from server.knowledge.store import pg_documents
    from server.memory.store import pg_memory

    now = time.monotonic()
    at = _backlog_cache["at"]
    if at is None or now - at >= settings.pg_backlog_health_cache_seconds:
        cap = settings.pg_backlog_count_cap
        _backlog_cache["value"] = {
            "memory": await pg_memory.backlog(cap),
            "audit_outbox": await pg_memory.outbox_backlog(cap),
            "knowledge": await pg_documents.backlog(cap),
        }
        _backlog_cache["at"] = now
    age = round(now - _backlog_cache["at"], 1)
    return {
        source: {
            "pending": r.pending,
            "parked": r.parked,
            "oldest_age_s": r.oldest_age_s,
            "capped": r.capped,
            "reading_age_s": age,
        }
        for source, r in _backlog_cache["value"].items()
    }


async def _bounded(read: Awaitable[Any], default: Any) -> Any:
    """`read`'s answer within two seconds, or `default`: each read is bounded on its own."""
    try:
        return await asyncio.wait_for(read, timeout=2.0)  # not a setting: health's bound
    except Exception:  # noqa: BLE001 — the health answer reports it, never raises
        return default


def _deployment_config_block() -> dict[str, object]:
    """This process against the deployment's published configuration, and the
    live instances the rate limits divide by."""
    from server.core import deployment_config, instances

    state = deployment_config.STATE
    return {
        "instance_id": instances.instance_id(),
        "live_hosts": instances.live_hosts(),
        "checked": bool(state["checked"]),
        "drift": deployment_config.drift(),
        "published_by": state["published_by"],
        "published_at": state["published_at"],
        "error": state["error"],
    }


def attach(app: Any) -> None:
    app.include_router(health_router)
