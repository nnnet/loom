#!/usr/bin/env python3
"""Render the chart with the cell overlay (`values-cell.yaml`), over the EKS and Cloud
overlays and over the EKS one alone, and check what it configures: with `cache.cloneMirrors`
false the web pods clone no git mirror and every other Loom pod keeps the defaults; the
settings file holds the cell's values, each a setting the build has (an unknown key would
only be logged and ignored), with no bucket until the install names one, and the coded
vector layout, the codes-first hold, payload clearing and the event ledgers' retention,
which no other overlay sets; the entity extractor's and the embedding worker's sizes and the
daily cost cap under the Postgres authority only, below a value settingsFile names; the
restore runbook's env override of the clearing switch reaches every Loom pod; without the
value no pod renders the mirror switches; and the chart refuses the value without workers
pods, and the switches set anywhere beside it. With the Postgres cell's overlay
(`values-cell-postgres.yaml`) one autoscaled web Deployment serves every path at the sizing
its comments derive, the bill's web and volume inputs price that render, and the chart
refuses a rollout past its connection budget; without it a cell keeps the chart's web count
and rollout.

    python -m scripts.gates.helm_cell_values

Needs `helm` on PATH and PyYAML.
"""

from __future__ import annotations

import json
import math
import subprocess
import sys
from dataclasses import dataclass
from typing import Any

import yaml

from scripts.gates.helm_metadata_egress import (
    CHART,
    EVERYTHING,
    LOOM_PODS,
    REQUIRED,
    loom_pods,
    render,
    sets,
)

ROOT = CHART.parents[2]
EKS = ("-f", str(CHART / "values-eks.yaml"))
CLOUD = (*EKS, "-f", str(CHART / "values-clickhouse-cloud.yaml"))
CELL_FILE = ("-f", str(CHART / "values-cell.yaml"))
CELL = (*CLOUD, *CELL_FILE)
CLICKHOUSE_ONLY_CELL = (*EKS, *CELL_FILE)
POSTGRES_CELL_FILE = CHART / "values-cell-postgres.yaml"
POSTGRES_CELL = (*CELL, "-f", str(POSTGRES_CELL_FILE))
# The web processes a Postgres cell needs at its design peak of 1,736 requests a second: CPU
# a request at the mix (bench/web_cpu_per_op.py) over the share RHO of each process's CPU
# that keeps a get's wait behind loop work short (docs/benchmarks/results.md).
PEAK_PROCESSES = 421
RHO = 0.15
# A web process's Postgres connections: a pool of 2, the tenant reserve's 2, a short and a
# long session and the retirement proof. A hook Job's process opens all but the reserve's 2.
PROCESS_CONNECTIONS = 7
TENANT_RESERVE = 2
# The connections the budget keeps for operator commands (postgres.operatorReserve).
OPERATOR_RESERVE = 16
# The workers election's session, which the lease holder alone opens: one for the release.
ELECTION = 1
# The pods the cell administration page lowers maxReplicas to for a publish, which replaces
# every web pod at once: the most the budget holds, with the analytics export on or off.
PUBLISH_PODS = 131
EXPORT = (
    "analyticsExport.enabled=true",
    "analyticsExport.bucket=ci",
    "analyticsExport.nameKeySecret.name=ci",
)
# The prices file whose web and volume inputs price this cell (bench/cost_per_million.py).
COST_PRICES = ROOT / "bench" / "results" / "cost_prices.json"
BUCKET = "ci"
WEB = "Deployment/loom"
MIRRORS = ("LOOM_CODE_MIRROR_WARMUP", "LOOM_CODE_HISTORY_CLONE_ON_READ")
CELL_SETTINGS = {
    "knowledge_vector_index_max_namespaces_per_org": 1,
    "document_object_store": "s3",
    "document_s3_bucket": BUCKET,
    "self_signup": "off",
    "self_signup_new_org": False,
}
# The coded vector layout and the codes-first hold: a multi-org deployment takes them in
# both modes, every other deployment keeps the defaults.
VECTOR_SETTINGS = {
    "vector_codec_required": True,
    "vector_search_quantized_codes": False,
    "namespace_scan_ceiling_rows": 25000,
}
# Payload clearing at the service's daily backup, with the derived horizon; no other
# overlay turns it on.
CLEARING_SETTINGS = {
    "pg_payload_clear_enabled": True,
    "ch_backup_interval_minutes": 1440,
}
# The event ledgers' retention, in both modes; every other deployment keeps them forever.
RETENTION_SETTINGS = {"retention_agent_events_days": 90}
# Entity extraction at a cell's write rate, re-embedding at a restore's, the cost cap and
# the ingest lanes (settingsFileWithPostgres): under the Postgres authority only, so a
# ClickHouse-only cell keeps the defaults.
POSTGRES_SETTINGS = {
    "entity_extract_pass_rows": 2000,
    "entity_extract_call_rows": 20,
    "entity_extract_call_concurrency": 32,
    "entity_extract_interval_seconds": 1,
    "entity_extract_max_pass_seconds": 600,
    "embedding_worker_batch_size": 4000,
    "embedding_worker_concurrency": 4,
    "embedding_worker_interval_seconds": 0,
    "default_daily_cost_cap_usd": 5,
    "code_ingest_lanes": 8,
}
CLEAR_SWITCH = "LOOM_PG_PAYLOAD_CLEAR_ENABLED"
# `helm test`'s pod: it probes health and runs no Loom process.
HEALTH_TEST = "Pod/loom-test-health"
FIGURE = "loom.clickhouse.com/pg-connections"
# The units a claim's size is written in, in GiB.
GIB_PER_UNIT = {"Gi": 1, "Ti": 1024}


def pod_env(pod: dict[str, Any], names: tuple[str, ...]) -> dict[str, Any]:
    spec = pod["spec"]
    return {
        e["name"]: e.get("value")
        for c in spec.get("containers", []) + spec.get("initContainers", [])
        for e in c.get("env", [])
        if e["name"] in names
    }


def mirror_env(pod: dict[str, Any]) -> dict[str, Any]:
    return pod_env(pod, MIRRORS)


def bucket_set(bucket: str = BUCKET) -> str:
    return f"settingsFile.document_s3_bucket={bucket}"


def cell_settings_file(overlays: tuple[str, ...] = CELL, *extra: str, bucket: str = BUCKET) -> str:
    """The settings file the pods mount (templates/settings-file.yaml), with the bucket
    the install names ("" for none) and any `extra` helm arguments."""
    named = sets(bucket_set(bucket)) if bucket else ()
    (text,) = [
        d["data"]["loom.yaml"]
        for d in render(*overlays, *named, *extra)
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == "loom-settings"
    ]
    return str(text)


def check_only_web_pods_clone_no_mirror(docs: list[dict[str, Any]], what: str) -> None:
    pods = loom_pods(docs)
    assert set(pods) >= LOOM_PODS, f"{what}: found only {sorted(pods)}"
    for name, pod in pods.items():
        want = dict.fromkeys(MIRRORS, "false") if name == WEB else {}
        assert mirror_env(pod) == want, (what, name, mirror_env(pod))


def check_no_pod_has_mirror_switches(docs: list[dict[str, Any]], what: str) -> None:
    pods = loom_pods(docs)
    assert set(pods) >= LOOM_PODS, f"{what}: found only {sorted(pods)}"
    for name, pod in pods.items():
        assert not mirror_env(pod), (what, name, mirror_env(pod))


def check_cell_settings(overlays: tuple[str, ...], *extra: str) -> None:
    settings = yaml.safe_load(cell_settings_file(overlays, *extra))["settings"]
    for key, want in (
        CELL_SETTINGS | VECTOR_SETTINGS | CLEARING_SETTINGS | RETENTION_SETTINGS
    ).items():
        assert settings.get(key) == want, (overlays, key, settings.get(key))
    # 0, its default, derives the horizon from the interval.
    assert "pg_payload_restore_horizon_minutes" not in settings, settings
    # The schema is generated from the Settings fields (make lint checks it is current).
    schema = json.loads((ROOT / "schemas" / "loom-settings.schema.json").read_text())
    unknown = set(settings) - set(schema["properties"]["settings"]["properties"])
    assert not unknown, f"no setting is named {sorted(unknown)}"


def check_no_cell_only_settings(overlays: tuple[str, ...], what: str) -> None:
    """Without the cell overlay no render sets the vector layout, the hold, payload
    clearing, the ledgers' retention or the extractor's and the embedding worker's sizes."""
    settings = yaml.safe_load(cell_settings_file(overlays, bucket=""))["settings"] or {}
    cell_only = VECTOR_SETTINGS | CLEARING_SETTINGS | RETENTION_SETTINGS | POSTGRES_SETTINGS
    assert not set(settings) & set(cell_only), (what, settings)


def check_postgres_only_settings() -> None:
    """The extractor's and the embedding worker's sizes, the cost cap and the ingest lanes
    reach the cell's settings file under the Postgres authority, below a value settingsFile
    names, and never a ClickHouse-only cell's."""
    settings = yaml.safe_load(cell_settings_file(CELL))["settings"]
    for key, want in POSTGRES_SETTINGS.items():
        assert settings.get(key) == want, ("cell", key, settings.get(key))
    settings = yaml.safe_load(cell_settings_file(CLICKHOUSE_ONLY_CELL))["settings"]
    assert not set(settings) & set(POSTGRES_SETTINGS), ("clickhouse-only cell", settings)
    own = sets("settingsFile.default_daily_cost_cap_usd=3")
    settings = yaml.safe_load(cell_settings_file(CELL, *own))["settings"]
    assert settings["default_daily_cost_cap_usd"] == 3, settings


def check_clearing_stops_on_every_pod() -> None:
    """The restore runbook's override: the environment ranks above the settings file, and
    every pod of the release that runs Loom, hook Jobs included, carries it."""
    stop = ("--set-string", f"env.{CLEAR_SWITCH}=false")
    pods = loom_pods(render(*CELL, *sets(bucket_set(), *EVERYTHING), *stop))
    assert set(pods) >= LOOM_PODS, f"found only {sorted(pods)}"
    for name, pod in pods.items():
        if name != HEALTH_TEST:
            assert pod_env(pod, (CLEAR_SWITCH,)) == {CLEAR_SWITCH: "false"}, name
    check_cell_settings(CELL, *stop)


def check_bucket_left_to_the_install() -> None:
    """The overlay names no bucket, so a cell that does not set one refuses to start."""
    settings = yaml.safe_load(cell_settings_file(bucket=""))["settings"]
    assert settings["document_s3_bucket"] == "", settings["document_s3_bucket"]


def web_deployment(docs: list[dict[str, Any]]) -> dict[str, Any]:
    (web,) = [
        d
        for d in docs
        if d["kind"] == "Deployment"
        and d["spec"]["template"]["metadata"]["labels"]["app.kubernetes.io/component"] == "web"
    ]
    return web


@dataclass(frozen=True)
class PostgresCell:
    """What the Postgres cell's checks read from its render and its overlay."""

    template: dict[str, Any]  # the web Deployment's pod template
    env: dict[str, Any]  # the web container's environment
    cpu: float  # the web container's CPU request
    utilization: int  # the HPA's target CPU utilization, in percent
    pods: int  # the HPA's maxReplicas
    pod_figure: int  # a web pod's connections
    workers: dict[str, Any]  # the workers StatefulSet
    overlay: dict[str, Any]  # values-cell-postgres.yaml


def postgres_cell(docs: list[dict[str, Any]]) -> PostgresCell:
    """Read the render's one web Deployment and the one HPA, which scales it."""
    web = web_deployment(docs)
    template = web["spec"]["template"]
    (container,) = template["spec"]["containers"]
    (hpa,) = [d["spec"] for d in docs if d["kind"] == "HorizontalPodAutoscaler"]
    assert hpa["scaleTargetRef"]["name"] == web["metadata"]["name"], hpa["scaleTargetRef"]
    (metric,) = hpa["metrics"]
    (workers,) = [d for d in docs if d["kind"] == "StatefulSet"]
    return PostgresCell(
        template=template,
        env={e["name"]: e.get("value") for e in container["env"]},
        cpu=float(container["resources"]["requests"]["cpu"]),
        utilization=metric["resource"]["target"]["averageUtilization"],
        pods=hpa["maxReplicas"],
        pod_figure=int(template["metadata"]["annotations"][FIGURE]),
        workers=workers,
        overlay=yaml.safe_load(POSTGRES_CELL_FILE.read_text()),
    )


def gib(quantity: str) -> int:
    """A size written as whole Gi or Ti, in GiB."""
    number, unit = quantity[:-2], quantity[-2:]
    assert unit in GIB_PER_UNIT and number.isdigit(), f"{quantity!r} is not a whole Gi or Ti size"
    return int(number) * GIB_PER_UNIT[unit]


def check_postgres_cell_routes(docs: list[dict[str, Any]]) -> None:
    """The web Deployment serves every op and /mcp: every Ingress path goes to the web
    Service."""
    (service,) = [
        d
        for d in docs
        if d["kind"] == "Service"
        and d["spec"].get("selector", {}).get("app.kubernetes.io/component") == "web"
    ]
    backends = {
        p["backend"]["service"]["name"]
        for d in docs
        if d["kind"] == "Ingress"
        for rule in d["spec"]["rules"]
        for p in rule["http"]["paths"]
    }
    assert backends == {service["metadata"]["name"]}, backends


def check_postgres_cell_sizes(cell: PostgresCell) -> None:
    """Each web process at most RHO busy, with enough pods for the peak and no more; 7
    connections a process and a budget of 1.25 x processes x 7 + 50; a web pod's cache on
    its node; and the prices file's web and volume inputs are what the render provisions."""
    processes = int(cell.env["LOOM_WEB_WORKERS"])
    rho = cell.utilization / 100 * cell.cpu / processes
    assert rho <= RHO, f"each web process runs {rho:.3f} busy, past {RHO}"
    pods = cell.pods
    assert pods * processes >= PEAK_PROCESSES > (pods - 1) * processes, (pods, processes)
    assert cell.pod_figure == processes * PROCESS_CONNECTIONS, cell.pod_figure
    sizes = [
        int(cell.env[n])
        for n in (
            "LOOM_PG_POOL_MAX_SIZE",
            "LOOM_PG_DEDICATED_MAX_SESSIONS",
            "LOOM_PG_DEDICATED_LONG_MAX_SESSIONS",
        )
    ]
    assert sizes == [2, 1, 1], sizes
    budget = cell.overlay["postgres"]["connectionBudget"]
    assert budget == math.ceil(1.25 * pods * processes * PROCESS_CONNECTIONS + 50), budget
    volumes = {v["name"]: v for v in cell.template["spec"]["volumes"]}
    assert "emptyDir" in volumes["cache"], volumes["cache"]
    prices = json.loads(COST_PRICES.read_text())["cell"]
    assert prices["web_processes"][1] == PEAK_PROCESSES, prices["web_processes"]
    assert prices["web_vcpu_a_process"] == cell.cpu / processes, prices["web_vcpu_a_process"]
    workers = cell.workers["spec"]
    (claim,) = workers["volumeClaimTemplates"]
    claim_gib = gib(claim["spec"]["resources"]["requests"]["storage"])
    assert prices["volume_gib"] == workers["replicas"] * claim_gib, prices["volume_gib"]


def check_postgres_cell_budget(cell: PostgresCell) -> None:
    """The budget holds a rollout as the gate counts it (the pods, the surge beside them and
    as many old pods still exiting), and the chart refuses one connection less, a surge of
    25%, and a publish one pod past the most the budget holds."""
    pods, pod_figure = cell.pods, cell.pod_figure
    workers = int(cell.workers["metadata"]["annotations"][FIGURE])
    job = PROCESS_CONNECTIONS - TENANT_RESERVE
    budget = cell.overlay["postgres"]["connectionBudget"]
    share = int(cell.overlay["strategy"]["rollingUpdate"]["maxSurge"].rstrip("%"))
    surge = math.ceil(share * pods / 100)
    need = (pods + 2 * surge) * pod_figure + workers + job + ELECTION + OPERATOR_RESERVE
    assert need <= budget, (need, budget)
    render(*POSTGRES_CELL, *sets(bucket_set(), f"postgres.connectionBudget={need}"))
    refused(
        f"postgres.connectionBudget {need - 1} is below {need}: web",
        *sets(f"postgres.connectionBudget={need - 1}"),
        overlays=POSTGRES_CELL,
    )
    refused(
        f"postgres.connectionBudget {budget} is below",
        *sets("strategy.rollingUpdate.maxSurge=25%"),
        overlays=POSTGRES_CELL,
    )
    # A publish runs every pod twice over, with one hook Job, or two with the export.
    most: dict[tuple[str, ...], int] = {}
    for export, jobs in (((), job), (EXPORT, 2 * job)):
        most[export] = (budget - workers - jobs - ELECTION - OPERATOR_RESERVE) // (2 * pod_figure)
        publish = ("mustMatchChange.publish=ci", *export)
        render(
            *POSTGRES_CELL, *sets(bucket_set(), *publish, f"autoscaling.maxReplicas={most[export]}")
        )
        refused(
            "through a rollout",
            *sets(*publish, f"autoscaling.maxReplicas={most[export] + 1}"),
            overlays=POSTGRES_CELL,
        )
    assert most == {(): PUBLISH_PODS, EXPORT: PUBLISH_PODS}, most


def check_no_web_sizing(overlays: tuple[str, ...], what: str) -> None:
    """Without the Postgres cell's overlay the web pods keep the chart's count and rollout."""
    docs = render(*overlays, *sets(bucket_set()))
    assert not [d for d in docs if d["kind"] == "HorizontalPodAutoscaler"], what
    (web,) = [d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"] == "loom"]
    assert web["spec"]["replicas"] == 3, (what, web["spec"]["replicas"])
    assert web["spec"]["strategy"]["rollingUpdate"] == {"maxSurge": 1, "maxUnavailable": 0}, what
    assert "minReadySeconds" not in web["spec"], what


def refused(want: str, *args: str, overlays: tuple[str, ...] = CELL) -> None:
    cmd = ["helm", "template", "loom", str(CHART), *overlays, *sets(*REQUIRED, bucket_set())]
    done = subprocess.run([*cmd, *args], capture_output=True, text=True)
    assert done.returncode != 0, f"the chart accepted {args}"
    assert want in done.stderr, f"unexpected refusal for {args}: {done.stderr}"


def main() -> None:
    for what, overlays, extra in (
        ("cell", CELL, ()),
        ("clickhouse-only cell", CLICKHOUSE_ONLY_CELL, ()),
        ("postgres cell", POSTGRES_CELL, (f"autoscaling.maxReplicas={PUBLISH_PODS}",)),
    ):
        docs = render(*overlays, *sets(bucket_set(), *EVERYTHING, *extra))
        check_only_web_pods_clone_no_mirror(docs, what)
        check_cell_settings(overlays)
    docs = render(*POSTGRES_CELL, *sets(bucket_set()))
    cell = postgres_cell(docs)
    check_postgres_cell_routes(docs)
    check_postgres_cell_sizes(cell)
    check_postgres_cell_budget(cell)
    check_no_web_sizing(CELL, "cell")
    check_no_web_sizing(CLICKHOUSE_ONLY_CELL, "clickhouse-only cell")
    check_bucket_left_to_the_install()
    check_postgres_only_settings()
    check_no_cell_only_settings((), "defaults")
    check_no_cell_only_settings(EKS, "eks")
    check_no_cell_only_settings(CLOUD, "cloud")
    check_clearing_stops_on_every_pod()
    on = sets("cache.cloneMirrors=false", *EVERYTHING)
    check_only_web_pods_clone_no_mirror(render(*on), "the value alone")
    check_no_pod_has_mirror_switches(render(*sets(*EVERYTHING)), "defaults")
    check_no_pod_has_mirror_switches(render(*EKS, *sets(*EVERYTHING)), "eks")
    check_no_pod_has_mirror_switches(render(*CLOUD, *sets(*EVERYTHING)), "cloud")
    refused("cache.cloneMirrors false needs workers.enabled", *sets("workers.enabled=false"))
    refused(
        "set embedding_model through embedding.*",
        *sets("settingsFileWithPostgres.embedding_model=x"),
    )
    for name in MIRRORS:
        want = f"set {name} through cache.cloneMirrors"
        refused(f"{want}, not env", *sets(f"env.{name}=true"))
        refused(f"{want}, not secrets.extra", *sets(f"secrets.extra.{name}=true"))
        refused(f"{want}, not extraEnv", *sets(f"extraEnv[0].name={name}", "extraEnv[0].value=x"))
        field = name.removeprefix("LOOM_").lower()
        refused(
            f"set {field} through cache.cloneMirrors, not settingsFile",
            *sets(f"settingsFile.{field}=true"),
        )
    print(
        "cell values: only the workers pods clone git mirrors; the cell's settings exist; "
        "the extractor's and the embedding worker's sizes are the Postgres cell's alone; "
        "an env override stops payload clearing on every pod; the Postgres cell's web tier "
        "fits its connection budget"
    )


if __name__ == "__main__":
    try:
        main()
    except AssertionError as e:
        sys.exit(f"cell values: {e}")
