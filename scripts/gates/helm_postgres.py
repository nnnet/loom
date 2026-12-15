#!/usr/bin/env python3
"""Render the chart and check the Postgres memory authority it configures: with
`postgres.host` set, every pod that gets the release's config connects with the
same password-less verify-full DSN, reads the password from the Secret as
PGPASSWORD and mounts the CA bundle its `sslrootcert` names, and the
NetworkPolicy lets it out on the Postgres port; without it, no pod carries any
of that. The names the block renders are refused anywhere else beside it. With
`postgres.connectionBudget` set, the render refuses values whose pods could open more
connections than the budget, and the names that shape a pod's processes.

    python -m scripts.gates.helm_postgres

Needs `helm` on PATH and PyYAML.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from scripts.gates.helm_metadata_egress import (
    EVERYTHING,
    LOOM_PODS,
    REQUIRED,
    loom_pods,
    render,
    sets,
    web_policies,
)
from server.core.web_workers import MAX_WORKERS

CHART = Path(__file__).resolve().parents[2] / "deploy" / "helm" / "loom"
CLOUD = ("-f", str(CHART / "values-eks.yaml"), "-f", str(CHART / "values-clickhouse-cloud.yaml"))
# The pods that get `loom.config`: every Loom pod but helm test's.
CONFIGURED = LOOM_PODS - {"Pod/loom-test-health"}
EXPORT = (
    "analyticsExport.enabled=true",
    "analyticsExport.bucket=ci",
    "analyticsExport.nameKeySecret.name=ci",
)
# The connection sizes, each pod's own (`loom.pgFigures`): a workers pod runs the
# workers.pg* values, every other pod the web ones.
SIZES = (
    "LOOM_PG_POOL_MAX_SIZE",
    "LOOM_PG_DEDICATED_MAX_SESSIONS",
    "LOOM_PG_DEDICATED_LONG_MAX_SESSIONS",
    "LOOM_WORKERS_CHILD_PG_POOL_MAX_SIZE",
    "LOOM_WORKERS_CHILD_PG_DEDICATED_MAX_SESSIONS",
    "LOOM_WORKERS_CHILD_PG_DEDICATED_LONG_MAX_SESSIONS",
)
WEB_SIZES = ("4", "3", "1", "8", "2", "2")
WORKER_SIZES = ("8", "2", "2", "8", "2", "2")
RENDERED = (
    "LOOM_STORAGE_AUTHORITY",
    "LOOM_PG_DSN",
    "LOOM_PG_DURABILITY",
    "PGPASSWORD",
    *SIZES,
)
# The names that decide how many processes a pod runs, refused with a budget set.
SHAPE = ("LOOM_WEB_WORKERS", "LOOM_BACKGROUND_WORKERS", "LOOM_WORKERS_PROCESS")


def loom_container(pod: dict[str, Any]) -> dict[str, Any]:
    (container,) = pod["spec"]["containers"]
    return container


def check_configured(docs: list[dict[str, Any]], what: str) -> None:
    pods = loom_pods(docs)
    assert set(pods) >= CONFIGURED, f"{what}: found only {sorted(pods)}"
    for name in CONFIGURED:
        container = loom_container(pods[name])
        env = {e["name"]: e for e in container["env"]}
        assert env["LOOM_STORAGE_AUTHORITY"]["value"] == "postgres", (what, name)
        assert env["LOOM_PG_DURABILITY"]["value"] == "synchronous", (what, name)
        sizes = WORKER_SIZES if name == "StatefulSet/loom-workers" else WEB_SIZES
        assert tuple(env[n]["value"] for n in SIZES) == sizes, (what, name)
        dsn = urlsplit(env["LOOM_PG_DSN"]["value"])
        assert dsn.password is None, f"{what}: {name}'s DSN carries a password"
        assert (dsn.username, dsn.hostname, dsn.port, dsn.path) == (
            "loom",
            "loom-postgres.example.com",
            5432,
            "/loom",
        ), (what, name, dsn)
        query = parse_qs(dsn.query)
        assert query["sslmode"] == ["verify-full"], (what, name, query)
        assert env["PGPASSWORD"]["valueFrom"] == {
            "secretKeyRef": {"name": "loom-postgres", "key": "password"}
        }, (what, name)
        # The CA file the DSN names is the caSecret key, mounted read-only.
        (rootcert,) = query["sslrootcert"]
        mounts = [m for m in container["volumeMounts"] if rootcert.startswith(m["mountPath"] + "/")]
        assert len(mounts) == 1 and mounts[0].get("readOnly"), (what, name, mounts)
        volumes = {v["name"]: v for v in pods[name]["spec"]["volumes"]}
        secret = volumes[mounts[0]["name"]]["secret"]
        key = rootcert.removeprefix(mounts[0]["mountPath"] + "/")
        assert secret == {
            "secretName": "loom-postgres-ca",
            "items": [{"key": key, "path": key}],
        }, (what, name, secret)
        assert key == "ca.crt", (what, name)


def egress_ports(docs: list[dict[str, Any]]) -> set[int]:
    return {
        p["port"]
        for spec in web_policies(docs)
        for rule in spec.get("egress", [])
        for p in rule.get("ports", [])
    }


def check_unconfigured(docs: list[dict[str, Any]], what: str) -> None:
    for name, pod in loom_pods(docs).items():
        for container in pod["spec"]["containers"]:
            names = {e["name"] for e in container.get("env", [])}
            assert not names & set(RENDERED), f"{what}: {name} has {names & set(RENDERED)}"
        assert "pg-ca" not in {v["name"] for v in pod["spec"].get("volumes", [])}, (what, name)
    assert 5432 not in egress_ports(docs), what


def refused(want: str, *args: str) -> None:
    cmd = ["helm", "template", "loom", str(CHART), *CLOUD, *sets(*REQUIRED)]
    done = subprocess.run([*cmd, *args], capture_output=True, text=True)
    assert done.returncode != 0, f"the chart accepted {args}"
    assert want in done.stderr, f"unexpected refusal for {args}: {done.stderr}"


FIGURE = "loom.clickhouse.com/pg-connections"
PODS = "loom.clickhouse.com/pg-pods"


def annotation(doc: dict[str, Any]) -> tuple[int, int]:
    """A workload's figure and its pods' (`loom.clickhouse.com/pg-connections`)."""
    pod = doc["spec"]["template"]["metadata"]["annotations"][FIGURE]
    return int(doc["metadata"]["annotations"][FIGURE]), int(pod)


def figures(doc: dict[str, Any]) -> set[str]:
    """The figure annotations a workload and its pod template carry."""
    template = doc["spec"]["template"]["metadata"]
    found = {"workload"} if FIGURE in doc["metadata"].get("annotations", {}) else set()
    return found | ({"pod"} if FIGURE in template.get("annotations", {}) else set())


def deployments(*args: str) -> dict[str, dict[str, Any]]:
    docs = render(*args)
    return {
        d["metadata"]["name"]: d for d in docs if d.get("kind") in ("Deployment", "StatefulSet")
    }


def budgeted(budget: int, *args: str) -> tuple[str, ...]:
    return (*CLOUD, *sets(f"postgres.connectionBudget={budget}", *args))


def check_budget() -> None:
    """The figures the chart records and the totals it refuses, at the chart's sizes:
    a web process opens 4 pooled + 2 reserved + 3 + 1 sessions + 1 proof = 11, a Job pod
    the same without the reserved 2 = 9, a workers process 8 + 2 + 2 + 1 = 13, and each pod
    runs webWorkers processes (the image's most when unset, server/core/web_workers.py).
    A rollout holds the web pods plus twice the surge and the pods it may take down
    first, at most twice the pods (`loom.pgRolloutPods`). The workers election's session
    is 1 for the release: its holder alone opens it, so the budget counts it once and no
    pod's figure does."""
    # Under the ClickHouse authority no pod connects to Postgres, and none records a figure.
    for doc in deployments(*sets("workers.enabled=true")).values():
        assert not figures(doc), (doc["metadata"]["name"], figures(doc))
    # webWorkers unset: 3 pods of MAX_WORKERS processes.
    unset = deployments(*CLOUD, *sets("webWorkers="))["loom"]
    assert annotation(unset) == (3 * MAX_WORKERS * 11, MAX_WORKERS * 11), annotation(unset)
    # The cloud overlay over the EKS one: 3 pods of 2 processes and the EKS overlay's two
    # workers pods, 92 in all. A rollout of maxSurge 1 adds 2 web pods, 44 (the new one and
    # an old one still exiting), and no workers pod (the StatefulSet stops each before
    # starting its replacement). A hook Job adds 9, the workers election 1 and the operator
    # reserve 16.
    cloud = deployments(*CLOUD, *sets("networkPolicy.enabled=false"))
    assert annotation(cloud["loom"]) == (66, 22), annotation(cloud["loom"])
    assert cloud["loom"]["metadata"]["annotations"][PODS] == "3"
    assert annotation(cloud["loom-workers"]) == (26, 13), annotation(cloud["loom-workers"])
    render(*budgeted(162))
    refused(
        "postgres.connectionBudget 161 is below 162: "
        "web 110 through a rollout + workers 26 + jobs 9 + election 1 + operator 16",
        *budgeted(161),
    )
    # The analytics export is a second Job pod at the web values; the election stays 1.
    refused("is below 171", *budgeted(170, *EXPORT))
    render(*budgeted(171, *EXPORT))
    # Autoscaling counts the most pods it may run.
    refused("web 176 through a rollout + workers 26", *budgeted(162, "autoscaling.enabled=true"))
    # The surge and the pods a rollout may take down first count twice and once, as
    # Kubernetes rounds them, up to every pod twice; a publish replaces every pod at once.
    # An unset value is Kubernetes' 25%: 2 of 8 pods surge, and 2 may stop first.
    for strategy, web in (
        (("strategy.rollingUpdate.maxSurge=25%",), 110),
        (("strategy.rollingUpdate.maxSurge=34%",), 132),
        (("strategy.rollingUpdate.maxUnavailable=1",), 132),
        (("strategy.rollingUpdate.maxSurge=3",), 132),
        (("mustMatchChange.publish=ci",), 132),
        (("replicaCount=8", "strategy.rollingUpdate.maxSurge=null"), 12 * 22),
        (("replicaCount=8", "strategy.rollingUpdate=null"), 14 * 22),
    ):
        steady = web + 26 + 9 + 1 + 16
        render(*budgeted(steady, *strategy))
        refused(f"is below {steady}: web {web} through a rollout", *budgeted(steady - 1, *strategy))
    # With a budget a new pod is available only after the grace period an old one may take
    # to exit, so the old pods still exiting are at most what the surge took down.
    budgeted_web = deployments(*budgeted(162))["loom"]["spec"]
    grace = budgeted_web["template"]["spec"]["terminationGracePeriodSeconds"]
    assert budgeted_web["minReadySeconds"] == grace, budgeted_web.get("minReadySeconds")
    # The API refuses a Deployment whose progress deadline is not above minReadySeconds.
    long_grace = deployments(*budgeted(162, "shutdown.drainSeconds=2000"))["loom"]["spec"]
    assert long_grace["progressDeadlineSeconds"] > long_grace["minReadySeconds"], long_grace
    assert "minReadySeconds" not in cloud["loom"]["spec"]
    # A render without the cluster counts the old pods at postgres.previousConnections, each
    # beside a new one; unset, the running pods are these values.
    refused(
        "during this rollout: the running pods' 120 + the new web pods' 66 + workers 26 + jobs 9 "
        "+ election 1 + operator 16",
        *budgeted(184, "postgres.previousConnections=120"),
    )
    refused("is below 184 during this rollout", *budgeted(183, "postgres.previousConnections=66"))
    render(*budgeted(184, "postgres.previousConnections=66"))
    # The upgrade that replaces a workers Deployment also counts that Deployment's 13.
    refused("is below 197 during this rollout", *budgeted(196, "postgres.previousConnections=79"))
    render(*budgeted(197, "postgres.previousConnections=79"))
    # Without the workers StatefulSet, one web pod runs the child at the workers sizes:
    # the Deployment counts it once, and no pod's own figure does.
    off = deployments(*CLOUD, *sets("workers.enabled=false"))
    assert annotation(off["loom"]) == (66 + 13, 22) and "loom-workers" not in off
    # Sizes below the floors boot refuses fail the render, rather than a pod at start.
    for value, want in (
        ("postgres.poolMaxSize=1", "postgres.poolMaxSize must be at least 2"),
        ("workers.pgPoolMaxSize=0", "workers.pgPoolMaxSize must be at least 2"),
        ("postgres.dedicatedMax=0", "postgres.dedicatedMax must be at least 1"),
        ("workers.pgDedicatedLongMax=0", "workers.pgDedicatedLongMax must be at least 1"),
    ):
        refused(want, *sets("workers.enabled=false", value))
    render(*CLOUD, *sets("postgres.poolMaxSize=2", "workers.pgDedicatedMax=1"))
    # A release upgraded with --reuse-values from a chart without the sizes renders them
    # at the defaults, and the budget counts the same.
    unset = (
        "postgres.dedicatedMax=null",
        "postgres.dedicatedLongMax=null",
        "postgres.operatorReserve=null",
        "workers.pgPoolMaxSize=null",
        "workers.pgDedicatedMax=null",
        "workers.pgDedicatedLongMax=null",
    )
    assert render(*budgeted(162, *unset)) == render(*budgeted(162)), "sizes unset"
    # The budget's preconditions, and the names that would change what it counts.
    refused(
        "postgres.connectionBudget needs postgres.host",
        *sets("postgres.host=", "postgres.connectionBudget=900"),
    )
    refused("postgres.connectionBudget needs webWorkers set", *budgeted(900, "webWorkers="))
    for name in SHAPE:
        want = f"set {name} through webWorkers and workers.enabled"
        refused(f"{want}, not env", *budgeted(900, f"env.{name}=x"))
        refused(f"{want}, not secrets.extra", *budgeted(900, f"secrets.extra.{name}=x"))
        refused(
            f"{want}, not extraEnv",
            *budgeted(900, f"extraEnv[0].name={name}", "extraEnv[0].value=x"),
        )
        field = name.removeprefix("LOOM_").lower()
        refused(f"set {field} through", *budgeted(900, f"settingsFile.{field}=x"))
        render(*CLOUD, *sets(f"extraEnv[0].name={name}", "extraEnv[0].value=x"))
    # With a budget, the web pods run their workers as the one child the budget counts.
    web = deployments(*budgeted(900))["loom"]["spec"]["template"]
    env = {e["name"]: e.get("value") for e in loom_container(web)["env"]}
    assert env["LOOM_WORKERS_PROCESS"] == "child", env.get("LOOM_WORKERS_PROCESS")
    # The pool's minimum is not counted, so it stays the operator's to set.
    warm = deployments(*budgeted(900, "env.LOOM_PG_POOL_MIN_SIZE=1"))["loom"]["spec"]["template"]
    env = {e["name"]: e.get("value") for e in loom_container(warm)["env"]}
    assert env["LOOM_PG_POOL_MIN_SIZE"] == "1", env.get("LOOM_PG_POOL_MIN_SIZE")


def main() -> None:
    docs = render(*CLOUD, *sets(*EVERYTHING))
    check_configured(docs, "cloud overlay")
    assert 5432 in egress_ports(docs), "cloud overlay: no egress to Postgres"
    # Off, the one egress-only policy opens every port already: the block leaves it as is.
    off = sets("networkPolicy.enabled=false", *EVERYTHING)
    eks = ("-f", str(CHART / "values-eks.yaml"))
    assert web_policies(render(*CLOUD, *off)) == web_policies(render(*eks, *off)), "policy off"
    # Another port reaches the DSN and the policy as the same number.
    moved = render(*CLOUD, *sets("postgres.port=6432", *EVERYTHING))
    dsn = next(
        e["value"]
        for e in loom_container(loom_pods(moved)["Deployment/loom"])["env"]
        if e["name"] == "LOOM_PG_DSN"
    )
    assert urlsplit(dsn).port == 6432 and 6432 in egress_ports(moved), dsn
    check_unconfigured(render(*sets("networkPolicy.enabled=true", *EVERYTHING)), "defaults")
    check_unconfigured(render(*eks, *sets(*EVERYTHING)), "eks")
    # A release upgraded with --reuse-values from a chart without the block has no key.
    check_unconfigured(render(*eks, *sets("postgres=null", *EVERYTHING)), "no postgres key")
    # Without the block, these names are the documented way to set the authority.
    render(
        *eks,
        *sets(
            "env.LOOM_PG_DSN=x",
            "extraEnv[0].name=PGPASSWORD",
            "extraEnv[0].value=x",
            "secrets.extra.LOOM_PG_DURABILITY=local",
            "settingsFile.pg_pool_max_size=5",
        ),
    )
    check_budget()
    for name in RENDERED:
        want = f"set {name} through postgres.*"
        refused(f"{want}, not env", *sets(f"env.{name}=x"))
        refused(f"{want}, not secrets.extra", *sets(f"secrets.extra.{name}=x"))
        refused(f"{want}, not extraEnv", *sets(f"extraEnv[0].name={name}", "extraEnv[0].value=x"))
    refused("postgres.host needs postgres.caSecret.name", *sets("postgres.caSecret.name="))
    refused("postgres.database goes into the DSN as written", *sets("postgres.database=2024"))
    for field, bad in (("user", "lo@m"), ("database", "a/b"), ("host", "h?x")):
        refused(f"postgres.{field} goes into the DSN as written", *sets(f"postgres.{field}={bad}"))
    sized = [n.removeprefix("LOOM_").lower() for n in SIZES]
    for field in ("storage_authority", "pg_dsn", "pg_durability", *sized):
        refused(
            f"set {field} through postgres.*, not settingsFile", *sets(f"settingsFile.{field}=x")
        )
    for secret in ("passwordSecret", "caSecret"):
        for bad in ("", ".", "..", "a/b"):
            refused(
                f"postgres.{secret}.key must be a Secret key",
                "--set-string",
                f"postgres.{secret}.key={bad}",
            )
    for port in ("0", "05432", "70000", "99999999999999999999", "5432?x"):
        refused("postgres.port must be a port number", "--set-string", f"postgres.port={port}")
    refused(
        "postgres.host needs postgres.passwordSecret.name", *sets("postgres.passwordSecret.name=")
    )
    print("postgres: every configured pod connects over verify-full; refusals hold")


if __name__ == "__main__":
    try:
        main()
    except AssertionError as e:
        sys.exit(f"postgres: {e}")
