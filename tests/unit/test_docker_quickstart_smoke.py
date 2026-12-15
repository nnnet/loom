"""The Docker gate uses reproducible sources and cleans only its own stack."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from scripts.gates import docker_code_smoke, docker_quickstart_smoke


class _Seeding:
    """The seed's collaborators: every fixture's git_head lands on ingest pass
    `seeded_on`, as a background clone a few passes behind its registration does."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, seeded_on: int) -> None:
        self.heads: dict[str, str] = {}
        self.wanted: dict[str, str] = {}
        self.passes = 0
        self.tiers: list[int] = []
        self.seeded_on = seeded_on
        monkeypatch.setattr(docker_code_smoke, "ROOT", tmp_path)
        monkeypatch.setattr(docker_code_smoke, "MANIFEST", tmp_path / "docker-smoke.json")
        monkeypatch.setattr(docker_code_smoke, "SEED_POLL_S", 0)
        monkeypatch.setattr(docker_code_smoke, "fixture", self.fixture)
        monkeypatch.setattr(docker_code_smoke, "_register", self.register)
        monkeypatch.setattr(docker_code_smoke.ingest, "run_pass", self.ingest_pass)
        for tier in (
            docker_code_smoke.scip_py_delta,
            docker_code_smoke.scip_go_delta,
            docker_code_smoke.scip_ts_delta,
        ):
            monkeypatch.setattr(tier, "run_pass", self.tier_pass)

    def fixture(self, name: str, root: Path) -> tuple[Path, str]:
        return root / name, f"head-{name}"

    async def register(self, *, namespace: str, remote_head: str, **_: Any) -> None:
        self.wanted[namespace] = remote_head

    async def ingest_pass(self) -> Any:
        self.passes += 1
        if self.passes == self.seeded_on:
            self.heads.update(self.wanted)
        return SimpleNamespace(errors=[], note="cloning")

    async def tier_pass(self) -> Any:
        self.tiers.append(len(self.heads))
        return SimpleNamespace(errors=[], skipped=[], modules_skipped=[])

    async def get_state(self, org: str, namespace: str, key: str) -> str:
        assert (org, key) == ("dev", "git_head")
        return self.heads.get(namespace, "")


async def test_the_compiler_tiers_wait_for_every_fixtures_first_index(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seeding = _Seeding(monkeypatch, tmp_path, seeded_on=8)
    entries = await docker_code_smoke.seed(seeding)  # type: ignore[arg-type]
    assert seeding.passes == 8
    assert seeding.tiers == [len(entries)] * 3


async def test_a_fixture_never_indexed_fails_the_seed_by_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seeding = _Seeding(monkeypatch, tmp_path, seeded_on=0)
    monkeypatch.setattr(docker_code_smoke, "SEED_TIMEOUT_S", 0)
    with pytest.raises(AssertionError, match="git_head not seeded: .*code-docker-smoke-python"):
        await docker_code_smoke.seed(seeding)  # type: ignore[arg-type]
    assert seeding.tiers == []


def test_compiler_fixture_is_a_real_git_repository_with_only_source_files(tmp_path: Path) -> None:
    source, head = docker_code_smoke.fixture("python", tmp_path)
    assert len(head) == 40
    files = docker_code_smoke.run(source, "git", "ls-files").splitlines()
    assert files == ["example.py", "pyproject.toml"]
    assert 'return greet("Loom")' in (source / "example.py").read_text()


# What the image's JVM tools print, as `jvm_toolchain` reads them.
_JVM_VERSIONS = {
    "java": 'openjdk version "21.0.13.1" 2026-11-17 LTS',
    "mvn": "Apache Maven 3.10.3 (4234abdc589185140e07bdddc1df8641e20288df)",
}


def _jvm_tools(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, **versions: str
) -> list[tuple[list[str], Path, dict[str, str] | None]]:
    """`subprocess.run` faked for `jvm_toolchain`, each command logged with its directory
    and environment: java and Maven print their versions, scip-java writes an index and
    the converter a delta of scip-java's `greet` definition."""
    calls: list[tuple[list[str], Path, dict[str, str] | None]] = []
    printed = {**_JVM_VERSIONS, **versions}
    greet = {
        "qualified_name": "src.main.java.smoke.Hello::Hello.greet",
        "line_start": 3,
        "scip_symbol": "scip-java maven maven/smoke/hello 1 smoke/Hello#greet().",
    }

    def tool(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        command = list(command)
        calls.append((command, Path(kwargs.get("cwd") or "."), kwargs.get("env")))
        if command[0] == "scip-java":
            Path(command[command.index("--output") + 1]).write_bytes(b"index")
        elif "--dry-run" in command:
            files = [{"path": "src/main/java/smoke/Hello.java", "symbols": [greet]}]
            Path(command[command.index("--dry-run") + 1]).write_text(json.dumps({"files": files}))
        out = printed["mvn"] if command[0] == "mvn" else ""
        err = printed["java"] if command[0] == "java" else ""
        return subprocess.CompletedProcess(command, 0, out, err)

    jar = tmp_path / "scip-java-0.14.2.jar"
    jar.write_bytes(b"jar")
    monkeypatch.setattr(docker_code_smoke, "SCIP_JAVA_JAR", jar)
    monkeypatch.setattr(docker_code_smoke.subprocess, "run", tool)
    return calls


def test_jvm_toolchain_indexes_the_inline_project_with_scip_java(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("LOOM_CH_PASSWORD", "deployment-secret")
    calls = _jvm_tools(monkeypatch, tmp_path)
    docker_code_smoke.jvm_toolchain()
    (index_run, project, env), (convert_run, work, _) = calls[-2:]
    assert project == work / "hello"
    # The build and the Maven plugins it downloads get no deployment credentials.
    assert env == {
        "PATH": os.environ["PATH"],
        "HOME": str(Path.home()),
        "MAVEN_OPTS": f"-Dmaven.repo.local={work / 'm2'}",
    }
    assert index_run == [
        "scip-java",
        "index",
        "--build-tool=Maven",
        "--output",
        str(work / "index.scip"),
        "--",
        "--batch-mode",
        "--no-transfer-progress",
        "package",
        "-DskipTests",
    ]
    assert convert_run[convert_run.index("--producer") + 1] == "scip-java"
    assert "scip-java maven maven/smoke/hello 1 smoke/Hello#greet()." in capsys.readouterr().out


@pytest.mark.parametrize(
    ("tool", "printed", "expected"),
    [
        ("java", 'openjdk version "21.0.9" 2025-10-21 LTS', "JDK 21.0.13 expected"),
        ("mvn", "Apache Maven 3.9.11", "Maven 3.10.3 expected"),
    ],
)
def test_jvm_toolchain_checks_versions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tool: str, printed: str, expected: str
) -> None:
    calls = _jvm_tools(monkeypatch, tmp_path, **{tool: printed})
    with pytest.raises(AssertionError, match=expected):
        docker_code_smoke.jvm_toolchain()
    assert all(command[0] != "scip-java" for command, _, _ in calls)


def test_failed_compose_boot_cleans_only_the_generated_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    commands = []

    def invoke(*args, **kwargs):
        commands.append(args)
        if args[0] == "sh":
            stack = Path(kwargs["env"]["LOOM_INSTALL_DIR"])
            stack.mkdir()
            (stack / ".env").write_text("COMPOSE_PROJECT_NAME=unit-smoke\n")
            return
        raise subprocess.CalledProcessError(1, args)

    def cleanup(args, **kwargs):
        commands.append(tuple(args))

    monkeypatch.setattr(docker_quickstart_smoke, "run", invoke)
    monkeypatch.setattr(docker_quickstart_smoke.subprocess, "run", cleanup)
    with pytest.raises(subprocess.CalledProcessError):
        docker_quickstart_smoke.smoke(
            "loom:unit-smoke",
            "loom-extractor:unit-smoke",
            "clickhouse/clickhouse-server:26.9.18.11",
        )
    cleanup_command = commands[-1]
    assert cleanup_command[-3:] == ("down", "--volumes", "--remove-orphans")
    project = Path(cleanup_command[3])
    assert project.name == "stack" and project.parent.name.startswith("loom-docker-smoke-")
    assert commands[1][:8] == cleanup_command[:8]


def test_release_gate_installs_browser_dependencies_before_running_provider_flow():
    root = Path(__file__).resolve().parents[2]
    workflow = yaml.safe_load((root / ".github/workflows/release.yml").read_text())
    job = workflow["jobs"]["docker-smoke"]
    steps = job["steps"]
    setup = next(
        index
        for index, step in enumerate(steps)
        if step.get("uses", "").startswith("actions/setup-node@")
    )
    browser = next(
        index
        for index, step in enumerate(steps)
        if "playwright install --with-deps chromium" in step.get("run", "")
    )
    smoke = next(
        index
        for index, step in enumerate(steps)
        if "scripts/gates/docker_quickstart_smoke.py" in step.get("run", "")
    )
    assert setup < browser < smoke
    assert '--extractor-image "ghcr.io/clickhouse/loom-extractor:$VERSION"' in steps[smoke]["run"]
    matrix = workflow["jobs"]["docker"]["strategy"]["matrix"]
    images = [i["image"] for i in matrix["include"] if "image" in i]
    assert images == ["ghcr.io/clickhouse/loom", "ghcr.io/clickhouse/loom-extractor"]
    # Each architecture on its own runner: no emulated build.
    assert matrix["arch"] == ["amd64", "arm64"]
    runners = {i["arch"]: i["runner"] for i in matrix["include"] if "runner" in i}
    assert runners == {"amd64": "ubuntu-latest", "arm64": "ubuntu-24.04-arm"}
    # Tag both scanned images after the crate passes verification.
    assert "docker-tag" in job["needs"] and workflow["jobs"]["docker-tag"]["needs"] == [
        "version",
        "preflight",
        "rust-package",
        "docker",
    ]
    assert steps[browser]["working-directory"] == "frontend"
    assert "npm ci" in steps[browser]["run"]
    assert job["timeout-minutes"] >= 30


def test_the_extractor_image_must_carry_the_servers_tag(monkeypatch: pytest.MonkeyPatch) -> None:
    """compose.yaml runs both images at LOOM_VERSION, so another tag would not run."""

    def invoke(*args, **kwargs):
        if args[0] == "sh":
            stack = Path(kwargs["env"]["LOOM_INSTALL_DIR"])
            stack.mkdir()
            (stack / ".env").write_text("COMPOSE_PROJECT_NAME=unit-smoke\n")

    monkeypatch.setattr(docker_quickstart_smoke, "run", invoke)
    with pytest.raises(AssertionError, match="is not tagged smoke"):
        docker_quickstart_smoke.smoke(
            "loom:smoke", "loom-extractor:other", "clickhouse/clickhouse-server:26.9.18.11"
        )


def test_both_smoke_workflows_build_or_pull_the_extractor_beside_the_server() -> None:
    root = Path(__file__).resolve().parents[2]
    smoke = yaml.safe_load((root / ".github/workflows/docker-smoke.yml").read_text())
    steps = smoke["jobs"]["quickstart"]["steps"]
    built = [s["with"]["tags"] for s in steps if s.get("uses", "").startswith("docker/build-push")]
    assert built == ["loom:docker-smoke", "loom-extractor:docker-smoke"]
    run = next(s["run"] for s in steps if "docker_quickstart_smoke.py" in s.get("run", ""))
    assert "--extractor-image loom-extractor:docker-smoke" in run


# docker for the tag step: logs each call, and `imagetools inspect TAG` answers
# an index digest named after the tag's repository.
DOCKER_STUB = (
    '#!/bin/sh\necho "$@" >> "$CALLS"\n'
    'case "$3" in inspect) printf \'{"digest":"sha256:index-%s"}\\n\' "${4%%:*}" ;; esac\n'
)


def test_docker_tag_tags_both_scanned_images_and_refuses_one(tmp_path: Path) -> None:
    """The release's tag step, run against four scans' artifacts and a stub docker:
    each image's tags name one index of its amd64 and arm64 digests."""
    root = Path(__file__).resolve().parents[2]
    workflow = yaml.safe_load((root / ".github/workflows/release.yml").read_text())
    steps = workflow["jobs"]["docker-tag"]["steps"]
    # By id: the step whose `digests` output sign reads.
    script = next(s["run"] for s in steps if s.get("id") == "tag")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(DOCKER_STUB)
    (bin_dir / "docker").chmod(0o755)
    for name, image, pin, tags in (
        ("server", "ghcr.io/clickhouse/loom", "image.digest", "loom:1.2.3\nloom:1.2\n\n"),
        ("extractor", "ghcr.io/clickhouse/loom-extractor", "extractor.image.digest", "x:1.2.3\n"),
    ):
        for arch in ("amd64", "arm64"):
            d = tmp_path / f"scanned-{name}-{arch}"
            d.mkdir()
            digest = f"sha256:{name}-{arch}"
            for file, value in (("image", image), ("pin", pin), ("digest", digest), ("tags", tags)):
                (d / file).write_text(value if file == "tags" else value + "\n")
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "CALLS": str(tmp_path / "calls"),
        "GITHUB_STEP_SUMMARY": str(tmp_path / "summary"),
        "GITHUB_OUTPUT": str(tmp_path / "output"),
        "LATEST": "false",
    }

    def run() -> subprocess.CompletedProcess[str]:
        for log in ("calls", "summary", "output"):
            (tmp_path / log).unlink(missing_ok=True)
        # The step's shell: `bash -e`, as GitHub runs a step with no `shell:`.
        return subprocess.run(
            ["bash", "-e", "-c", script], cwd=tmp_path, env=env, capture_output=True, text=True
        )

    assert run().returncode == 0
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [c for c in calls if " create " in c] == [
        "buildx imagetools create -t loom:1.2.3 -t loom:1.2"
        " ghcr.io/clickhouse/loom@sha256:server-amd64 ghcr.io/clickhouse/loom@sha256:server-arm64",
        "buildx imagetools create -t x:1.2.3 ghcr.io/clickhouse/loom-extractor@sha256:extractor-amd64"
        " ghcr.io/clickhouse/loom-extractor@sha256:extractor-arm64",
    ]
    # The pin is the index's digest, not one architecture's.
    summary = (tmp_path / "summary").read_text()
    assert "`image.digest: sha256:index-loom`" in summary
    assert "`extractor.image.digest: sha256:index-x`" in summary
    # What sign signs: each image's index, as image@digest.
    assert (tmp_path / "output").read_text() == (
        "digests=ghcr.io/clickhouse/loom@sha256:index-loom"
        " ghcr.io/clickhouse/loom-extractor@sha256:index-x\n"
    )

    # Only the highest final version takes `:latest`, on both images.
    env["LATEST"] = "true"
    assert run().returncode == 0
    latest = [c for c in (tmp_path / "calls").read_text().splitlines() if " create " in c]
    assert "-t ghcr.io/clickhouse/loom:latest ghcr.io/clickhouse/loom@" in latest[0]
    assert (
        "-t ghcr.io/clickhouse/loom-extractor:latest ghcr.io/clickhouse/loom-extractor@"
        in latest[1]
    )
    env["LATEST"] = "false"

    # An index the registry cannot show fails the step instead of printing an empty pin.
    (bin_dir / "docker").write_text(
        '#!/bin/sh\necho "$@" >> "$CALLS"\ncase "$3" in inspect) exit 1 ;; esac\n'
    )
    failed = run()
    assert failed.returncode != 0
    assert not (tmp_path / "summary").exists()  # no pin, empty or not
    assert not (tmp_path / "output").exists()  # and no digests for sign
    (bin_dir / "docker").write_text(DOCKER_STUB)

    shutil.rmtree(tmp_path / "scanned-extractor-arm64")
    failed = run()
    assert (
        failed.returncode != 0
        and "expected the server's and the extractor's scans" in failed.stdout
    )
    assert not (tmp_path / "calls").exists()  # nothing tagged


@pytest.mark.parametrize(
    ("env", "gates"),
    [
        ({"EVENT": "schedule"}, True),
        ({"EVENT": "workflow_dispatch", "REF": "refs/heads/main"}, True),
        ({"EVENT": "push", "REF": "refs/heads/release/1.4"}, True),
        ({"EVENT": "pull_request", "BASE": "release/1.4", "TITLE": "Fix a thing"}, True),
        ({"EVENT": "pull_request", "BASE": "main", "TITLE": "Release 1.5.0"}, True),
        # Either form on either event: the number GitHub adds is optional.
        ({"EVENT": "pull_request", "BASE": "main", "TITLE": "Release 1.5.0 (#2100)"}, True),
        ({"EVENT": "push", "REF": "refs/heads/main", "TITLE": "Release 1.5.0"}, True),
        # The release pull request's squash commit on main: the commit the tag names.
        (
            {"EVENT": "push", "REF": "refs/heads/main", "TITLE": "Release 1.5.0 (#2100)\n\nnotes"},
            True,
        ),
        ({"EVENT": "push", "REF": "refs/heads/main", "TITLE": "Fix a thing (#2101)"}, False),
        # Only the subject counts: a later line of the message is not the title.
        (
            {
                "EVENT": "push",
                "REF": "refs/heads/main",
                "TITLE": "Fix a thing (#2101)\n\nRelease 1.5.0",
            },
            False,
        ),
        (
            {"EVENT": "pull_request", "BASE": "main", "TITLE": "Release notes keep their order"},
            False,
        ),
        ({"EVENT": "pull_request", "BASE": "main", "TITLE": "release 1.5.0"}, False),
    ],
)
def test_a_run_that_gates_a_release_is_named_by_one_script(
    env: dict[str, str], gates: bool
) -> None:
    """Only the runs whose result a release relies on fail their scans and build uncached."""
    root = Path(__file__).resolve().parents[2]
    found = subprocess.run(
        ["sh", str(root / "scripts/gates/docker_smoke_gate.sh")],
        env={"PATH": os.environ["PATH"], **env},
        capture_output=True,
        text=True,
        check=True,
    )
    assert found.stdout == f"gates_release={'true' if gates else 'false'}\n"


def test_docker_smoke_reads_the_gate_for_its_cache_timeout_and_scans() -> None:
    root = Path(__file__).resolve().parents[2]
    jobs = yaml.safe_load((root / ".github/workflows/docker-smoke.yml").read_text())["jobs"]
    (gate,) = [s for s in jobs["clickhouse"]["steps"] if s.get("id") == "gate"]
    assert gate["run"] == 'sh scripts/gates/docker_smoke_gate.sh >> "$GITHUB_OUTPUT"'
    # The release pull request and its merge commit gate by their title alone.
    assert gate["env"] == {
        "EVENT": "${{ github.event_name }}",
        "REF": "${{ github.ref }}",
        "BASE": "${{ github.base_ref }}",
        "TITLE": "${{ github.event.pull_request.title || github.event.head_commit.message }}",
    }
    assert (
        jobs["clickhouse"]["outputs"]["gates_release"] == "${{ steps.gate.outputs.gates_release }}"
    )
    quickstart = jobs["quickstart"]
    gated = "needs.clickhouse.outputs.gates_release == 'true'"
    assert gated in str(quickstart["timeout-minutes"])
    steps = quickstart["steps"]
    builds = [s for s in steps if s.get("id") in ("server", "extractor")]
    assert [s["with"]["no-cache"] for s in builds] == ["${{ " + gated + " }}"] * 2
    scans = [s for s in steps if str(s.get("name", "")).startswith("Scan the ")]
    # Only an explicit "false" relaxes a scan: a missing gate output keeps it strict.
    assert [s["continue-on-error"] for s in scans] == [
        "${{ needs.clickhouse.outputs.gates_release == 'false' }}"
    ] * 2
