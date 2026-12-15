"""jvm_build.py: a repository job shares one Maven local repository, mounts
the whole checkout (a module build reads its parent pom), sees only an
allowlist of the harness's environment, reaches the network inside the sandbox
through the job's relay, and reports the merged compiler output when a build
fails."""

from __future__ import annotations

import importlib.util
import os
import shutil
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "scip_harness" / "jvm_build.py"

_SPEC = importlib.util.spec_from_file_location("jvm_build_under_test", _SCRIPT)
assert _SPEC and _SPEC.loader
_jvm_build = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = _jvm_build
_SPEC.loader.exec_module(_jvm_build)


def _run(tmp_path: Path, *command: str, extra_env: dict[str, str] | None = None):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / ".git").mkdir()
    work = tmp_path / "work"
    work.mkdir()
    env = {
        "PATH": "",  # no bwrap on PATH: keep this unit test off the real sandbox
        "HOME": str(tmp_path),
        "MAVEN_OPTS": "",
        "LOOM_ENV_FILE": "",
        **(extra_env or {}),
    }
    return subprocess.run(
        [
            sys.executable,
            str(_SCRIPT),
            "--cwd",
            str(checkout),
            "--checkout",
            str(checkout),
            "--writable",
            str(work),
            "--m2",
            str(work / "m2"),
            "--timeout",
            "30",
            "--",
            *command,
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_a_build_sees_the_shared_maven_repository(tmp_path: Path) -> None:
    done = _run(
        tmp_path,
        sys.executable,
        "-c",
        "import os, sys; sys.exit(0 if '-Dmaven.repo.local=' in os.environ.get('MAVEN_OPTS','') else 3)",
    )
    assert done.returncode == 0, done.stderr


def test_an_operators_maven_opts_win_over_the_pass_cache(tmp_path: Path) -> None:
    cache = tmp_path / "operator-m2"
    cache.mkdir()
    done = _run(
        tmp_path,
        sys.executable,
        "-c",
        "import os, sys; sys.exit(0 if 'operator-m2' in os.environ.get('MAVEN_OPTS','') else 3)",
        extra_env={"MAVEN_OPTS": f"-Dmaven.repo.local={cache}"},
    )
    assert done.returncode == 0, done.stderr


def test_a_failed_build_reports_its_diagnostic(tmp_path: Path) -> None:
    done = _run(
        tmp_path,
        sys.executable,
        "-c",
        "import sys; print('compiler: cannot resolve sibling artifact', file=sys.stderr); sys.exit(1)",
    )
    assert done.returncode != 0
    assert "cannot resolve sibling artifact" in done.stderr


def _module_args(
    tmp_path: Path, maven_opts: str, *extra: str, mounts: str = "writable", sandboxed: bool = True
) -> list[str]:
    captured = _job(tmp_path, maven_opts, *extra, sandboxed=sandboxed)
    return [str(p) for p in captured.get(mounts, [])]


def _job(tmp_path: Path, maven_opts: str, *extra: str, sandboxed: bool = True) -> dict:
    """What main() hands run_job: the argv and the job's options."""
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / ".git").mkdir()
    work = tmp_path / "work"
    work.mkdir()
    captured: dict = {}

    def fake_run_job(argv, **kwargs):
        captured.update(kwargs, argv=argv)

        class Result:
            returncode = 0
            stdout = b""
            stderr = b""

        async def done():
            return Result()

        return done()

    with (
        patch.dict("os.environ", {"MAVEN_OPTS": maven_opts, "LOOM_ENV_FILE": ""}, clear=False),
        patch("server.code.app.index.sandbox.run_job", fake_run_job),
        patch("server.code.app.index.sandbox.sandbox_available", lambda: sandboxed),
        patch("server.settings.settings.code_sandbox_required", False),
        patch.object(
            sys,
            "argv",
            [
                "jvm_build.py",
                "--cwd",
                str(checkout),
                "--checkout",
                str(checkout),
                "--writable",
                str(work),
                "--m2",
                str(work / "m2"),
                *extra,
                "--",
                "true",
            ],
        ),
    ):
        assert _jvm_build.main() == 0
    return captured


def test_the_operator_maven_cache_is_mounted_in_the_sandbox(tmp_path: Path) -> None:
    cache = tmp_path / "operator-cache"
    cache.mkdir()
    paths = _module_args(tmp_path, f"-Dmaven.repo.local={cache}")
    assert str(cache) in paths


def test_the_pass_cache_is_mounted_when_no_operator_override(tmp_path: Path) -> None:
    paths = _module_args(tmp_path, "")
    assert str(tmp_path / "work" / "m2") in paths


def test_the_repository_a_worktree_names_is_mounted_read_only(tmp_path: Path) -> None:
    """The harness builds a worktree whose `.git` names the checkout's repository: the
    build reads it and never writes it."""
    repo = tmp_path / "checkout-repo.git"
    readonly = _module_args(tmp_path, "", "--readonly", str(repo), mounts="readonly")
    # and the harness directory, for jvm_env.sh; run_job mounts the server's python itself
    assert readonly == [str(tmp_path / "checkout" / ".git"), str(repo), str(_SCRIPT.parent)]
    again = tmp_path / "again"
    again.mkdir()
    assert str(repo) not in _module_args(again, "", "--readonly", str(repo))


def test_a_first_time_operator_cache_is_created_before_the_bind(tmp_path: Path) -> None:
    cache = tmp_path / "not-created-yet" / "m2"
    done = _run(
        tmp_path,
        sys.executable,
        "-c",
        "import sys; sys.exit(0)",
        extra_env={"MAVEN_OPTS": f"-Dmaven.repo.local={cache}"},
    )
    assert done.returncode == 0, done.stderr
    assert cache.is_dir()  # jvm_build.py created it so bwrap can bind it


def test_a_build_sees_no_variable_outside_the_allowlist(tmp_path: Path) -> None:
    """The harness runs the helper in its own environment, which holds the writer
    token and the deployment's credentials; the build sees none of them."""
    done = _run(
        tmp_path,
        sys.executable,
        "-c",
        "import os, sys; print(sorted(os.environ)); "
        "sys.exit(3 if {'LOOM_API_KEY', 'CLICKHOUSE_PASSWORD', 'LOOM_CH_PASSWORD'} & set(os.environ) else 0)",
        extra_env={"LOOM_API_KEY": "k", "CLICKHOUSE_PASSWORD": "p", "LOOM_CH_PASSWORD": "p"},
    )
    assert done.returncode == 0, done.stderr


def _settings_reader() -> str:
    """A command printing the proxies Maven's user settings name and MAVEN_OPTS."""
    return (
        "import os, xml.etree.ElementTree as ET\n"
        "home = next(o[len('-Duser.home='):] for o in os.environ['MAVEN_OPTS'].split()"
        " if o.startswith('-Duser.home='))\n"
        "root = ET.parse(os.path.join(home, '.m2', 'settings.xml')).getroot()\n"
        "for p in root.iter('proxy'):\n"
        "    print(p.findtext('protocol'), p.findtext('host'), p.findtext('port'), p.findtext('active'))\n"
        "print(os.environ['MAVEN_OPTS'])\n"
    )


def test_maven_in_the_sandbox_finds_the_relay_in_its_settings(tmp_path: Path) -> None:
    """Maven reads no proxy variable: the step before the build writes the job's
    relay into the settings file of the job's own HOME and points user.home there."""
    home = tmp_path / "job-home"
    home.mkdir()
    env = {
        "PATH": os.defpath,
        "HOME": str(home),
        "HTTPS_PROXY": "http://127.0.0.1:3128",
        "MAVEN_OPTS": "-Xmx1g -Dmaven.repo.local=/m2",
        "JVM_OWN_HOME": "1",
    }
    argv = _jvm_build.in_sandbox([sys.executable, "-c", _settings_reader()])
    done = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    *proxies, opts = done.stdout.splitlines()
    assert sorted(proxies) == ["http 127.0.0.1 3128 true", "https 127.0.0.1 3128 true"]
    relay = "-Dhttp.proxyHost=127.0.0.1 -Dhttp.proxyPort=3128 -Dhttps.proxyHost=127.0.0.1 -Dhttps.proxyPort=3128"
    assert opts == f"-Xmx1g -Dmaven.repo.local=/m2 {relay} -Duser.home={home}"


def test_in_sandbox_runs_jvm_env(tmp_path: Path) -> None:
    """A sandboxed build runs behind jvm_env.sh, which the job reads from the harness
    directory, and owns its HOME: the sandbox's scratch home is the job's own."""
    assert _jvm_build.in_sandbox(["mvn", "-v"]) == [
        "bash",
        str(_SCRIPT.with_name("jvm_env.sh")),
        "mvn",
        "-v",
    ]
    job = _job(tmp_path, "")
    assert job["argv"] == _jvm_build.in_sandbox(["true"])
    assert job["env"]["JVM_OWN_HOME"] == "1"
    assert _SCRIPT.parent in job["readonly"]


def test_unsandboxed_run_owns_no_home(tmp_path: Path) -> None:
    """Without the sandbox HOME is the operator's: jvm_env.sh must never write there."""
    job = _job(tmp_path, "", sandboxed=False)
    assert job["argv"] == ["true"]
    assert "JVM_OWN_HOME" not in job["env"]


def test_only_a_sandboxed_build_is_given_the_relay_settings(tmp_path: Path) -> None:
    """Outside the sandbox HOME is the operator's: the build runs as given and
    nothing is written there."""
    inside, outside = tmp_path / "inside", tmp_path / "outside"
    inside.mkdir()
    outside.mkdir()
    assert _module_args(inside, "", mounts="argv") == _jvm_build.in_sandbox(["true"])
    assert _module_args(outside, "", mounts="argv", sandboxed=False) == ["true"]


@pytest.mark.skipif(
    os.environ.get("LOOM_TEST_REQUIRE_SANDBOX") != "1",
    reason="reaches Maven Central: only CI's sandbox job (LOOM_TEST_REQUIRE_SANDBOX=1) runs it",
)
def test_a_sandboxed_maven_build_resolves_its_plugins_through_the_relay(tmp_path: Path) -> None:
    """A real Maven compile inside the real sandbox, against an empty local
    repository: every plugin it needs comes from Maven Central through the job's
    relay. A unit test reaches no network, so only CI's sandbox job runs it, where
    LOOM_TEST_REQUIRE_SANDBOX=1 makes a host without Maven or the sandbox a
    failure."""
    from server.code.app.index import sandbox

    if shutil.which("mvn") is None:
        pytest.fail("needs Maven and a JDK")
    if not sandbox.sandbox_available():
        pytest.fail("the sandbox cannot run here")
    project = tmp_path / "project"
    (project / "src" / "main" / "java" / "example").mkdir(parents=True)
    (project / "pom.xml").write_text(
        '<project xmlns="http://maven.apache.org/POM/4.0.0">\n'
        "  <modelVersion>4.0.0</modelVersion>\n"
        "  <groupId>example</groupId><artifactId>app</artifactId><version>1</version>\n"
        "  <properties><maven.compiler.release>11</maven.compiler.release></properties>\n"
        "</project>\n"
    )
    (project / "src" / "main" / "java" / "example" / "App.java").write_text(
        "package example;\nclass App {}\n"
    )
    m2 = tmp_path / "m2"
    m2.mkdir()  # the harness creates the pass's cache before any build
    passed = ("PATH", "HOME", "JAVA_HOME", "LANG")
    env = {name: os.environ[name] for name in passed if os.environ.get(name)}
    done = subprocess.run(
        [
            sys.executable,
            str(_SCRIPT),
            "--cwd",
            str(project),
            "--checkout",
            str(project),
            "--m2",
            str(m2),
            "--timeout",
            "600",
            "--",
            shutil.which("mvn") or "mvn",
            "-B",
            "-ntp",
            "compile",
        ],
        env={**env, "LOOM_ENV_FILE": ""},
        capture_output=True,
        text=True,
        timeout=900,
    )
    assert done.returncode == 0, done.stderr[-3000:]
    assert (project / "target" / "classes" / "example" / "App.class").is_file()
    assert (m2 / "org" / "apache" / "maven" / "plugins" / "maven-compiler-plugin").is_dir()
