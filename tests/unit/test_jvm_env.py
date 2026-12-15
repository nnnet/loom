"""jvm_env.sh wires only the sandbox relay's form (http://127.0.0.1:<port>) into the JVM
tools: Maven's settings.xml proxies, written into HOME only when JVM_OWN_HOME says HOME
is the pass's own, and the JVM proxy properties in MAVEN_OPTS after the harness's own
options. Any other proxy (an operator's, with credentials or without a port) is not
wired, and it says so on stderr without echoing the value."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "scip_harness" / "jvm_env.sh"
_PRINT_ENV = "import json, os; print(json.dumps(dict(os.environ)))"
_RELAY = "-Dhttp.proxyHost=127.0.0.1 -Dhttp.proxyPort=3128 -Dhttps.proxyHost=127.0.0.1 -Dhttps.proxyPort=3128"


def _run(home: Path, **env: str) -> tuple[dict[str, str], str]:
    """The fake build's environment and the script's stderr."""
    done = subprocess.run(
        ["bash", str(_SCRIPT), sys.executable, "-c", _PRINT_ENV],
        env={"PATH": os.defpath, "HOME": str(home), **env},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout), done.stderr


def _proxies(home: Path) -> list[tuple[str, str, str, str]]:
    root = ET.parse(home / ".m2" / "settings.xml").getroot()
    return sorted(
        (
            p.findtext("protocol") or "",
            p.findtext("host") or "",
            p.findtext("port") or "",
            p.findtext("active") or "",
        )
        for p in root.iter("proxy")
    )


def test_relay_with_own_home(tmp_path: Path) -> None:
    home = tmp_path / "h"
    env, err = _run(home, HTTPS_PROXY="http://127.0.0.1:3128", JVM_OWN_HOME="1")
    assert _proxies(home) == [
        ("http", "127.0.0.1", "3128", "true"),
        ("https", "127.0.0.1", "3128", "true"),
    ]
    assert env["MAVEN_OPTS"] == f"{_RELAY} -Duser.home={home}"
    assert err == ""


def test_relay_trailing_slash(tmp_path: Path) -> None:
    home = tmp_path / "h"
    env, err = _run(home, HTTPS_PROXY="http://127.0.0.1:3128/", JVM_OWN_HOME="1")
    assert len(_proxies(home)) == 2
    assert env["MAVEN_OPTS"] == f"{_RELAY} -Duser.home={home}"
    assert err == ""


def test_relay_without_own_home(tmp_path: Path) -> None:
    home = tmp_path / "h"
    (home / ".m2").mkdir(parents=True)
    (home / ".m2" / "settings.xml").write_text("<settings>operator's</settings>\n")
    env, _err = _run(home, HTTPS_PROXY="http://127.0.0.1:3128")
    assert (home / ".m2" / "settings.xml").read_text() == "<settings>operator's</settings>\n"
    assert env["MAVEN_OPTS"] == f"{_RELAY} -Duser.home={home}"


def test_proxy_with_userinfo_not_wired(tmp_path: Path) -> None:
    home = tmp_path / "h"
    env, err = _run(home, HTTPS_PROXY="http://user:secret@proxy.example:8080", JVM_OWN_HOME="1")
    assert not (home / ".m2").exists()
    assert "proxyHost" not in env["MAVEN_OPTS"]
    assert "not the sandbox relay" in err
    assert "secret" not in err and "secret" not in env["MAVEN_OPTS"]


def test_proxy_without_port_not_wired(tmp_path: Path) -> None:
    home = tmp_path / "h"
    env, err = _run(home, HTTPS_PROXY="http://127.0.0.1", JVM_OWN_HOME="1")
    assert not (home / ".m2").exists()
    assert "proxyHost" not in env["MAVEN_OPTS"]
    assert "not the sandbox relay" in err


def test_no_proxy(tmp_path: Path) -> None:
    home = tmp_path / "h"
    env, err = _run(home, JVM_OWN_HOME="1")
    assert env["MAVEN_OPTS"] == f"-Duser.home={home}"
    assert not (home / ".m2").exists()
    assert err == ""


def test_keeps_harness_options(tmp_path: Path) -> None:
    harness = "-Xmx2048m -Djava.io.tmpdir=/t -Dmaven.compiler.maxmem=2048m"
    env, _err = _run(tmp_path / "h", MAVEN_OPTS=harness, HTTPS_PROXY="http://127.0.0.1:3128")
    assert env["MAVEN_OPTS"].startswith(harness + " ")
    assert env["MAVEN_OPTS"] == f"{harness} {_RELAY} -Duser.home={tmp_path / 'h'}"
