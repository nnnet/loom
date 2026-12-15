"""scripts/install-jvm-toolchain.sh installs the pinned JDK, Maven and scip-java into one
prefix, each download checked against its pinned checksum, and refuses what it cannot
install safely: a bad argument, another OS or arch, a prefix under HOME (where the
repository sandbox mounts no toolchain) or under the Loom checkout, or one holding files
it did not install. A run that fails leaves an existing prefix as it was and no stage.

Each run reads a pins file of its own: a fake `curl` copies the asset its URL names
from a local directory, and a fake `uname` prints the OS the test sets."""

from __future__ import annotations

import hashlib
import io
import os
import re
import subprocess
import sys
import tarfile
from pathlib import Path
from urllib.parse import unquote

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "install-jvm-toolchain.sh"
SHIPPED_PINS = ROOT / "scripts" / "code-toolchains" / "jvm-toolchain.env"
USAGE = "usage: install-jvm-toolchain.sh [--prefix DIR] [--arch amd64|arm64] [--pins FILE]\n"
REFUSED_PREFIX = (
    "is under HOME, where the repository sandbox mounts no toolchain, or under the Loom checkout;"
)

_CURL = """#!/bin/sh
# Copies the asset the URL names from $ASSETS, and logs the URL.
out=
url=
while [ $# -gt 0 ]; do
  case $1 in
    -o | --connect-timeout | --retry | --retry-delay) [ "$1" = -o ] && out=$2; shift 2 ;;
    --) url=$2; shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
echo "$url" >>"$CURL_LOG"
cp "$ASSETS/${url##*/}" "$out" 2>/dev/null || exit 22
"""
_UNAME = """#!/bin/sh
case $1 in -m) echo x86_64 ;; *) echo "$FAKE_UNAME_S" ;; esac
"""
# The JDK's java: prints its version, then the arguments it was given.
_JAVA = """#!/bin/sh
echo 'openjdk version "21.0.13"' >&2
echo "$@"
"""


def _tarball(path: Path, top: str, files: dict[str, str]) -> None:
    """A .tar.gz whose entries sit under `top/`, as the JDK's and Maven's do."""
    with tarfile.open(path, "w:gz") as tar:
        for name, text in files.items():
            data = text.encode()
            info = tarfile.TarInfo(f"{top}/{name}")
            info.size, info.mode = len(data), 0o755
            tar.addfile(info, io.BytesIO(data))


def _digest(path: Path, algorithm: str) -> str:
    return hashlib.new(algorithm, path.read_bytes()).hexdigest()


def _tree(root: Path) -> dict[str, str | bytes]:
    """What an install left under `root`: each link's target and each file's bytes."""
    return {
        str(p.relative_to(root)): os.readlink(p) if p.is_symlink() else p.read_bytes()
        for p in root.rglob("*")
        if p.is_symlink() or p.is_file()
    }


class Installer:
    """The script run against assets and pins under `tmp_path`."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.assets = tmp_path / "assets"
        self.assets.mkdir()
        bins = tmp_path / "bin"
        bins.mkdir()
        for name, body in (("curl", _CURL), ("uname", _UNAME)):
            (bins / name).write_text(body)
            (bins / name).chmod(0o755)
        jdk = {"bin/java": _JAVA, "bin/javac": _JAVA, "bin/jar": _JAVA}
        jdk |= {"jmods/java.base.jmod": "", "lib/src.zip": "", "man/java.1": ""}
        jdk |= {"legal/java.base/LICENSE": "GPL-2.0 with the Classpath Exception"}
        _tarball(self.assets / "jdk-x64.tar.gz", "jdk-21.0.13.1+2", jdk)
        _tarball(self.assets / "maven.tar.gz", "apache-maven-3.10.3", {"bin/mvn": "#!/bin/sh\n"})
        self.jar("0.14.2")
        self.pins = tmp_path / "pins.env"
        self.write_pins()
        self.home = tmp_path / "home"
        self.home.mkdir()
        self.log = tmp_path / "curl.log"
        self.prefix = tmp_path / "opt" / "jvm"

    def jar(self, version: str) -> None:
        (self.assets / f"scip-java-v{version}").write_text(f"scip-java {version} jar\n")

    def write_pins(self, scip_java: str = "0.14.2", **wrong: str) -> None:
        """Pins naming the local assets by their own checksums; `wrong` replaces one."""
        a = self.assets
        pins = {
            "JDK_VERSION": "21.0.13.1+2",
            "JDK_URL_X64": "https://assets.invalid/jdk-x64.tar.gz",
            "JDK_SHA256_X64": _digest(a / "jdk-x64.tar.gz", "sha256"),
            "JDK_URL_AARCH64": "https://assets.invalid/jdk-aarch64.tar.gz",
            "JDK_SHA256_AARCH64": "0" * 64,
            "MAVEN_VERSION": "3.10.3",
            "MAVEN_URL": "https://assets.invalid/maven.tar.gz",
            "MAVEN_SHA512": _digest(a / "maven.tar.gz", "sha512"),
            "SCIP_JAVA_VERSION": scip_java,
            "SCIP_JAVA_URL": f"https://assets.invalid/scip-java-v{scip_java}",
            "SCIP_JAVA_SHA256": _digest(a / f"scip-java-v{scip_java}", "sha256"),
        } | wrong
        self.pins.write_text("".join(f"{k}={v}\n" for k, v in pins.items()))

    def run(self, *args: str, os_name: str = "Linux") -> subprocess.CompletedProcess[str]:
        argv = ["--prefix", str(self.prefix), "--pins", str(self.pins), *args]
        env = {
            "PATH": f"{self.tmp / 'bin'}:{os.environ['PATH']}",
            "HOME": str(self.home),
            "TMPDIR": str(self.tmp),
            "ASSETS": str(self.assets),
            "CURL_LOG": str(self.log),
            "FAKE_UNAME_S": os_name,
        }
        return subprocess.run(
            ["bash", str(SCRIPT), *argv], env=env, capture_output=True, text=True, timeout=60
        )


@pytest.fixture
def installer(tmp_path: Path) -> Installer:
    # GNU tar and coreutils, as on every host the script installs on.
    if sys.platform != "linux":
        pytest.skip("the script runs on Linux only")
    return Installer(tmp_path)


@pytest.mark.parametrize("args", [["--bogus"], ["--pins"]], ids=["unknown", "no-value"])
def test_usage_error_exits_2(installer: Installer, args: list[str]) -> None:
    done = installer.run(*args)
    assert (done.returncode, done.stderr) == (2, USAGE)


def test_missing_pins_file(installer: Installer) -> None:
    missing = installer.tmp / "none.env"
    done = installer.run("--pins", str(missing))
    assert done.returncode == 2
    assert done.stderr == f"install-jvm-toolchain: no pins file at {missing}\n"
    assert not installer.log.exists()  # nothing downloaded


def test_refuses_prefix_under_home(installer: Installer) -> None:
    installer.prefix = installer.home / "jvm"
    done = installer.run()
    assert done.returncode == 2
    assert REFUSED_PREFIX in done.stderr
    assert "choose a prefix such as /opt/loom-jvm" in done.stderr
    assert not installer.prefix.exists() and not installer.log.exists()


def test_refuses_prefix_in_checkout(installer: Installer) -> None:
    installer.prefix = ROOT / "var" / "jvm"
    done = installer.run()
    assert done.returncode == 2 and REFUSED_PREFIX in done.stderr
    assert not installer.prefix.exists() and not installer.log.exists()


def test_refuses_non_linux(installer: Installer) -> None:
    done = installer.run(os_name="Darwin")
    assert done.returncode == 2
    assert done.stderr.startswith("install-jvm-toolchain: Linux only")
    assert '(code-index-operations.md, "JVM toolchain")' in done.stderr
    assert "sbt" not in done.stderr
    assert not installer.log.exists()


def test_unknown_arch(installer: Installer) -> None:
    done = installer.run("--arch", "s390x")
    assert (done.returncode, done.stderr) == (2, "install-jvm-toolchain: no pinned JDK for s390x\n")


def test_checksum_mismatch_exits_1_and_keeps_the_prefix(installer: Installer) -> None:
    assert installer.run().returncode == 0
    installed = _tree(installer.prefix)
    installer.write_pins(MAVEN_SHA512="0" * 128)
    done = installer.run()
    assert done.returncode == 1
    assert done.stderr == "install-jvm-toolchain: apache-maven download or checksum failed\n"
    assert _tree(installer.prefix) == installed  # the first install's files and marker
    assert list(installer.prefix.parent.iterdir()) == [installer.prefix]  # nothing staged


def test_failed_extraction_removes_its_stage_and_keeps_the_prefix(installer: Installer) -> None:
    """A JDK tarball that matches its pin but is not gzip data fails `tar` once the stage
    exists: the exit trap removes the stage, and the prefix stays as it was."""
    assert installer.run().returncode == 0
    installed = _tree(installer.prefix)
    (installer.assets / "jdk-x64.tar.gz").write_bytes(b"not gzip data")
    installer.write_pins()
    done = installer.run()
    assert done.returncode != 0 and "tar: " in done.stderr, done.stderr
    assert _tree(installer.prefix) == installed
    assert list(installer.prefix.parent.glob("jvm.new.*")) == []


def test_installs_layout(installer: Installer) -> None:
    done = installer.run()
    assert done.returncode == 0, done.stderr
    prefix = installer.prefix
    for tool, target in (
        ("java", "../jdk/bin/java"),
        ("javac", "../jdk/bin/javac"),
        ("jar", "../jdk/bin/jar"),
        ("mvn", "../maven/bin/mvn"),
    ):
        assert os.readlink(prefix / "bin" / tool) == target
        assert (prefix / "bin" / tool).resolve().is_file()
    assert (prefix / "lib" / "scip-java-0.14.2.jar").stat().st_mode & 0o777 == 0o644
    assert not (prefix / "jdk" / "jmods").exists()
    assert not (prefix / "jdk" / "lib" / "src.zip").exists()
    assert (prefix / "jdk" / "legal" / "java.base" / "LICENSE").is_file()
    assert done.stdout == (
        f"installed JDK 21.0.13.1+2, Maven 3.10.3, scip-java 0.14.2 into {prefix}; "
        f"put {prefix}/bin first on PATH where the JVM harness runs\n"
    )
    # The launcher runs the jar on the JDK beside it, through a link to it as well.
    link = installer.tmp / "scip-java"
    link.symlink_to(prefix / "bin" / "scip-java")
    ran = subprocess.run(
        [str(link), "index", "--build-tool=Maven"],
        env={"PATH": os.environ["PATH"], "SCIP_JAVA_OPTS": "-Xmx512m"},
        capture_output=True,
        text=True,
        check=True,
    )
    jar = prefix / "lib" / "scip-java-0.14.2.jar"
    assert ran.stdout == f"-Xmx512m -jar {prefix}/bin/../lib/{jar.name} index --build-tool=Maven\n"


def test_reinstall_replaces_prefix(installer: Installer) -> None:
    assert installer.run().returncode == 0
    (installer.prefix / "jdk" / "stray").write_text("from the first run")
    installer.jar("0.14.3")
    installer.write_pins(scip_java="0.14.3")
    done = installer.run()
    assert done.returncode == 0, done.stderr
    lib = installer.prefix / "lib"
    assert [p.name for p in lib.iterdir()] == ["scip-java-0.14.3.jar"]
    assert not (installer.prefix / "jdk" / "stray").exists()
    assert "scip-java-0.14.3.jar" in (installer.prefix / "bin" / "scip-java").read_text()
    assert list(installer.prefix.parent.iterdir()) == [installer.prefix]  # nothing staged left


def test_refuses_a_prefix_holding_files_it_did_not_install(installer: Installer) -> None:
    """The install replaces its prefix whole, so a directory it did not make is refused
    and left as it was; an empty one is taken."""
    installer.prefix.mkdir(parents=True)
    (installer.prefix / "keep").write_text("an operator's file")
    done = installer.run()
    assert done.returncode == 2
    assert "holds files this script did not install" in done.stderr
    assert (installer.prefix / "keep").read_text() == "an operator's file"
    assert not installer.log.exists()
    (installer.prefix / "keep").unlink()
    assert installer.run().returncode == 0


def test_shipped_pins_are_complete() -> None:
    """Every asset the shipped pins name has its checksum, a sha256 or a sha512, and its
    URL names the version pinned for it."""
    pins = dict(
        line.split("=", 1)
        for line in SHIPPED_PINS.read_text().splitlines()
        if line and not line.startswith("#")
    )
    urls = {k: v for k, v in pins.items() if "_URL" in k}
    assert {k.split("_URL")[0] for k in urls} == {"JDK", "MAVEN", "SCIP_JAVA"}
    sums = 0
    for key, url in urls.items():
        name, arch = key.split("_URL")
        (algorithm,) = [a for a in ("SHA256", "SHA512") if f"{name}_{a}{arch}" in pins]
        width = 64 if algorithm == "SHA256" else 128
        assert re.fullmatch(rf"[0-9a-f]{{{width}}}", pins[f"{name}_{algorithm}{arch}"]), key
        assert url.startswith("https://") and pins[f"{name}_VERSION"] in unquote(url), key
        sums += 1
    assert sums == len([k for k in pins if "_SHA" in k])  # no checksum without its asset
