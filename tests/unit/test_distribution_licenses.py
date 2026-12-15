from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[2]


def test_distribution_builders_ship_the_project_license_materials() -> None:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY LICENSE NOTICE THIRD_PARTY_NOTICES ./" in dockerfile
    assert "frontend_third_party_notices.mjs" in dockerfile
    assert "/frontend/dist/THIRD_PARTY_NOTICES.txt" in dockerfile
    extractor = (ROOT / "extractor" / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY LICENSE NOTICE THIRD_PARTY_NOTICES /usr/share/doc/loom-extractor/" in extractor

    workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    assert 'required_notice in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES")' in workflow
    assert 'zip -q "release/plugins/loom-claude-code-plugin-v${VERSION}.zip"' in workflow
    assert 'zip -q "release/plugins/loom-codex-plugin-v${VERSION}.zip"' in workflow
    for name in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES"):
        assert name in workflow


def test_notices_name_the_non_permissive_material_accurately() -> None:
    notice = (ROOT / "NOTICE").read_text(encoding="utf-8")
    third_party = (ROOT / "THIRD_PARTY_NOTICES").read_text(encoding="utf-8")
    assert "all permissive" not in notice
    assert "CC BY-SA 4.0" in notice
    assert "MPL-2.0" in notice
    assert "https://creativecommons.org/licenses/by-sa/4.0/" in third_party
    assert "Changes: none" in third_party
    assert "GPL-2.0 with the Classpath Exception" in notice


def _notice_entry(text: str, title: str) -> str:
    """The entry from its title line to the next entry's title."""
    lines = text.splitlines()
    start = lines.index(title)
    end = next(
        (i - 1 for i in range(start + 2, len(lines)) if set(lines[i]) == {"-"}),
        len(lines),
    )
    return "\n".join(lines[start:end])


NOTICES = (
    ROOT / "THIRD_PARTY_NOTICES",
    ROOT / "examples" / "course-starter" / "THIRD_PARTY_NOTICES",
)


@pytest.mark.parametrize("notices", NOTICES, ids=lambda p: str(p.relative_to(ROOT)))
def test_the_semanticdb_schema_notice_names_its_bsd_licence(notices: Path) -> None:
    entry = _notice_entry(notices.read_text(encoding="utf-8"), "SemanticDB schema")
    assert "License: BSD 3-Clause License" in entry
    assert "Copyright (c) 2014-2018 EPFL" in entry
    assert "Redistribution and use in source and binary forms" in entry
    assert "Apache" not in entry
    vendor = (ROOT / "scripts" / "scip_harness" / "vendor" / "README.md").read_text(
        encoding="utf-8"
    )
    semanticdb = vendor.split("SemanticDB:", 1)[1].split("Generator for both", 1)[0]
    assert "BSD-3-Clause" in semanticdb
    assert "Apache" not in semanticdb


@pytest.mark.parametrize("notices", NOTICES, ids=lambda p: str(p.relative_to(ROOT)))
def test_the_jvm_toolchain_in_the_image_has_its_notices(notices: Path) -> None:
    text = notices.read_text(encoding="utf-8")
    jdk = _notice_entry(text, "Eclipse Temurin JDK 21")
    assert "GNU General Public License, version 2, with the Classpath Exception" in jdk
    assert "/opt/loom-jvm/jdk/legal/" in jdk
    assert "Source: https://github.com/adoptium/jdk21u" in jdk
    assert "License: Apache License 2.0" in _notice_entry(text, "Apache Maven")
    scip_java = _notice_entry(text, "scip-java")
    assert "License: Apache License 2.0" in scip_java
    assert "/opt/loom-jvm/lib/scip-java-0.14.2.jar" in scip_java


@pytest.mark.skipif(not shutil.which("node"), reason="needs node")
def test_frontend_notice_generator_uses_only_production_packages(tmp_path: Path) -> None:
    frontend = tmp_path / "frontend"
    production = frontend / "node_modules" / "production-package"
    development = frontend / "node_modules" / "development-package"
    production.mkdir(parents=True)
    development.mkdir(parents=True)
    (frontend / "package-lock.json").write_text(
        json.dumps(
            {
                "packages": {
                    "": {},
                    "node_modules/production-package": {"version": "1.2.3", "license": "MIT"},
                    "node_modules/development-package": {
                        "version": "4.5.6",
                        "license": "MIT",
                        "dev": True,
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    for directory, name, version in (
        (production, "production-package", "1.2.3"),
        (development, "development-package", "4.5.6"),
    ):
        (directory / "package.json").write_text(
            json.dumps({"name": name, "version": version, "license": "MIT"}),
            encoding="utf-8",
        )
        (directory / "LICENSE").write_text(f"Copyright holder for {name}\n", encoding="utf-8")

    output = tmp_path / "THIRD_PARTY_NOTICES.txt"
    subprocess.run(
        [
            shutil.which("node") or "node",
            str(ROOT / "scripts" / "release" / "frontend_third_party_notices.mjs"),
            "--root",
            str(frontend),
            "--output",
            str(output),
        ],
        check=True,
    )
    rendered = output.read_text(encoding="utf-8")
    assert "production-package@1.2.3" in rendered
    assert "Copyright holder for production-package" in rendered
    assert "development-package" not in rendered
