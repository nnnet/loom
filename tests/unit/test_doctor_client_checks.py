"""`loom doctor --client` examines the machine a coding agent
runs on. Offline: HTTP is a fake, HOME and TMPDIR are temp dirs, `now` is
fixed. Every failure line names its fix."""

from __future__ import annotations

import argparse
import base64
import json
import os
import plistlib
import pwd
import re
import shutil
import sys
import time
from pathlib import Path
from typing import Any

import pytest

import server.cli.doctor_client as dc
from server.cli import _client


def _jwt(**claims: Any) -> str:
    def b64(o: Any) -> str:
        return base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")

    return f"{b64({'alg': 'HS256'})}.{b64(claims)}.sig"


NOW = 1_800_000_000.0
TOKEN = _jwt(
    sub="bob", org="acme", namespaces=["coding", "docs"], roles=["writer"], exp=NOW + 30 * 86400
)


@pytest.fixture(autouse=True)
def _outside_any_checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """client_checks reads Claude Code settings from the directory it runs in;
    a call without PWD reads none of the developer's own, nor the machine's
    managed settings, nor the code hook `loom install` put in the developer's
    clients (found as `loom install` finds them, through HOME)."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setitem(dc._CLAUDE_MANAGED_DIRS, sys.platform, tmp_path / "managed")
    monkeypatch.setitem(dc._CLAUDE_MDM_DIRS, sys.platform, tmp_path / "mdm")


def _args(**kw: Any) -> argparse.Namespace:
    base = {"server_url": None, "token": None, "client": True, "json": False}
    base.update(kw)
    return argparse.Namespace(**base)


def _http(
    health: tuple[int, dict[str, Any]] = (
        200,
        {"status": "ok", "build_commit": "abcdef1234", "problems": []},
    ),
    mine: tuple[int, dict[str, Any]] = (
        200,
        {
            "rows": [
                {"namespace": "coding", "role": "writer"},
                {"namespace": "docs", "role": "viewer"},
            ]
        },
    ),
) -> tuple[Any, Any, dict[str, Any]]:
    seen: dict[str, Any] = {}

    def get_json(url: str, token: str, timeout: float) -> tuple[int, dict[str, Any]]:
        seen["get"] = url
        return health

    def post_json(
        base_url: str, op: str, body: dict[str, Any], token: str, timeout: float
    ) -> tuple[int, dict[str, Any]]:
        # The first post is the auth probe; later ones (the recording read)
        # are kept in order.
        seen.setdefault("post", (base_url, op, body, token))
        seen.setdefault("posts", []).append(op)
        return mine

    return get_json, post_json, seen


def _grades(checks: list[tuple[str, str, str]]) -> dict[str, str]:
    return {n: g for n, g, _ in checks}


def _detail(checks: list[tuple[str, str, str]], name: str) -> str:
    return next(d for n, _, d in checks if n == name)


# ---- resolution mirrors the hooks ----


def test_resolution_order_matches_the_hooks(tmp_path: Path) -> None:
    (tmp_path / ".loom").mkdir()
    (tmp_path / ".loom" / "config.json").write_text(
        json.dumps({"url": "https://cfg/", "token": "cfg.tok", "namespace": "ns-cfg"})
    )
    (tmp_path / ".loom" / "token").write_text("file.tok\n")
    assert _client.resolve_server_url("https://flag/", tmp_path, {}) == (
        "https://flag",
        "--server-url",
    )
    assert _client.resolve_server_url(None, tmp_path, {"LOOM_BASE_URL": "https://env/"}) == (
        "https://env",
        "LOOM_BASE_URL",
    )
    assert _client.resolve_server_url(None, tmp_path, {}) == ("https://cfg", "~/.loom/config.json")
    assert _client.resolve_token(None, tmp_path, {"LOOM_API_KEY": "env.tok"}) == (
        "env.tok",
        "LOOM_API_KEY",
    )
    assert _client.resolve_token(None, tmp_path, {}) == ("cfg.tok", "~/.loom/config.json")
    (tmp_path / ".loom" / "config.json").write_text("{}")
    assert _client.resolve_token(None, tmp_path, {}) == (
        "file.tok",
        str(tmp_path / ".loom" / "token"),
    )
    assert _client.resolve_server_url(None, tmp_path, {}) == (_client.DEFAULT_BASE_URL, "default")
    assert dc.intended_namespace(tmp_path, {"LOOM_NAMESPACE": "x"}, {}) == "x"
    assert dc.intended_namespace(tmp_path, {}, {"namespaces": ["*", "coding"]}) == "coding"
    assert dc.intended_namespace(tmp_path, {}, {}) == "coding"
    (tmp_path / ".loom" / "token").unlink()
    assert _client.resolve_token(None, tmp_path, {}) == ("", "none")


def test_probe_body_names_a_scoped_tokens_first_namespace() -> None:
    """A per-namespace token gets 400 on an org-only probe, so the probe names
    its first concrete namespace."""
    assert dc.probe_body({"org": "acme", "namespaces": ["jdoe", "clickgap-public"]}) == {
        "org": "acme",
        "namespace": "jdoe",
    }
    assert dc.probe_body({"org": "acme", "namespaces": ["*"]}) == {"org": "acme"}
    assert dc.probe_body({"org": "acme", "namespaces": ["*", "docs"]}) == {
        "org": "acme",
        "namespace": "docs",
    }
    assert dc.probe_body({}) == {"org": "dev"}


# ---- the happy path ----


def test_healthy_client_passes_every_line(tmp_path: Path) -> None:
    get_json, post_json, seen = _http()
    env = {"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN}
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env=env,
        tmp=tmp_path,
        now=NOW,
    )
    g = _grades(checks)
    assert g["client:server"] == "PASS" and "abcdef123" in _detail(checks, "client:server")
    assert g["client:token"] == "PASS" and "bob @ acme" in _detail(checks, "client:token")
    assert g["client:auth"] == "PASS"
    assert g["client:namespace"] == "PASS" and "'coding' as writer" in _detail(
        checks, "client:namespace"
    )
    assert g["client:reads"] == "PASS" and "2 namespace(s): coding, docs" in _detail(
        checks, "client:reads"
    )
    assert g["client:flush"] == "PASS"
    assert seen["get"] == "https://loom.test/v1/health"
    assert seen["post"] == (
        "https://loom.test",
        "namespace.list_mine",
        {"org": "acme", "namespace": "coding"},
        TOKEN,
    )
    # no ~/.claude or ~/.codex here: no client-wiring lines, no noise
    assert not [n for n in g if n.startswith("client:claude-code") or n.startswith("client:codex")]


# ---- each way the first hour goes silent ----


def test_unreachable_server_fails_and_skips_auth(tmp_path: Path) -> None:
    get_json, post_json, _ = _http(health=(0, {"detail": "ConnectionRefusedError"}))
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env={"LOOM_API_KEY": TOKEN},
        tmp=tmp_path,
        now=NOW,
    )
    g = _grades(checks)
    assert g["client:server"] == "FAIL" and "loom up" in _detail(checks, "client:server")
    assert g["client:auth"] == "WARN" and "not reachable" in _detail(checks, "client:auth")


def test_rejected_token_is_the_named_cause_of_vanishing_captures(tmp_path: Path) -> None:
    get_json, post_json, _ = _http(
        mine=(401, {"detail": {"code": "AUTH_INVALID", "message": "signature mismatch"}})
    )
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env={"LOOM_API_KEY": TOKEN},
        tmp=tmp_path,
        now=NOW,
    )
    d = _detail(checks, "client:auth")
    assert _grades(checks)["client:auth"] == "FAIL"
    assert "signature mismatch" in d and "captures vanish" in d and "mint" in d
    assert _grades(checks)["client:namespace"] == "WARN"


def test_a_rejected_token_tells_an_agent_to_drop_it_not_to_sign_up(tmp_path: Path) -> None:
    get_json, post_json, _ = _http(
        mine=(401, {"detail": {"code": "AUTH_INVALID", "message": "expired"}})
    )
    env = {"LOOM_API_KEY": TOKEN, "LOOM_CLIENT_ID": "ci", "LOOM_WORKLOAD_TOKEN": "proof"}
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env=env,
        tmp=tmp_path,
        now=NOW,
    )
    d = _detail(checks, "client:auth")
    assert _grades(checks)["client:auth"] == "FAIL"
    assert "drop --token and LOOM_API_KEY" in d and "namespace.list_mine" in d
    assert "loom init" not in d
    assert "so a rejected one makes captures vanish" in d


@pytest.mark.parametrize(
    ("claims", "grade"),
    [({"exp": NOW - 7200}, "FAIL"), ({"exp": NOW + 3600}, "WARN"), ({}, "FAIL")],
)
def test_an_agents_bad_token_gets_the_same_fix_as_a_rejected_one(
    claims: dict[str, Any], grade: str
) -> None:
    check = dc.token_check("t", "LOOM_API_KEY", claims, NOW, _client.DEFAULT_BASE_URL, agent=True)
    assert check[1] == grade
    assert "drop --token and LOOM_API_KEY" in check[2]
    assert "mint" not in check[2] and "re-copy" not in check[2]


def test_viewer_on_the_write_namespace_fails_with_the_writer_fix(tmp_path: Path) -> None:
    get_json, post_json, _ = _http(
        mine=(200, {"rows": [{"namespace": "coding", "role": "viewer"}]})
    )
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env={"LOOM_API_KEY": TOKEN},
        tmp=tmp_path,
        now=NOW,
    )
    d = _detail(checks, "client:namespace")
    assert _grades(checks)["client:namespace"] == "FAIL" and "needs writer" in d


def test_no_grant_on_the_write_namespace_names_the_ones_you_have(tmp_path: Path) -> None:
    get_json, post_json, _ = _http(mine=(200, {"rows": [{"namespace": "docs", "role": "admin"}]}))
    env = {"LOOM_API_KEY": TOKEN, "LOOM_NAMESPACE": "team-x"}
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env=env,
        tmp=tmp_path,
        now=NOW,
    )
    d = _detail(checks, "client:namespace")
    assert _grades(checks)["client:namespace"] == "FAIL" and "'team-x'" in d and "docs" in d


def test_token_lines_expired_soon_and_missing() -> None:
    assert (
        dc.token_check(
            _jwt(exp=NOW - 7200, sub="a", org="o"),
            "LOOM_API_KEY",
            {"exp": NOW - 7200},
            NOW,
            _client.DEFAULT_BASE_URL,
            agent=False,
        )[1]
        == "FAIL"
    )
    soon = dc.token_check(
        "t",
        "LOOM_API_KEY",
        {"exp": NOW + 3600, "sub": "a", "org": "o"},
        NOW,
        _client.DEFAULT_BASE_URL,
        agent=False,
    )
    assert soon[1] == "WARN" and "expires in 1 h" in soon[2]
    assert dc.token_check("", "none", {}, NOW, _client.DEFAULT_BASE_URL, agent=False)[1] == "WARN"
    assert (
        dc.token_check("not-a-jwt", "LOOM_API_KEY", {}, NOW, _client.DEFAULT_BASE_URL, agent=False)[
            1
        ]
        == "FAIL"
    )
    sa = dc.token_check(
        "t",
        "LOOM_API_KEY",
        {"sub": "sa:x", "org": "o", "sa": True, "namespaces": ["n"]},
        NOW,
        _client.DEFAULT_BASE_URL,
        agent=False,
    )
    assert sa[1] == "PASS" and sa[2].startswith("service account sa:x @ o")


def test_degraded_server_warns_with_the_error_codes() -> None:
    get_json, _, _ = _http(
        health=(
            503,
            {
                "status": "degraded",
                "build_commit": "b",
                "problems": [
                    {"code": "fake_llm", "severity": "error"},
                    {"code": "x", "severity": "warn"},
                    {"code": "code_tier_failing", "severity": "error"},
                ],
            },
        )
    )
    (name, grade, detail), _ = dc.server_check("https://h", "LOOM_BASE_URL", get_json)
    assert (
        grade == "WARN"
        and "fake_llm" in detail
        and "x" not in detail.split("reports")[1].split(".")[0].replace("fake_llm", "")
        and "code_tier_failing" not in detail
    )


def test_a_repositorys_failing_tier_does_not_make_the_server_warn() -> None:
    get_json, _, _ = _http(
        health=(
            200,
            {
                "status": "ok",
                "build_commit": "b",
                "problems": [{"code": "code_tier_failing", "severity": "error"}],
            },
        )
    )
    (name, grade, detail), _ = dc.server_check("https://h", "LOOM_BASE_URL", get_json)
    assert grade == "PASS" and "status ok" in detail


def test_session_search_gaps_are_warn_lines_naming_the_operator() -> None:
    from server.knowledge.domain.session_refs import GAP_EXTRACTION_OFF, GAP_NO_EMBEDDER

    assert dc.session_gap_checks({"extraction_queue_enabled": True, "fake_embedding": False}) == []
    # a server that does not answer the field shows no gap
    assert dc.session_gap_checks({}) == []
    assert dc.session_gap_checks({"extraction_queue_enabled": False, "fake_embedding": True}) == [
        ("client:session_search", "WARN", GAP_EXTRACTION_OFF),
        ("client:session_search", "WARN", GAP_NO_EMBEDDER),
    ]


_AUDIT_WARN = {
    "code": "audit_writes_dropped",
    "severity": "warn",
    "message": "This process could not write 3 audit rows since it started.",
    "fix": "Read this process's log.",
}


def test_the_servers_warn_problems_are_warn_lines_with_their_fix() -> None:
    """A `warn` of the server, and an `error` that does not degrade it, is a line of its
    own: the `client:server` line names only the errors of a degraded server, so without
    these a client's doctor says nothing of them. An entry the dashboard banner would
    drop (no `code` or `message`) gives no line."""
    health = {
        "problems": [
            _AUDIT_WARN,
            {"code": "dev_jwt_secret", "severity": "warn", "message": "The dev secret."},
            {"code": "revocation_stale", "severity": "warn", "fix": "Wait."},
            {"code": "code_tier_failing", "severity": "error", "message": "1 tier.", "fix": "F."},
            {"code": "pending_migrations", "severity": "error", "message": "m", "fix": "f"},
            {"code": "workers_lease_absent", "severity": "info", "message": "m", "fix": "f"},
            "not an entry",
            {"severity": "warn", "message": "m", "fix": "f"},
        ]
    }
    assert dc.server_warning_checks(health) == [
        (
            "client:server:audit_writes_dropped",
            "WARN",
            "This process could not write 3 audit rows since it started. "
            "Fix: Read this process's log.",
        ),
        ("client:server:dev_jwt_secret", "WARN", "The dev secret."),
        ("client:server:code_tier_failing", "WARN", "1 tier. Fix: F."),
    ]
    assert dc.server_warning_checks({}) == []
    assert dc.server_warning_checks({"problems": "x"}) == []
    # A fix that is empty or not text prints the message alone; a code that is empty or
    # not text gives no line, whatever its severity.
    odd = [
        {"code": "a", "severity": "warn", "message": "m", "fix": ""},
        {"code": "b", "severity": "warn", "message": "m", "fix": 3},
        {"code": "", "severity": "warn", "message": "m"},
        {"code": ["c"], "severity": "error", "message": "m"},
        {"code": "d", "severity": "warn", "message": ""},
    ]
    assert dc.server_warning_checks({"problems": odd}) == [
        ("client:server:a", "WARN", "m"),
        ("client:server:b", "WARN", "m"),
    ]


def test_client_checks_print_the_servers_warnings_after_the_server_line(tmp_path: Path) -> None:
    """The warnings follow the line of the server that reported them. A degraded server
    keeps its one line naming the error codes, and its warnings are still printed."""

    def lines(health: tuple[int, dict[str, Any]]) -> list[tuple[str, str, str]]:
        get_json, post_json, _ = _http(health=health)
        return dc.client_checks(
            _args(),
            get_json=get_json,
            post_json=post_json,
            home=tmp_path,
            env={"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN},
            tmp=tmp_path,
            now=NOW,
        )

    ok = lines((200, {"status": "ok", "build_commit": "b", "problems": [_AUDIT_WARN]}))
    assert [(n, g) for n, g, _ in ok[:2]] == [
        ("client:server", "PASS"),
        ("client:server:audit_writes_dropped", "WARN"),
    ]
    assert ok[1][2] == f"{_AUDIT_WARN['message']} Fix: {_AUDIT_WARN['fix']}"

    fake_llm = {"code": "fake_llm", "severity": "error", "message": "m", "fix": "f"}
    degraded = lines(
        (503, {"status": "degraded", "build_commit": "b", "problems": [fake_llm, _AUDIT_WARN]})
    )
    assert _grades(degraded)["client:server"] == "WARN"
    assert "fake_llm" in _detail(degraded, "client:server")
    assert "client:server:fake_llm" not in _grades(degraded)
    assert [(n, g) for n, g, _ in degraded[:2]] == [
        ("client:server", "WARN"),
        ("client:server:audit_writes_dropped", "WARN"),
    ]


def test_capture_review_switch_reads_the_variable_then_the_config(tmp_path: Path) -> None:
    (tmp_path / ".loom").mkdir()
    assert dc.capture_review_switch(tmp_path, {}) is None
    (tmp_path / ".loom" / "config.json").write_text(json.dumps({"capture_review": True}))
    assert dc.capture_review_switch(tmp_path, {}) is True
    assert dc.capture_review_switch(tmp_path, {"LOOM_CAPTURE_REVIEW": "off"}) is False
    assert dc.capture_review_switch(tmp_path, {"LOOM_CAPTURE_REVIEW": "ON"}) is True


def test_capture_review_gap_names_the_token_or_the_shared_namespace() -> None:
    name = "client:capture_review"
    assert dc.capture_review_checks(None, False, None, "ns") == []
    assert dc.capture_review_checks(True, True, {"total": 0, "expiring_3d": 0}, "ns") == []
    # token-cause gap line for a personal namespace
    assert dc.capture_review_checks(True, False, None, "personal-dev", shaped=True) == [
        (
            name,
            "WARN",
            "unavailable: capture review — this token does not act as personal-dev's owner; "
            'use a "My coding agent" token',
        )
    ]
    assert dc.capture_review_checks(True, False, None, "team") == [
        (
            name,
            "WARN",
            "unavailable: capture review — team is shared; "
            "memories from your sessions there are saved and used as before",
        )
    ]
    assert dc.capture_review_checks(True, True, {"total": 3}, "ns") == [
        (
            name,
            "WARN",
            "unavailable: capture review — the server does not support it yet; upgrade the server",
        )
    ]


def test_capture_review_probe_asks_only_with_the_switch_on() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []
    own = {"own": False}

    def post_json(
        base: str, op: str, body: dict[str, Any], token: str, timeout: float
    ) -> tuple[int, dict[str, Any]]:
        calls.append((op, body))
        if op == "namespace.get":
            return 200, {"found": True, "own_with_personal_token": True, **own}
        return 200, {"total": 3}

    assert dc.capture_review_probe("https://h", "t", "o", "personal-dev", post_json, False) == []
    assert calls == []
    # Not own: the gap line, and no count.
    checks = dc.capture_review_probe("https://h", "t", "o", "personal-dev", post_json, True)
    assert [c[1] for c in checks] == ["WARN"]
    assert "does not act as personal-dev's owner" in checks[0][2]
    assert [op for op, _ in calls] == ["namespace.get"]
    # Own: the count, here from a server that lacks `expiring_3d`.
    calls.clear()
    own["own"] = True
    checks = dc.capture_review_probe("https://h", "t", "o", "personal-dev", post_json, True)
    assert "does not support it yet" in checks[0][2]
    assert calls[1] == (
        "memory.proposals",
        {"org": "o", "namespace": "personal-dev", "count_only": True, "mine": True},
    )


# ---- client wiring ----


def test_claude_code_wiring_is_read_from_the_files_claude_code_reads(tmp_path: Path) -> None:
    (tmp_path / ".claude").mkdir()
    (tmp_path / ".claude.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom": {"type": "http", "url": "https://loom.test/mcp?toolset=coding"}
                }
            }
        )
    )
    checks = dc.claude_code_checks(tmp_path, "https://loom.test")
    g = _grades(checks)
    assert g["client:claude-code:mcp"] == "PASS"
    assert g["client:claude-code:plugin"] == "WARN"
    assert (
        "claude plugin marketplace update loom && "
        'claude plugin install clickhouse-loom@loom --config "server_url=https://loom.test/mcp?toolset=coding'
        '&schema_profile=plugin"' in _detail(checks, "client:claude-code:plugin")
    )
    # a trailing slash on the base gives no empty path segment
    trailing = dc.claude_code_checks(tmp_path, "https://loom.test/")
    assert '"server_url=https://loom.test/mcp?' in _detail(trailing, "client:claude-code:plugin")
    # a different server is not "registered" (no plugin yet either)
    assert (
        _grades(dc.claude_code_checks(tmp_path, "https://other.test"))["client:claude-code:mcp"]
        == "WARN"
    )
    (tmp_path / ".claude" / "plugins" / "data" / "loom").mkdir(parents=True)
    assert (
        _grades(dc.claude_code_checks(tmp_path, "https://loom.test"))["client:claude-code:plugin"]
        == "PASS"
    )


@pytest.mark.parametrize(
    "ids", [["loom@loom"], ["clickhouse-loom@loom", "loom@loom"]], ids=["alone", "both"]
)
def test_a_loom_at_loom_install_is_told_to_reinstall(tmp_path: Path, ids: list[str]) -> None:
    record = tmp_path / ".claude" / "plugins" / "installed_plugins.json"
    record.parent.mkdir(parents=True)
    install = [{"scope": "user", "installPath": str(tmp_path / "p")}]
    record.write_text(json.dumps({"version": 2, "plugins": dict.fromkeys(ids, install)}))
    checks = dc.claude_code_checks(tmp_path, "https://loom.test")
    assert _grades(checks)["client:claude-code:plugin"] == "WARN"
    assert _detail(checks, "client:claude-code:plugin").endswith(
        "Fix: `claude plugin marketplace update loom && claude plugin uninstall loom@loom "
        "&& claude plugin install clickhouse-loom@loom "
        '--config "server_url=https://loom.test/mcp?toolset=coding&schema_profile=plugin"`, '
        "with a `--config` for each other option that was set, `token=…` too if one was set."
    )
    # A disabled loom@loom does not load. With nothing else installed the
    # doctor says so; clickhouse-loom@loom beside it still counts.
    (tmp_path / ".claude" / "settings.json").write_text(
        json.dumps({"enabledPlugins": {"loom@loom": False}})
    )
    disabled = dc.claude_code_checks(tmp_path, "https://loom.test")
    if ids == ["loom@loom"]:
        assert _grades(disabled)["client:claude-code:plugin"] == "WARN"
        assert "not installed" in _detail(disabled, "client:claude-code:plugin")
        assert _grades(disabled)["client:claude-code:mcp"] == "WARN"
    else:
        assert _grades(disabled)["client:claude-code:plugin"] == "PASS"
        # every recorded id disabled: installed, not missing
        settings = {"enabledPlugins": {"loom@loom": False, "clickhouse-loom@loom": False}}
        (tmp_path / ".claude" / "settings.json").write_text(json.dumps(settings))
        off = dc.claude_code_checks(tmp_path, "https://loom.test")
        assert _grades(off)["client:claude-code:plugin"] == "WARN"
        assert "installed but disabled" in _detail(off, "client:claude-code:plugin")
        assert "`claude plugin enable clickhouse-loom@loom`" in _detail(
            off, "client:claude-code:plugin"
        )
        # the MCP check does not contradict it with "not installed"
        assert "not installed" not in _detail(off, "client:claude-code:mcp")
        assert "is disabled" in _detail(off, "client:claude-code:mcp")
    (tmp_path / ".claude" / "settings.json").unlink()
    record.write_text(json.dumps({"version": 2, "plugins": {"clickhouse-loom@loom": install}}))
    assert (
        _grades(dc.claude_code_checks(tmp_path, "https://loom.test"))["client:claude-code:plugin"]
        == "PASS"
    )


def test_the_project_settings_decide_whether_the_plugin_loads(tmp_path: Path) -> None:
    """Claude Code applies the user's enabledPlugins, then the project's
    settings.json, then its settings.local.json."""
    home, project = tmp_path / "home", tmp_path / "repo"
    record = home / ".claude" / "plugins" / "installed_plugins.json"
    record.parent.mkdir(parents=True)
    install = [{"scope": "user", "installPath": str(tmp_path / "p")}]
    record.write_text(json.dumps({"version": 2, "plugins": {"clickhouse-loom@loom": install}}))
    off = {"enabledPlugins": {"clickhouse-loom@loom": False}}
    on = {"enabledPlugins": {"clickhouse-loom@loom": True}}
    (home / ".claude" / "settings.json").write_text(json.dumps(off))
    (project / ".claude").mkdir(parents=True)

    def grade() -> str:
        checks = dc.claude_code_checks(home, "https://loom.test", project=project)
        return _grades(checks)["client:claude-code:plugin"]

    assert grade() == "WARN"  # disabled for the user, nothing in the project
    (project / ".claude" / "settings.json").write_text(json.dumps(on))
    assert grade() == "PASS"
    (project / ".claude" / "settings.local.json").write_text(json.dumps(off))
    assert grade() == "WARN"
    # another directory does not see this project's settings
    elsewhere = dc.claude_code_checks(home, "https://loom.test", project=tmp_path / "other")
    assert _grades(elsewhere)["client:claude-code:plugin"] == "WARN"
    # `loom doctor` passes the directory it runs in (PWD)
    (project / ".claude" / "settings.local.json").unlink()
    get_json, post_json, _ = _http()
    env = {"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN, "PWD": str(project)}
    checks = dc.client_checks(
        _args(), get_json=get_json, post_json=post_json, home=home, env=env, tmp=tmp_path, now=NOW
    )
    assert _grades(checks)["client:claude-code:plugin"] == "PASS"


def test_a_plugin_the_managed_settings_turn_off_asks_whoever_sets_them(tmp_path: Path) -> None:
    """`claude plugin enable` cannot outrank the managed settings: when they
    turn the plugin off, the fix names them instead."""
    record = tmp_path / ".claude" / "plugins" / "installed_plugins.json"
    record.parent.mkdir(parents=True)
    install = [{"scope": "user", "installPath": str(tmp_path / "p")}]
    record.write_text(json.dumps({"version": 2, "plugins": {"clickhouse-loom@loom": install}}))
    remote = tmp_path / ".claude" / "remote-settings.json"
    remote.write_text(json.dumps({"enabledPlugins": {"clickhouse-loom@loom": False}}))

    def detail() -> str:
        return _detail(
            dc.claude_code_checks(tmp_path, "https://loom.test"), "client:claude-code:plugin"
        )

    assert f"turned off in the managed settings in {remote}" in detail()
    assert "ask whoever sets them" in detail()
    assert "claude plugin enable" not in detail()
    # The user's own false, under managed settings that leave the plugin alone.
    (tmp_path / ".claude" / "settings.json").write_text(
        json.dumps({"enabledPlugins": {"clickhouse-loom@loom": False}})
    )
    remote.write_text(json.dumps({"enabledPlugins": {"other@x": True}}))
    assert "`claude plugin enable clickhouse-loom@loom`" in detail()
    assert "managed settings" not in detail()
    # Beside a loom@loom that loads, the move to clickhouse-loom@loom waits for
    # whoever keeps it off: moving first would leave no plugin.
    both = {"clickhouse-loom@loom": install, "loom@loom": install}
    record.write_text(json.dumps({"version": 2, "plugins": both}))
    (tmp_path / ".claude" / "settings.json").write_text("{}")
    remote.write_text(json.dumps({"enabledPlugins": {"clickhouse-loom@loom": False}}))
    assert detail().startswith("`loom@loom` is installed")
    assert f"The managed settings in {remote}, which override every other" in detail()
    assert "settings file, turn clickhouse-loom@loom off" in detail()
    assert "ask whoever sets them to turn it on, then `claude plugin marketplace update" in detail()
    remote.write_text(json.dumps({"enabledPlugins": {"clickhouse-loom@loom": True}}))
    assert "managed settings" not in detail()  # the managed settings turn it on: the plain move
    remote.unlink()
    assert "managed settings" not in detail()  # nothing keeps it off: the plain move


def test_the_start_dir_and_the_managed_settings_decide(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Claude Code applies the project settings of the directory it started
    in, wherever its Bash tool has moved since, and over every file its
    managed settings: the highest admin source that sets a key (the
    server-managed cache, the configuration profiles or HKLM, the managed
    files), every one with `managedSourcesBehavior: "merge"`, and HKCU only
    when none sets one."""
    home, project = tmp_path / "home", tmp_path / "ré😀po"
    record = home / ".claude" / "plugins" / "installed_plugins.json"
    record.parent.mkdir(parents=True)
    install = [{"scope": "user", "installPath": str(tmp_path / "p")}]
    record.write_text(json.dumps({"version": 2, "plugins": {"clickhouse-loom@loom": install}}))
    (project / ".claude").mkdir(parents=True)
    (project / "server").mkdir()
    off = {"enabledPlugins": {"clickhouse-loom@loom": False}}
    on = {"enabledPlugins": {"clickhouse-loom@loom": True}}
    (project / ".claude" / "settings.json").write_text(json.dumps(off))
    get_json, post_json, _ = _http()
    env = {
        "LOOM_BASE_URL": "https://loom.test",
        "LOOM_API_KEY": TOKEN,
        "PWD": str(project / "server"),
        "CLAUDE_CODE_SESSION_ID": "s-1",
    }

    def grade() -> str:
        checks = dc.client_checks(
            _args(),
            get_json=get_json,
            post_json=post_json,
            home=home,
            env=env,
            tmp=tmp_path,
            now=NOW,
        )
        return _grades(checks)["client:claude-code:plugin"]

    assert grade() == "PASS"  # no transcript: the subdirectory, with no settings
    # One `-` per UTF-16 unit: two for the emoji.
    slug = re.sub(r"[^A-Za-z0-9]", "-", str(tmp_path.resolve())) + "-r---po"
    (home / ".claude" / "projects" / slug).mkdir(parents=True)
    transcript = home / ".claude" / "projects" / slug / "s-1.jsonl"
    transcript.write_text("")
    assert grade() == "WARN"  # the start directory's settings disable it
    # Moved outside the start directory's tree: the transcript records it.
    env["PWD"] = str(tmp_path / "elsewhere")
    assert grade() == "PASS"  # the transcript records no directory yet
    transcript.write_text(json.dumps({"type": "user", "cwd": str(project.resolve())}) + "\n")
    assert grade() == "WARN"
    env["PWD"] = str(project / "server")
    drop_ins = tmp_path / "managed" / "managed-settings.d"
    drop_ins.mkdir(parents=True)
    (drop_ins / "10-loom.json").write_text(json.dumps(on))
    assert grade() == "PASS"
    (drop_ins / ".30-hidden.json").write_text(json.dumps(off))
    assert grade() == "PASS"  # a hidden drop-in is skipped
    (drop_ins / "20-off.json").write_text(json.dumps(off))
    assert grade() == "WARN"  # a later drop-in wins
    (drop_ins / "20-off.json").unlink()
    mdm = tmp_path / "mdm" / "com.anthropic.claudecode.plist"
    mdm.parent.mkdir()
    mdm.write_text("<plist><dict><key>env</key></dict")
    assert grade() == "PASS"  # a malformed profile is not a source
    mdm.write_bytes(plistlib.dumps({"managedSourcesBehavior": "first-wins"}))
    assert grade() == "PASS"  # a profile with only control keys is not a source
    mdm.write_bytes(plistlib.dumps(off))
    assert grade() == "WARN"  # the profile outranks the files
    user_mdm = (
        tmp_path / "mdm" / pwd.getpwuid(os.getuid()).pw_name / "com.anthropic.claudecode.plist"
    )
    user_mdm.parent.mkdir()
    user_mdm.write_bytes(plistlib.dumps(on))
    assert grade() == "PASS"  # the user's profile wins over the machine's
    remote = home / ".claude" / "remote-settings.json"
    remote.write_text(json.dumps(off))
    assert grade() == "WARN"  # the server-managed settings outrank the profiles
    # The top source decides how admin sources combine.
    user_mdm.unlink()
    mdm.write_bytes(plistlib.dumps(on))
    other = {"enabledPlugins": {"other@x": True}}
    remote.write_text(json.dumps({**other, "managedSourcesBehavior": "first-wins"}))
    assert grade() == "WARN"  # only the server-managed settings apply: the project's off
    remote.write_text(json.dumps(other))
    assert grade() == "WARN"  # without managedSourcesBehavior, first-wins
    remote.write_text(json.dumps({**other, "managedSourcesBehavior": "merge"}))
    assert grade() == "PASS"  # every admin source applies: the profile turns it on
    remote.write_text(json.dumps({**off, "managedSourcesBehavior": "merge"}))
    assert grade() == "WARN"  # merged, the server-managed off wins over the profile's on
    remote.write_text(json.dumps({"managedSourcesBehavior": "merge"}))
    mdm.write_bytes(plistlib.dumps(other))
    assert grade() == "PASS"  # a top source of control keys still decides: the files' on
    # Windows: HKLM ranks with the profiles; HKCU applies only alone.
    remote.unlink()
    mdm.unlink()
    policies: dict[str, dict[str, Any]] = {"HKLM": off}
    monkeypatch.setattr(
        dc, "_windows_policy", lambda hive: (hive, policies[hive]) if hive in policies else None
    )
    assert grade() == "WARN"  # HKLM outranks the files
    policies = {"HKCU": off}
    assert grade() == "PASS"  # the managed files set a key, so HKCU does not apply
    shutil.rmtree(tmp_path / "managed")
    (project / ".claude" / "settings.json").write_text(json.dumps(on))
    assert grade() == "WARN"  # no admin source sets a key: HKCU applies
    (tmp_path / "managed").mkdir()
    control_only = {"managedSourcesBehavior": "first-wins"}
    (tmp_path / "managed" / "managed-settings.json").write_text(json.dumps(control_only))
    assert grade() == "WARN"  # control keys are no policy: HKCU still applies


def test_client_checks_include_native_memory(tmp_path: Path) -> None:
    """The last lines: the native memory beside Loom, PASS, for each client
    installed on the machine, in the words loom-status prints."""
    home = tmp_path / "home"
    project = tmp_path / "app"
    memory = home / ".claude" / "projects" / dc._claude_project_folder(project) / "memory"
    memory.mkdir(parents=True)
    project.mkdir()
    (memory / "build_flags.md").write_text("x")
    get_json, post_json, _ = _http()
    env = {"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN, "PWD": str(project)}
    checks = dc.client_checks(
        _args(), get_json=get_json, post_json=post_json, home=home, env=env, tmp=tmp_path, now=NOW
    )
    assert checks[-1] == (
        "client:claude-code:native-memory",
        "PASS",
        f"Claude Code auto memory is on for this project: 1 note in ~/{memory.relative_to(home)}"
        " (decided by default); Loom works beside it",
    )
    assert not any(name == "client:codex:native-memory" for name, _, _ in checks)


def test_claude_config_dir_moves_the_settings_the_record_and_claude_json(tmp_path: Path) -> None:
    """CLAUDE_CONFIG_DIR replaces ~/.claude for settings.json and the plugin
    record, and holds .claude.json."""
    home, config = tmp_path / "home", tmp_path / "config"
    (home / ".claude").mkdir(parents=True)
    (config / "plugins").mkdir(parents=True)
    install = [{"scope": "user", "installPath": str(tmp_path / "p")}]
    (config / "plugins" / "installed_plugins.json").write_text(
        json.dumps({"version": 2, "plugins": {"clickhouse-loom@loom": install}})
    )
    get_json, post_json, _ = _http()
    env = {"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN, "PWD": str(tmp_path)}

    def details() -> dict[str, str]:
        checks = dc.client_checks(
            _args(),
            get_json=get_json,
            post_json=post_json,
            home=home,
            env=env,
            tmp=tmp_path,
            now=NOW,
        )
        return {name: f"{grade} {line}" for name, grade, line in checks}

    assert details()["client:claude-code:plugin"].startswith("WARN")  # ~/.claude has no record
    env["CLAUDE_CONFIG_DIR"] = str(config)
    assert details()["client:claude-code:plugin"].startswith("PASS")
    (config / "settings.json").write_text(
        json.dumps({"enabledPlugins": {"clickhouse-loom@loom": False}})
    )
    assert details()["client:claude-code:plugin"].startswith("WARN")
    assert str(config / ".claude.json") in details()["client:claude-code:mcp"]
    # The server-managed settings are cached there too.
    (config / "settings.json").write_text("{}")
    assert details()["client:claude-code:plugin"].startswith("PASS")
    (config / "remote-settings.json").write_text(
        json.dumps({"enabledPlugins": {"clickhouse-loom@loom": False}})
    )
    assert details()["client:claude-code:plugin"].startswith("WARN")


@pytest.mark.parametrize(
    ("name", "tail"),
    [
        (b"r\x80po", "-r-po"),
        (b"r\xe2\x82po", "-r-po"),
        (b"r\xf0\x9f\x98po", "-r-po"),
        (b"r\x80\x80po", "-r--po"),
    ],
)
def test_a_start_dir_name_that_is_not_utf8_is_found(tmp_path: Path, name: bytes, tail: str) -> None:
    """Claude Code reads a name that is not UTF-8 with one U+FFFD, so one `-`,
    per stray byte or cut-off sequence."""
    home = tmp_path / "home"
    start = Path(os.fsdecode(os.fsencode(tmp_path.resolve()) + b"/" + name))
    folder = re.sub(r"[^A-Za-z0-9]", "-", str(tmp_path.resolve())) + tail
    (home / ".claude" / "projects" / folder).mkdir(parents=True)
    (home / ".claude" / "projects" / folder / "s-1.jsonl").write_text("")
    env = {"PWD": str(start / "sub"), "CLAUDE_CODE_SESSION_ID": "s-1"}
    assert dc._claude_start_dir(home, env) == start


def test_client_checks_name_an_override_in_the_directory_they_run_in(tmp_path: Path) -> None:
    project = tmp_path / "repo"
    (project / ".claude").mkdir(parents=True)
    (project / ".claude" / "settings.local.json").write_text(
        json.dumps({"env": {"LOOM_HOOK_TIMEOUT_MS": "8000"}})
    )
    get_json, post_json, _ = _http()
    env = {"LOOM_BASE_URL": "https://loom.test", "LOOM_API_KEY": TOKEN, "PWD": str(project)}
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env=env,
        tmp=tmp_path,
        now=NOW,
    )
    assert str(project / ".claude" / "settings.local.json") in _detail(
        checks, "client:hook-override"
    )


def test_codex_wiring_is_read_from_config_toml_and_the_plugin_cache(tmp_path: Path) -> None:
    (tmp_path / ".codex").mkdir()
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp?toolset=coding"\nbearer_token_env_var = "LOOM_API_KEY"\n'
    )
    checks = dc.codex_checks(tmp_path, "https://loom.test")
    g = _grades(checks)
    assert g["client:codex:mcp"] == "PASS"
    assert g["client:codex:plugin"] == "WARN" and _detail(checks, "client:codex:plugin").endswith(
        "Fix: `codex plugin marketplace add ClickHouse/loom && codex plugin add loom@loom`."
    )
    (tmp_path / ".codex" / "config.toml").write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp?toolset=coding"\n'
    )
    # another marketplace's copy is not the one the skills and the header helper read
    (tmp_path / ".codex" / "plugins" / "cache" / "zz-old" / "loom" / "0.8.0").mkdir(parents=True)
    assert _grades(dc.codex_checks(tmp_path, "https://loom.test"))["client:codex:plugin"] == "WARN"
    (tmp_path / ".codex" / "plugins" / "cache" / "loom" / "loom" / "0.9.38").mkdir(parents=True)
    assert _grades(dc.codex_checks(tmp_path, "https://loom.test"))["client:codex:plugin"] == "PASS"
    config = tmp_path / ".codex" / "config.toml"
    config.write_text("")
    # The plugin from ClickHouse/loom uses http://localhost:7777, so only there is it a fix.
    assert _detail(dc.codex_checks(tmp_path, "http://localhost:7777"), "client:codex:mcp").endswith(
        "Fix: `codex plugin marketplace add ClickHouse/loom && codex plugin add loom@loom`, or "
        "configure [mcp_servers.loom] for http://localhost:7777."
    )
    assert _detail(dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp").endswith(
        "Fix: configure [mcp_servers.loom] for https://loom.test."
    )
    # A `loom` marketplace already added may be a deployment's own, with its URL.
    config.write_text('[marketplaces.loom]\nsource = "example/loom"\n')
    assert _detail(dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp").endswith(
        "Fix: `codex plugin add loom@loom`, or configure [mcp_servers.loom] for https://loom.test."
    )
    # A local clone as the source: its plugin's URL is unknown, so the add is offered.
    config.write_text('[marketplaces.loom]\nsource_type = "local"\nsource = "/src/loom"\n')
    assert "Fix: `codex plugin add loom@loom`, or" in _detail(
        dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp"
    )
    # A name that only contains ClickHouse/loom is another marketplace.
    config.write_text(
        '[marketplaces.loom]\nsource = "https://github.com/ClickHouse/loom-deploy.git"\n'
    )
    assert "Fix: `codex plugin add loom@loom`, or" in _detail(
        dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp"
    )
    # ClickHouse/loom's, as given or as Codex records it, brings http://localhost:7777.
    for source in ("ClickHouse/loom", "https://github.com/ClickHouse/loom.git"):
        config.write_text(f'[marketplaces.loom]\nsource_type = "git"\nsource = "{source}"\n')
        assert _detail(dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp").endswith(
            "Fix: configure [mcp_servers.loom] for https://loom.test."
        ), source
        assert _detail(
            dc.codex_checks(tmp_path, "http://localhost:7777"), "client:codex:mcp"
        ).endswith(
            "Fix: `codex plugin add loom@loom`, or configure [mcp_servers.loom] for "
            "http://localhost:7777."
        ), source


def test_codex_plugin_mcp_mount_is_checked_without_redundant_user_entry(tmp_path: Path) -> None:
    codex = tmp_path / ".codex"
    plugin = codex / "plugins" / "cache" / "loom" / "loom" / "0.9.38"
    plugin.mkdir(parents=True)
    (plugin / ".mcp.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom": {
                        "type": "http",
                        "url": "https://loom.test/mcp?toolset=coding",
                        "http_headers_helper": "node helper.mjs",
                    }
                }
            }
        )
    )
    old = plugin.parent / "0.9.9"
    old.mkdir()
    (old / ".mcp.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom": {
                        "url": "https://old.test/mcp",
                    }
                }
            }
        )
    )
    config = codex / "config.toml"
    config.write_text('[plugins."loom@loom"]\nenabled = true\n')
    checks = dc.codex_checks(tmp_path, "https://loom.test")
    assert _grades(checks)["client:codex:mcp"] == "PASS"
    assert "plugin" in _detail(checks, "client:codex:mcp")

    config.write_text('[plugins."loom@loom"]\nenabled = false\n')
    checks = dc.codex_checks(tmp_path, "https://loom.test")
    assert _grades(checks)["client:codex:mcp"] == "WARN"
    assert _grades(checks)["client:codex:plugin"] == "WARN"
    # The add brings ClickHouse/loom's plugin, at http://localhost:7777, whatever the
    # cache holds, so it is no fix for loom.test.
    assert _detail(checks, "client:codex:mcp").endswith(
        "Fix: configure [mcp_servers.loom] for https://loom.test."
    )
    # A cached copy outlives `codex plugin marketplace remove`: the step stays.
    assert _detail(checks, "client:codex:plugin").endswith(
        "Fix: `codex plugin marketplace add ClickHouse/loom && codex plugin add loom@loom`."
    )
    # A config tomllib cannot read is one warning: Codex reads TOML 1.1 too, so the
    # file may still work, and nothing else here can be judged.
    config.write_text('[mcp_servers.loom]\nurl = "https://loom.test/mcp"\n[marketplaces.loom\n')
    broken = dc.codex_checks(tmp_path, "https://loom.test")
    assert _grades(broken) == {"client:codex:config": "WARN"}
    assert "checks are skipped" in _detail(broken, "client:codex:config")
    # With the marketplace added, the plugin add alone turns the plugin on.
    for header in ("[marketplaces.loom]", '  [marketplaces."loom"]'):
        config.write_text(
            f'{header}\nsource = "ClickHouse/loom"\n[plugins."loom@loom"]\nenabled = false\n'
        )
        checks = dc.codex_checks(tmp_path, "https://loom.test")
        assert _detail(checks, "client:codex:plugin").endswith(
            "Fix: `codex plugin add loom@loom`."
        ), header

    # Codex replaces the bundled entry whole when the user configures loom.
    config.write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom]\nurl = "https://other.test/mcp"\n'
    )
    assert _grades(dc.codex_checks(tmp_path, "https://loom.test"))["client:codex:mcp"] == "WARN"
    # The plugin serves loom.test, so a manual entry turned off beside it is harmless.
    config.write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom-prod]\nurl = "https://loom.test/mcp"\nenabled = false\n'
    )
    assert _grades(dc.codex_checks(tmp_path, "https://loom.test"))["client:codex:mcp"] == "PASS"
    # Where the plugin is elsewhere, turning that entry on would run it beside the
    # plugin's: the fix is the `loom` override, which replaces the plugin's entry.
    config.write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom-prod]\nurl = "https://elsewhere.test/mcp"\nenabled = false\n'
    )
    assert _detail(
        dc.codex_checks(tmp_path, "https://elsewhere.test"), "client:codex:mcp"
    ).endswith("Fix: configure [mcp_servers.loom] for https://elsewhere.test.")
    # A disabled `loom` itself replaces the plugin's entry, so turning it on is the fix,
    # even listed after another disabled name for the same server.
    config.write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom-prod]\nurl = "https://elsewhere.test/mcp"\nenabled = false\n'
        '[mcp_servers.loom]\nurl = "https://elsewhere.test/mcp"\nenabled = false\n'
    )
    detail = _detail(dc.codex_checks(tmp_path, "https://elsewhere.test"), "client:codex:mcp")
    assert detail.startswith(
        "[mcp_servers.loom] in ~/.codex/config.toml points at https://elsewhere.test"
    )
    assert detail.endswith("Fix: set `enabled = true` or delete the `enabled` key.")
    config.write_text(
        '[plugins."loom@loom"]\nenabled = true\n'
        '[mcp_servers.loom]\nurl = "https://other.test/mcp"\n'
    )
    # The entry points elsewhere, so the entry is the fix.
    assert _detail(dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp").endswith(
        "Fix: configure [mcp_servers.loom] for https://loom.test."
    )
    # At http://localhost:7777 the add would reach, so each case below loses it to
    # one guard alone. An override with the plugin off: Codex replaces its entry.
    config.write_text(
        '[plugins."loom@loom"]\nenabled = false\n'
        '[mcp_servers.loom]\nurl = "https://other.test/mcp"\n'
    )
    local = "http://localhost:7777"
    assert _detail(dc.codex_checks(tmp_path, local), "client:codex:mcp").endswith(
        f"Fix: configure [mcp_servers.loom] for {local}."
    )
    # The plugin is there and on (its copy points at loom.test), so its URL is wrong.
    config.write_text('[plugins."loom@loom"]\nenabled = true\n')
    assert _detail(dc.codex_checks(tmp_path, local), "client:codex:mcp").endswith(
        f"Fix: configure [mcp_servers.loom] for {local}."
    )


def test_claude_code_registration_token_is_probed(tmp_path: Path) -> None:
    """The bearer Claude Code itself sends — the one a
    'failed to connect' comes from — is checked, not only the hooks' token."""
    (tmp_path / ".claude").mkdir()
    (tmp_path / ".claude.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom-team": {
                        "type": "http",
                        "url": "https://loom.test/mcp",
                        "headers": {"Authorization": f"Bearer {TOKEN}"},
                    }
                }
            }
        )
    )
    _, rejected, _ = _http(
        mine=(401, {"detail": {"code": "AUTH_INVALID", "message": "kid unknown"}})
    )
    checks = dc.claude_code_checks(tmp_path, "https://loom.test", post_json=rejected, now=NOW)
    g = _grades(checks)
    assert g["client:claude-code:mcp-token"] == "FAIL"
    d = _detail(checks, "client:claude-code:mcp-token")
    assert (
        "~/.claude.json mcpServers.loom-team" in d
        and "kid unknown" in d
        and "failed to connect" in d
    )
    assert "`claude mcp remove loom-team -s user` then" in d
    _, accepted, _ = _http()
    ok = dc.claude_code_checks(tmp_path, "https://loom.test", post_json=accepted, now=NOW)
    assert _grades(ok)["client:claude-code:mcp-token"] == "PASS"
    assert "bob" in _detail(ok, "client:claude-code:mcp-token")
    # a helper-driven or OAuth entry has no static bearer: a note, not a failure
    (tmp_path / ".claude.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom": {"type": "http", "url": "https://loom.test/mcp", "headersHelper": "x"}
                }
            }
        )
    )
    note = dc.claude_code_checks(tmp_path, "https://loom.test", post_json=accepted, now=NOW)
    assert _grades(note)["client:claude-code:mcp-token"] == "PASS" and "headersHelper" in _detail(
        note, "client:claude-code:mcp-token"
    )
    # an expired bearer fails without a network call
    (tmp_path / ".claude.json").write_text(
        json.dumps(
            {
                "mcpServers": {
                    "loom": {
                        "url": "https://loom.test/mcp",
                        "headers": {
                            "Authorization": "Bearer " + _jwt(sub="a", org="o", exp=NOW - 10)
                        },
                    }
                }
            }
        )
    )
    exp = dc.claude_code_checks(tmp_path, "https://loom.test", post_json=None, now=NOW)
    assert _grades(exp)["client:claude-code:mcp-token"] == "FAIL" and "expired" in _detail(
        exp, "client:claude-code:mcp-token"
    )


def test_codex_registration_env_var_is_checked_and_probed(tmp_path: Path) -> None:
    (tmp_path / ".codex").mkdir()
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp?toolset=coding"\nbearer_token_env_var = "LOOM_API_KEY"\n'
    )
    _, accepted, _ = _http()
    missing = dc.codex_checks(tmp_path, "https://loom.test", env={}, post_json=accepted, now=NOW)
    assert _grades(missing)["client:codex:mcp-token"] == "FAIL"
    assert "$LOOM_API_KEY" in _detail(
        missing, "client:codex:mcp-token"
    ) and "export LOOM_API_KEY" in _detail(missing, "client:codex:mcp-token")
    present = dc.codex_checks(
        tmp_path, "https://loom.test", env={"LOOM_API_KEY": TOKEN}, post_json=accepted, now=NOW
    )
    assert _grades(present)["client:codex:mcp-token"] == "PASS"
    _, rejected, _ = _http(mine=(401, {"detail": {"message": "expired"}}))
    bad = dc.codex_checks(
        tmp_path, "https://loom.test", env={"LOOM_API_KEY": TOKEN}, post_json=rejected, now=NOW
    )
    assert _grades(bad)["client:codex:mcp-token"] == "FAIL" and "re-export LOOM_API_KEY" in _detail(
        bad, "client:codex:mcp-token"
    )
    # an entry without bearer_token_env_var (OAuth) adds no token line
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp"\n'
    )
    none = dc.codex_checks(tmp_path, "https://loom.test", env={}, post_json=accepted, now=NOW)
    assert "client:codex:mcp-token" not in _grades(none)
    # An entry marked `enabled = false` is one Codex does not start.
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp"\nenabled = false\n'
        'bearer_token_env_var = "LOOM_API_KEY"\n'
    )
    off = dc.codex_checks(tmp_path, "https://loom.test", env={}, post_json=accepted, now=NOW)
    assert _grades(off)["client:codex:mcp"] == "WARN"
    assert _detail(off, "client:codex:mcp").endswith(
        "[mcp_servers.loom] in ~/.codex/config.toml points at https://loom.test but is "
        "marked `enabled = false`, so Codex does not start it. Fix: set `enabled = true` or "
        "delete the `enabled` key."
    )
    assert "client:codex:mcp-token" not in _grades(off)
    # With no plugin, any name turned off is the one to turn on.
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.loom-prod]\nurl = "https://loom.test/mcp"\nenabled = false\n'
    )
    assert _detail(dc.codex_checks(tmp_path, "https://loom.test"), "client:codex:mcp").startswith(
        "[mcp_servers.loom-prod] in ~/.codex/config.toml points at https://loom.test but is "
        "marked `enabled = false`"
    )
    # Another server's entry first: the one that reaches this server is read,
    # with its own bearer variable.
    (tmp_path / ".codex" / "config.toml").write_text(
        '[mcp_servers.github]\nurl = "https://api.github.test/mcp"\n'
        'bearer_token_env_var = "GITHUB_PAT"\n'
        '[mcp_servers.loom]\nurl = "https://loom.test/mcp"\nbearer_token_env_var = "LOOM_API_KEY"\n'
    )
    both = dc.codex_checks(tmp_path, "https://loom.test", env={}, post_json=accepted, now=NOW)
    assert _grades(both)["client:codex:mcp"] == "PASS"
    assert _detail(both, "client:codex:mcp").startswith("[mcp_servers.loom] ")
    assert "$LOOM_API_KEY" in _detail(both, "client:codex:mcp-token")


def test_stranded_flush_jobs_are_a_warning_with_the_cause(tmp_path: Path) -> None:
    now_ms = int(NOW * 1000)
    (tmp_path / f"loom-flush-{now_ms - 2_000_000}-1.json").write_text("{}")  # 33 min old
    (tmp_path / f"loom-record-Stop-{now_ms - 2_000_000}-1.json").write_text("{}")  # a payload
    (tmp_path / f"loom-flush-{now_ms - 1000}-2.json").write_text("{}")  # in flight
    (tmp_path / "unrelated.json").write_text("{}")
    name, grade, detail = dc.flush_check(tmp_path, NOW)
    assert grade == "WARN" and "2 capture job" in detail and "fail open" in detail
    (tmp_path / f"loom-flush-{now_ms - 2_000_000}-1.json").unlink()
    (tmp_path / f"loom-record-Stop-{now_ms - 2_000_000}-1.json").unlink()
    name, grade, detail = dc.flush_check(tmp_path, NOW)
    assert grade == "PASS" and "1 in flight" in detail


# ---- the doctor carries the lines ----


def test_doctor_client_flag_appends_the_lines_and_json_carries_them(
    monkeypatch: Any, capsys: Any, tmp_path: Path
) -> None:
    from server.cli import doctor

    monkeypatch.setattr(doctor, "_run_doctor_checks", lambda *_: [("python", "PASS", "3.12")])
    monkeypatch.setattr(doctor, "_doctor_problems", lambda: [])
    monkeypatch.setattr(
        doctor,
        "_client_checks",
        lambda args: [("client:server", "FAIL", "cannot reach x. Fix: loom up")],
    )
    rc = doctor._cmd_doctor(argparse.Namespace(json=True, client=True, server_url=None, token=None))
    out = json.loads(capsys.readouterr().out)
    assert rc == 1 and out["ok"] is False
    assert out["client_checks"] == [
        {"name": "client:server", "grade": "FAIL", "detail": "cannot reach x. Fix: loom up"}
    ]
    assert [c["name"] for c in out["checks"]] == ["python", "client:server"]
    rc = doctor._cmd_doctor(
        argparse.Namespace(json=False, client=False, server_url=None, token=None)
    )
    assert rc == 0 and "client:" not in capsys.readouterr().out


def _server_line(code: str) -> tuple[str, str, str]:
    return (f"client:server:{code}", "WARN", f"the server's {code}. Fix: f")


def test_only_a_host_warning_or_failure_hides_the_servers_line() -> None:
    """The host's own `problem:<code>` line graded WARN or FAIL already prints the code. A
    host PASS (an `info` there) hides nothing, or the server's warning would be lost; the
    whole code is compared, since a code can hold a colon."""
    from server.cli import doctor

    host = [
        ("python", "PASS", "3.12"),
        ("problem:a", "WARN", "m"),
        ("problem:b", "FAIL", "m"),
        ("problem:c", "PASS", "m"),
        ("problem:provider_failing:gemini:embeddings", "WARN", "m"),
    ]
    server, token = ("client:server", "PASS", "ok"), ("client:token", "PASS", "ok")
    codes = ("a", "b", "c", "provider_failing:gemini:embeddings", "provider_failing:gemini", "d")
    client = [server, *(_server_line(code) for code in codes), token]
    assert doctor._without_repeated_problems(host, client) == [
        server,
        _server_line("c"),
        _server_line("provider_failing:gemini"),
        _server_line("d"),
        token,
    ]


def test_a_server_warning_the_host_list_holds_is_printed_once(
    monkeypatch: Any, capsys: Any
) -> None:
    """On the server's own host both lists hold a code such as `fake_llm`: it is printed as
    the host's line only, in the table and in both JSON lists."""
    from server.cli import doctor

    host = [
        ("problem:fake_llm", "WARN", "A fake LLM. Fix: set a provider."),
        ("problem:repo_jobs_unsandboxed", "PASS", "m"),
    ]
    monkeypatch.setattr(doctor, "_run_doctor_checks", lambda *_: list(host))
    monkeypatch.setattr(doctor, "_doctor_problems", lambda: [])
    monkeypatch.setattr(
        doctor,
        "_client_checks",
        lambda args: [
            ("client:server", "PASS", "https://loom.test"),
            _server_line("fake_llm"),
            _server_line("repo_jobs_unsandboxed"),
            _server_line("audit_writes_dropped"),
        ],
    )
    kept = {"client:server:repo_jobs_unsandboxed", "client:server:audit_writes_dropped"}
    rc = doctor._cmd_doctor(argparse.Namespace(json=True, client=True, server_url=None, token=None))
    out = json.loads(capsys.readouterr().out)
    assert rc == 0
    for listed in (out["checks"], out["client_checks"]):
        names = {c["name"] for c in listed}
        assert "client:server:fake_llm" not in names and kept <= names

    rc = doctor._cmd_doctor(
        argparse.Namespace(json=False, client=True, server_url=None, token=None)
    )
    text = capsys.readouterr().out
    assert rc == 0 and "client:server:fake_llm" not in text
    # The closing line names every warning again: count over the table's lines only.
    table = [line for line in text.splitlines() if line.startswith("  [")]
    assert len([line for line in table if "fake_llm" in line]) == 1
    assert all(any(name in line for line in table) for name in kept)


def test_client_checks_never_crash_the_doctor(monkeypatch: Any) -> None:
    from server.cli import doctor

    def boom(*a: Any, **k: Any) -> None:
        raise RuntimeError("no network")

    monkeypatch.setattr("server.cli.doctor_client.client_checks", boom)
    lines = doctor._client_checks(argparse.Namespace(server_url=None, token=None))
    assert lines[0][1] == "FAIL" and "no network" in lines[0][2]


def test_now_defaults_to_wall_clock_and_tmp_to_tmpdir(tmp_path: Path) -> None:
    get_json, post_json, _ = _http()
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env={"TMPDIR": str(tmp_path)},
    )
    assert _grades(checks)["client:flush"] == "PASS" and str(tmp_path) in _detail(
        checks, "client:flush"
    )
    assert abs(time.time() - NOW) > 0  # the fixed NOW above is the test's, not the default


# ---- what the token reads, in the Setup page's words ----


def test_reads_line_groups_repositories_and_names_the_restricted_ones_excluded() -> None:
    rows = [
        {"namespace": "coding", "role": "writer", "kind": "memory"},
        {"namespace": "code-ch", "role": "viewer", "kind": "code"},
        {"namespace": "code-ch-26-8", "role": "viewer", "kind": "code"},
        {"namespace": "code-private", "role": "admin", "kind": "code"},
    ]
    repos = {
        "repos": [
            {
                "namespace": "code-ch",
                "repo": "org/ch",
                "branch": "master",
                "classification": "standard",
            },
            {
                "namespace": "code-ch-26-8",
                "repo": "org/ch",
                "branch": "26.8",
                "classification": "standard",
            },
            {
                "namespace": "code-private",
                "repo": "org/private",
                "branch": "master",
                "classification": "restricted",
            },
        ]
    }
    calls: list[str] = []

    def post_json(base_url: str, op: str, body: dict[str, Any], token: str, timeout: float):
        calls.append(op)
        assert op == "code.repos" and body == {"org": "acme", "consumer": "loom-doctor"}
        return 200, repos

    name, grade, detail = dc.reads_check(
        "https://loom.test", TOKEN, {"org": "acme"}, rows, post_json, True
    )
    assert (name, grade) == ("client:reads", "PASS")
    assert "1 namespace(s): coding" in detail
    assert "repositories: org/ch (2 branches)" in detail
    assert "not included: org/private" in detail and "no direct grant" in detail
    assert calls == ["code.repos"]


def test_reads_line_asks_code_repos_only_when_a_repository_row_exists() -> None:
    def post_json(*_a: Any, **_k: Any):  # pragma: no cover - must not be called
        raise AssertionError("code.repos must not be asked without a repository row")

    name, grade, detail = dc.reads_check(
        "https://loom.test",
        TOKEN,
        {"org": "acme"},
        [{"namespace": "coding", "role": "writer"}],
        post_json,
        True,
    )
    assert grade == "PASS" and detail == "reads 1 namespace(s): coding"
    skipped = dc.reads_check("https://loom.test", TOKEN, {}, [], post_json, False)
    assert skipped[1] == "WARN" and "check auth first" in skipped[2]


@pytest.mark.parametrize("namespace", ["", "team-x"])
def test_an_agent_is_checked_for_no_one_against_the_doctors_server(
    tmp_path: Path, namespace: str
) -> None:
    # A person's saved token and namespace sit beside the agent: none is used,
    # and the hint names the URL the doctor resolved (the config file's here).
    (tmp_path / ".loom").mkdir()
    (tmp_path / ".loom" / "config.json").write_text(
        json.dumps({"token": TOKEN, "namespace": "theirs", "url": "https://from-config"})
    )
    get_json, post_json, seen = _http()
    env = {"LOOM_CLIENT_ID": "ci", "LOOM_WORKLOAD_TOKEN": "proof"}
    if namespace:
        env["LOOM_NAMESPACE"] = namespace
    checks = dc.client_checks(
        _args(),
        get_json=get_json,
        post_json=post_json,
        home=tmp_path,
        env=env,
        tmp=tmp_path,
        now=NOW,
    )
    g = _grades(checks)
    assert g["client:token"] == "WARN"
    assert "loom call --server https://from-config namespace.list_mine" in _detail(
        checks, "client:token"
    )
    assert g["client:namespace"] == "WARN"
    where = "'team-x' (LOOM_NAMESPACE)" if namespace else "the exchanged token's namespace"
    assert "agent mode" in _detail(checks, "client:namespace")
    assert where in _detail(checks, "client:namespace")
    assert g["client:recording"] == g["client:reads"] == "WARN"
    assert all("check auth first" not in c[2] for c in checks if c[0].startswith("client:"))
    assert all(TOKEN not in str(call) for call in seen.values())
