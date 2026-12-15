"""`loom call` and the SDK's account and admin clients, against a
MockTransport: what goes on the wire for an op, for a /path, and for the
routes outside the op registry."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import io
import json
import shlex
from typing import Any

import httpx
import pytest
from loom import Agent, cli, cli_output, ops
from loom.cli_fields import ANY_OP_KEYS, FieldError, FieldForm, build_body, forms, with_flags
from loom.errors import AuthInsufficient

from tests.unit.cli_commands import parsed, session_of


@pytest.fixture(autouse=True)
def _env(monkeypatch, tmp_path):
    for var in ("LOOM_API_KEY", "LOOM_BASE_URL", "LOOM_PROFILE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")


def test_fields_are_text_unless_typed() -> None:
    assert cli._field("memory_key=2024") == ("memory_key", "2024")
    assert cli._field("query=deploy window") == ("query", "deploy window")
    assert cli._field("value=") == ("value", "")
    assert cli._field("top_k:=5") == ("top_k", 5)
    assert cli._field('tags:=["a","b"]') == ("tags", ["a", "b"])
    for bad in ("no-equals", "top_k:=five", ":=1"):
        with pytest.raises(argparse.ArgumentTypeError):
            cli._field(bad)


def test_data_must_be_an_object(capsys) -> None:
    with pytest.raises(SystemExit) as e:
        cli.main(["call", "memory.search", "--data", "[1]"])
    assert e.value.code == 2 and "JSON object" in capsys.readouterr().err


def test_data_is_applied_first_and_its_keys_are_not_checked() -> None:
    """Fails when a token loses to `--data`, when a list token replaces the list `--data`
    holds, when a key of `--data` the op table lacks is refused or dropped, when a route
    target is typed, or when `build_body` changes the mapping it was given."""
    data = '{"query": "a", "top_k": 2, "tags": ["z"], "newer_field": 1}'
    args = argparse.Namespace(target="memory.search", data=data, fields=["top_k=3", "tags=y"])
    assert cli._body(args) == {"query": "a", "top_k": 3, "tags": ["z", "y"], "newer_field": 1}
    route = argparse.Namespace(target="/v1/x", data='{"a": 1, "b": 2}', fields=["b:=3"])
    assert cli._body(route) == {"a": 1, "b": 3}
    assert cli._body(argparse.Namespace(target="memory.search", data=None, fields=[])) is None
    held = {"tags": ["z"]}
    assert build_body("memory.search", ["tags=y"], held) == {"tags": ["z", "y"]}
    assert held == {"tags": ["z"]}


class _Wire:
    def __init__(self, status: int = 200, body: Any = None) -> None:
        self.status, self.body = status, body if body is not None else {"ok": True}
        self.seen: list[tuple[str, str, Any]] = []
        self.headers: list[httpx.Headers] = []
        # The `X-Request-Id` each response carries; None sends none.
        self.request_id: str | None = None
        # `(status, body)` answers served first, in order; `status` and `body` after them.
        # A `bytes` body is answered as it is, not as JSON.
        self.queue: list[tuple[int, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        sent = json.loads(request.content) if request.content else None
        self.seen.append((request.method, request.url.path, sent))
        self.headers.append(request.headers)
        answered = {"X-Request-Id": self.request_id} if self.request_id else {}
        status, body = self.queue.pop(0) if self.queue else (self.status, self.body)
        if isinstance(body, bytes):
            return httpx.Response(status, content=body, headers=answered)
        return httpx.Response(status, json=body, headers=answered)


@pytest.fixture
def wire(monkeypatch) -> _Wire:
    fake = _Wire()
    real = httpx.AsyncClient

    def client(*args: Any, **kw: Any) -> httpx.AsyncClient:
        kw["transport"] = httpx.MockTransport(fake)
        kw.pop("http2", None)
        return real(*args, **kw)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return fake


def test_an_op_is_posted_with_the_identity_filled_in(wire, capsys) -> None:
    assert (
        cli.main(["call", "grants.approve", "namespace=support", "subject=bob", "--org", "acme"])
        == 0
    )
    method, path, body = wire.seen[0]
    assert (method, path) == ("POST", "/v1/grants.approve")
    assert body["org"] == "acme" and body["namespace"] == "support" and body["subject"] == "bob"
    assert json.loads(capsys.readouterr().out) == {"ok": True}


def test_run_id_labels_an_op_call_with_the_header_and_changes_no_body_field(wire, capsys) -> None:
    """Fails when `--run-id` sends no header or untrimmed text, when it adds a body
    `run_id` (which on a recall read filters to the run's own rows), when a call
    without the flag is labelled, or when an id that cannot be sent is dropped in
    silence instead of refused before the call."""
    search = ["call", "memory.search", "query=deploy window", "--org", "acme"]
    assert cli.main([*search, "--run-id", " run-1 "]) == 0
    assert cli.main(search) == 0
    assert wire.seen[0] == wire.seen[1] and wire.seen[0][1] == "/v1/memory.search"
    assert wire.headers[0].get_list("x-loom-run-id") == ["run-1"]
    assert "x-loom-run-id" not in wire.headers[1]
    capsys.readouterr()
    for bad, why in (
        ([*search, "--run-id", "rün"], "printable ASCII"),
        ([*search, "--run-id", "  "], "printable ASCII"),
        (["call", "/v1/me/service_accounts", "--run-id", "run-1"], "not a /path"),
    ):
        with pytest.raises(SystemExit) as e:
            cli.main(bad)
        assert e.value.code == 2 and why in capsys.readouterr().err
    assert len(wire.seen) == 2


def test_call_prints_the_request_id_on_stderr_when_asked(wire, capsys) -> None:
    """Fails when the option changes standard output, when the id is printed without
    the option, when the printed id is not the response's, when a /path whose response
    carries none prints one, or when a failed call or `--list` prints one."""
    wire.request_id = "srv-7f3a"
    search = ["call", "memory.search", "query=deploy window", "--org", "acme"]
    path = ["call", "/v1/me/service_accounts"]
    for call in (search, path):
        assert cli.main(call) == 0
        plain = capsys.readouterr()
        assert cli.main([*call, "--show-request-id"]) == 0
        shown = capsys.readouterr()
        assert shown.out == plain.out and json.loads(shown.out) == {"ok": True}
        assert "request-id" not in plain.err
        assert shown.err == plain.err + "request-id: srv-7f3a\n"
    # The option adds no body field and no header of its own.
    assert wire.seen[0] == wire.seen[1] and wire.seen[2] == wire.seen[3]
    # A response that carries no id: a /path prints none, and an op prints the id the
    # call was sent with, which a server keeps as the request's.
    wire.request_id = None
    assert cli.main([*path, "--show-request-id"]) == 0
    assert capsys.readouterr().err == ""
    assert cli.main([*search, "--show-request-id"]) == 0
    assert capsys.readouterr().err == f"request-id: {wire.headers[-1]['x-request-id']}\n"
    # A refused call prints what it prints without the option.
    wire.request_id = "srv-7f3a"
    wire.status, wire.body = 403, {"detail": {"code": "AUTH_INSUFFICIENT", "message": "nope"}}
    for call in (search, path):
        assert cli.main(call) == 1
        plain = capsys.readouterr()
        assert cli.main([*call, "--show-request-id"]) == 1
        assert capsys.readouterr() == plain and "request-id:" not in plain.err
    # `--list` reads the server's operations, here refused, and prints no request id.
    sent = len(wire.seen)
    assert cli.main(["call", "--list", "--show-request-id"]) == 0
    listed = capsys.readouterr()
    assert wire.seen[sent:] == [("GET", "/v1/operations", None)]
    assert len(listed.out.splitlines()) == len(ops.OPS) and "memory.search" in listed.out
    assert listed.err == _unlisted("[AUTH_INSUFFICIENT] nope") and "request-id:" not in listed.err


def test_a_path_is_sent_as_given(wire) -> None:
    """Fails when a field of a /path is typed, read from a file or split at a dot."""
    cli.main(["call", "/v1/me/service_accounts"])
    cli.main(["call", "/v1/me/service_accounts.revoke", "name=ci", "n=5", "x=@y", "a.b=1"])
    assert wire.seen == [
        ("GET", "/v1/me/service_accounts", None),
        (
            "POST",
            "/v1/me/service_accounts.revoke",
            {"name": "ci", "n": "5", "x": "@y", "a.b": "1"},
        ),
    ]


def test_a_refusal_is_one_line_on_stderr_and_exit_1(wire, capsys) -> None:
    wire.status, wire.body = 403, {"detail": {"code": "AUTH_INSUFFICIENT", "message": "nope"}}
    assert cli.main(["call", "/v1/admin/workers.status"]) == 1
    assert capsys.readouterr().err.count("AUTH_INSUFFICIENT") == 1


def test_account_and_admin_clients_reach_the_routes_outside_the_registry(wire) -> None:
    async def go() -> None:
        agent = Agent("acme", "support", "t", base_url="http://loom.test", api_key="k")
        try:
            await agent.account.create_token(["support"], name="ci", role="viewer")
            await agent.account.create_token()
            await agent.account.set_default_namespace("support")
            await agent.deployment.workers_status()
            await agent.deployment.reset_models("7")
            await agent.deployment.release_claim("acme", "squatted", "abuse")
            await agent.deployment.set_setting("memory_ask_recency_weight", 0.35)
            await agent.deployment.set_setting("memory_ask_recency_weight", 0.35, expected=0.2)
            await agent.deployment.reset_setting("memory_ask_recency_weight", expected=0.35)
            await agent.deployment.reset_setting("memory_ask_recency_weight")
        finally:
            await agent.close()

    asyncio.run(go())
    assert wire.seen == [
        (
            "POST",
            "/v1/me/service_accounts.create",
            {"namespaces": ["support"], "ttl_days": 90, "name": "ci", "role": "viewer"},
        ),
        ("POST", "/v1/me/service_accounts.create", {"namespaces": "*", "ttl_days": 90}),
        ("POST", "/v1/me/set-default-namespace", {"namespace": "support"}),
        ("GET", "/v1/admin/workers.status", None),
        ("POST", "/v1/admin/models/reset", {"expected_version": "7"}),
        (
            "POST",
            "/v1/admin/claim_release",
            {"org": "acme", "namespace": "squatted", "reason": "abuse"},
        ),
        ("POST", "/v1/admin/settings.set", {"name": "memory_ask_recency_weight", "value": 0.35}),
        (
            "POST",
            "/v1/admin/settings.set",
            {"name": "memory_ask_recency_weight", "value": 0.35, "expected": 0.2},
        ),
        (
            "POST",
            "/v1/admin/settings.set",
            {"name": "memory_ask_recency_weight", "clear": True, "expected": 0.35},
        ),
        ("POST", "/v1/admin/settings.set", {"name": "memory_ask_recency_weight", "clear": True}),
    ]


def test_the_generated_admin_client_has_a_method_per_route() -> None:
    from loom.admin_routes import AdminRoutes

    from scripts.codegen.sdk_py_admin_gen import admin_routes

    names = {n for n in dir(AdminRoutes) if not n.startswith("_")}
    assert names == {r.name for r in admin_routes()}


def test_the_generated_admin_client_sends_the_body_as_given(wire) -> None:
    async def go() -> None:
        agent = Agent("acme", "support", "t", base_url="http://loom.test", api_key="k")
        try:
            await agent.deployment.routes.settings_list({"prefix": "memory_ask_"})
            await agent.deployment.routes.workers_status()
        finally:
            await agent.close()

    asyncio.run(go())
    assert wire.seen == [
        ("POST", "/v1/admin/settings.list", {"prefix": "memory_ask_"}),
        ("GET", "/v1/admin/workers.status", None),
    ]


def test_route_errors_are_the_typed_sdk_errors(wire) -> None:
    wire.status, wire.body = (
        403,
        {"detail": {"code": "AUTH_INSUFFICIENT", "message": "admins only"}},
    )

    async def go() -> None:
        agent = Agent("acme", "support", "t", base_url="http://loom.test", api_key="k")
        try:
            await agent.deployment.models()
        finally:
            await agent.close()

    with pytest.raises(AuthInsufficient):
        asyncio.run(go())


def test_options_may_come_before_the_fields(wire) -> None:
    assert (
        cli.main(["call", "memory.get", "--namespace", "ns1", "memory_key=a/b/c", "--org", "acme"])
        == 0
    )
    _, path, body = wire.seen[0]
    assert path == "/v1/memory.get" and body["memory_key"] == "a/b/c" and body["namespace"] == "ns1"


def test_an_unknown_operation_points_at_the_list(wire, capsys) -> None:
    """Fails when the line names no route for an op of a newer server, when it says the
    list holds only what the SDK knows, or when a field of an op the SDK does not know is
    checked against a table that lacks the op."""
    assert cli.main(["call", "memory.nosuch"]) == 2
    line = capsys.readouterr().err
    assert "--list" in line and "/v1/memory.nosuch" in line and line.count("\n") == 1
    assert "the server's operations" in line and "this SDK knows" not in line
    assert cli.main(["call", "memory.nosuch", "a=b"]) == 2
    assert capsys.readouterr().err == line and wire.seen == []
    assert cli.main(["call"]) == 2
    assert capsys.readouterr().err == (
        "loom call: name an op or a /path (`loom call --list` lists the ops)\n"
    )


# A run given every session option, and what a printed command that sends no org
# carries of them.
_GIVEN = ["--org", "acme", "--server", "https://loom.example", "--profile", "work"]
_SERVER_GIVEN = (None, "https://loom.example", "work")


def test_the_commands_a_refused_target_names_carry_the_server_options(wire, capsys) -> None:
    """Fails when the `loom call --list` or the route a refusal of `loom call` names
    leaves out the `--server` and `--profile` the run was given: copied, it lists or
    calls the default server. Fails too when either carries `--org`, which neither
    sends."""
    assert cli.main(["call", *_GIVEN]) == 2
    listing = capsys.readouterr().err.split("`")[1]
    assert listing == "loom call --list --server https://loom.example --profile work"
    assert session_of(listing) == _SERVER_GIVEN and parsed(listing).list
    assert cli.main(["call", "memory.nosuch", *_GIVEN]) == 2
    _, listing, _, route, _ = capsys.readouterr().err.split("`")
    assert session_of(listing) == _SERVER_GIVEN and parsed(listing).list
    assert session_of(route) == _SERVER_GIVEN and parsed(route).target == "/v1/memory.nosuch"
    assert wire.seen == []


def test_the_route_of_a_name_that_holds_a_space_is_one_word(wire, capsys) -> None:
    """Fails when the route printed for `loom call 'my op'` splits into four words: the
    next run reads `op` as a field token of the route `/v1/my`."""
    assert cli.main(["call", "my op"]) == 2
    route = capsys.readouterr().err.split("`")[3]
    assert shlex.split(route) == ["loom", "call", "/v1/my op"]
    assert parsed(route).target == "/v1/my op" and wire.seen == []


def test_a_stray_option_is_still_an_error() -> None:
    with pytest.raises(SystemExit):
        cli.main(["call", "memory.get", "--bogus", "x"])


def test_a_route_call_never_leaves_the_server(wire) -> None:
    async def go(path: str) -> None:
        agent = Agent("acme", "support", "t", base_url="http://loom.test", api_key="k")
        try:
            await agent.transport.request("GET", path)
        finally:
            await agent.close()

    for elsewhere in ("https://other.host/x", "//other.host/x", "v1/health"):
        with pytest.raises(ValueError, match="not a path"):
            asyncio.run(go(elsewhere))
    assert wire.seen == []


def test_a_validation_failure_says_which_field(wire, capsys) -> None:
    wire.status, wire.body = (
        422,
        {
            "detail": {
                "code": "VALIDATION_FAILED",
                "message": "Input validation failed",
                "errors": [{"loc": ["body", "value"], "msg": "Field required"}],
            }
        },
    )
    assert (
        cli.main(["call", "memory.set", "memory_key=a/b/c", "--org", "acme", "--namespace", "n"])
        == 1
    )
    assert "body.value: Field required" in capsys.readouterr().err


def test_a_refusal_with_a_reason_prints_it(wire, capsys) -> None:
    """A caller of `loom call` reads why a call was refused from the code, not the words."""
    call = ["call", "knowledge.reports.update", "report_id=r", "action=resolve", "--org", "acme"]
    refused = {"code": "VALIDATION_FAILED", "message": "the target is gone"}
    wire.status, wire.body = 422, {"detail": {**refused, "reason": "target_gone"}}
    assert cli.main(call) == 1
    assert capsys.readouterr().err.splitlines() == [
        "loom call: [VALIDATION_FAILED] the target is gone",
        "  reason: target_gone",
    ]
    # A detail that names no reason, or one that is not text, prints the line alone.
    for detail in (refused, {**refused, "reason": ""}, {**refused, "reason": {"a": 1}}):
        wire.body = {"detail": detail}
        assert cli.main(call) == 1
        assert capsys.readouterr().err.splitlines() == [
            "loom call: [VALIDATION_FAILED] the target is gone"
        ]


def test_token_create_sends_the_namespaces_in_flag_order(wire) -> None:
    argv = ["token", "create", "--name", "ci", "--namespace-role", "support=writer"]
    argv += ["--namespace", "docs", "--namespace-role", "ops=viewer", "--ttl-days", "0"]
    assert cli.main(argv) == 0
    method, path, body = wire.seen[0]
    assert (method, path) == ("POST", "/v1/me/service_accounts.create")
    assert body["name"] == "ci" and body["ttl_days"] == 0
    assert body["namespaces"] == [
        {"namespace": "support", "role": "writer"},
        "docs",  # your own role there
        {"namespace": "ops", "role": "viewer"},
    ]


def test_token_create_saves_to_is_the_list_target_or_the_name_before_star(wire) -> None:
    argv = ["token", "create", "--name", "ci", "--namespace", "docs", "--namespace", "mine"]
    assert cli.main([*argv, "--saves-to", "mine"]) == 0
    assert wire.seen[0][2]["namespaces"] == ["docs", "mine"]
    assert wire.seen[0][2]["saves_to"] == "mine"
    wire.seen.clear()
    # A `*` token records it as the namespace named before `*`.
    assert cli.main(["token", "create", "--saves-to", "mine"]) == 0
    assert wire.seen[0][2] == {"namespaces": ["mine", "*"], "ttl_days": None}
    wire.seen.clear()
    star = ["token", "create", "--namespace", "notes", "--namespace", "*", "--namespace", "mine"]
    assert cli.main([*star, "--saves-to", "mine"]) == 0
    assert wire.seen[0][2]["namespaces"] == ["mine", "notes", "*"]
    assert "saves_to" not in wire.seen[0][2]
    wire.seen.clear()
    # A role named for it is moved with it, so the server still refuses a role beside `*`.
    roled = ["token", "create", "--namespace-role", "mine=viewer", "--namespace", "*"]
    assert cli.main([*roled, "--saves-to", "mine"]) == 0
    assert wire.seen[0][2]["namespaces"] == [{"namespace": "mine", "role": "viewer"}, "*"]


def test_token_list_and_revoke(wire) -> None:
    wire.body = {"rows": []}
    cli.main(["token", "list"])
    cli.main(["token", "revoke", "--name", "ci"])
    assert [(m, p) for m, p, _ in wire.seen] == [
        ("GET", "/v1/me/service_accounts"),
        ("POST", "/v1/me/service_accounts.revoke"),
    ]


def test_token_create_reads_everything_by_default_and_needs_an_ns_role_pair(wire) -> None:
    assert cli.main(["token", "create"]) == 0
    assert wire.seen[0][2] == {"namespaces": "*", "ttl_days": None}
    wire.seen.clear()
    with pytest.raises(SystemExit):
        cli.main(["token", "create", "--name", "ci", "--namespace-role", "support"])
    assert wire.seen == []  # the role itself is the server's to check


def test_token_takes_its_options_after_the_action(wire) -> None:
    argv = ["token", "create", "--name", "ci", "--namespace", "docs"]
    assert cli.main([*argv, "--server", "http://loom.test"]) == 0
    assert wire.seen[0][1] == "/v1/me/service_accounts.create"


def _sent(wire: _Wire, *argv: str) -> Any:
    """The body the last request carried for `loom call <argv>`, which the server answered."""
    assert cli.main(["call", *argv]) == 0
    return wire.seen[-1][2]


def _refused(wire: _Wire, capsys: Any, *argv: str) -> str:
    """Standard error of `loom call <argv>`, refused as a usage error before any request."""
    with pytest.raises(SystemExit) as e:
        cli.main(["call", *argv])
    assert e.value.code == 2 and wire.seen == []
    return str(capsys.readouterr().err)


def test_a_number_or_boolean_field_is_sent_typed(wire) -> None:
    """Fails when a number or a boolean reaches the wire as text, which an op with a
    strict input refuses."""
    body = _sent(wire, "memory.search", "query=x", "top_k=5", "alpha=0.5", "explain=true")
    assert (body["query"], body["top_k"], body["alpha"], body["explain"]) == ("x", 5, 0.5, True)
    assert [type(body[k]) for k in ("top_k", "alpha", "explain")] == [int, float, bool]
    assert build_body("knowledge.source.worker_profiles", ["limit=5"]) == {"limit": 5}


def test_text_that_is_no_number_or_boolean_is_refused(wire, capsys) -> None:
    """Fails when text for a number or a boolean field is sent for the server to refuse,
    or when `yes` is read as a boolean."""
    for token, words in (
        ("top_k=five", "top_k: expected a whole number, got 'five'"),
        ("alpha=nan", "alpha: expected a number, got 'nan'"),
        ("explain=yes", "explain: expected true or false, got 'yes'"),
        ("top_k:=five", "top_k: not JSON: 'five'"),
    ):
        assert words in _refused(wire, capsys, "memory.search", "query=x", token)


def test_a_token_without_a_name_or_an_equals_sign_is_refused(wire, capsys) -> None:
    """Fails when a token with no `=`, no name or an empty segment is sent or dropped."""
    for argv in (
        ("memory.search", "noequals"),
        ("memory.search", "=x"),
        ("memory.search", ":=1"),
        ("knowledge.get", "lines..start=1"),
    ):
        err = _refused(wire, capsys, *argv)
        assert f"expected name=text or name:=json, got {argv[1]!r}" in err
    err = _refused(wire, capsys, "/v1/me/service_accounts.revoke", "noequals")
    assert "expected key=value or key:=json, got 'noequals'" in err


def test_a_text_field_holding_digits_stays_text(wire) -> None:
    """Fails when digits in a text field, or in a field that takes text among other
    types, are sent as a number."""
    body = _sent(wire, "memory.set", "memory_key=2024", "value=2024")
    assert (body["memory_key"], body["value"]) == ("2024", "2024")


def test_a_list_field_takes_one_token_per_element(wire) -> None:
    """Fails when a list field is sent as text, when a second token replaces the first,
    or when an element is not typed as the list's elements are."""
    assert _sent(wire, "memory.search", "query=x", "tags=a")["tags"] == ["a"]
    assert _sent(wire, "memory.search", "query=x", "tags=a", "tags=b")["tags"] == ["a", "b"]
    assert _sent(wire, "code.history", "numbers=7")["numbers"] == [7]


def test_a_json_token_replaces_what_is_at_its_path(wire) -> None:
    """Fails when `:=` appends to a list, or when a later `=` replaces the list `:=` set."""
    search = ("memory.search", "query=x")
    assert _sent(wire, *search, "tags=a", 'tags:=["x"]')["tags"] == ["x"]
    assert _sent(wire, *search, 'tags:=["x"]', "tags=a")["tags"] == ["x", "a"]
    assert _sent(wire, *search, "--data", '{"tags": ["z"]}', 'tags:=["x"]')["tags"] == ["x"]


def test_a_dotted_name_sets_a_key_inside_an_object(wire) -> None:
    """Fails when a dotted name is sent as one key, when its value is not typed from the
    object's own field, or when it replaces the object `--data` holds."""
    body = _sent(wire, "knowledge.get", "source_uri=docs/a.md", "lines.start=10", "lines.end=40")
    assert body["source_uri"] == "docs/a.md" and body["lines"] == {"start": 10, "end": 40}
    assert "lines.start" not in body
    data = '{"source_uri": "a", "lines": {"start": 1}}'
    assert _sent(wire, "knowledge.get", "--data", data, "lines.end=5")["lines"] == {
        "start": 1,
        "end": 5,
    }


def test_a_dotted_name_through_what_is_not_an_object_is_refused(wire, capsys) -> None:
    """Fails when a key is set inside a text field or inside a number `--data` holds, or
    when a misspelled key of an object is sent."""
    err = _refused(wire, capsys, "memory.search", "query.x=1")
    assert "query.x: query is not an object" in err
    err = _refused(wire, capsys, "knowledge.get", "--data", '{"lines": 5}', "lines.start=1")
    assert "lines.start: lines is not an object" in err
    err = _refused(wire, capsys, "knowledge.get", "lines.strat=1")
    assert "knowledge.get has no field 'lines.strat'; did you mean 'lines.start'?" in err


def test_a_field_reads_its_text_or_its_json_from_a_file(wire, capsys, tmp_path) -> None:
    """Fails when `@file` is sent as text, when the file's last newline is kept, when its
    text is not typed, when a refusal prints what the file held, or when a token that is
    refused for its form reads the file first."""
    note, number, cited = tmp_path / "note.txt", tmp_path / "n.txt", tmp_path / "cited.json"
    note.write_text("hello\n", encoding="utf-8")
    number.write_text("5\n", encoding="utf-8")
    cited.write_text('[{"source_uri": "docs/a.md"}]', encoding="utf-8")
    write = ("memory.set", "memory_key=k")
    assert _sent(wire, *write, f"value={note}")["value"] == f"{note}"
    assert _sent(wire, *write, f"value=@{note}")["value"] == "hello"
    assert _sent(wire, "memory.search", "query=x", f"top_k=@{number}")["top_k"] == 5
    body = _sent(wire, *write, "value=v", f"citations:=@{cited}")
    assert body["citations"] == [{"source_uri": "docs/a.md"}]
    assert _sent(wire, *write, 'value:="@handle"')["value"] == "@handle"
    wire.seen.clear()

    missing = tmp_path / "missing.txt"
    err = _refused(wire, capsys, *write, f"value=@{missing}")
    assert f"value: cannot read {missing}: No such file or directory" in err
    assert "value:='\"@...\"'" in err
    assert "value: cannot read : " in _refused(wire, capsys, *write, "value=@")
    binary = tmp_path / "binary"
    binary.write_bytes(b"\xff\xfe")
    err = _refused(wire, capsys, *write, f"value=@{binary}")
    assert f"value: {binary} is not UTF-8 text" in err
    err = _refused(wire, capsys, *write, "value=v", f"citations:=@{note}")
    assert f"citations: {note} does not hold JSON" in err and "hello" not in err
    number.write_text("five", encoding="utf-8")
    err = _refused(wire, capsys, "memory.search", "query=x", f"top_k=@{number}")
    assert f"top_k: expected a whole number in {number}" in err and "five" not in err
    # The form is decided first: text for a JSON field is refused before any file is read.
    err = _refused(wire, capsys, *write, "value=v", f"citations=@{missing}")
    assert "citations takes JSON, not text: write citations:=<json>" in err
    assert "cannot read" not in err


def test_one_reader_of_standard_input(wire, capsys, monkeypatch) -> None:
    """Fails when `@-` is sent as text, or when a second reader of standard input gets
    the empty rest of it."""
    monkeypatch.setattr("sys.stdin", io.StringIO("a note\n"))
    assert _sent(wire, "memory.set", "memory_key=k", "value=@-")["value"] == "a note"
    wire.seen.clear()
    once = "standard input can be read once: by --data - or by one field"
    monkeypatch.setattr("sys.stdin", io.StringIO("{}"))
    assert once in _refused(wire, capsys, "memory.set", "--data", "-", "value=@-")
    monkeypatch.setattr("sys.stdin", io.StringIO("k"))
    assert once in _refused(wire, capsys, "memory.set", "memory_key=@-", "value=@-")


def test_a_field_given_twice_is_refused_unless_it_is_a_list(wire, capsys) -> None:
    """Fails when the last of two values of one field is sent without a word."""
    err = _refused(wire, capsys, "memory.search", "query=a", "query=b")
    assert "query was given twice and is not a list" in err
    err = _refused(wire, capsys, "memory.search", "query=a", "top_k:=5", "top_k:=6")
    assert "top_k was given twice and is not a list" in err


def test_an_unknown_field_is_refused_with_the_nearest_name_and_the_ways_out(wire, capsys) -> None:
    """Fails when a misspelled field is sent for the server to ignore, or when the
    refusal names neither the nearest field nor how to send a field the SDK lacks."""
    err = _refused(wire, capsys, "memory.search", "query=a", "tok_k=5")
    assert "memory.search has no field 'tok_k'; did you mean 'top_k'?" in err
    assert "--data" in err and "loom call /v1/memory.search" in err
    err = _refused(wire, capsys, "memory.search", "query=a", "zzzzzz=5")
    assert "memory.search has no field 'zzzzzz'. " in err and "did you mean" not in err
    assert "--data" in err and "loom call /v1/memory.search" in err


def test_the_route_an_unknown_field_names_carries_the_server_options(wire, capsys) -> None:
    """Fails when the route a refused field names leaves out the `--server` and
    `--profile` the run was given, for `loom call` or for a command whose tokens belong
    to an op: copied, the route is called on the default server. Fails too when it
    carries `--org`, which a route does not send, or when a run given none prints one."""
    err = _refused(wire, capsys, "memory.search", "qurey=x", *_GIVEN)
    route = err.strip().partition("types nothing: ")[2]
    assert route == "loom call /v1/memory.search --server https://loom.example --profile work"
    assert session_of(route) == _SERVER_GIVEN and parsed(route).target == "/v1/memory.search"
    with pytest.raises(SystemExit) as e:
        cli.main(["namespace", "set", "support", "nosuch=1", *_GIVEN])
    route = capsys.readouterr().err.strip().partition("types nothing: ")[2]
    assert e.value.code == 2 and wire.seen == []
    assert session_of(route) == _SERVER_GIVEN and parsed(route).target == "/v1/namespace.register"
    with pytest.raises(SystemExit):
        cli.main(["namespace", "set", "support", "nosuch=1"])
    assert capsys.readouterr().err.endswith("types nothing: loom call /v1/namespace.register\n")


def test_text_for_an_object_field_is_refused(wire, capsys) -> None:
    """Fails when text is sent where the op takes an object."""
    err = _refused(wire, capsys, "code.callers", "name=f", "pr_files=a.py")
    assert "pr_files takes JSON, not text: write pr_files:=<json>" in err


def test_a_body_with_free_keys_takes_any_name(monkeypatch) -> None:
    """Fails when an op whose body declares no field makes the builder raise."""
    monkeypatch.setattr(ops, "FreeKeysBody", dict[str, int], raising=False)
    spec = dataclasses.replace(ops.OPS["memory.get"], name="free.keys", body="FreeKeysBody")
    monkeypatch.setitem(ops.OPS, "free.keys", spec)
    assert build_body("free.keys", ["a=1"]) == {"a": 1}
    assert forms("free.keys") == []


def test_the_keys_any_op_takes_are_sent_as_text(wire) -> None:
    """Fails when an identity key an op's body does not declare is refused as unknown."""
    body = _sent(wire, "grants.pending_for_me", "namespace=support", "agent=7")
    assert (body["namespace"], body["agent"]) == ("support", "7")


def test_forms_names_each_field_with_how_to_write_it() -> None:
    """Fails when a field's form, type words, choices or required mark differ from what
    `build_body` takes for it."""
    search = {f.field: f for f in forms("memory.search")}
    assert search["query"] == FieldForm("query", "text", False, "str", True, ())
    assert search["top_k"] == FieldForm("top_k", "int", False, "int", False, ())
    assert search["alpha"] == FieldForm("alpha", "float", False, "float", False, ())
    assert search["explain"] == FieldForm("explain", "bool", False, "bool", False, ())
    assert search["tags"] == FieldForm("tags", "text", True, "list[str]", False, ())
    kinds = ("semantic", "procedural", "preference", "reflection", "decision")
    assert search["memory_type"] == FieldForm("memory_type", "text", False, "str", False, kinds)
    assert search["legs"] == FieldForm(
        "legs", "text", True, "list[str]", False, ("memory", "sessions")
    )
    assert [f.field for f in forms("memory.search")] == list(ops.MemorySearchBody.__annotations__)
    callers = {f.field: f for f in forms("code.callers")}
    assert callers["pr_files"] == FieldForm("pr_files", "json", False, "object", False, ())
    value = {f.field: f for f in forms("memory.set")}["value"]
    assert value == FieldForm(
        "value", "text", False, "object | list[any] | str | int | float | bool", True, ()
    )


def test_call_names_the_fields_the_server_did_not_apply_on_stderr(wire, capsys) -> None:
    """Fails when a field the server ignored is named only inside the JSON answer, when
    the line reaches standard output, or when it follows the request id."""
    wire.body = {"results": [], "ignored_args": ["tok_k"], "did_you_mean": {"tok_k": "top_k"}}
    wire.request_id = "srv-7f3a"
    line = "not applied by the server: tok_k (did you mean top_k?)\n"
    data = ("--data", '{"query": "a", "tok_k": 5}')
    for target in ("memory.search", "/v1/memory.search"):
        assert cli.main(["call", target, *data]) == 0
        printed = capsys.readouterr()
        assert json.loads(printed.out) == wire.body and printed.err == line
        assert cli.main(["call", target, *data, "--show-request-id"]) == 0
        shown = capsys.readouterr()
        assert shown.out == printed.out and shown.err == line + "request-id: srv-7f3a\n"
    wire.body = {"results": []}
    assert cli.main(["call", "memory.search", *data]) == 0
    assert capsys.readouterr().err == ""
    # A field the transport refuses when unapplied keeps its failure and its exit code.
    wire.body = {"found": True, "ignored_args": ["lines"]}
    get = ["call", "knowledge.get", "source_uri=a", "lines.start=1", "lines.end=2"]
    assert cli.main(get) == 1
    refused = capsys.readouterr()
    assert refused.out == "" and "does not support lines" in refused.err
    assert "not applied by the server" not in refused.err


def test_notes_lists_ignored_fields_then_degraded_entries() -> None:
    """Fails when a degraded entry is dropped or printed before the ignored fields, when
    a control character of an answer reaches the terminal, or when an answer of another
    shape raises."""
    answer = {
        "degraded": ["rerank: timed out", "lexical \x1b[31m"],
        "ignored_args": ["tok_k", "zzz"],
        "did_you_mean": {"tok_k": "top_k"},
    }
    assert cli_output.ignored_line(answer) == (
        "not applied by the server: tok_k (did you mean top_k?), zzz"
    )
    assert cli_output.notes(answer) == [
        "not applied by the server: tok_k (did you mean top_k?), zzz",
        "degraded: rerank: timed out",
        "degraded: lexical \\x1b[31m",
    ]
    assert cli_output.notes({"degraded": ["a"]}) == ["degraded: a"]
    for other in (["degraded"], {}, {"degraded": "x"}, {"ignored_args": "x"}, None):
        assert cli_output.notes(other) == [] and cli_output.ignored_line(other) == ""


def test_print_notes_prints_each_line_once_after_the_output(monkeypatch) -> None:
    """Fails when a line two answers share is printed twice, when `None` or an answer
    with neither key prints a line, when a note goes to standard output, or when standard
    output is not flushed before the first note: with both streams on one terminal the
    notes would come before the text they follow."""
    events: list[str] = []

    class Out(io.StringIO):
        def flush(self) -> None:
            events.append("flushed")

    class Err(io.StringIO):
        def write(self, text: str) -> int:
            events.append("note")
            return super().write(text)

    out, err = Out(), Err()
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stderr", err)
    first = {"ignored_args": ["zz_field"], "degraded": ["zz_part", "first"]}
    cli_output.print_notes(first, None, {"rows": []}, {"degraded": ["zz_part", "second"]})
    assert err.getvalue().splitlines() == [
        "not applied by the server: zz_field",
        "degraded: zz_part",
        "degraded: first",
        "degraded: second",
    ]
    assert out.getvalue() == "" and events[0] == "flushed"
    cli_output.print_notes(None, {})
    assert len(err.getvalue().splitlines()) == 4


def test_print_note_lines_prints_each_line_once_in_order(monkeypatch) -> None:
    """Fails when a line that two pages share is printed twice, when the order of the
    lines changes, when a line goes to standard output, or when standard output is not
    flushed before the first line: a command that reads pages keeps their lines and
    prints them with this after its last page."""
    events: list[str] = []

    class Out(io.StringIO):
        def flush(self) -> None:
            events.append("flushed")

    class Err(io.StringIO):
        def write(self, text: str) -> int:
            events.append("note")
            return super().write(text)

    out, err = Out(), Err()
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stderr", err)
    pages = [["degraded: b", "degraded: a"], [], ["degraded: a", "degraded: c", "degraded: b"]]
    cli_output.print_note_lines(line for page in pages for line in page)
    assert err.getvalue().splitlines() == ["degraded: b", "degraded: a", "degraded: c"]
    assert out.getvalue() == "" and events[0] == "flushed"
    cli_output.print_note_lines([])
    assert len(err.getvalue().splitlines()) == 3


def test_leftover_tokens_of_a_command_that_declares_an_op_are_typed(capsys) -> None:
    """Fails when a command that declares its op gets its leftover tokens untyped, when a
    command that declares none takes them, or when a bad token passes."""
    parser = argparse.ArgumentParser(prog="loom")
    args = argparse.Namespace(cmd="proposals", tokens_op="memory.search")
    cli._take_tokens(parser, args, ["top_k=5", "tags=a"])
    assert args.token_fields == {"top_k": 5, "tags": ["a"]}
    args = argparse.Namespace(cmd="proposals", tokens_op="memory.search")
    cli._take_tokens(parser, args, [])
    assert args.token_fields == {}
    plain = argparse.Namespace(cmd="proposals")
    cli._take_tokens(parser, plain, [])
    assert not hasattr(plain, "token_fields")
    for declared, extra, words in (
        ({}, ["top_k=5"], "unrecognized arguments: top_k=5"),
        ({"tokens_op": "memory.search"}, ["--bogus"], "unrecognized arguments: --bogus"),
        ({"tokens_op": "memory.search"}, ["top_k=five"], "top_k: expected a whole number"),
    ):
        with pytest.raises(SystemExit) as e:
            cli._take_tokens(parser, argparse.Namespace(cmd="proposals", **declared), extra)
        assert e.value.code == 2 and words in capsys.readouterr().err


def test_a_name_set_by_a_flag_and_by_a_token_is_refused() -> None:
    """Fails when a token replaces what a flag set, when a list token adds to a flag's
    list, when the refusal does not name the field, or when an argument is changed."""
    flags, tokens = {"limit": 5, "states": ["open"]}, {"kinds": ["missing"]}
    assert with_flags(flags, tokens) == {"limit": 5, "states": ["open"], "kinds": ["missing"]}
    assert with_flags({}, {}) == {} and with_flags(flags, {}) is not flags
    for clash, name in (({"limit": 6}, "limit"), ({"states": ["taken"]}, "states")):
        with pytest.raises(FieldError) as refused:
            with_flags(flags, {**tokens, **clash})
        assert str(refused.value) == f"{name} is set by a flag and by a field; give it once"
    # The first clash in the order of the flags is the one named.
    with pytest.raises(FieldError, match="^limit is set"):
        with_flags(flags, {"states": ["taken"], "limit": 6})
    assert (flags, tokens) == ({"limit": 5, "states": ["open"]}, {"kinds": ["missing"]})


REFUSED = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "nope"}}
NO_OPERATION = "the answer names no operation"


def _unlisted(why: str) -> str:
    """What `loom call --list` says on standard error beside the installed table."""
    return (
        f"loom call: the server's operations could not be read ({why}); "
        "this is the installed SDK's table\n"
    )


def _unread(op: str, why: str, table: str = "; this is the installed SDK's table") -> str:
    """What `loom call <op> --help` says on standard error when the server's reference
    could not be read."""
    return f"loom call: the server's reference for {op} could not be read ({why}){table}\n"


def _served(text: str, **more: Any) -> dict[str, Any]:
    """A `help.get` answer that holds `text`."""
    return {"available": True, "found": True, "path": "p.md", "text": text, **more}


def _commands(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    """The subparsers of `parser` by command name, in the order they were added."""
    (sub,) = (a for a in parser._actions if isinstance(a, argparse._SubParsersAction))
    return dict(sub.choices)


def test_build_parser_registers_every_command(monkeypatch) -> None:
    """Fails when the command tree can only be built by running `main`, when a command is
    missing from it or out of order, or when building it reads the stored sign-in."""
    from server.cli.login import SDK_COMMANDS

    def read() -> dict[str, Any]:
        raise AssertionError("building the parser read the credentials file")

    monkeypatch.setattr("loom.credentials._read", read)
    parser = cli.build_parser()
    commands = _commands(parser)
    assert list(commands) == list(cli.COMMANDS) and set(commands) == set(SDK_COMMANDS)
    assert (parser.prog, commands["call"].prog) == ("loom", "loom call")
    assert _commands(cli.build_parser("python -m loom"))["call"].prog == "python -m loom call"


def test_a_family_command_returns_its_modules_exit_code(monkeypatch) -> None:
    """Fails when a family's exit code is dropped, when a family is run by a branch of its
    own beside the table, or when a command with no `--server` reads the stored sign-in
    for one."""
    assert [name for name, _ in cli.FAMILIES] == list(cli.COMMANDS[7:])
    ran: list[tuple[str, str | None]] = []

    def run(args: argparse.Namespace, base_url: str | None) -> int:
        ran.append((args.cmd, base_url))
        return 7

    monkeypatch.setattr("loom.cli_namespace.run", run)
    assert cli.main(["namespace", "list", "--server", "http://loom.test/"]) == 7
    assert ran == [("namespace", "http://loom.test")]

    def signed_in(profile: str | None = None) -> str | None:
        raise AssertionError("a command with no --server read the stored sign-in")

    monkeypatch.setattr("loom.credentials.signed_in_server", signed_in)
    assert cli._server(argparse.Namespace()) is None


def test_call_help_without_an_operation_prints_the_commands_help_and_sends_nothing(
    wire, capsys
) -> None:
    """Fails when the help of `loom call` exits the process, goes to standard error, or
    sends a request when no op is named."""
    for argv in (
        ["call", "--help"],
        ["call", "-h"],
        ["call", "/v1/me/service_accounts", "--help"],
        ["call", "--list", "--help"],
    ):
        assert cli.main(argv) == 0
        printed = capsys.readouterr()
        assert printed.out.startswith("usage: ") and "--list" in printed.out
        # The help text wraps at the terminal's width.
        assert "with an op name its reference" in " ".join(printed.out.split())
        assert printed.err == ""
    assert wire.seen == []


def test_op_help_prints_the_servers_reference_across_two_reads(wire, capsys) -> None:
    """Fails when `--help` beside an op prints the command's help, when a cut reference
    is not read on from its next offset, when something is printed between two reads, or
    when the identity options, the run label or a request id line reach the read."""
    wire.request_id = "srv-7f3a"
    wire.queue = [
        (200, _served("## `memory.search`\n\nfirst,", truncated=True, next_offset=16000)),
        (200, _served(" second\n")),
    ]
    options = ["--org", "acme", "--namespace", "docs", "--run-id", "r1", "--show-request-id"]
    assert cli.main(["call", "memory.search", "--help", *options]) == 0
    printed = capsys.readouterr()
    assert printed.out == "## `memory.search`\n\nfirst, second\n" and printed.err == ""
    assert [(method, path) for method, path, _ in wire.seen] == [("POST", "/v1/help.get")] * 2
    first, second = (body for _, _, body in wire.seen)
    assert (first["path"], first["anchor"]) == ("reference/operations/memory.md", "memorysearch")
    assert "offset" not in first and second == {**first, "offset": 16000}
    assert first["org"] == "" and "namespace" not in first
    assert not any("x-loom-run-id" in headers for headers in wire.headers)
    assert cli._reference("knowledge.source.sync_now") == (
        "reference/operations/knowledge.md",
        "knowledgesourcesync_now",
    )


def test_op_help_stops_after_five_reads_and_says_where_the_rest_is(wire, capsys) -> None:
    """Fails when a reference that is always cut is read without end, when the texts read
    are dropped, when the line does not name the offset the rest starts at, or when a cut
    answer that names no later offset is read again."""
    wire.queue = [
        (200, _served(f"part {n}, ", truncated=True, next_offset=16000 * n)) for n in range(1, 7)
    ]
    assert cli.main(["call", "memory.search", "--help"]) == 0
    printed = capsys.readouterr()
    assert printed.out == "part 1, part 2, part 3, part 4, part 5, \n"
    assert [body.get("offset", 0) for _, _, body in wire.seen] == [0, 16000, 32000, 48000, 64000]
    assert printed.err == (
        "loom call: the reference for memory.search is longer than five reads; the rest "
        "starts at offset 80000 (loom call help.get path=reference/operations/memory.md "
        "anchor=memorysearch offset:=80000)\n"
    )
    wire.seen.clear()
    wire.queue = [(200, _served("whole\n", truncated=True, next_offset=0))]
    assert cli.main(["call", "memory.search", "--help"]) == 0
    assert capsys.readouterr() == ("whole\n", "") and len(wire.seen) == 1


def test_the_call_that_reads_the_rest_of_a_reference_carries_the_session_options(
    wire, capsys
) -> None:
    """Fails when the `loom call help.get` a cut reference names leaves out the `--org`
    and `--server` the run was given: copied, it reads on the default server, in the
    default org. `help.get` is an op call, so it sends the org."""
    wire.queue = [
        (200, _served(f"part {n}, ", truncated=True, next_offset=16000 * n)) for n in range(1, 7)
    ]
    given = ["--org", "acme", "--server", "https://loom.example"]
    assert cli.main(["call", "memory.search", "--help", *given]) == 0
    line = capsys.readouterr().err.strip().rpartition("(")[2].removesuffix(")")
    assert session_of(line) == ("acme", "https://loom.example", None)
    rest = parsed(line)
    assert rest.target == "help.get" and rest.body == {
        "path": "reference/operations/memory.md",
        "anchor": "memorysearch",
        "offset": 80000,
    }


def test_the_five_read_note_is_written_after_the_reference(wire, monkeypatch) -> None:
    """Fails when the note on standard error is written while the reference still waits
    in standard output's buffer: with both streams on one pipe the note would come
    first."""
    written: list[str] = []

    class Buffered(io.StringIO):
        """Standard output as a pipe buffers it: its text is written when flushed."""

        def flush(self) -> None:
            written.append(self.getvalue())
            self.seek(0)
            self.truncate()

    class Unbuffered(io.StringIO):
        def write(self, text: str) -> int:
            written.append(text)
            return len(text)

    out = Buffered()
    monkeypatch.setattr("sys.stdout", out)
    monkeypatch.setattr("sys.stderr", Unbuffered())
    wire.queue = [
        (200, _served(f"part {n}, ", truncated=True, next_offset=16000 * n)) for n in range(1, 6)
    ]
    assert cli.main(["call", "memory.search", "--help"]) == 0
    out.flush()
    order = "".join(written)
    assert order.index("part 5, \n") < order.index("loom call: the reference for memory.search")


def test_op_help_reads_no_field_and_no_file(wire, capsys, monkeypatch) -> None:
    """Fails when `--help` types a field, opens the file a field names, checks `--data` or
    reads standard input before it prints the reference."""

    class Unread:
        def read(self) -> str:
            raise AssertionError("--help read standard input")

    monkeypatch.setattr("sys.stdin", Unread())
    wire.body = _served("## `memory.set`\n")
    for argv in (
        ["call", "memory.set", "value=@/no/such/file", "--help"],
        ["call", "memory.set", "--help", "value=@/no/such/file"],
        ["call", "memory.set", "--data", "[1]", "--help"],
        ["call", "memory.set", "--data", "-", "value=@-", "top_k=five", "--help"],
    ):
        assert cli.main(argv) == 0
        assert capsys.readouterr() == ("## `memory.set`\n", "")
    assert all(set(body) <= {*ANY_OP_KEYS, "path", "anchor"} for _, _, body in wire.seen)


@pytest.mark.parametrize(
    ("answers", "why"),
    [
        ([(401, {"detail": {"code": "AUTH_INVALID", "message": "sign in"}})], "AUTH_INVALID"),
        ([(503, {"detail": {"code": "BACKEND_UNAVAILABLE", "message": "down"}})], "down"),
        ([(429, {"detail": {"code": "RATE_LIMITED", "message": "slow down"}})], "RATE_LIMITED"),
        ([(200, {"available": False, "found": False})], "this server ships no documentation"),
        ([(200, {"available": True, "found": False})], "it has no section for memory.set"),
        (
            [(200, _served("PARTIAL", truncated=True, next_offset=16000)), (403, REFUSED)],
            "[AUTH_INSUFFICIENT] nope",
        ),
    ],
    ids=[
        "refused",
        "unavailable",
        "rate limited",
        "no documentation",
        "no section",
        "second read refused",
    ],
)
def test_op_help_falls_back_to_the_installed_table(
    wire, capsys, answers: list[tuple[int, Any]], why: str
) -> None:
    """Fails when a server that cannot serve the reference leaves `--help` with nothing or
    with exit 1, when a failed read is sent again, when the table printed lacks a field,
    its form, its choices or the op's role, or when part of a server text is printed."""
    wire.queue = list(answers)
    assert cli.main(["call", "memory.set", "--help"]) == 0
    printed = capsys.readouterr()
    assert len(wire.seen) == len(answers) and "PARTIAL" not in printed.out
    lines = printed.out.splitlines()
    assert lines[:3] == ["memory.set", "POST /v1/memory.set (role writer, idempotent)", ""]
    fields = {line.split()[0]: line for line in lines[3:]}
    assert list(fields) == list(ops.MemorySetBody.__annotations__)
    assert "required" in fields["memory_key"].split() and "required" in fields["value"].split()
    assert "=text ..." in fields["tags"] and "required" not in fields["tags"]
    assert fields["citations"].split()[1] == ":=json"
    assert fields["on_expire"].endswith("one of: '', tombstone, demote, anonymize")
    assert all(line == line.rstrip() for line in lines)
    assert printed.err.count("\n") == 1 and why in printed.err
    assert printed.err.startswith("loom call: the server's reference for memory.set could not")
    assert printed.err.endswith("); this is the installed SDK's table\n")


def test_op_help_names_role_and_audit_and_escapes_a_refusals_text(
    wire, capsys, monkeypatch
) -> None:
    """Fails when the installed table leaves out that an op is audited or names a read as
    a write, when a control character of a refusal's message reaches the terminal, or when
    an op whose body declares no field prints more than its two lines."""
    wire.status = 403
    wire.body = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "no \x1b[31mred"}}
    assert cli.main(["call", "grants.approve", "--help"]) == 0
    printed = capsys.readouterr()
    assert printed.out.splitlines()[1] == (
        "POST /v1/grants.approve (role admin, idempotent, audited)"
    )
    assert printed.err == _unread("grants.approve", "[AUTH_INSUFFICIENT] no \\x1b[31mred")
    monkeypatch.setattr(ops, "FreeKeysBody", dict[str, int], raising=False)
    spec = dataclasses.replace(ops.OPS["memory.get"], name="free.keys", body="FreeKeysBody")
    monkeypatch.setitem(ops.OPS, "free.keys", spec)
    assert cli._offline_help("free.keys") == "free.keys\nPOST /v1/free.keys (role viewer, read)"


def test_op_help_for_a_name_no_table_knows(wire, capsys) -> None:
    """Fails when `--help` for a name neither the server nor the SDK knows exits 0, when
    it claims the server does not know a name the server was never asked for, or when an
    op only the server documents gets no reference."""
    unknown = (
        "loom call: unknown operation 'memory.nosuch': `loom call --list` lists the "
        "server's operations; one this SDK lacks is called by its route, "
        "`loom call /v1/memory.nosuch`, which fills in and types nothing\n"
    )
    help_for = ["call", "memory.nosuch", "--help"]
    wire.body = {"available": True, "found": False}
    assert cli.main(help_for) == 2
    assert capsys.readouterr() == ("", unknown)
    wire.status, wire.body = 403, REFUSED
    assert cli.main(help_for) == 2
    unread = _unread("memory.nosuch", "[AUTH_INSUFFICIENT] nope", "")
    assert capsys.readouterr() == ("", unread + unknown)
    wire.status, wire.body = 200, {"available": False, "found": False}
    assert cli.main(help_for) == 2
    unread = _unread("memory.nosuch", "this server ships no documentation", "")
    assert capsys.readouterr() == ("", unread + unknown)
    wire.body = _served("## `memory.nosuch`\n\nA newer op.\n")
    assert cli.main(help_for) == 0
    assert capsys.readouterr() == ("## `memory.nosuch`\n\nA newer op.\n", "")
    assert wire.seen[-1][2]["anchor"] == "memorynosuch"
    # The same line as a call of the name prints.
    assert cli.main(["call", "memory.nosuch"]) == 2
    assert capsys.readouterr() == ("", unknown)


def test_op_help_for_an_unknown_name_names_its_commands_with_the_server_options(
    wire, capsys
) -> None:
    """Fails when the `loom call --list` or the route that `--help` for an unknown name
    prints leaves out the `--server` and `--profile` the run was given, or carries its
    `--org`. The profile holds no session, so the line is printed after a read that
    failed before any request."""
    assert cli.main(["call", "memory.nosuch", "--help", *_GIVEN]) == 2
    out, err = capsys.readouterr()
    _, listing, _, route, _ = err.splitlines()[-1].split("`")
    assert out == "" and wire.seen == []
    assert session_of(listing) == _SERVER_GIVEN and parsed(listing).list
    assert session_of(route) == _SERVER_GIVEN and parsed(route).target == "/v1/memory.nosuch"


def test_list_prints_the_servers_operations_and_marks_what_this_sdk_lacks(wire, capsys) -> None:
    """Fails when `--list` prints the installed table while the server answers, when the
    rows keep the server's order or its upper-case role, when an op this SDK lacks is
    left out or unmarked, or when an op the server did not list is printed."""
    wire.body = [
        {"name": "memory.search", "required_role": "VIEWER", "idempotent": True},
        {"name": "zeta.newer", "required_role": "ADMIN"},
        {"name": "grants.approve", "required_role": "ADMIN"},
    ]
    assert cli.main(["call", "--list"]) == 0
    printed = capsys.readouterr()
    assert printed.out.splitlines() == [
        f"{'grants.approve':<40} admin",
        f"{'memory.search':<40} viewer",
        f"{'zeta.newer':<40} admin  not in this SDK: call it as /v1/zeta.newer",
    ]
    assert wire.seen == [("GET", "/v1/operations", None)] and printed.err == ""
    # An element that is no object or names no text is no row; a row with no text role
    # prints its name alone.
    wire.body = ["memory.set", {"name": 5}, {"required_role": "ADMIN"}, {"name": "memory.get"}]
    assert cli.main(["call", "--list"]) == 0
    assert capsys.readouterr() == ("memory.get\n", "")


def test_list_filters_by_prefix(wire, capsys) -> None:
    """Fails when a word beside `--list` is ignored, when its place on the line matters,
    when a prefix that matches nothing prints a table or fails, or when a field or
    `--data` beside `--list` is dropped in silence."""
    names = ("memory.search", "grants.list", "memory.get")
    served = [{"name": name, "required_role": "VIEWER"} for name in names]
    for argv in (["call", "--list", "memory."], ["call", "memory.", "--list"]):
        wire.body = served
        assert cli.main(argv) == 0
        printed = capsys.readouterr()
        assert [line.split()[0] for line in printed.out.splitlines()] == [
            "memory.get",
            "memory.search",
        ]
        assert printed.err == ""
        wire.body = {}
        assert cli.main(argv) == 0
        printed = capsys.readouterr()
        assert [line.split()[0] for line in printed.out.splitlines()] == sorted(
            name for name in ops.OPS if name.startswith("memory.")
        )
        assert printed.err == _unlisted(NO_OPERATION)
    # A lone token after --list is the prefix, and a prefix that matches nothing is no
    # failure.
    no_match = "loom call: no operation starts with 'x=1'\n"
    wire.body = served
    assert cli.main(["call", "--list", "x=1"]) == 0
    assert capsys.readouterr() == ("", no_match)
    wire.body = {}
    assert cli.main(["call", "--list", "x=1"]) == 0
    assert capsys.readouterr() == ("", _unlisted(NO_OPERATION) + no_match)
    wire.seen.clear()
    for argv in (
        ["call", "--list", "memory.", "x=1"],
        ["call", "memory.", "--list", "x=1"],
        ["call", "--list", "--data", "{}"],
    ):
        with pytest.raises(SystemExit) as e:
            cli.main(argv)
        assert e.value.code == 2
        assert "--list takes one optional PREFIX and no field" in capsys.readouterr().err
    assert wire.seen == []


@pytest.mark.parametrize(
    ("status", "body", "why"),
    [
        (403, REFUSED, "[AUTH_INSUFFICIENT] nope"),
        (
            429,
            {"detail": {"code": "RATE_LIMITED", "message": "slow down"}},
            "[RATE_LIMITED] slow down",
        ),
        (200, b"<html>Sign in</html>", "the answer is not JSON"),
        (200, {"ops": []}, NO_OPERATION),
        (200, [], NO_OPERATION),
        (200, ["memory.set", {"name": 5}, {"required_role": "ADMIN"}], NO_OPERATION),
    ],
    ids=["refused", "rate limited", "not JSON", "an object", "an empty list", "no text name"],
)
def test_list_falls_back_to_the_installed_table_with_one_line(
    wire, capsys, status: int, body: Any, why: str
) -> None:
    """Fails when a server that cannot be read leaves `--list` with nothing or with exit
    1, when a failed read is sent again, when the installed table is printed without
    saying so, when it lacks an op or its role, or when a page that is not JSON is
    reported in the JSON decoder's words."""
    wire.status, wire.body = status, body
    assert cli.main(["call", "--list"]) == 0
    printed = capsys.readouterr()
    lines = printed.out.splitlines()
    assert [line.split()[0] for line in lines] == sorted(ops.OPS)
    assert any(line.split() == ["grants.approve", "admin"] for line in lines), lines[:5]
    assert "not in this SDK" not in printed.out
    assert printed.err == _unlisted(why) and len(wire.seen) == 1


_SHOW = ["loom", "tasks", "show", "t-1", "--namespace", "team"]


def _run(**given: str) -> argparse.Namespace:
    """The arguments of a run given these session options and no other."""
    return argparse.Namespace(**{"org": None, "server": None, "profile": None, **given})


def test_a_printed_command_parses_back_to_the_words_given() -> None:
    """Fails when a word holding a space, a single quote, `$` or a backtick reaches the
    next run as other words than the ones printed."""
    words = ["loom", "docs", "confirm", "knowledge:docs/it's here.md"]
    words += ["--section", "Roll `back` for $5", "--seen", "abc1234", "--note", "still true"]
    session = cli_output.session_words(_run(org="acme", server="https://loom.example"))
    for line in (
        cli_output.shell_command(words, session),
        cli_output.printed_command(words, session),
    ):
        assert shlex.split(line) == [*words, "--org", "acme", "--server", "https://loom.example"]
        assert session_of(line) == ("acme", "https://loom.example", None)
        assert parsed(line).section == "Roll `back` for $5"
    assert cli_output.session_tail(session) == " --org acme --server https://loom.example"


def test_a_session_value_that_begins_with_a_dash_is_one_word() -> None:
    """Fails when `--org -x` is printed as two words: the parser reads `-x` as an option
    and refuses the printed command."""
    session = cli_output.session_words(_run(org="-x"))
    assert session == ["--org=-x"]
    assert cli_output.option("--agent", "-a") == ["--agent=-a"]
    assert cli_output.option("--agent", "a") == ["--agent", "a"]
    line = cli_output.printed_command(_SHOW, session)
    assert line == "loom tasks show t-1 --namespace team --org=-x"
    assert session_of(line) == ("-x", None, None)
    assert cli_output.session_tail(session) == " --org=-x"


def test_session_words_repeat_only_the_options_given() -> None:
    """Fails when a run given no session option prints one, when an option given is left
    out or printed out of order, or when `org=` does not stand in place of the run's
    own."""
    assert cli_output.session_words(_run()) == []
    assert cli_output.session_words(argparse.Namespace()) == []
    assert cli_output.session_tail([]) == ""
    assert cli_output.session_words(_run(org="acme")) == ["--org", "acme"]
    assert cli_output.session_words(_run(server="https://l.example")) == [
        "--server",
        "https://l.example",
    ]
    assert cli_output.session_words(_run(profile="work")) == ["--profile", "work"]
    every = _run(profile="my work", server="https://l.example", org="acme")
    words = ["--org", "acme", "--server", "https://l.example", "--profile", "my work"]
    assert cli_output.session_words(every) == words
    assert (
        cli_output.session_tail(words)
        == " --org acme --server https://l.example --profile 'my work'"
    )
    line = cli_output.printed_command(_SHOW, words)
    assert session_of(line) == ("acme", "https://l.example", "my work")
    assert cli_output.session_words(every, org="other")[:2] == ["--org", "other"]
    assert cli_output.session_words(_run(), org="other") == ["--org", "other"]


def test_server_words_leave_the_org_out() -> None:
    """Fails when the options of a printed `loom login`, where `--org` selects a cell, or
    of a printed route, which sends no org, hold the run's `--org` or lose its
    `--server` or `--profile`; or when a run given neither prints one."""
    every = _run(org="acme", server="https://l.example", profile="work")
    assert cli_output.server_words(every) == ["--server", "https://l.example", "--profile", "work"]
    assert cli_output.server_words(_run(org="acme")) == []
    assert cli_output.server_words(_run()) == []
    assert cli_output.server_words(argparse.Namespace()) == []
    login = cli_output.printed_command(["loom", "login"], cli_output.server_words(every))
    assert session_of(login) == (None, "https://l.example", "work")


def test_login_words_name_the_server_of_the_profiles_session(tmp_path, monkeypatch) -> None:
    """Fails when the options of a printed `loom login`, for a run given `--profile` and
    no `--server`, leave out the server that profile's session is for or show its
    `user:password@` or query; when a run given neither option, with `LOOM_BASE_URL`
    unset, leaves out the server of the default profile's session, or names the profile;
    when a run that read its server from `LOOM_BASE_URL`, or a profile that holds no
    session, prints a server of a stored session; when a run's own `--server` is
    replaced; or when the run's `--org` is printed."""
    stored = {
        "default": "https://first.loom.example",
        "work": "https://staging.loom.example",
        "held": "https://ci:s3cret@staging.loom.example/base?k=v",
        "odd": "https://staging.loom.example/@team",
    }
    profiles = {name: {"server": server, "access_token": "t"} for name, server in stored.items()}
    (tmp_path / "credentials").write_text(json.dumps({"profiles": profiles}))

    def words(**given: str) -> list[str]:
        return cli_output.login_words(_run(**given))

    staging = "https://staging.loom.example"
    assert words(profile="work", org="acme") == ["--server", staging, "--profile", "work"]
    assert words(profile="held") == ["--server", f"{staging}/base", "--profile", "held"]
    assert words(profile="odd") == [*_WORD, "--profile", "odd"]
    assert words(profile="new", org="acme") == ["--profile", "new"]
    given = ["--server", "https://l.example", "--profile", "work"]
    assert words(profile="work", server="https://l.example", org="acme") == given
    assert words(server="https://l.example") == given[:2]
    login = cli_output.printed_command(["loom", "login"], words(profile="work"))
    assert session_of(login) == (None, staging, "work")

    def neither() -> list[str]:
        assert words() == words(org="acme") == cli_output.login_words(argparse.Namespace())
        return words()

    # A run given neither asked the server of the default profile's session, and the
    # `loom login` it names reads `LOOM_PROFILE` as that run did.
    assert neither() == ["--server", "https://first.loom.example"]
    for profile, shown in (("held", f"{staging}/base"), ("odd", _WORD[1]), ("new", None)):
        monkeypatch.setenv("LOOM_PROFILE", profile)
        assert neither() == (["--server", shown] if shown else []), profile
    monkeypatch.delenv("LOOM_PROFILE")
    # `loom login` signs in at `LOOM_BASE_URL`, as the run that read it did.
    monkeypatch.setenv("LOOM_BASE_URL", "https://other.loom.example")
    assert neither() == []
    assert words(profile="work", org="acme") == ["--server", staging, "--profile", "work"]


# Addresses that hold an `@` the URL parser does not read as the end of a
# `user:password@`: the printer shows none of them.
_AT_LEFT = (
    "https://ab/cd+ef==@loom.example",
    "https://ci:8443/s3cret@loom.example",
    "https://ci?s3cret@loom.example",
    "https://ci#s3cret@loom.example",
    "https://loom.example/@team",
)
_WORD = ["--server", cli_output.SERVER_PLACEHOLDER]


def test_a_printed_command_never_shows_url_userinfo() -> None:
    """Fails when the `--server` a printed command repeats holds a `user:password@`, a
    query or a fragment; when an address that holds `@` after its userinfo is cut, or a
    value the client cannot reach that holds `@`, `?` or `#`, prints anything but the
    placeholder; when the option is left out; when a value that does not parse raises;
    or when an address that holds none of the three is changed."""

    def words(server: str) -> list[str]:
        return cli_output.session_words(_run(server=server))

    for held, shown in (
        ("https://ci:s3cret@loom.example", "https://loom.example"),
        ("https://ci:s3cret@loom.example:8443/base", "https://loom.example:8443/base"),
        ("https://ci@loom.example", "https://loom.example"),
        ("https://:s3cret@loom.example", "https://loom.example"),
        ("https://ci:s3cret@[::1]:7777", "https://[::1]:7777"),
        ("https://loom.example/?token=abc", "https://loom.example/"),
        ("https://loom.example/#token=abc", "https://loom.example/"),
        ("https://loom.example/base?x=1", "https://loom.example/base"),
        ("https://ci:s3cret@loom.example/base/?x=1#y", "https://loom.example/base/"),
    ):
        assert words(held) == ["--server", shown], held
    assert cli_output.SERVER_PLACEHOLDER == "<server-url>"
    unreachable = ("https://a:b@host:port", "ci:s3cret@loom.example", "ftp://a:b@host")
    for hidden in (*_AT_LEFT, *unreachable, "loom.example/?token=abc", "loom.example#abc"):
        assert words(hidden) == _WORD, hidden
        assert cli_output.server_words(_run(server=hidden, org="acme")) == _WORD, hidden
    for as_given in ("http://[::1]:7777", "https://loom.example/", "https://Loom.example:443/a b"):
        assert words(as_given) == ["--server", as_given]
    # A value the client refuses and that holds none of the three is the person's typo.
    assert words("loom.example") == ["--server", "loom.example"]
    held = _run(org="acme", server="https://ci:s3cret@loom.example", profile="work")
    assert cli_output.server_words(held) == [
        "--server",
        "https://loom.example",
        "--profile",
        "work",
    ]
    line = cli_output.printed_command(_SHOW, cli_output.session_words(held))
    assert session_of(line) == ("acme", "https://loom.example", "work") and "s3cret" not in line
    # The word is one shell word in a terminal line, in the exact text of a `--json`
    # field and at the end of a line built on the program as run.
    for printer in (cli_output.printed_command, cli_output.shell_command):
        assert printer(_SHOW, _WORD) == f"{shlex.join(_SHOW)} --server '<server-url>'"
    assert cli_output.session_tail(_WORD) == " --server '<server-url>'"


@pytest.mark.parametrize("server", _AT_LEFT)
def test_a_hint_never_prints_an_address_it_cannot_show(server: str, wire, capsys) -> None:
    """Fails when a hint printed before any request shows a byte of an address whose `@`
    the URL parser does not read as the end of a `user:password@`, or leaves `--server`
    out: the copied command then reaches the default server."""
    listing = "loom call --list --server '<server-url>' --profile work"
    assert cli.main(["call", "--server", server, "--profile", "work"]) == 2
    printed = capsys.readouterr()
    assert printed.out == ""
    assert printed.err == f"loom call: name an op or a /path (`{listing}` lists the ops)\n"
    assert session_of(listing) == (None, cli_output.SERVER_PLACEHOLDER, "work")
    with pytest.raises(SystemExit):
        cli.main(["call", "memory.search", "qurey=x", "--org", "acme", "--server", server])
    refused = capsys.readouterr()
    route = refused.err.strip().partition("types nothing: ")[2]
    assert route == "loom call /v1/memory.search --server '<server-url>'"
    # The whole of the output, the refusal's own words before the route included.
    held = server.partition("@")[0].removeprefix("https://")
    assert refused.out == "" and server not in refused.err and held not in refused.err
    assert wire.seen == []


def test_the_placeholder_address_sends_no_request(wire, capsys, monkeypatch) -> None:
    """Fails when a command given the placeholder in place of a server address sends a
    request or reaches the default server: `loom call` and `loom login` exit 1 with the
    client's refusal, and `loom call --list` prints the installed table."""

    def no_network(*_args: Any, **_kwargs: Any) -> None:
        raise AssertionError("a request was sent")

    monkeypatch.setattr("socket.getaddrinfo", no_network)
    monkeypatch.setattr("socket.socket.connect", no_network)
    monkeypatch.setenv("LOOM_BASE_URL", "https://loom.example")
    given = ["--server", cli_output.SERVER_PLACEHOLDER]
    refusal = "loom call: Transport: base_url must be an http(s) URL with a host\n"
    for words in (["memory.search", "query=x"], ["/v1/memory.search"]):
        assert cli.main(["call", *words, *given]) == 1
        assert capsys.readouterr() == ("", refusal)
    assert cli.main(["call", "--list", *given]) == 0
    assert "this is the installed SDK's table" in capsys.readouterr().err
    for more in ([], ["--profile", "work"]):
        assert cli.main(["login", *given, *more]) == 1
        out, err = capsys.readouterr()
        assert out == "" and err.startswith("loom login: cannot reach <server-url>: ")
    assert wire.seen == []


def test_shell_command_keeps_a_line_feed_and_printed_command_escapes_it() -> None:
    """Fails when the exact text loses a line feed of a caller's word, or when the
    terminal line prints one: a stored key could then start a second line."""
    words = ["loom", "skill", "reject", "team/x", "--revision", "2", "--note", "one\ntwo\x1b[2J"]
    exact = cli_output.shell_command(words, [])
    assert exact == "loom skill reject team/x --revision 2 --note 'one\ntwo\x1b[2J'"
    assert shlex.split(exact) == words
    shown = cli_output.printed_command(words, [])
    assert shown == "loom skill reject team/x --revision 2 --note 'one\\ntwo\\x1b[2J'"
    assert "\n" not in shown and shown.isprintable()
    assert cli_output.session_tail(["--profile", "a\nb"]) == " --profile 'a\\nb'"


def test_typed_command_keeps_the_words_given_and_escapes_the_answers() -> None:
    """Fails when a word the run was given, or a session option, that holds a character
    which is not printable (a no-break space, an ideographic space, a tab) is printed as
    its escape: the shell passes the escape as its own characters to the next run. Fails
    too when a word of the answer is printed as sent."""
    words = ["loom", "holds", "place", "--reason", "Affaire 2026 : Dupont", "--source", "a\tb"]
    session = ["--profile", "my　work"]
    line = cli_output.typed_command(words, session, ["--cursor", "a b\n\x1b[2J"])
    assert line == (
        "loom holds place --reason 'Affaire 2026 : Dupont' --source 'a\tb' "
        "--profile 'my　work' --cursor 'a\\xa0b\\n\\x1b[2J'"
    )
    assert shlex.split(line) == [*words, *session, "--cursor", "a\\xa0b\\n\\x1b[2J"]
    assert cli_output.typed_command(words, session) == cli_output.shell_command(words, session)
    assert cli_output.typed_command(_SHOW, []) == shlex.join(_SHOW)


def test_the_words_after_the_options_stay_after_them() -> None:
    """Fails when a key that begins with `-` is printed before the session options: the
    parser reads it as an option, and after `--` every later word is a key."""
    words = ["loom", "stewardship", "show", "--kind", "memory", "--namespace", "team"]
    session = cli_output.session_words(_run(org="acme", profile="work"))
    line = cli_output.printed_command(words, session, ["--", "-key"])
    assert line == (
        "loom stewardship show --kind memory --namespace team --org acme --profile work -- -key"
    )
    assert shlex.split(line)[-2:] == ["--", "-key"]
    assert cli_output.shell_command(words, session, ["--", "-key"]) == line


def _server_commands() -> set[str]:
    from server.cli import app
    from server.cli.login import add_login_parsers

    parser = argparse.ArgumentParser(prog="loom")
    sub = parser.add_subparsers(dest="cmd")
    for add in app._SUBCOMMAND_BUILDERS:
        if add is not add_login_parsers:
            add(sub)
    return set(sub.choices)


@pytest.mark.parametrize(
    ("added", "shadowed"),
    [((), set()), (("knowledge",), {"knowledge"})],
    ids=["the installed table", "a server command's name added"],
)
def test_no_sdk_command_shadows_a_server_command(
    added: tuple[str, ...], shadowed: set[str]
) -> None:
    """The server's `loom` hands a command named in SDK_COMMANDS to the SDK before it
    builds its own parser: a server command of the same name would never run. The second
    case adds a server command's name, which the check must find."""
    from server.cli.login import SDK_COMMANDS

    server_commands = _server_commands()
    assert server_commands and server_commands & {*SDK_COMMANDS, *added} == shadowed
    assert {name for name, _ in cli.FAMILIES} <= set(SDK_COMMANDS)
