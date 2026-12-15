"""When the SDK's `loom` commands declare session protection: the rule's table, the
capsule a declaring command holds and removes, the hint an undeclared call prints, and
that every command's agent takes the options. Then what every command of the SDK's CLI
holds to: one that chooses between text and JSON prints the server's notes."""

from __future__ import annotations

import argparse
import ast
import io
import re
import stat
import sys
import tempfile
from pathlib import Path
from typing import Any

import httpx
import loom
import pytest
from loom import cli, cli_declaration
from loom.cli_declaration import WITHHELD_HINT
from loom.session_protection import SessionProtection, SessionProtectionUnavailable
from loom.transport import Transport

from server.cli import _client
from tests.unit.cli_declaration_cases import CASES, HINT

HEADER = "X-Loom-Session-Protection"
VARIABLES = (
    "LOOM_SESSION_PROTECTION",
    "LOOM_CLIENT_ID",
    "LOOM_WORKLOAD_TOKEN",
    "LOOM_WORKLOAD_TOKEN_FILE",
)
SCOPE = ["--org", "acme", "--namespace", "docs"]
GET = ["call", "memory.get", "memory_key=k", *SCOPE]
ACCOUNTS = ["call", "knowledge.source.worker_accounts", *SCOPE]
REFUSAL = {"detail": {"code": "SESSION_PROTECTION_REQUIRED", "message": "not declared"}}
NO_STATE = (
    "This call declared no session protection: its state could not be created on this machine."
)


class Stream(io.StringIO):
    """A text stream that answers `isatty()` as told."""

    def __init__(self, terminal: bool) -> None:
        super().__init__()
        self.terminal = terminal

    def isatty(self) -> bool:
        return self.terminal


class Server:
    """Every request a command sends, each answered `status` with `body` (or with `page`,
    an HTML body, when set), and what the temporary directory held while the request was
    served."""

    def __init__(self, scratch: Path) -> None:
        self.status, self.body = 200, {"ok": True}
        self.page = b""
        self.scratch = scratch
        self.requests: list[httpx.Request] = []
        self.held: list[list[Path]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        self.held.append(sorted(self.scratch.iterdir()))
        if self.page:
            return httpx.Response(
                self.status, content=self.page, headers={"content-type": "text/html"}
            )
        return httpx.Response(self.status, json=self.body)


@pytest.fixture
def scratch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The directory `tempfile` creates in, empty, so a capsule left behind shows."""
    directory = tmp_path / "scratch"
    directory.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(directory))
    return directory


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, scratch: Path) -> Server:
    """A scripted server behind every transport, reached with a static token."""
    for name in ("LOOM_BASE_URL", "LOOM_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LOOM_API_KEY", "k")
    monkeypatch.setattr("loom.credentials.CREDENTIALS_FILE", tmp_path / "credentials")
    monkeypatch.setattr("loom.transport.TOKEN_FILE", tmp_path / "token")
    fake = Server(scratch)
    real = httpx.AsyncClient

    def client(*args: Any, **kw: Any) -> httpx.AsyncClient:
        kw["transport"] = httpx.MockTransport(fake)
        kw.pop("http2", None)
        return real(*args, **kw)

    monkeypatch.setattr("loom.transport.httpx.AsyncClient", client)
    return fake


def _streams(
    monkeypatch: pytest.MonkeyPatch, out: bool, err: bool = False, env: dict[str, str] | None = None
) -> Stream:
    """Standard output and error replaced, each a terminal or not, and only `env` of the
    variables a declaration reads; answers standard error."""
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name, value in (env or {}).items():
        monkeypatch.setenv(name, value)
    stderr = Stream(err)
    monkeypatch.setattr(sys, "stdout", Stream(out))
    monkeypatch.setattr(sys, "stderr", stderr)
    return stderr


@pytest.mark.parametrize(
    ("out", "err", "env", "expected"), [case[1:] for case in CASES], ids=[c[0] for c in CASES]
)
def test_loom_call_follows_the_table(
    monkeypatch: pytest.MonkeyPatch,
    server: Server,
    out: bool,
    err: bool,
    env: dict[str, str],
    expected: bool,
) -> None:
    """Fails when the request `loom call` sends carries the declaration in a row that
    does not declare (a piped call, a workload agent, a value other than `v1`), or lacks
    it in a row that does."""
    _streams(monkeypatch, out, err, env)
    assert cli.main(GET) == 0
    assert [request.headers.get(HEADER) for request in server.requests] == [
        "v1" if expected else None
    ]


def test_the_two_parts_of_the_cli_share_one_rule_and_one_hint() -> None:
    """Fails when the SDK's copy of the rule or of the hint drifts from the server
    package's: one `loom` binary would then declare for some commands and not others."""
    for name, out, _err, env, expected in CASES:
        ours = cli_declaration.declares(env, Stream(out))
        theirs = _client.declares(env, Stream(out))
        assert ours is theirs is expected, name
    assert cli_declaration.declares({}, object()) is False  # type: ignore[arg-type]
    assert cli_declaration.HINT == _client.UNDECLARED_HINT == HINT


@pytest.mark.parametrize("status", [200, 403])
def test_the_capsule_directory_is_removed_at_exit(
    monkeypatch: pytest.MonkeyPatch, server: Server, scratch: Path, status: int
) -> None:
    """Fails when a declaring command holds no private capsule while it runs, or leaves
    its directory behind, after an answer or after a refusal."""
    if status == 403:
        server.status = status
        server.body = {"detail": {"code": "AUTH_INSUFFICIENT", "message": "no"}}
    _streams(monkeypatch, out=True)
    assert cli.main(GET) == (0 if status == 200 else 1)
    (directory,) = server.held[0]
    assert server.requests[0].headers[HEADER] == "v1"
    assert directory.name.startswith("loom-session-protection-")
    assert list(scratch.iterdir()) == []
    assert cli_declaration.agent_options() == {}


def test_the_capsule_is_private_and_goes_with_a_command_that_raises(
    monkeypatch: pytest.MonkeyPatch, scratch: Path
) -> None:
    """Fails when the capsule's directory is readable by another user, or stays after a
    command that ends in an exception `run` does not catch."""
    monkeypatch.setenv("LOOM_SESSION_PROTECTION", "v1")
    with pytest.raises(KeyboardInterrupt), cli_declaration.scope():
        options = cli_declaration.agent_options()
        capsule = options["session_protection"]
        assert options == {"session_protection": capsule, "declare_session_protection": True}
        assert not capsule.protected
        (directory,) = scratch.iterdir()
        assert capsule.base == directory
        assert stat.S_IMODE(directory.stat().st_mode) == 0o700
        raise KeyboardInterrupt
    assert list(scratch.iterdir()) == []
    assert cli_declaration.agent_options() == {}


@pytest.mark.parametrize(
    ("argv", "status", "body", "code"),
    [
        (GET, 409, REFUSAL, 1),
        (ACCOUNTS, 200, {"status": "denied"}, 0),
        (["call", "knowledge.source.live", "name=wiki", *SCOPE], 200, {"status": "unavailable"}, 0),
        (
            ["call", "/v1/knowledge.source.worker_accounts", "--data", "{}"],
            200,
            {"status": "denied"},
            0,
        ),
    ],
    ids=[
        "a refused session-content call",
        "a denied worker call",
        "an unavailable live read",
        "a denied worker call by its path",
    ],
)
def test_an_undeclared_refusal_prints_the_hint(
    monkeypatch: pytest.MonkeyPatch,
    server: Server,
    argv: list[str],
    status: int,
    body: dict[str, Any],
    code: int,
) -> None:
    """Fails when a call refused for want of a declaration ends without saying so, or
    when a call that declared is told it did not."""
    server.status, server.body = status, body
    stderr = _streams(monkeypatch, out=False)
    assert cli.main(argv) == code
    assert stderr.getvalue().splitlines()[-1] == HINT
    assert stderr.getvalue().count(HINT) == 1
    stderr = _streams(monkeypatch, out=True)
    assert cli.main(argv) == code
    assert "declared no session protection" not in stderr.getvalue()


@pytest.mark.parametrize(
    ("argv", "body"),
    [(ACCOUNTS, {"status": "ok"}), (ACCOUNTS, {"status": "stale"}), (GET, {"status": "denied"})],
    ids=["an answered worker call", "another worker status", "another operation's status"],
)
def test_an_undeclared_call_that_was_not_refused_for_it_prints_no_hint(
    monkeypatch: pytest.MonkeyPatch, server: Server, argv: list[str], body: dict[str, Any]
) -> None:
    """Fails when the hint follows an answer the declaration had no part in."""
    server.body = body
    stderr = _streams(monkeypatch, out=False)
    assert cli.main(argv) == 0
    assert stderr.getvalue() == ""


def test_a_withheld_answer_says_why_and_how_to_run_undeclared(
    monkeypatch: pytest.MonkeyPatch, server: Server
) -> None:
    """Fails when a declaring command whose capsule withheld an answer it could not
    check (a proxy's error page) ends without saying that it was withheld and how to run
    without a declaration, or when a command that did not declare is told so."""

    async def no_wait(*_args: Any) -> float:
        return 0.0

    monkeypatch.setattr(Transport, "_backoff", staticmethod(no_wait))
    server.status, server.page = 502, b"<html>bad gateway</html>"
    stderr = _streams(monkeypatch, out=True)
    assert cli.main(GET) == 1
    assert stderr.getvalue().splitlines() == [
        "loom call: Session protection state could not be confirmed",
        WITHHELD_HINT,
    ]
    assert len(server.requests) == 1
    stderr = _streams(monkeypatch, out=False)
    assert cli.main(GET) == 1
    assert stderr.getvalue().splitlines() == [
        "loom call: [BACKEND_UNAVAILABLE] <html>bad gateway</html>"
    ]
    # The undeclared command reads the status and retries it.
    assert len(server.requests) > 2


@pytest.mark.parametrize("cause", ["no private files", "a directory others read"])
def test_a_machine_that_cannot_keep_a_capsule_does_not_declare(
    monkeypatch: pytest.MonkeyPatch, server: Server, scratch: Path, cause: str
) -> None:
    """Fails when a command at a terminal declares without a capsule to keep the
    promise, or does not say why it sent no declaration."""
    if cause == "no private files":

        def refuse(**_kw: Any) -> SessionProtection:
            raise SessionProtectionUnavailable()

        monkeypatch.setattr(SessionProtection, "create", refuse)
    else:
        made = tempfile.mkdtemp

        def shared(**kw: Any) -> str:
            directory = made(**kw)
            Path(directory).chmod(0o755)
            return directory

        monkeypatch.setattr(tempfile, "mkdtemp", shared)
    server.body = {"status": "denied"}
    stderr = _streams(monkeypatch, out=True)
    assert cli.main(ACCOUNTS) == 0
    assert HEADER not in server.requests[0].headers
    assert stderr.getvalue().splitlines() == [NO_STATE]
    assert list(scratch.iterdir()) == []


def test_every_command_that_builds_an_agent_passes_the_options() -> None:
    """Fails when a command of the SDK's CLI builds an agent without
    `**agent_options()`: at a terminal that command alone would send no declaration."""
    built: list[str] = []
    bare: list[str] = []
    for path in sorted(Path(loom.__file__).parent.glob("cli*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", getattr(node.func, "attr", ""))
            if name not in ("Agent", "SyncAgent"):
                continue
            where = f"{path.name}:{node.lineno}"
            built.append(where)
            spread = [
                keyword.value
                for keyword in node.keywords
                if keyword.arg is None and isinstance(keyword.value, ast.Call)
            ]
            if not any(getattr(call.func, "id", "") == "agent_options" for call in spread):
                bare.append(where)
    # `call`, `token`, `connect` and `pointers`, and the four command modules' sessions.
    assert len(built) >= 8
    assert bare == []


# The functions that choose between text and JSON and never reach `cli_output.notes`,
# each with why its output needs none.
_NO_NOTES = {
    "cli_docs.text_out": "chooses the stream of one line and prints no answer",
    "cli_docs_hidden._say": "chooses the stream of a line that is not an answer",
    "cli_holds._text_out": "chooses the stream of a person's lines and prints no answer",
    "cli_instructions._check": "compares local files and holds no answer",
    "cli_instructions._sync": "reads and writes local files and holds no answer",
    "cli_stewardship._usage_error": "a refusal made before any request",
}

_Function = ast.FunctionDef | ast.AsyncFunctionDef


def _imported(nodes: Any) -> tuple[dict[str, tuple[str, str]], dict[str, str]]:
    """What the `from loom...` imports among `nodes` bind: a name to the module and the
    name it is there (`from loom.cli_x import name`), and a name to the module it is
    (`from loom import cli_x`)."""
    names: dict[str, tuple[str, str]] = {}
    modules: dict[str, str] = {}
    for node in nodes:
        if not isinstance(node, ast.ImportFrom) or node.level:
            continue
        for alias in node.names:
            bound = alias.asname or alias.name
            if node.module == "loom":
                modules[bound] = alias.name
            elif (node.module or "").startswith("loom."):
                names[bound] = (str(node.module).removeprefix("loom."), alias.name)
    return names, modules


def _reads_json(function: _Function) -> bool:
    """Whether the function, its nested functions included, reads `args.json`."""
    for node in ast.walk(function):
        if isinstance(node, ast.Attribute) and node.attr == "json":
            if isinstance(node.value, ast.Name) and node.value.id == "args":
                return True
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "getattr":
            first, second = (*node.args, None, None)[:2]
            if getattr(first, "id", "") == "args" and getattr(second, "value", "") == "json":
                return True
    return False


def _references(
    module: str, function: _Function, tree: ast.Module, functions: set[tuple[str, str]]
) -> set[tuple[str, str]]:
    """The functions of the CLI's modules `function` names: each name it loads and does
    not bind itself that is a top-level function of its module or one imported from
    another, and each `cli_x.name` of a module it imported."""
    top_names, top_modules = _imported(tree.body)
    own_names, own_modules = _imported(ast.walk(function))
    names, modules = {**top_names, **own_names}, {**top_modules, **own_modules}
    bound = {
        arg.arg
        for node in ast.walk(function)
        if isinstance(node, ast.arguments)
        for arg in (*node.posonlyargs, *node.args, *node.kwonlyargs, node.vararg, node.kwarg)
        if arg is not None
    }
    bound |= {
        node.id
        for node in ast.walk(function)
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store)
    }
    found: set[tuple[str, str]] = set()
    for node in ast.walk(function):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id not in bound:
            if (module, node.id) in functions:
                found.add((module, node.id))
            elif node.id in names:
                found.add(names[node.id])
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id not in bound and node.value.id in modules:
                found.add((modules[node.value.id], node.attr))
    return found


def test_every_function_that_chooses_text_or_json_reaches_the_notes() -> None:
    """Fails when a function of the SDK's CLI reads `args.json`, so it prints an op's
    answer as text or as JSON, and no function it names leads to `cli_output.notes`: a
    person who runs that command is not told what the server did not apply or could not
    read. Fails too when `_NO_NOTES` names a function that is gone or that reaches the
    notes."""
    trees = {
        path.stem: ast.parse(path.read_text(encoding="utf-8"))
        for path in sorted(Path(loom.__file__).parent.glob("cli*.py"))
    }
    held = {
        (module, node.name): node
        for module, tree in trees.items()
        for node in tree.body
        if isinstance(node, _Function)
    }
    edges = {
        (module, name): _references(module, node, trees[module], set(held))
        for (module, name), node in held.items()
    }

    def reaches(start: tuple[str, str]) -> bool:
        seen: set[tuple[str, str]] = set()
        todo = [start]
        while todo:
            at = todo.pop()
            if at == ("cli_output", "notes"):
                return True
            if at not in seen:
                seen.add(at)
                todo += edges.get(at, ())
        return False

    silent = {
        f"{module}.{name}"
        for (module, name), node in held.items()
        if _reads_json(node) and not reaches((module, name))
    }
    assert sorted(silent - set(_NO_NOTES)) == [], "print the notes (cli_output.print_notes)"
    assert sorted(set(_NO_NOTES) - silent) == [], "gone, or it reaches the notes: remove it"


# The commands with no `--json`, each with what it prints of an answer's notes.
_NO_JSON = {
    "call": "prints the answer as JSON, then the line of ignored fields",
    "login": "signs in and prints no op's answer",
    "logout": "signs out and prints no op's answer",
    "whoami": "prints the stored session as JSON",
    "token create": "an account route, printed as JSON",
    "token list": "an account route, printed as JSON",
    "token revoke": "an account route, printed as JSON",
    "connect": "prints one link and nothing else of the answer",
    "pointers": "the SDK method returns the block's text and not the answer",
    "git-hook install": "local",
    "git-hook uninstall": "local",
    "git-hook status": "local",
    "rename-plan": "prints the reply as JSON; --patch prints the notes after its report",
    "curator mode": "prints the row it sends, then the notes of the write",
    "curator reminders": "prints the row it sends, then the notes of the write",
    "copy-rule schedule": "prints the notes through cli_copy_rule._show",
}


def _leaves(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()) -> Any:
    """Each command of `parser` that has no subcommand, as its words and its parser; an
    alias is its command, once."""
    groups = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not groups:
        yield " ".join(path), parser
    seen: set[int] = set()
    for group in groups:
        for name, child in group.choices.items():
            if id(child) not in seen:
                seen.add(id(child))
                yield from _leaves(child, (*path, name))


def test_every_command_without_json_says_how_it_prints_the_notes() -> None:
    """Fails when a command of the SDK's CLI has no `--json` and `_NO_JSON` does not say
    what it prints of an answer's notes, and when the table names a command that is gone
    or that takes `--json`: with the option, the function that reads it is held to the
    notes by the test above."""
    bare = {
        name
        for name, parser in _leaves(cli.build_parser())
        if "--json" not in parser._option_string_actions
    }
    assert sorted(bare - set(_NO_JSON)) == [], "name the command in _NO_JSON with its reason"
    assert sorted(set(_NO_JSON) - bare) == [], "gone, or it takes --json: remove it"


# The functions that hold a command's words and print no session option, each with
# why. `<module>` is the text a module holds outside its functions. An entry is a
# sentence that names a command, the subject of an error line or a command that runs on
# this machine; a hint that prints a command to copy, `loom login` included, is never
# listed.
_SENTENCE = "names a command in a sentence"
_SUBJECT = "the subject of an error line"
_LOCAL = "runs on this machine and takes no session option"
_NO_SESSION = {
    "cli_docs.<module>": _SENTENCE,
    "cli_docs.need_terminal": _SUBJECT,
    "cli_git_hook.<module>": _LOCAL,
    "cli_guardrails._name": _SUBJECT,
    "cli_guardrails._rules_text": _SENTENCE,
    "cli_history._served_text": _SENTENCE,
    "cli_history.run": _SENTENCE,
    "cli_history.run_document": _SENTENCE,
    "cli_history.run_list": _SENTENCE,
    "cli_history.run_search": _SENTENCE,
    "cli_history_served._compare_body": _SENTENCE,
    "cli_instructions._check": _LOCAL,
    "cli_namespace.<module>": _SENTENCE,
    "cli_namespace._set": _SUBJECT,
    "cli_proposals._named": _SENTENCE,
}

_PRINTERS = {
    ("cli_output", name)
    for name in (
        "session_words",
        "session_tail",
        "printed_command",
        "shell_command",
        "typed_command",
    )
}
# `loom <command>` where a line starts to name a command, and the subject of an error
# line (`loom skill delete: `), which names the command that failed. A formatted value
# of an f-string stands as `\0`.
_NAMED_COMMAND = re.compile(r"(?<![\w./\0-])loom ([a-z][a-z-]*)")
_ERROR_SUBJECT = re.compile(r"loom(?: [\w\0.|-]+)+: ")
_HELP_KEYWORDS = ("help", "description", "epilog", "usage")


def _names_command(text: str) -> bool:
    """Whether `loom <command>` starts in `text` anywhere but as the subject of an error
    line."""
    return any(
        found.group(1) in cli.COMMANDS and not _ERROR_SUBJECT.match(text, found.start())
        for found in _NAMED_COMMAND.finditer(text)
    )


def _joins_with_a_space(node: ast.AST) -> bool:
    """Whether `node` is the call `" ".join(...)`."""
    joined = node.func if isinstance(node, ast.Call) else None
    return (
        isinstance(joined, ast.Attribute)
        and joined.attr == "join"
        and getattr(joined.value, "value", None) == " "
    )


def _owner(
    node: ast.expr, module: str, names: dict[str, tuple[str, str]], modules: dict[str, str]
) -> tuple[str, str] | None:
    """The module and the name there that `node` names in `module`: a bare name, its own
    or one imported from another module, or `cli_x.name` of a module it imported."""
    if isinstance(node, ast.Name):
        return names.get(node.id, (module, node.id))
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
        if node.value.id in modules:
            return (modules[node.value.id], node.attr)
    return None


def _help_names(trees: dict[str, ast.Module]) -> set[tuple[str, str]]:
    """The module constants that are a parser's help: each name a call gives as `help=`,
    `description=`, `epilog=` or `usage=`, and each name given to a function whose
    parameter of that position the function gives so (`cli_skill._action`)."""
    passing: dict[tuple[str, str], set[int]] = {}
    for module, tree in trees.items():
        for function in tree.body:
            if not isinstance(function, _Function):
                continue
            given = {
                keyword.value.id
                for call in ast.walk(function)
                if isinstance(call, ast.Call)
                for keyword in call.keywords
                if keyword.arg in _HELP_KEYWORDS and isinstance(keyword.value, ast.Name)
            }
            at = {i for i, arg in enumerate(function.args.args) if arg.arg in given}
            if at:
                passing[(module, function.name)] = at
    found: set[tuple[str, str]] = set()
    for module, tree in trees.items():
        names, modules = _imported(ast.walk(tree))
        for call in ast.walk(tree):
            if not isinstance(call, ast.Call):
                continue
            helps = [k.value for k in call.keywords if k.arg in _HELP_KEYWORDS]
            callee = _owner(call.func, module, names, modules)
            if callee in passing:
                helps += [arg for i, arg in enumerate(call.args) if i in passing[callee]]
            owners = (_owner(node, module, names, modules) for node in helps)
            found |= {named for named in owners if named is not None}
    return found


def _command_holders(module: str, tree: ast.Module, helps: set[tuple[str, str]]) -> Any:
    """Each top-level function of the module that holds the words of a command, and
    `<module>` for the text outside them, with whether it holds more than a list of
    words: a text in which `loom <command>` starts, or a read of `args.command`.
    Docstrings and a parser's help are not read."""
    for top in tree.body[1:] if ast.get_docstring(tree) else tree.body:
        targets = getattr(top, "targets", [getattr(top, "target", None)])
        if any((module, getattr(target, "id", "")) in helps for target in targets):
            continue
        skipped: set[int] = set()
        text = words = False
        for node in ast.walk(top):
            if isinstance(node, _Function | ast.ClassDef):
                first = node.body[0]
                if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                    skipped.add(id(first.value))
            if isinstance(node, ast.Call):
                for keyword in node.keywords:
                    if keyword.arg in _HELP_KEYWORDS:
                        skipped |= {id(inner) for inner in ast.walk(keyword.value)}
            if isinstance(node, ast.JoinedStr):
                skipped |= {id(part) for part in node.values if isinstance(part, ast.Constant)}
        for node in ast.walk(top):
            if id(node) in skipped:
                continue
            if isinstance(node, ast.JoinedStr):
                parts = [p.value if isinstance(p, ast.Constant) else "\0" for p in node.values]
                text |= _names_command("".join(str(part) for part in parts))
            elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                text |= _names_command(node.value)
            elif isinstance(node, (ast.List, ast.Tuple)):
                words |= any(getattr(item, "value", None) == "loom" for item in node.elts)
            elif isinstance(node, ast.Attribute) and node.attr == "command":
                text |= getattr(node.value, "id", "") == "args"
        if text or words:
            yield (top.name if isinstance(top, _Function) else "<module>"), text


def test_every_printed_command_goes_through_the_one_printer() -> None:
    """Fails when a function of the SDK's CLI holds the words of a command and prints
    them without the `--org`, `--server` and `--profile` its run was given: the command,
    run as printed, acts on the default session's server and org.

    Two rules. The printer alone joins the words of a command: no module but
    `cli_output` calls `shlex.join`, and no function that takes the session words
    (`cli_output.session_words`), itself or from a function of its module, calls
    `" ".join`, which quotes no word. A function that holds a
    text in which `loom <command>` starts, the word `loom` in a list, or a read of
    `args.command`, calls `cli_output.session_words`, `session_tail`, `printed_command`,
    `shell_command` or `typed_command`, or `_NO_SESSION` says why not. A function that
    holds a list of words and nothing else also passes when a function of its module
    that calls the printer names it: a list is no line yet, and its caller prints it.
    Fails too when the table names a function that is gone or that the rule does not
    name.

    Limits. A sentence that names a command cannot be told from a command to run: a new
    sentence costs one line of the table. A line built on a `program` or `command`
    parameter is not seen; the cases of each family hold those. The unit is the
    function: a second command in a function that calls the printer passes. Which
    options a line carries is not seen: the cases of each family hold `--org` out of a
    line that names `loom login` or a form of `loom call` that sends none. A command
    joined in an f-string is not seen: a text with a space between two values is every
    message; the cases of each family split a printed line as a shell does."""
    trees = {
        path.stem: ast.parse(path.read_text(encoding="utf-8"))
        for path in sorted(Path(loom.__file__).parent.glob("cli*.py"))
    }
    joins = sorted(
        f"{module}:{node.lineno}"
        for module, tree in trees.items()
        if module != "cli_output"
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr == "join"
        if getattr(node.value, "id", "") == "shlex"
    )
    assert joins == [], "print the command through cli_output"
    functions = {
        (module, node.name)
        for module, tree in trees.items()
        for node in tree.body
        if isinstance(node, _Function)
    }
    helps = _help_names(trees)
    bare: set[str] = set()
    spaced: set[str] = set()
    for module, tree in trees.items():
        if module == "cli_output":
            continue
        held = {node.name: node for node in tree.body if isinstance(node, _Function)}
        edges = {name: _references(module, node, tree, functions) for name, node in held.items()}
        taking = {name for name, named in edges.items() if ("cli_output", "session_words") in named}
        takers = {(module, name) for name in taking}
        taking |= {name for name, named in edges.items() if named & takers}
        spaced |= {
            f"{module}.{name}"
            for name in taking
            if any(_joins_with_a_space(node) for node in ast.walk(held[name]))
        }
        printing = {name for name, named in edges.items() if named & _PRINTERS}
        for name, text in _command_holders(module, tree, helps):
            called = any((module, name) in edges[caller] for caller in printing)
            if name not in printing and (text or not called):
                bare.add(f"{module}.{name}")
    assert sorted(spaced) == [], "join the words with cli_output.printed_command"
    assert sorted(bare - set(_NO_SESSION)) == [], "print the command through cli_output"
    assert sorted(set(_NO_SESSION) - bare) == [], "gone, or it calls the printer: remove it"


def _printed() -> str:
    """What the command wrote on the standard output `_streams` put in place."""
    out = sys.stdout
    assert isinstance(out, Stream)
    return out.getvalue()


@pytest.mark.parametrize(
    ("out", "env"),
    [(True, {}), (False, {"LOOM_SESSION_PROTECTION": "v1"})],
    ids=["at a terminal", "piped on a host that declares"],
)
def test_list_reads_the_catalogue_at_a_terminal_without_declaring(
    monkeypatch: pytest.MonkeyPatch, server: Server, out: bool, env: dict[str, str]
) -> None:
    """Fails when `loom call --list` declares: the operation list is a JSON list, which a
    declaring command's capsule withholds, so the server's list would never be printed
    where a command declares. Fails too when a control character of a served name or role
    reaches a terminal as sent, or is written out in a pipe."""
    server.body = [
        {"name": "memory.get", "required_role": "VIEWER"},
        {"name": "zeta.\x1b[31mred", "required_role": "AD\x1bMIN"},
    ]
    stderr = _streams(monkeypatch, out, env=env)
    assert cli.main(["call", "--list"]) == 0
    name, role = ("zeta.\\x1b[31mred", "ad\\x1bmin") if out else ("zeta.\x1b[31mred", "ad\x1bmin")
    assert _printed() == (
        f"{'memory.get':<40} viewer\n{name:<40} {role}  not in this SDK: call it as /v1/{name}\n"
    )
    assert [request.url.path for request in server.requests] == ["/v1/operations"]
    assert HEADER not in server.requests[0].headers
    assert server.held == [[]] and stderr.getvalue() == ""


def test_op_help_at_a_terminal_declares_as_any_call(
    monkeypatch: pytest.MonkeyPatch, server: Server, scratch: Path
) -> None:
    """Fails when the read of an op's reference is the one call of `loom call` that sends
    no declaration at a terminal, or when a declared read's text is not printed. Fails
    too when a control character of the served text reaches a terminal as sent, when a tab
    or a line end of it is written out there, or when a pipe gets other than the served
    text."""
    text = "## `memory.get`\n\nRead one memory.\n\n\tmemory_key\t\x1b[31mtext\n"
    server.body = {"available": True, "found": True, "path": "p.md", "text": text}
    stderr = _streams(monkeypatch, out=True)
    assert cli.main(["call", "memory.get", "--help"]) == 0
    assert [request.url.path for request in server.requests] == ["/v1/help.get"]
    assert server.requests[0].headers[HEADER] == "v1"
    assert _printed() == "## `memory.get`\n\nRead one memory.\n\n\tmemory_key\t\\x1b[31mtext\n"
    assert stderr.getvalue() == "" and list(scratch.iterdir()) == []
    stderr = _streams(monkeypatch, out=False)
    assert cli.main(["call", "memory.get", "--help"]) == 0
    assert _printed() == text and stderr.getvalue() == ""


def test_op_help_a_capsule_withholds_gives_the_installed_table(
    monkeypatch: pytest.MonkeyPatch, server: Server, scratch: Path
) -> None:
    """Fails when a reference the capsule could not check is printed, when the command
    fails instead of printing the installed table, or when its capsule is left behind."""
    server.body = ["WITHHELD"]
    stderr = _streams(monkeypatch, out=True)
    assert cli.main(["call", "memory.set", "--help"]) == 0
    printed = _printed()
    assert printed.splitlines()[:2] == [
        "memory.set",
        "POST /v1/memory.set (role writer, idempotent)",
    ]
    assert "WITHHELD" not in printed + stderr.getvalue()
    assert stderr.getvalue() == (
        "loom call: the server's reference for memory.set could not be read (Session "
        "protection state could not be confirmed); this is the installed SDK's table\n"
    )
    assert len(server.requests) == 1 and server.requests[0].headers[HEADER] == "v1"
    assert list(scratch.iterdir()) == []
