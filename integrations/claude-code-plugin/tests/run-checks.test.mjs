// The checks a session's shell calls ran (lib/run-checks.mjs): which check a
// call ran and how it ended, what is sent of it, and the session's log the
// close sends again.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";

import {
  CHECKS_AT_END,
  CHECKS_PER_CALL,
  END_BODY_MAX,
  appendChecks,
  checkCommandsEnv,
  checksOf,
  endChecks,
  fitChecks,
  ranCheck,
  sessionChecks,
  withoutRefusedChecks,
} from "../lib/run-checks.mjs";
import { progressBody, progressDue, lastActionOf, sendProgress, signalOf } from "../lib/run-progress.mjs";
import { completeBody } from "../lib/run-hook.mjs";
import { offAllows } from "../lib/off-record-gate.mjs";
import { sessionStatePath, writeJsonFile } from "../lib/tmp-state.mjs";

const WIRE = JSON.parse(fs.readFileSync(new URL("./fixtures/run-ledger-wire.json", import.meta.url), "utf8"));
const NOW = Date.UTC(2026, 0, 5, 9, 30);
const SID = "s-checks";

function tmpDir(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "loom-run-checks-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

/** A Claude Code shell call: PostToolUse with its streams, or PostToolUseFailure with its error. */
function shell(command, output = "", { failed = false, ...extra } = {}) {
  const call = { session_id: SID, tool_name: "Bash", tool_input: { command }, ...extra };
  return failed
    ? ["PostToolUseFailure", { ...call, error: `Exit code 1\n${output}` }]
    : ["PostToolUse", { ...call, tool_response: { stdout: output, stderr: "", interrupted: false } }];
}

// Claude Code's calls: its host runs PostToolUseFailure for a failed command.
const ran = ([event, payload], env = {}, statusByEvent = true) =>
  checksOf(event, payload, { env, now: NOW, statusByEvent }).map((c) => [c.name, c.result, c.summary]);

test("each summary line names its check and reads its result", () => {
  const cases = [
    ["==== 120 passed, 2 skipped in 3.41s ====", ["pytest", "pass"]],
    ["3 failed, 117 passed, 1 error in 4.02s", ["pytest", "fail"]],
    ["1 error in 0.20s", ["pytest", "error"]],
    ["2 xfailed in 0.20s", ["pytest", "pass"]],
    // A run that counts no test that ran is skipped, whatever else it counts.
    ["no tests ran in 0.01s", ["pytest", "skipped"]],
    ["3 deselected in 0.01s", ["pytest", "skipped"]],
    ["2 skipped, 1 warning in 0.01s", ["pytest", "skipped"]],
    ["Tests  1 failed | 2 passed (3)", ["vitest", "fail"]],
    ["Tests  3 passed (3)", ["vitest", "pass"]],
    ["Tests  3 skipped (3)", ["vitest", "skipped"]],
    ["All checks passed!", ["ruff", "pass"], "ruff check ."],
    ["Found 2 errors.", ["ruff", "fail"], "ruff check ."],
    ["Success: no issues found in 12 source files", ["mypy", "pass"]],
    ["Found 3 errors in 2 files (checked 12 source files)", ["mypy", "fail"]],
    ["Ran 4 tests in 0.12s\n\nOK (skipped=1)", ["unittest", "pass"]],
    ["Ran 4 tests in 0.12s\n\nFAILED (failures=1, errors=1)", ["unittest", "fail"]],
    ["Ran 4 tests in 0.12s\n\nFAILED (errors=2)", ["unittest", "error"]],
  ];
  for (const [output, [name, result], command = "./check.sh"] of cases) {
    const [check] = checksOf(...shell(command, `noise\n${output}\n`), { env: {}, now: NOW });
    assert.deepEqual([check?.name, check?.result], [name, result], output);
  }
  // The summary is the line, its rule dropped; unittest's two lines read as one.
  assert.deepEqual(ran(shell("pytest", "==== 1 failed, 2 passed in 0.1s ====\n")), [
    ["pytest", "fail", "1 failed, 2 passed in 0.1s"],
  ]);
  assert.deepEqual(ran(shell("python -m unittest", "Ran 2 tests in 0.1s\n\nOK\n")), [
    ["unittest", "pass", "Ran 2 tests in 0.1s OK"],
  ]);
  // pytest ends its counts with its time: another runner's bare counts
  // (Playwright's epilogue) name no check, failing or passing.
  const failed = "  1 failed\n    [chromium] › a.spec.ts:3:1 › has title\n";
  for (const output of [
    `${failed}  2 skipped\n  3 passed (4.2s)\n`,
    `${failed}  3 passed (4.2s)\n`,
    "  3 passed (4.2s)\n",
  ]) {
    assert.deepEqual(ran(shell("npx playwright test", output)), [], output);
    assert.equal(ranCheck(...shell("npx playwright test", output), { env: {} }), false, output);
  }
  assert.deepEqual(ran(shell("pytest", "1 passed in 62.27s (0:01:02)\n")), [
    ["pytest", "pass", "1 passed in 62.27s (0:01:02)"],
  ]);
});

test("a command of the exit-status table is a check that takes the call's status", () => {
  const commands = [
    ["go test ./...", "go test"],
    ["cargo test --workspace", "cargo test"],
    ["npm test", "npm test"],
    ["pnpm test", "pnpm test"],
    ["yarn test --ci", "yarn test"],
    ["bun test", "bun test"],
    ["vitest run", "vitest"],
    ["CI=1 npx jest --runInBand", "jest"],
    ["pnpm exec tsc --noEmit", "tsc"],
    ["node_modules/.bin/eslint src", "eslint"],
    ["bunx biome check .", "biome check"],
    ["biome ci", "biome ci"],
    ["npx @biomejs/biome lint src", "biome lint"],
    ["time make test", "make test"],
    ["uv run make lint", "make lint"],
    ["poetry run make check", "make check"],
  ];
  for (const [command, name] of commands) {
    assert.deepEqual(ran(shell(command, "...")), [[name, "pass", ""]], command);
    assert.deepEqual(ran(shell(command, "...", { failed: true })), [[name, "fail", ""]], command);
  }
  // A host that gives the status in the result.
  const coded = { tool_name: "Bash", tool_input: { command: "go test ./..." }, tool_response: { exitCode: 2 } };
  assert.deepEqual(ran(["PostToolUse", coded]), [["go test", "fail", ""]]);
  assert.deepEqual(ran(["PostToolUse", { ...coded, tool_response: { exit_code: 0 } }]), [["go test", "pass", ""]]);
  // A name is the command's, never its arguments: `make test-unit` is no `make test`.
  assert.deepEqual(ran(shell("make test-unit")), []);
  assert.deepEqual(ran(shell("go vet ./...")), []);
  // A program asked only its version or help, or to write its config, runs
  // no check, nor does a biome subcommand that checks nothing; after a
  // subcommand `-v` is the runner's own flag.
  for (const command of [
    "npx tsc --version",
    "tsc --version 2>&1",
    "jest --help",
    "eslint -v",
    "vitest -h",
    "jest --init",
    "biome format --write .",
    "biome init",
  ]) {
    assert.deepEqual(ran(shell(command)), [], command);
  }
  assert.deepEqual(ran(shell("go test -v")), [["go test", "pass", ""]]);
  // make's status is every target's it is given: a second target leaves no
  // check, while an option, its value, a variable or a redirect is no target.
  for (const command of ["make lint typecheck", "make test lint", "make lint -j lint", "make test 2> err.log lint"]) {
    assert.deepEqual(ran(shell(command)), [], command);
  }
  for (const [command, name] of [
    ["make test -j 4", "make test"],
    ["make test -k V=1", "make test"],
    ["make test -C pkg --jobs=2", "make test"],
    ["make test -l 2.5", "make test"],
    ["make test 2>&1", "make test"],
    ["make lint > lint.log", "make lint"],
    ["make test &>out", "make test"],
    ["2>/dev/null make check", "make check"],
  ]) {
    assert.deepEqual(ran(shell(command)), [[name, "pass", ""]], command);
  }
});

test("the exit status is the last part's, and only where no pipe or `&` takes it", () => {
  assert.deepEqual(ran(shell("cd pkg && cargo test")), [["cargo test", "pass", ""]]);
  assert.deepEqual(ran(shell("go test ./... | tee log")), []);
  assert.deepEqual(ran(shell("go test ./...; echo done")), []);
  assert.deepEqual(ran(shell("go test ./... || true")), []);
  // A lone `&` sends the run to the background: the shell's status is no test's.
  assert.deepEqual(ran(shell("go test ./... &")), []);
  assert.deepEqual(ran(shell("go test ./... & wait")), []);
  assert.deepEqual(ran(shell("go test ./... |& tee log")), []);
  // A redirect is no `&`.
  assert.deepEqual(ran(shell("go test ./... 2>&1")), [["go test", "pass", ""]]);
  assert.deepEqual(ran(shell("go test ./... &>log", "", { failed: true })), [["go test", "fail", ""]]);
  // A pipe or an `&` inside quotes is the command's argument.
  assert.deepEqual(ran(shell('go test -run "A|B" ./...')), [["go test", "pass", ""]]);
  assert.deepEqual(ran(shell("go test -run 'A&B' ./...")), [["go test", "pass", ""]]);
  // A summary line counts whatever the pipe: pytest printed it.
  assert.deepEqual(ran(shell("pytest -q | tail -3", "5 passed in 0.3s\n")), [["pytest", "pass", "5 passed in 0.3s"]]);
});

test("the status is the last part's only where that part ran", () => {
  // A part before it joined by `&&` may be what failed, the last never run.
  assert.deepEqual(ran(shell("ruff check . && go test ./...", "Found 1 error.\n", { failed: true })), [
    ["ruff", "fail", "Found 1 error."],
  ]);
  assert.deepEqual(ran(shell("npm ci && npm test", "", { failed: true })), []);
  assert.deepEqual(ran(shell("npm ci &&\n  npm test", "", { failed: true })), []);
  // A passing list ran every part.
  assert.deepEqual(ran(shell("npm ci && npm test")), [["npm test", "pass", ""]]);
  // A part that only sets up is taken to have passed, and after `;` or `||`
  // a failure is the last part's.
  assert.deepEqual(ran(shell("cd pkg && export CI=1 && cargo test", "", { failed: true })), [
    ["cargo test", "fail", ""],
  ]);
  assert.deepEqual(ran(shell("cd pkg &&\n  go test ./...", "", { failed: true })), [["go test", "fail", ""]]);
  assert.deepEqual(ran(shell("npm ci; npm test", "", { failed: true })), [["npm test", "fail", ""]]);
  assert.deepEqual(ran(shell("npm ci || make test", "", { failed: true })), [["make test", "fail", ""]]);
  // A pass after `||` may be the part before's, the last never run.
  assert.deepEqual(ran(shell("git diff --quiet || make lint")), []);
  assert.deepEqual(ran(shell("npm ci || npm ci --force && npm test")), [["npm test", "pass", ""]]);
});

test("one call that runs two checks reports both, each from its own line", () => {
  const output = "Found 1 error.\n[*] 1 fixable with the `--fix` option.\n";
  assert.deepEqual(ran(shell("ruff check . && pytest", output, { failed: true })), [
    ["ruff", "fail", "Found 1 error."],
  ]);
  const both = "All checks passed!\n...\n==== 3 passed in 0.2s ====\n";
  assert.deepEqual(ran(shell("ruff check . && pytest", both)), [
    ["ruff", "pass", "All checks passed!"],
    ["pytest", "pass", "3 passed in 0.2s"],
  ]);
  // A summary of the command's own check leaves no second one by its status.
  assert.deepEqual(ran(shell("npx vitest run", "Tests  1 failed | 4 passed (5)\n", { failed: true })), [
    ["vitest", "fail", "Tests  1 failed | 4 passed (5)"],
  ]);
  // A wrapper's summary and the wrapper's own status are two checks.
  assert.deepEqual(ran(shell("make test", "2 passed in 0.1s\n")), [
    ["pytest", "pass", "2 passed in 0.1s"],
    ["make test", "pass", ""],
  ]);
  const many =
    "All checks passed!\nSuccess: no issues found in 3 source files\nTests  1 passed (1)\n1 passed in 0.1s\n";
  const capped = ran(shell("ruff check . && make check", `${many}Ran 1 test in 0.0s\n\nOK\n`));
  assert.equal(capped.length, CHECKS_PER_CALL);
  assert.deepEqual(
    capped.map(([name]) => name),
    ["ruff", "mypy", "vitest", "pytest"],
  );
});

test("ruff's lines name it only where a part of the command starts ruff", () => {
  // Biome ends a failing check with ruff's line, and a passing one with none.
  const biome = "Checked 3 files in 2ms. No fixes applied.\nFound 2 errors.\nFound 1 warning.\n";
  assert.deepEqual(ran(shell("npx biome check .", biome, { failed: true })), [["biome check", "fail", ""]]);
  assert.deepEqual(ran(shell("npx biome check .", "Checked 3 files in 2ms. No fixes applied.\n")), [
    ["biome check", "pass", ""],
  ]);
  // A wrapper's ruff lines name no check, failing or passing: its own status does.
  assert.deepEqual(ran(shell("make lint", "All checks passed!\n")), [["make lint", "pass", ""]]);
  assert.deepEqual(ran(shell("make lint", "Found 1 error.\n", { failed: true })), [["make lint", "fail", ""]]);
  for (const command of [
    "uvx ruff check .",
    "cd api && uv run ruff check src | tail -3",
    ".venv/bin/python -m ruff check .",
    "(ruff check .)",
  ]) {
    assert.deepEqual(
      ran(shell(command, "Found 1 error.\n", { failed: true })),
      [["ruff", "fail", "Found 1 error."]],
      command,
    );
  }
  // A path under a directory named ruff is no ruff.
  assert.deepEqual(ran(shell("python ruff/lint.py", "All checks passed!\n")), []);
});

test("LOOM_CHECK_COMMANDS names more commands by their leading words", () => {
  const env = { LOOM_CHECK_COMMANDS: " just  test , ./scripts/check.sh," + "x".repeat(81) };
  assert.deepEqual(checkCommandsEnv(env), [["just", "test"], ["./scripts/check.sh"]]);
  assert.deepEqual(ran(shell("just test -v", "ok"), env), [["just test", "pass", ""]]);
  assert.deepEqual(ran(shell("FOO=1 ./scripts/check.sh --fast", "", { failed: true }), env), [
    ["./scripts/check.sh", "fail", ""],
  ]);
  assert.deepEqual(ran(shell("just tests"), env), []);
  assert.deepEqual(ran(shell("just test")), []);
  assert.equal(ranCheck(...shell("just test"), { env, statusByEvent: true }), true);
  assert.equal(ranCheck(...shell("just test"), { env: {}, statusByEvent: true }), false);
  // A prefix is read from its program on, as a command is: one check
  // whether the command starts with `npx`, `uv run` or neither.
  const started = { LOOM_CHECK_COMMANDS: "npx playwright test,uv run tox" };
  assert.deepEqual(checkCommandsEnv(started), [["playwright", "test"], ["tox"]]);
  for (const [command, name] of [
    ["npx playwright test --project=chromium", "playwright test"],
    ["playwright test", "playwright test"],
    ["CI=1 uv run tox -e py312", "tox"],
    ["poetry run tox", "tox"],
  ]) {
    assert.deepEqual(ran(shell(command, "", { failed: true }), started), [[name, "fail", ""]], command);
  }
});

test("a wrapper that prints a runner's summary reports that runner's check", () => {
  const call = shell("just test", "running...\n==== 7 passed in 1.02s ====\n");
  assert.deepEqual(ran(call), [["pytest", "pass", "7 passed in 1.02s"]]);
  // Its command names no check, so it is due a report by its output.
  assert.equal(ranCheck(...shell("just test"), { env: {}, statusByEvent: true }), false);
  assert.equal(ranCheck(...call, { env: {} }), true);
});

test("where nothing says how the call ended, only a summary line is a check", () => {
  // Codex hands its hooks the output text alone, also of a failed command.
  const codex = (command, output) => [
    "PostToolUse",
    { session_id: SID, tool_name: "shell", tool_input: { command: ["bash", "-lc", command] }, tool_response: output },
  ];
  assert.deepEqual(ran(codex("go test ./...", "--- FAIL: TestX\nFAIL\n"), {}, false), []);
  assert.deepEqual(ran(codex("pytest -q", "1 failed, 3 passed in 0.4s\n"), {}, false), [
    ["pytest", "fail", "1 failed, 3 passed in 0.4s"],
  ]);
  // A host other than Claude Code may run PostToolUse for a failed command,
  // so only an exit status in its result counts: a failure event alone would
  // leave the pass that follows it unrecorded.
  assert.deepEqual(ran(shell("go test ./..."), {}, false), []);
  assert.deepEqual(ran(shell("go test ./...", "", { failed: true }), {}, false), []);
  const coded = (exitCode) => ["PostToolUse", { ...shell("go test ./...")[1], tool_response: { exitCode } }];
  assert.deepEqual(ran(coded(1), {}, false), [["go test", "fail", ""]]);
  assert.deepEqual(ran(coded(0), {}, false), [["go test", "pass", ""]]);
  // A command that did not end in the foreground has no status: sent to the
  // background, moved there at the timeout or by the person, interrupted, or
  // ended at the timeout.
  const [, background] = shell("go test ./...", "Command running in background", {
    tool_input: { command: "go test ./...", run_in_background: true },
  });
  assert.deepEqual(ran(["PostToolUse", background]), []);
  const response = (extra) => ["PostToolUse", { ...shell("cargo test")[1], tool_response: extra }];
  assert.deepEqual(ran(response({ stdout: "", stderr: "", interrupted: true })), []);
  assert.deepEqual(ran(response({ timedOutAfterMs: 120000, backgroundTaskId: "b1" })), []);
  assert.deepEqual(ran(response({ backgroundTaskId: "b2" })), []);
  const [, stopped] = shell("go test ./...", "", { failed: true, is_interrupt: true });
  assert.deepEqual(ran(["PostToolUseFailure", { ...stopped, error: "interrupted" }]), []);
  const [, ended] = shell("make test", "", { failed: true });
  assert.deepEqual(
    ran(["PostToolUseFailure", { ...ended, error: "Exit code 143\nCommand timed out after 2m 0s" }]),
    [],
  );
  // Another tool's output is no check.
  assert.deepEqual(ran(["PostToolUse", { tool_name: "Read", tool_response: "3 passed in 0.1s" }]), []);
});

test("a command that only reads prints a summary line but runs no check", () => {
  const read = shell("tail -5 /tmp/pytest.log", "==== 1 failed, 2 passed in 0.31s ====\n");
  assert.deepEqual(ran(read), []);
  assert.equal(ranCheck(...read, { env: {} }), false);
  assert.deepEqual(ran(shell("cd pkg && cat out.txt | grep passed", "3 passed in 0.1s\n")), []);
  // A wrapper that ran the tests is no read.
  assert.deepEqual(ran(shell("./run.sh 2>&1 | tail -5", "3 passed in 0.1s\n")), [
    ["pytest", "pass", "3 passed in 0.1s"],
  ]);
});

test("a check carries the call's id, time, length and subagent, and a redacted command", () => {
  const secret = `ghp_${"A".repeat(36)}`;
  // The secret straddles the 300-character cut: cut first, its head would no
  // longer read as a secret.
  const command = `pytest -k ${"x".repeat(280)} ${secret}`;
  const [event, payload] = shell(command, "3 passed in 0.1s\n", {
    tool_use_id: "toolu_01abc",
    duration_ms: 1234.6,
    agent_id: "a1b2c3",
  });
  const [check] = checksOf(event, payload, { env: {}, now: NOW });
  assert.deepEqual(Object.keys(check), [
    "check_id",
    "name",
    "command",
    "result",
    "summary",
    "source",
    "ran_at",
    "duration_ms",
    "subagent",
  ]);
  assert.equal(check.check_id, "toolu_01abc:0");
  assert.equal(check.ran_at, new Date(NOW).toISOString());
  assert.equal(check.source, "hook");
  assert.equal(check.duration_ms, 1235);
  assert.equal(check.subagent, "a1b2c3");
  assert.equal(check.command.length, 300);
  assert.ok(!check.command.includes("ghp_") && !check.command.includes("AAAAA"), check.command);
  assert.ok(check.command.endsWith("[redacted"), check.command);
  // A long command is shown from the part that runs its check, also one of
  // the exit-status table or LOOM_CHECK_COMMANDS.
  const edits = Array.from({ length: 12 }, (_, i) => `sed -i 's/old${i}/new${i}/' src/file${i}.ts`).join(" && ");
  for (const [run, env] of [
    ["npx tsc --noEmit", {}],
    ["just test", { LOOM_CHECK_COMMANDS: "just test" }],
  ]) {
    const [typed] = checksOf(...shell(`cd app && ${edits} && ${run}`), { env, now: NOW, statusByEvent: true });
    assert.equal(typed.command, run, typed.command);
  }
  // A long run is cut to the day; a subagent id that cannot go whole goes not at all.
  const long = checksOf(event, { ...payload, duration_ms: 9e9, agent_id: "x".repeat(129) }, { env: {}, now: NOW })[0];
  assert.equal(long.duration_ms, 86_400_000);
  assert.equal("subagent" in long, false);
  assert.equal(checksOf(event, { ...payload, duration_ms: "5" }, { env: {}, now: NOW })[0].duration_ms, 0);
});

test("the same call gives the same check ids, and calls with no id of their host differ by time", () => {
  const [event, payload] = shell("ruff check . && pytest", "All checks passed!\n2 passed in 0.1s\n");
  const ids = (p, now = NOW) => checksOf(event, p, { env: {}, now }).map((c) => c.check_id);
  assert.deepEqual(ids({ ...payload, tool_use_id: "call_7" }), ["call_7:0", "call_7:1"]);
  const derived = ids(payload);
  assert.deepEqual(ids(payload), derived);
  assert.match(derived[0], /^h[0-9a-f]{24}:0$/);
  assert.notDeepEqual(ids(payload, NOW + 1), derived);
  // A host id the server would refuse is replaced by the derived one.
  assert.deepEqual(ids({ ...payload, tool_use_id: "bad id/with space" }), derived);
});

test("a check is due a report at once, inside the minute, and never off the record", (t) => {
  const tmp = tmpDir(t);
  const marker = sessionStatePath("run-progress", SID, { tmp });
  writeJsonFile(marker, { at: NOW - 10_000, turn_open: true, waiting: "", seq: NOW - 10_000 });
  const env = { LOOM_MODE: "code" };
  const due = (call, opts = {}) => progressDue(call[0], call[1], { env, tmp, now: NOW, turns: true, ...opts });
  const passed = "3 passed in 0.2s\n";
  assert.equal(due(shell("pytest -q", passed)), true);
  assert.equal(due(shell("./run.sh", "1 passed in 0.1s")), true);
  assert.equal(due(shell("ls -la")), false);
  assert.equal(due(shell("pytest -q", passed), { off: true }), false);
  assert.equal(signalOf("PostToolUse", shell("git status")[1], { env, statusByEvent: true }), null);
  // A command known by its exit status is due only where the status can be
  // read: Claude Code's launcher, or a result that carries it.
  const lint = shell("make lint")[1];
  assert.equal(due(["PostToolUse", lint], { statusByEvent: true }), true);
  assert.deepEqual(signalOf("PostToolUse", lint, { env, statusByEvent: true }), { check: true, code: null });
  assert.equal(due(["PostToolUse", lint]), false);
  assert.equal(due(["PostToolUse", { ...lint, tool_response: { exit_code: 0 } }]), true);
  assert.equal(due(["PostToolUse", { ...lint, tool_response: "make: Nothing to be done" }]), false);
  // Also one that starts a test runner: with no status it leaves no check.
  for (const command of ["go test ./...", "make test", "npx jest"]) {
    const [, call] = shell(command, "ok");
    assert.equal(due(["PostToolUse", call]), false, command);
    assert.equal(due(["PostToolUse", call], { statusByEvent: true }), true, command);
    assert.equal(due(["PostToolUse", { ...call, tool_response: { exitCode: 1 } }]), true, command);
  }
  // Its summary line still is a check.
  assert.equal(due(shell("go vet ./... && go test ./... && pytest", "1 passed in 0.1s\n")), true);
  // A call that reports no check is not due at once, even where its command
  // names a runner: one that only names it, a pipe that takes the status or
  // cuts the summary, a run sent to the background.
  for (const command of ["grep -n pytest pyproject.toml", "git log --grep pytest", "go test ./... | tee log"]) {
    assert.equal(due(shell(command, "ok\n"), { statusByEvent: true }), false, command);
  }
  assert.equal(due(shell("pytest -q | head -5", "..F..\n"), { statusByEvent: true }), false);
  const background = shell("pytest -q", "Command running in background with ID: b1", {
    tool_input: { command: "pytest -q", run_in_background: true },
  });
  assert.equal(due(background, { statusByEvent: true }), false);
});

test("the session's log keeps one check a check id, and the close reads its newest", (t) => {
  const tmp = tmpDir(t);
  const at = (i) => new Date(NOW + i * 1000).toISOString();
  const check = (i, result = "pass") => ({ check_id: `c${i}`, name: "pytest", result, ran_at: at(i), source: "hook" });
  assert.deepEqual(sessionChecks(SID, { tmp }), []);
  appendChecks(SID, [check(1, "fail"), check(0)], { tmp });
  appendChecks(SID, [check(1)], { tmp });
  assert.deepEqual(sessionChecks(SID, { tmp }), [check(0), check(1)]);
  appendChecks(
    SID,
    Array.from({ length: 60 }, (_, i) => check(i + 2)),
    { tmp },
  );
  const kept = sessionChecks(SID, { tmp });
  assert.equal(kept.length, CHECKS_AT_END);
  assert.deepEqual(kept.at(0), check(12));
  assert.deepEqual(kept.at(-1), check(61));
  // A line that does not parse, or is no check, is skipped.
  const file = sessionStatePath("run-checks", SID, { ext: ".jsonl", tmp });
  fs.appendFileSync(file, '{"check_id": "c99"\n{"name": "x"}\n');
  assert.equal(sessionChecks(SID, { tmp }).length, CHECKS_AT_END);
  endChecks(SID, { tmp });
  assert.equal(fs.existsSync(file), false);
  assert.deepEqual(sessionChecks(SID, { tmp }), []);
});

test("a log past its size is rewritten with its newest checks", (t) => {
  const tmp = tmpDir(t);
  const file = sessionStatePath("run-checks", SID, { ext: ".jsonl", tmp });
  const big = (i) => ({
    check_id: `c${i}`,
    name: "pytest",
    result: "pass",
    command: "x".repeat(300),
    ran_at: `${i}`.padStart(6, "0"),
  });
  for (let i = 0; i < 1000; i += 10) {
    appendChecks(
      SID,
      Array.from({ length: 10 }, (_, j) => big(i + j)),
      { tmp },
    );
  }
  assert.ok(fs.statSync(file).size < 256 * 1024);
  assert.deepEqual(sessionChecks(SID, { tmp }).at(-1), big(999));
});

test("the close keeps its body within its bound by leaving out the oldest checks", () => {
  const check = (i) => ({
    check_id: `c${i}`,
    name: "pytest",
    result: "pass",
    command: "é".repeat(300),
    summary: "€".repeat(300),
  });
  const body = { run_id: "cc-s", checks: Array.from({ length: 50 }, (_, i) => check(i)) };
  const fitted = fitChecks(body);
  assert.ok(Buffer.byteLength(JSON.stringify(fitted)) <= END_BODY_MAX);
  assert.ok(fitted.checks.length < 50);
  assert.deepEqual(fitted.checks.at(-1), check(49));
  assert.equal(body.checks.length, 50);
  assert.deepEqual(fitChecks({ run_id: "cc-s" }), { run_id: "cc-s" });
  assert.deepEqual(fitChecks({ run_id: "cc-s", checks: [check(0)] }, 10), { run_id: "cc-s" });
});

test("the bodies the wire fixture records for checks are the ones the plugin builds", () => {
  const scope = { org: WIRE.scope.org, namespace: WIRE.scope.namespace };
  const sid = WIRE.scope.session_id;
  const progress = WIRE.requests["run.progress.checks"];
  const checks = checksOf(
    "PostToolUse",
    { ...WIRE.tool_call, session_id: sid },
    { env: {}, now: Date.parse(progress.checks[0].ran_at) },
  );
  const marker = { at: 1, turn_open: true, waiting: "", seq: progress.signal_seq };
  const fields = { last_action: lastActionOf(WIRE.tool_call, { root: "/work/api" }), checks };
  assert.deepEqual(progressBody(scope, sid, fields, { marker, turns: true }), progress);
  // An off session sends neither the checks nor the action.
  assert.equal(offAllows("run.progress", progress), false);
  const complete = WIRE.requests["run.complete"];
  const payload = { session_id: sid, reason: "exit" };
  // The close also carries the session's commits (tests/run-code.test.mjs).
  const { commits } = complete;
  assert.deepEqual(
    completeBody(scope, payload, complete.final_response, {}, [], null, null, { checks, commits }),
    complete,
  );
  // The same checks at the close, and none off the record.
  assert.deepEqual(complete.checks, progress.checks);
  const off = { off: true, everOff: true, spans: [[1, null]] };
  const offBody = completeBody(scope, payload, complete.final_response, {}, [], off, null, { checks });
  assert.equal("checks" in offBody, false);
  assert.ok(offAllows("run.complete", offBody));
  assert.equal(offAllows("run.complete", complete), false);
});

/** A server that refuses a run.progress with checks for the run's limit of
 *  check ids, as the server answers it, and keeps the bodies it got. */
async function limitedLoom(t) {
  const got = [];
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (chunk) => (raw += chunk));
    req.on("end", () => {
      const body = JSON.parse(raw);
      got.push(body);
      res.writeHead(body.checks ? 409 : 200, { "content-type": "application/json" });
      res.end(JSON.stringify(body.checks ? LIMIT_REFUSAL : { ok: true }));
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  return { got, opts: { token: "t", serverUrl: `http://127.0.0.1:${server.address().port}`, timeoutMs: 2000 } };
}

const LIMIT_REFUSAL = { detail: { code: "RUN_CHECKS_LIMIT", message: "past 2000", limit: 2000, held: 2000 } };

test("a call the run's limit of checks refuses goes again without them", async (t) => {
  const checks = [{ check_id: "c1", name: "pytest", result: "pass" }];
  const close = { run_id: "cc-s", status: "completed", checks };
  const { checks: _sent, ...rest } = close;
  assert.deepEqual(withoutRefusedChecks(close, { status: 409, body: LIMIT_REFUSAL }), rest);
  // Any other answer, or a body with no checks, is not sent again.
  assert.equal(withoutRefusedChecks(close, { status: 200, body: {} }), null);
  assert.equal(withoutRefusedChecks(close, { status: 409, body: { detail: { code: "CLAIM_LOST" } } }), null);
  assert.equal(withoutRefusedChecks(rest, { status: 409, body: LIMIT_REFUSAL }), null);
  // A report's wait and turn land, whether its sender waits or not.
  const loom = await limitedLoom(t);
  const report = { run_id: "cc-s", waiting: "", turn_open: true, checks };
  await sendProgress(report, { ...loom.opts, wait: true });
  assert.deepEqual(loom.got, [report, { run_id: "cc-s", waiting: "", turn_open: true }]);
  loom.got.length = 0;
  await sendProgress(report, loom.opts);
  for (let waited = 0; waited < 5000 && loom.got.length < 2; waited += 20) {
    await new Promise((r) => setTimeout(r, 20));
  }
  assert.deepEqual(
    loom.got.map((body) => "checks" in body),
    [true, false],
  );
});
