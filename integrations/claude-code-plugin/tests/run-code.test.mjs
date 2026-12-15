// The commits and pull requests of a session's run (lib/run-code.mjs): which
// shell calls made them, what is read back from git, and the bodies that
// carry them.
import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { repoIdentity } from "../lib/loom-client.mjs";
import { OFF_PROGRESS_KEYS, offAllows } from "../lib/off-record-gate.mjs";
import {
  codeFields,
  codeSignalOf,
  commitOf,
  commitsSince,
  onRecordSince,
  ownCommitsSince,
  prNumberOf,
} from "../lib/run-code.mjs";
import { completeBody } from "../lib/run-hook.mjs";
import { lastActionOf, progressBody, progressDue, signalOf } from "../lib/run-progress.mjs";
import { briefBody, journalEvents } from "../lib/session-brief.mjs";
import { cdTarget, gitCall } from "../lib/shell-command.mjs";
import { sessionStatePath, writeJsonFile } from "../lib/tmp-state.mjs";

const WIRE = JSON.parse(fs.readFileSync(new URL("./fixtures/run-ledger-wire.json", import.meta.url), "utf8"));
const ORIGIN = WIRE.repo.remote;
const SCOPE = { repo: repoIdentity(ORIGIN) };
// The fixture's commit: the same parent, tree, names and time make the same sha.
const FIXED_AT = "2025-12-14T08:20:00Z";

// Another person, whose commits a pull or a merge brings in.
const TEAMMATE = {
  GIT_AUTHOR_NAME: "u",
  GIT_AUTHOR_EMAIL: "u@example.com",
  GIT_COMMITTER_NAME: "u",
  GIT_COMMITTER_EMAIL: "u@example.com",
};

function tmpDir(t, prefix = "loom-run-code-") {
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), prefix)));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

/** A checkout on `branch` whose origin is `origin` (none for "") and whose
 *  committer is t@example.com, with `commit(msg, at, who)` making an empty
 *  commit at `at` (ISO, else now), by `who` (environment, else the
 *  checkout's committer), and answering its sha. */
function checkout(t, { branch = "fix/parser", origin = ORIGIN } = {}) {
  const dir = tmpDir(t);
  const env = { ...process.env, GIT_CONFIG_NOSYSTEM: "1" };
  const g = (args, extra = {}) =>
    execFileSync("git", args, { cwd: dir, encoding: "utf8", env: { ...env, ...extra } }).trim();
  g(["init", "-q", "-b", branch]);
  g(["config", "user.name", "t"]);
  g(["config", "user.email", "t@example.com"]);
  if (origin) g(["remote", "add", "origin", origin]);
  const commit = (msg, at, who = {}) => {
    const when = at ? { GIT_AUTHOR_DATE: at, GIT_COMMITTER_DATE: at } : {};
    g(["commit", "-q", "--allow-empty", "-m", msg], { ...who, ...when });
    return g(["rev-parse", "HEAD"]);
  };
  return { dir, g, commit };
}

const bash = (command, extra = {}) => ({ tool_name: "Bash", tool_input: { command }, ...extra });

test("a git call's subcommand is read past git's own options, its directory from -C, its settings from -c", () => {
  assert.deepEqual(gitCall("git commit -m 'x'"), { sub: "commit", dir: "", config: [] });
  const call = gitCall("git -C ../api -c user.name=t -c 'user.email=t@x' --no-pager commit --amend");
  assert.deepEqual(call, { sub: "commit", dir: "../api", config: ["user.name=t", "user.email=t@x"] });
  // A later relative -C is under the one before; an absolute one starts again.
  assert.equal(gitCall("git -C /work -C api push").dir, path.join("/work", "api"));
  assert.equal(gitCall("git -C /work -C /other push").dir, "/other");
  assert.deepEqual(gitCall("GIT_TRACE=1 /usr/bin/git -p log"), { sub: "log", dir: "", config: [] });
  // The repository named apart from a directory, or no subcommand: not read.
  assert.equal(gitCall("git --git-dir=/x/.git commit -m y"), null);
  assert.equal(gitCall("git --work-tree /x commit"), null);
  assert.equal(gitCall("git -C"), null);
  assert.equal(gitCall("git --version"), null);
  assert.equal(gitCall("gh pr create"), null);
  assert.equal(gitCall("legit commit"), null);
});

test("a cd is followed to the one directory it names, a Git Bash drive path as Windows names it", () => {
  assert.equal(cdTarget(["cd", "../web"]), "../web");
  assert.equal(cdTarget(["cd", "/c/work/api"], "win32"), "C:/work/api");
  assert.equal(cdTarget(["cd", "/c/work/api"], "linux"), "/c/work/api");
  assert.equal(cdTarget(["cd", "C:/Users/RUNNER~1/app"], "win32"), "C:/Users/RUNNER~1/app");
  // A directory the shell works out, an option and no directory: not followed.
  for (const dir of ["~/api", "a/$X", "`pwd`/x", "-", "-P"]) assert.equal(cdTarget(["cd", dir]), null, dir);
  assert.equal(cdTarget(["cd"]), null);
  assert.equal(cdTarget(["cd", "-P", "pkg"]), null);
});

test("a commit, a push and a pull request are read from the command, and only from a call that passed", () => {
  const cwd = path.resolve("/work/api");
  const sig = (command, extra) => codeSignalOf(extra?.event ?? "PostToolUse", bash(command, { cwd, ...extra }));
  const only = (kinds) => ({ commit: false, push: false, pr: false, ...kinds, dir: cwd, committers: [], head: "" });
  assert.deepEqual(sig('git commit -m "fix && test"'), only({ commit: true }));
  assert.deepEqual(
    sig("git add -A && git commit -m x && git push -u origin HEAD && gh pr create --fill"),
    only({ commit: true, push: true, pr: true }),
  );
  assert.deepEqual(sig("gh pr new --fill"), only({ pr: true }));
  // The directory the call ran in: a `cd` before it, git's -C, Codex's workdir.
  assert.equal(sig("cd ../web && git commit -m x").dir, path.resolve(cwd, "../web"));
  assert.equal(sig("git -C sub commit -m x").dir, path.join(cwd, "sub"));
  assert.equal(
    codeSignalOf("PostToolUse", {
      tool_name: "shell",
      tool_input: { command: ["bash", "-lc", "git commit -m x"], workdir: "pkg" },
      cwd,
    }).dir,
    path.join(cwd, "pkg"),
  );
  // A directory the shell would expand is not followed.
  assert.equal(sig('cd "$REPO" && git commit -m x'), null);
  assert.equal(sig("cd ~/api && git push"), null);
  assert.equal(sig("cd a/$SUB && git push"), null);
  // The committer addresses the command's git calls name, by -c and before the program.
  const rebased = "git -c User.Email=Agent@X.dev -c user.name=a rebase main";
  const committed = "GIT_COMMITTER_EMAIL=b@x git commit -m 'GIT_COMMITTER_EMAIL=c@x'";
  assert.deepEqual(sig(`${rebased} && ${committed}`).committers, ["agent@x.dev", "b@x"]);
  assert.deepEqual(sig("git -c committer.email=d@x push").committers, ["d@x"]);
  // The head branch a pull request names: the last one, as gh reads it, without a fork's owner.
  assert.equal(sig("gh pr create --head fix/a --fill").head, "fix/a");
  assert.equal(sig("gh pr create -H forker:fix/a").head, "fix/a");
  assert.equal(sig("gh pr create --head=fix/a -Hfix/b").head, "fix/b");
  assert.equal(sig("gh pr create -H=fix/a --title 'x -H y'").head, "fix/a");
  // One the shell works out, or that is no branch, leaves the checkout's to name it.
  for (const command of [
    'gh pr create --head "$(git branch --show-current)" --fill',
    "gh pr create --head $(git branch --show-current)",
    "gh pr create --head `git branch --show-current`",
    "gh pr create --head $BRANCH",
    'gh pr create -H "$OWNER:fix/a"',
    "gh pr create --head= --fill",
    "gh pr create -H= --fill",
    "gh pr create --fill --head",
    "gh pr create --head forker:",
  ]) {
    assert.deepEqual(sig(command), only({ pr: true }), command);
  }
  // A call that failed, by its event or its exit status, made nothing.
  assert.equal(sig("git commit -m x", { event: "PostToolUseFailure" }), null);
  assert.equal(sig("git commit -m x", { tool_response: { exit_code: 1 } }), null);
  assert.ok(sig("git commit -m x", { tool_response: { exit_code: 0 } }));
  // One that did not end in the foreground has no status: what it made is read back.
  assert.ok(sig("git commit -m x", { event: "PostToolUseFailure", error: "Command timed out after 2m 0s" }));
  // Other git calls and other tools: nothing.
  assert.equal(sig("git status && git log -1"), null);
  assert.equal(sig("echo git commit"), null);
  assert.equal(sig("gh pr view 12"), null);
  assert.equal(codeSignalOf("PostToolUse", { tool_name: "Read", tool_input: { file_path: "x" }, cwd }), null);
});

test("a commit makes the call due a report at once, outside the minute", (t) => {
  const tmp = tmpDir(t);
  const sid = "s-code-due";
  writeJsonFile(sessionStatePath("run-progress", sid, { tmp }), { at: 1e6, turn_open: true, waiting: "", seq: 1e6 });
  const due = (payload) =>
    progressDue("PostToolUse", { session_id: sid, ...payload }, { env: { LOOM_MODE: "both" }, tmp, now: 1e6 + 1 });
  assert.equal(due(bash("git commit -m x", { cwd: "/w" })), true);
  assert.equal(due(bash("gh pr create --fill", { cwd: "/w" })), true);
  assert.equal(due(bash("git status", { cwd: "/w" })), false);
  assert.deepEqual(signalOf("PostToolUse", bash("git push", { cwd: "/w" })).code.push, true);
});

test("HEAD is read back after a commit, an amend's new sha included", (t) => {
  const repo = checkout(t);
  assert.equal(commitOf(repo.dir), null, "no commit yet");
  const sha = repo.commit("Fix the flaky parser test", FIXED_AT);
  assert.deepEqual(commitOf(repo.dir), {
    sha,
    branch: "fix/parser",
    subject: "Fix the flaky parser test",
    committed_at: "2025-12-14T08:20:00.000Z",
  });
  // The user's config does not change what is read: the branch by its short name.
  repo.g(["config", "log.decorate", "full"]);
  repo.g(["config", "log.showSignature", "true"]);
  assert.equal(commitOf(repo.dir).branch, "fix/parser");
  repo.g(["commit", "-q", "--amend", "--allow-empty", "-m", "Fix it"]);
  const amended = repo.g(["rev-parse", "HEAD"]);
  assert.notEqual(amended, sha);
  const payload = bash("git commit --amend -m 'Fix it'", { cwd: repo.dir });
  const fields = codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE });
  assert.equal(fields.head_sha, amended);
  assert.deepEqual(
    fields.commits.map((c) => c.sha),
    [amended],
  );
  // A detached HEAD is on no branch.
  repo.g(["checkout", "-q", "--detach"]);
  assert.equal(commitOf(repo.dir).branch, "");
  assert.equal(commitOf(path.join(repo.dir, "missing")), null);
});

test("a subject is redacted, then cut to 200 characters", (t) => {
  const repo = checkout(t);
  const token = `ghp_${"a".repeat(36)}`;
  repo.commit(`Use ${token} for the release ${"x".repeat(300)}`);
  const { subject } = commitOf(repo.dir);
  assert.ok(!subject.includes(token));
  assert.ok(subject.includes("[redacted]"));
  assert.equal(subject.length, 200);
});

test("a commit made before the run began is not the run's, which a failed Codex commit would send", (t) => {
  const repo = checkout(t);
  repo.commit("before the session", "2025-12-14T08:00:00Z");
  const began = Date.parse("2025-12-14T09:00:00Z");
  // Codex tells no exit status: a `git commit` that made nothing reads as passed.
  const payload = {
    tool_name: "shell",
    tool_input: { command: "git commit -m x" },
    tool_response: "nothing",
    cwd: repo.dir,
  };
  assert.deepEqual(codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE, since: began }), {});
  // Made in the begin's second: the committer time counts whole seconds.
  repo.commit("in the session", "2025-12-14T09:00:00Z");
  const fields = codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE, since: began + 700 });
  assert.equal(fields.commits[0].subject, "in the session");
});

test("a commit read back after the session was off the record is one made after it came back", (t) => {
  const repo = checkout(t);
  const began = Date.parse("2025-12-14T09:00:00Z");
  // Off from 09:10 to 09:20:00.300; the agent committed while off.
  const view = {
    everOff: true,
    unreadable: false,
    spans: [[began + 600_000, began + 1_200_300]],
    inheritedBeforeMs: 0,
  };
  repo.commit("made while off", "2025-12-14T09:15:00Z");
  // Back on, a `git commit` that made nothing: under Codex, or `git commit -m x || true`.
  const payload = bash("git commit -m x || true", { cwd: repo.dir });
  const read = (since) => codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE, since });
  assert.equal(read(began).commits[0].subject, "made while off", "the run's begin alone lets it through");
  assert.deepEqual(read(onRecordSince(view, began)), {});
  // In the second the span closed: committer time counts whole seconds, so it is left out too.
  repo.commit("in the closing second", "2025-12-14T09:20:00Z");
  assert.deepEqual(read(onRecordSince(view, began)), {});
  repo.commit("back on the record", "2025-12-14T09:20:01Z");
  assert.equal(read(onRecordSince(view, began)).commits[0].subject, "back on the record");
});

test("a commit read back is the run's from its begin, from the end of the last off span, and never while one is open", () => {
  const view = (patch) => ({ everOff: false, unreadable: false, spans: [], inheritedBeforeMs: 0, ...patch });
  assert.equal(onRecordSince(view(), 5_000), 5_000);
  assert.equal(onRecordSince(view({ inheritedBeforeMs: 9_000 }), 5_000), 9_000);
  const spans = [
    [6_000, 7_500],
    [8_000, 12_001],
  ];
  assert.equal(onRecordSince(view({ everOff: true, spans }), 5_000), 13_000);
  assert.equal(onRecordSince(view({ everOff: true, spans }), 20_000), 20_000);
  // Off now, a record that cannot be read, or one that says it went off and holds no span: no commit.
  assert.equal(onRecordSince(view({ everOff: true, spans: [[6_000, null]] }), 5_000), Infinity);
  assert.equal(onRecordSince(view({ everOff: true, unreadable: true }), 5_000), Infinity);
  assert.equal(onRecordSince(view({ everOff: true }), 5_000), Infinity);
});

test("a commit another person committed is not the run's, whatever a pull or a merge brought in", (t) => {
  const repo = checkout(t);
  const start = repo.commit("base", "2025-12-14T08:00:00Z");
  const began = Date.parse("2025-12-14T09:00:00Z");
  const ours = repo.commit("ours", "2025-12-14T09:10:00Z");
  repo.commit("theirs, pulled onto the shared branch", "2025-12-14T09:20:00Z", TEAMMATE);
  const pushed = codeFields("PostToolUse", bash("git push", { cwd: repo.dir }), {
    root: repo.dir,
    scope: SCOPE,
    startHead: start,
    since: began,
  });
  assert.deepEqual(
    pushed.commits.map((c) => c.sha),
    [ours],
  );
  // HEAD is theirs: a `git commit` that made nothing after the pull sends nothing.
  const commit = codeFields("PostToolUse", bash("git commit -m x || true", { cwd: repo.dir }), {
    root: repo.dir,
    scope: SCOPE,
    since: began,
  });
  assert.deepEqual(commit, {});
  // The committer, not the author: a commit the session cherry-picked is its own.
  repo.g(["commit", "-q", "--allow-empty", "-m", "picked", "--author", "u <u@example.com>"]);
  assert.deepEqual(
    ownCommitsSince(repo.dir, start, { since: began }).map((c) => c.subject),
    ["picked", "ours"],
  );
  // Asked for anyone's, the range holds theirs too.
  assert.equal(commitsSince(repo.dir, start, { since: began }).length, 3);
  // A checkout git names no committer for reads no commit as the session's.
  repo.g(["config", "user.useConfigOnly", "true"]);
  repo.g(["config", "--unset", "user.email"]);
  assert.deepEqual(ownCommitsSince(repo.dir, start, { since: began }), []);
});

test("the cap counts the run's commits alone, under the address the commit holds", (t) => {
  const repo = checkout(t);
  const start = repo.commit("base");
  const ours = repo.commit("ours");
  for (const n of [1, 2, 3]) repo.commit(`theirs ${n}`, undefined, TEAMMATE);
  // A .mailmap that maps the checkout's committer elsewhere changes nothing.
  fs.writeFileSync(path.join(repo.dir, ".mailmap"), "Other <other@example.com> <t@example.com>\n");
  // HEAD is theirs, so the read leaves its ref names out: the branch is read apart.
  const shaBranch = (commits) => commits.map(({ sha, branch }) => ({ sha, branch }));
  const own = (opts) => shaBranch(commitsSince(repo.dir, start, { by: ["t@example.com"], ...opts }));
  assert.deepEqual(own({ max: 1 }), [{ sha: ours, branch: "fix/parser" }]);
  assert.deepEqual(shaBranch(ownCommitsSince(repo.dir, start)), [{ sha: ours, branch: "fix/parser" }]);
  // A detached HEAD is on no branch.
  repo.g(["checkout", "-q", "--detach"]);
  assert.deepEqual(own({ max: 1 }), [{ sha: ours, branch: "" }]);
});

test("a commit made under an identity the command names is the run's, where the checkout names none", (t) => {
  const repo = checkout(t);
  const start = repo.commit("base");
  repo.g(["config", "user.useConfigOnly", "true"]);
  repo.g(["config", "--unset", "user.email"]);
  const opts = { root: repo.dir, scope: SCOPE, startHead: start };
  const fields = (command) => codeFields("PostToolUse", bash(command, { cwd: repo.dir }), opts);
  const as = (email) => ({ GIT_AUTHOR_EMAIL: email, GIT_COMMITTER_EMAIL: email });
  // The session's commit and push name the identity, as one in a sandbox with none configured does.
  const agent = repo.commit("by -c", undefined, as("Agent@Example.com"));
  const named = fields("git -c user.email=agent@example.com commit -m x && git push");
  assert.equal(named.head_sha, agent);
  assert.deepEqual(
    named.commits.map((c) => c.sha),
    [agent],
  );
  const env = repo.commit("by the environment", undefined, as("bot@example.com"));
  assert.equal(fields("GIT_COMMITTER_EMAIL=bot@example.com git commit -m y").head_sha, env);
  // Named by neither, or by another address: not the run's.
  assert.deepEqual(fields("git commit -m z"), {});
  assert.deepEqual(fields("git -c user.email=other@example.com commit -m z"), {});
});

test("the range reads nothing once its time is spent", (t) => {
  const repo = checkout(t);
  const start = repo.commit("base");
  repo.commit("one");
  assert.equal(commitsSince(repo.dir, start).length, 1);
  // A timeout of 0 would let git run unbounded: no read starts.
  assert.deepEqual(commitsSince(repo.dir, start, { timeoutMs: 0 }), []);
  assert.deepEqual(ownCommitsSince(repo.dir, start, { timeoutMs: -1 }), []);
});

test("a push sends the commits since the run's start, and none without a start", (t) => {
  const repo = checkout(t);
  const start = repo.commit("base");
  const a = repo.commit("one");
  const b = repo.commit("two");
  const payload = bash("git push -u origin HEAD", { cwd: repo.dir });
  const pushed = (opts) => codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE, ...opts });
  assert.deepEqual(
    pushed({ startHead: start }).commits.map((c) => [c.sha, c.branch]),
    [
      [b, "fix/parser"],
      [a, "fix/parser"],
    ],
  );
  // A push carries no HEAD: the branch and head come with a commit or a Stop.
  assert.deepEqual(Object.keys(pushed({ startHead: start })), ["commits"]);
  // A run begun by an older plugin kept no start; a session that went off the record sends no range.
  assert.deepEqual(pushed({ startHead: "" }), {});
  assert.deepEqual(commitsSince(repo.dir, ""), []);
  assert.deepEqual(commitsSince(repo.dir, "HEAD~1"), []);
  assert.deepEqual(pushed({ startHead: start, ranges: false }), {});
  // A commit and a push in one call: HEAD once.
  const both = codeFields("PostToolUse", bash("git commit -m two && git push", { cwd: repo.dir }), {
    root: repo.dir,
    scope: SCOPE,
    startHead: start,
  });
  assert.deepEqual(
    both.commits.map((c) => c.sha),
    [b, a],
  );
  assert.equal(both.head_sha, b);
  assert.equal(commitsSince(repo.dir, start, { max: 1 }).length, 1);
});

test("the range after a rebase still lists HEAD's commits, and leaves the trunk's out", (t) => {
  const repo = checkout(t, { branch: "main" });
  const base = repo.commit("base");
  repo.g(["checkout", "-q", "-b", "fix/parser"]);
  const start = repo.commit("work before the session");
  repo.commit("one");
  // Others' work lands on the trunk, and the session rebases onto it: `start` is
  // no longer an ancestor of HEAD.
  repo.g(["checkout", "-q", "main"]);
  const theirs = repo.commit("their change");
  repo.g(["update-ref", "refs/remotes/origin/main", theirs]);
  repo.g(["checkout", "-q", "fix/parser"]);
  repo.g(["rebase", "-q", "main"]);
  const head = repo.g(["rev-parse", "HEAD"]);
  const subjects = () => commitsSince(repo.dir, start).map((c) => c.subject);
  // No remote default branch: the whole range, the trunk's commit included.
  assert.deepEqual(subjects(), ["one", "work before the session", "their change"]);
  repo.g(["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"]);
  assert.deepEqual(subjects(), ["one", "work before the session"]);
  assert.equal(commitsSince(repo.dir, start)[0].sha, head);
  assert.ok(!commitsSince(repo.dir, start).some((c) => c.sha === base));
});

test("a commit in a checkout of another repository adds nothing, one in a second checkout of this one does", (t) => {
  const repo = checkout(t);
  repo.commit("ours");
  const other = checkout(t, { origin: "https://github.com/acme/web.git" });
  other.commit("theirs");
  const fields = (dir) =>
    codeFields("PostToolUse", bash(`git -C ${dir} commit -m x`, { cwd: repo.dir }), { root: repo.dir, scope: SCOPE });
  assert.deepEqual(fields(other.dir), {});
  const clone = checkout(t, { origin: "git@github.com:Acme/API.git" });
  clone.commit("ours elsewhere");
  assert.equal(fields(clone.dir).commits[0].subject, "ours elsewhere");
  // LOOM_REPO_REMOTE names the session's repository, not every checkout's: another one is
  // the run's by its own remotes, and one with none is not.
  const scratch = checkout(t, { origin: "" });
  scratch.commit("scratch");
  const saved = process.env.LOOM_REPO_REMOTE;
  process.env.LOOM_REPO_REMOTE = ORIGIN;
  t.after(() => (saved === undefined ? delete process.env.LOOM_REPO_REMOTE : (process.env.LOOM_REPO_REMOTE = saved)));
  assert.deepEqual(fields(scratch.dir), {});
  assert.deepEqual(fields(other.dir), {});
  assert.equal(fields(clone.dir).commits[0].subject, "ours elsewhere");
});

test("the pull request is the last one gh printed, and only in the run's repository", () => {
  const canonical = WIRE.repo.canonical;
  const created =
    "Creating pull request for fix/parser into main in acme/api\n\nhttps://github.com/acme/api/pull/812\n";
  assert.equal(prNumberOf(created, canonical), 812);
  assert.equal(prNumberOf("https://github.com/Acme/API/pull/9", canonical), 9);
  // Opened in another repository: on a fork checkout whose upstream is the run's, the fork.
  assert.equal(prNumberOf("https://github.com/forker/api/pull/77\n", canonical), 0);
  // A pull request named in quoted text before the last line is not the one opened.
  const quoted = `Body: "follows https://github.com/acme/api/pull/3"\nhttps://github.com/acme/api/pull/812`;
  assert.equal(prNumberOf(quoted, canonical), 812);
  assert.equal(prNumberOf("https://github.com/acme/api/issues/5", canonical), 0);
  assert.equal(prNumberOf("https://github.com/acme/api/pull/3000000000", canonical), 0);
  assert.equal(prNumberOf("", canonical), 0);
  assert.equal(prNumberOf(created, ""), 0);
});

test("a pull request goes with the head branch its call names, else the checkout's", (t) => {
  const repo = checkout(t);
  repo.commit("ours");
  const printed = { stdout: "https://github.com/acme/api/pull/812\n" };
  const opened = (command) =>
    codeFields("PostToolUse", bash(command, { cwd: repo.dir, tool_response: printed }), {
      root: repo.dir,
      scope: SCOPE,
    });
  assert.deepEqual(opened("gh pr create --fill"), { pr_number: 812, branch: "fix/parser" });
  assert.deepEqual(opened("gh pr create --fill --head fix/other"), { pr_number: 812, branch: "fix/other" });
  assert.deepEqual(opened("gh pr create -H forker:fix/other"), { pr_number: 812, branch: "fix/other" });
  // One the shell works out is the checkout's.
  assert.deepEqual(opened('gh pr create --head "$(git branch --show-current)"'), {
    pr_number: 812,
    branch: "fix/parser",
  });
  // A credential-shaped head is redacted before it is sent.
  const secret = `ghp_${"a".repeat(36)}`;
  assert.equal(opened(`gh pr create --head ${secret}`).branch, "[redacted]");
});

test("the bodies the wire fixture records for commits, a pull request, the close and a brief are the ones the plugin builds", (t) => {
  const scope = { org: WIRE.scope.org, namespace: WIRE.scope.namespace };
  const sid = WIRE.scope.session_id;
  const r = WIRE.requests;
  const repo = checkout(t);
  const start = repo.commit("base", "2025-12-14T08:00:00Z");
  repo.commit("Fix the flaky parser test", FIXED_AT);
  const stamped = (body) => ({ at: 1, turn_open: body.turn_open, waiting: body.waiting, seq: body.signal_seq });
  const report = (payload, body) => {
    const fields = {
      last_action: lastActionOf(payload),
      ...codeFields("PostToolUse", payload, { root: repo.dir, scope: SCOPE }),
    };
    return progressBody(scope, sid, fields, { marker: stamped(body), turns: true });
  };
  const commit = bash('git commit -m "Fix the flaky parser test"', { cwd: repo.dir });
  assert.deepEqual(report(commit, r["run.progress.commit"]), r["run.progress.commit"]);
  const pr = bash("gh pr create --fill", {
    cwd: repo.dir,
    tool_response: { stdout: "https://github.com/acme/api/pull/812\n", stderr: "Creating pull request\n" },
  });
  assert.deepEqual(report(pr, r["run.progress.pr"]), r["run.progress.pr"]);
  // Off the record a report carries neither.
  const off = progressBody(scope, sid, codeFields("PostToolUse", commit, { root: repo.dir, scope: SCOPE }), {
    marker: stamped(r["run.progress.commit"]),
    turns: true,
    off: true,
  });
  assert.ok(Object.keys(off).every((k) => OFF_PROGRESS_KEYS.has(k)));
  assert.equal(offAllows("run.progress", r["run.progress.commit"]), false);
  // The close sends the commit again, from the range since the run's start.
  const complete = r["run.complete"];
  const commits = ownCommitsSince(repo.dir, start);
  assert.deepEqual(commits, r["run.progress.commit"].commits);
  const payload = { session_id: sid, reason: "exit" };
  assert.deepEqual(
    completeBody(scope, payload, complete.final_response, {}, [], null, null, { checks: complete.checks, commits }),
    complete,
  );
  assert.equal(offAllows("run.complete", complete), false);
  // The brief names the session's run.
  const brief = r["session.brief_save"];
  const briefScope = { ...scope, agent: brief.agent, project: brief.project, repo: { slug: brief.repo } };
  const events = journalEvents([
    { role: "user", content: "Fix the flaky parser test", at: "2025-12-14T08:10:00.000Z" },
    { role: "assistant", content: "Fixed the parser test.", at: "2025-12-14T08:21:00.000Z" },
  ]);
  const built = briefBody(briefScope, {
    sessionId: sid,
    runId: brief.run_id,
    branch: brief.branch,
    head: brief.head_sha,
    trigger: brief.trigger,
    events,
    cursor: brief.event_cursor,
    env: {},
  });
  assert.deepEqual(built, brief);
});
