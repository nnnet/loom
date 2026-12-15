// The commits and pull requests a session's shell calls made, as run.progress
// and run.complete take them.
//
// A `git commit` that succeeded is read back from the checkout it ran in:
// HEAD's sha, branch, subject and time, never git's output, which abbreviates
// the sha and is translated. A `git push` sends the commits made since the run
// began (`start_head`, the HEAD its begin reported), which also catches what a
// rebase or a script committed out of the hooks' sight; SessionEnd sends the
// same range with the close. A commit is the run's only when the checkout's
// own committer, or one the call names, made it after the run began, and
// after the session last came back on the record. A `gh pr create` sends the
// number of the pull request it printed, when that pull request is in the
// run's repository: the plugin reads no pull request's body.
//
// Whether a call made any of them is read from its command alone
// (`codeSignalOf`), on every tool call's host path; git runs only in the step
// that sends the report.

import path from "node:path";

import { checkoutDir, checkoutRemote, git, gitToplevel, redactHead, repoIdentity } from "./loom-client.mjs";
import { callFailed } from "./run-checks.mjs";
import { COMMIT_ID } from "./run-hook.mjs";
import {
  cdTarget,
  commandText,
  gitCall,
  listParts,
  normalizeToolName,
  programWords,
  shellWords,
} from "./shell-command.mjs";
import { visibleOutput } from "./test-report.mjs";

export const COMMITS_MAX = 50;
// What one git read of the checkout may take.
export const GIT_MS = 200;
// The bounds the server takes a branch, a commit's subject and a pull request
// number within.
export const BRANCH_MAX = 200;
const SUBJECT_MAX = 200;
const PR_NUMBER_MAX = 2_147_483_647;
// sha, committer time, committer address, ref names and subject, one commit a
// line, whatever the user's config sets: ref names short (`log.decorate=full`
// prints refs/heads/), and no signature checked (`log.showSignature` runs gpg
// on each commit).
const LOG = ["log", "--decorate=short", "--no-show-signature", "--format=%H%x1f%cI%x1f%ce%x1f%D%x1f%s"];
// A pull request's web address: host, owner, name and number.
const PR_URL = /https?:\/\/([^\s/"'<>]+)\/([^\s/"'<>]+)\/([^\s/"'<>]+)\/pull\/(\d+)/g;
// gh's option naming a pull request's head branch, as `--head x`, `--head=x`,
// `-H x`, `-Hx` or `-H=x`: a joined value is in a group, which `--head=`
// and `-H=` hold empty.
const PR_HEAD = /^(?:--head(?:=(.*))?|-H(?:=(.*)|(.+))?)$/s;
// What names the committer address of a git call's commits: a `-c` setting
// (its keys are case-insensitive), and an assignment before the program.
const COMMITTER_CONFIG = /^(?:user|committer)\.email=(.+)$/i;
const COMMITTER_ENV = /^GIT_COMMITTER_EMAIL=(.+)$/;
// callFailed's third argument, on every host: a call with no exit status
// failed only when its event says so. Codex tells none, and what a commit
// read back sends is checked instead (committersOf, onRecordSince); a call
// that did not end in the foreground has no status either way.
const MISSING_STATUS_PASSES = true;

/** Whether the words of a command part open a pull request (`gh pr create`,
 *  or its alias `gh pr new`). */
const opensPr = (words) =>
  path.basename(words[0] || "") === "gh" && words[1] === "pr" && (words[2] === "create" || words[2] === "new");

/** The head branch the words of a `gh pr create` name (`--head`, the last
 *  one as gh reads it), without the `owner:` of a fork's; "" for none, which
 *  opens the pull request from the checkout's branch, and, as cdTarget, for
 *  one the shell works out or that is no branch (`--head "$(git branch
 *  --show-current)"`, `--head "$B"`, `--head= --fill`): the checkout's
 *  branch names it then. */
function prHeadOf(words) {
  let head = "";
  for (let i = 3; i < words.length; i += 1) {
    const m = PR_HEAD.exec(words[i]);
    if (!m) continue;
    const joined = m[1] ?? m[2] ?? m[3];
    head = joined ?? words[i + 1] ?? "";
    if (joined === undefined) i += 1;
  }
  const branch = head.slice(head.indexOf(":") + 1);
  return /[$`]/.test(head) || branch.startsWith("-") ? "" : branch;
}

/** The committer addresses the git call `call` of the command part `part`
 *  names for its commits, lower-cased: a `-c user.email=…` or `-c
 *  committer.email=…`, and a `GIT_COMMITTER_EMAIL=…` before the program. */
function namedCommitters(part, call) {
  const assigned = [];
  for (const word of shellWords(part)) {
    if (!/^[A-Za-z_]\w*=/.test(word)) break;
    assigned.push(word);
  }
  return [...call.config.map((c) => COMMITTER_CONFIG.exec(c)), ...assigned.map((w) => COMMITTER_ENV.exec(w))]
    .filter(Boolean)
    .map((m) => m[1].toLowerCase());
}

/**
 * What the shell call of `payload` did that its run's report carries at once:
 * a `git commit`, a `git push`, a `gh pr create`, the directory the last
 * commit or push ran in (else the pull request's), as the command's `cd`
 * parts, git's `-C` and Codex's `workdir` place it, the committer addresses
 * its git calls name (`committers`, namedCommitters) and the head branch its
 * pull request names (`head`, prHeadOf, as written: the send step redacts
 * it). Null for a call that failed (callFailed, MISSING_STATUS_PASSES),
 * another tool, or a command that did none of them. A git call after a `cd`
 * whose directory the shell would work out (cdTarget: `cd ~/x`, `cd "$DIR"`,
 * `cd -`) is not read. Read from the payload alone: it runs on every tool
 * call's host path.
 */
export function codeSignalOf(event, payload) {
  if (normalizeToolName(payload.tool_name || "") !== "Bash") return null;
  if (callFailed(event, payload, MISSING_STATUS_PASSES) === true) return null;
  const input = payload.tool_input && typeof payload.tool_input === "object" ? payload.tool_input : {};
  let dir = path.resolve(checkoutDir(payload), typeof input.workdir === "string" ? input.workdir : "");
  const signal = { commit: false, push: false, pr: false, dir: "", committers: [], head: "" };
  for (const { part } of listParts(commandText(input))) {
    const words = programWords(part);
    if (words[0] === "cd") {
      const to = dir === null ? null : cdTarget(words);
      dir = to === null ? null : path.resolve(dir, to);
      continue;
    }
    if (dir === null) continue;
    const call = gitCall(part);
    if (call) signal.committers.push(...namedCommitters(part, call));
    if (call?.sub === "commit" || call?.sub === "push") {
      signal[call.sub] = true;
      signal.dir = path.resolve(dir, call.dir);
    } else if (opensPr(words)) {
      signal.pr = true;
      signal.dir ||= dir;
      signal.head = prHeadOf(words);
    }
  }
  return signal.commit || signal.push || signal.pr ? signal : null;
}

/** The branch a `%D` list of ref names checks out (`HEAD -> fix/parser`), ""
 *  for a detached HEAD. */
const branchOf = (refs) => (/(?:^|, )HEAD -> ([^,]+)/.exec(refs)?.[1] ?? "").slice(0, BRANCH_MAX);

/** Whether `s` is a full commit id. */
const isCommitId = (s) => typeof s === "string" && COMMIT_ID.test(s);

/** Whether the commit `c` was made at or after `since` (ms since the epoch, 0
 *  for any time), by its committer time, which counts whole seconds: a rebase
 *  or an amend makes a commit anew. */
const madeSince = (c, since) => !since || Date.parse(c.committed_at) >= Math.floor(since / 1000) * 1000;

/** The commits of a `git log` printed with LOG, each on the branch HEAD's ref
 *  names give ("" when HEAD is not among them), of those committed by an
 *  address in `by` (lower-cased; null for anyone) at or after `since`
 *  (madeSince): a line whose sha is not a full commit id is left out. */
function loggedCommits(out, { by = null, since = 0 } = {}) {
  const rows = String(out || "")
    .split("\n")
    .map((line) => line.split("\x1f"))
    .filter(([sha, , , , subject]) => COMMIT_ID.test(sha) && subject !== undefined);
  const branch = branchOf(rows.map(([, , , refs]) => refs).join(", "));
  return rows
    .filter(([, , email]) => by === null || by.includes(email.toLowerCase()))
    .map(([sha, at, , , subject]) => {
      const ms = Date.parse(at);
      return {
        sha,
        branch,
        subject: redactHead(subject, SUBJECT_MAX).slice(0, SUBJECT_MAX),
        ...(Number.isFinite(ms) ? { committed_at: new Date(ms).toISOString() } : {}),
      };
    })
    .filter((c) => madeSince(c, since));
}

/** The addresses the checkout at `dir` commits under, as a `git commit`
 *  there takes its committer from git's config and the hook's environment,
 *  lower-cased, with the ones a call names (`named`); [] when there are none,
 *  which leaves every commit out. An identity set only in the agent's own
 *  shell (an `export`, or an environment its host gives the shell alone) is
 *  not seen. */
function committersOf(dir, { named = [], timeoutMs = GIT_MS } = {}) {
  const ident = git(["var", "GIT_COMMITTER_IDENT"], dir, { timeoutMs });
  const own = (/<([^<>]*)>/.exec(ident)?.[1] ?? "").toLowerCase();
  return [...new Set([own, ...named])].filter(Boolean);
}

/** HEAD of the checkout at `dir` as a commit run.progress takes, with the
 *  branch it is on; null when git cannot read it, or when it is not one an
 *  address in `by` committed (null: anyone) at or after `since`. */
export function commitOf(dir, { by = null, since = 0, timeoutMs = GIT_MS } = {}) {
  const out = git([...LOG, "-1", "HEAD"], dir, { timeoutMs });
  return loggedCommits(out, { by, since })[0] ?? null;
}

/** The newest `max` commits HEAD of the checkout at `dir` holds that
 *  `startHead` does not, newest first, each on the branch HEAD is on, of those
 *  an address in `by` (null: anyone) committed at or after `since`; [] when
 *  `startHead` is no full commit id or git cannot read the range. A rebase
 *  that left `startHead` behind still lists HEAD's commits. Others' work that
 *  a rebase, a merge, a pull or a checkout brought in is left out: another
 *  person's commit, a commit made before `since`, and the trunk's commits
 *  (`origin/HEAD`) where the remote names its default branch. The reads share
 *  `timeoutMs`. */
export function commitsSince(dir, startHead, { by = null, since = 0, max = COMMITS_MAX, timeoutMs = GIT_MS } = {}) {
  if (!isCommitId(startHead)) return [];
  const until = Date.now() + timeoutMs;
  // Each read gets what is left, and none starts once nothing is: git given
  // a timeout of 0 runs unbounded.
  const read = (args, fallback) => {
    const ms = until - Date.now();
    return ms > 0 ? git(args, dir, { timeoutMs: ms, fallback }) : fallback;
  };
  // git leaves out others' commits before it counts `max`, so that many of
  // theirs a pull brought in do not push the run's out of the read. An address
  // matches whole, in any case, as the commit holds it (`%ce`): a .mailmap
  // rewrites none.
  const committers =
    by === null
      ? []
      : ["--no-use-mailmap", "--fixed-strings", "--regexp-ignore-case", ...by.map((a) => `--committer=<${a}>`)];
  const range = [...LOG, ...committers, `--max-count=${max}`, "HEAD", `^${startHead}`];
  // A checkout whose remote names no default branch: the range alone.
  const out = read([...range, "^refs/remotes/origin/HEAD"], null) ?? read(range, "");
  const commits = loggedCommits(out, { by, since });
  if (commits.length && !commits[0].branch) {
    // HEAD is another's commit (a pull of a teammate's work), which the read
    // left out with its ref names: the branch is read apart.
    const ref = read(["symbolic-ref", "-q", "HEAD"], "");
    const branch = (/^refs\/heads\/(.+)$/.exec(ref)?.[1] ?? "").slice(0, BRANCH_MAX);
    for (const c of commits) c.branch = branch;
  }
  return commits;
}

/** commitsSince of the commits the checkout's own committer made
 *  (committersOf), as run.complete sends them, its reads sharing
 *  `timeoutMs`. */
export function ownCommitsSince(dir, startHead, { since = 0, timeoutMs = GIT_MS } = {}) {
  if (!isCommitId(startHead)) return [];
  const until = Date.now() + timeoutMs;
  const by = committersOf(dir, { timeoutMs });
  return by.length ? commitsSince(dir, startHead, { by, since, timeoutMs: until - Date.now() }) : [];
}

/** When a commit read back starts to be the run's (madeSince's `since`): the
 *  run's begin `at`, and once the session went off the record, the second
 *  after its last span closed, so that a `git commit` that made nothing does
 *  not send a HEAD made while it was off (committer time counts whole
 *  seconds, so one made in the second the span closed is left out too).
 *  Infinity, which no commit is made since, while a span is open or the
 *  record cannot be read. `view`: the session's offView. */
export function onRecordSince(view, at) {
  const ends = view.spans.map(([, e]) => e);
  if (view.unreadable || ends.includes(null) || (view.everOff && !ends.length)) return Infinity;
  return Math.max(at || 0, view.inheritedBeforeMs, ...ends.map((e) => Math.ceil(e / 1000) * 1000));
}

/** The number of the pull request the output of `gh pr create` names: the
 *  last pull request address in it, when its repository is `canonical`
 *  (`host/owner/name`, as repoIdentity folds it); 0 for none or one of
 *  another repository. The run's repository prefers an `upstream` remote
 *  (resolveRemote), so on a fork checkout one opened on the fork is
 *  another's. */
export function prNumberOf(output, canonical) {
  const last = [...String(output ?? "").matchAll(PR_URL)].at(-1);
  if (!last || !canonical) return 0;
  const n = Number(last[4]);
  const repo = repoIdentity(`${last[1]}/${last[2]}/${last[3]}`);
  return repo?.canonical === canonical && n >= 1 && n <= PR_NUMBER_MAX ? n : 0;
}

/** Whether `dir` is in a checkout of the run's repository: the session's own
 *  checkout (`root`), or another whose own remote (checkoutRemote, whatever
 *  `LOOM_REPO_REMOTE` names) is the scope's repository: a linked worktree, a
 *  second clone. Each git read takes at most `timeoutMs`. */
function inRunRepository(dir, payload, { root, scope, timeoutMs }) {
  if (dir === path.resolve(checkoutDir(payload))) return true;
  const top = gitToplevel(dir, { timeoutMs });
  if (!top) return false;
  if (top === root) return true;
  const repo = repoIdentity(checkoutRemote(dir, { top, timeoutMs }));
  return Boolean(repo && repo.id === scope.repo?.id);
}

/**
 * What the shell call of `payload` adds to its run's report (`codeSignalOf`):
 * after a commit, HEAD as the commit with its branch and sha, unless neither
 * the checkout's committer nor one the call names made it (committersOf), or
 * it was made before `since` (ms since the epoch, onRecordSince): a commit
 * that made nothing, which Codex does not tell apart, leaves an older HEAD;
 * after a push, the commits since the run's start (`startHead`,
 * commitsSince) too, where `ranges` allows a range (a session that never went
 * off the record); after a pull request opened in the run's repository, its
 * number with its branch: the head the call names (redacted, then cut), else
 * the checkout's, as the server links the run's commits on that branch to it.
 * The branch is the run's live one, so a named head stands as the run's
 * branch, over a commit's in the same call, until the next report that
 * carries the checkout's (a Stop, a commit). A commit or push in a checkout
 * of another repository adds nothing. `root`, `scope`: the session's checkout
 * (lookupCheckout).
 */
export function codeFields(
  event,
  payload,
  { root, scope, startHead = "", since = 0, ranges = true, timeoutMs = GIT_MS } = {},
) {
  const signal = codeSignalOf(event, payload);
  if (!signal) return {};
  const fields = {};
  const range = signal.push && ranges;
  if ((signal.commit || range) && inRunRepository(signal.dir, payload, { root, scope, timeoutMs })) {
    const by = committersOf(signal.dir, { named: signal.committers, timeoutMs });
    const head = signal.commit && by.length ? commitOf(signal.dir, { by, since, timeoutMs }) : null;
    const pushed = range && by.length ? commitsSince(signal.dir, startHead, { by, since, timeoutMs }) : [];
    const commits = [...new Map([head, ...pushed].filter(Boolean).map((c) => [c.sha, c])).values()];
    if (commits.length) fields.commits = commits.slice(0, COMMITS_MAX);
    if (head) Object.assign(fields, { branch: head.branch, head_sha: head.sha });
  }
  const n = signal.pr ? prNumberOf(visibleOutput(payload), scope.repo?.canonical) : 0;
  if (n) {
    fields.pr_number = n;
    if (signal.head) fields.branch = redactHead(signal.head, BRANCH_MAX).slice(0, BRANCH_MAX);
    else if (!("branch" in fields)) {
      const head = commitOf(signal.dir, { timeoutMs });
      if (head) fields.branch = head.branch;
    }
  }
  return fields;
}
