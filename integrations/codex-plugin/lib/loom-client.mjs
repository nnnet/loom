// The plugin's shared client: settings, credentials and scope, the host
// payload, tool-shape normalization, and the one bounded transport.
//
// Zero dependencies, Node >= 18 (AbortSignal.timeout): this
// runs inside the user's coding-agent environment and must start at once.
// A hook runs on the agent's critical path against a remote server, so no
// request may outlast its bound; invalid plugin configuration refuses network work.

import { AsyncLocalStorage } from "node:async_hooks";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  chmodSync,
  lstatSync,
  mkdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { homedir, tmpdir } from "node:os";
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";

// --- bounds -------------------------------------------------------------------
// The request bound comes from the round trip SessionStart measured against
// this server (5× rtt, clamped to 3,000–8,000 ms; lib/hook-bounds.mjs), so a
// slow link gets room and a LAN client keeps the floor. LOOM_HOOK_TIMEOUT_MS
// overrides it (`loom doctor --client` flags that). The hard-exit grace
// equals the bound: the unref'd timer only fires when a request is slower
// than that, and a shorter grace would kill a fire-and-forget post before it
// left a slow link.
import { DEFAULT_BOUND_MS, boundMs, rttCachePath } from "./hook-bounds.mjs";
import { hookClient } from "./hook-client.mjs";
import { readStdinText } from "./hook-stdin.mjs";
import { claudeEndpoint, claudeEndpointOrNull, EndpointError, parseEndpoint } from "./mcp-endpoint.mjs";
import { clientOf, entrypointHeaders, hookNameHeaders, promptHeaders } from "./prompt-context.mjs";
import { normalizeToolName } from "./shell-command.mjs";
import { readJsonFile, tmpStatePath, writeJsonFile } from "./tmp-state.mjs";
// The send gate is imported, never looked up, so no request can leave before it exists.
import { armSendGate, sendBlocked } from "./off-record-gate.mjs";
import { lineHeaders, lineOf } from "./line-of-work.mjs";
import { lineageOf } from "./session-lineage.mjs";
import { typedText } from "./session-switches.mjs";
import { noteHookRan, notePromptUnrecorded, noteToolRan } from "./hook-trust.mjs";

let _rttCache;
/** The cached round trip to the hooks' server; null without one, also for an
 *  invalid endpoint, whose hooks still need a bound to exit by (a request
 *  there throws in `opUrl`). */
function readRttCache() {
  if (_rttCache !== undefined) return _rttCache;
  try {
    _rttCache = readJsonFile(rttCachePath(tmpdir(), resolveServerUrl()), null);
  } catch (error) {
    if (!(error instanceof EndpointError)) throw error;
    _rttCache = null;
  }
  return _rttCache;
}

/** The request abort bound for this process (ms). */
export function requestTimeoutMs() {
  return boundMs({ envValue: process.env.LOOM_HOOK_TIMEOUT_MS, cache: readRttCache() }).ms;
}

/** The hard exit grace for this process (ms): the request bound, unless
 *  LOOM_HOOK_EXIT_MS says otherwise. */
export function exitGraceMs() {
  const env = process.env.LOOM_HOOK_EXIT_MS || process.env.LOOM_HOOK_TIMEOUT_MS;
  return boundMs({ envValue: env, cache: readRttCache() }).ms;
}

/** Record one measured round trip for `serverUrl` (SessionStart). */
export function recordRoundTrip(serverUrl, rttMs) {
  // A failed write leaves the default bound standing.
  writeJsonFile(rttCachePath(tmpdir(), serverUrl), { rtt_ms: Math.round(Number(rttMs)), ts: Date.now() });
}

/** One `GET /v1/health` (SessionStart): `ms` is the round trip when it
 *  answered 2xx, else null; `body` is the parsed answer, or null. */
export async function probeHealth(serverUrl) {
  const started = Date.now();
  // Waited for beside the primer, so a lower LOOM_HOOK_TIMEOUT_MS bounds it too.
  const timeoutMs = Math.min(DEFAULT_BOUND_MS, requestTimeoutMs());
  const res = await requestJson(`${serverUrl}/v1/health`, { method: "GET", timeoutMs });
  const ok = res.status >= 200 && res.status < 300;
  return { ms: ok ? Date.now() - started : null, body: ok ? res.body : null };
}

// --- switches and numbers from the environment ------------------------------
const ON_WORDS = new Set(["on", "true", "1", "yes"]);
const OFF_WORDS = new Set(["off", "false", "0", "no"]);

/** A boolean setting: on/true/1/yes or off/false/0/no, any case; unset or
 *  anything else is `fallback`. */
export function envSwitch(name, fallback, env = process.env) {
  const v = String(env[name] ?? "")
    .trim()
    .toLowerCase();
  if (ON_WORDS.has(v)) return true;
  if (OFF_WORDS.has(v)) return false;
  return fallback;
}

/** A numeric setting clamped to [min, max]; unset, empty or not a number
 *  is `fallback`. */
export function envNumber(name, fallback, { min = -Infinity, max = Infinity, env = process.env } = {}) {
  const raw = String(env[name] ?? "").trim();
  const n = raw === "" ? Number.NaN : Number(raw);
  return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : fallback;
}

// --- mode and planes ----------------------------------------------------------
// What a hook sends belongs to one of three planes. `memory` is everything the
// session's memory is made of or read from: tool observations, the
// conversation, briefs, the working-memory note, the session hand-off the
// server extracts facts from, recall and a file's memories. `code` is the
// code index: the shunt, prompt pointers, the blast radius, the test gate and
// their outcome reports. `ledger` is the session's own record, the run and
// its usage counters. The install's mode picks the planes: `both` runs all
// three, `memory` and `code` run that plane and the ledger.
export const MODES = ["both", "memory", "code"];
export const PLANES = ["memory", "code", "ledger"];

/** The owned Claude endpoint's mode, which also determines its listing, and
 *  null when that endpoint is invalid. Other clients read LOOM_MODE. */
export function pluginMode(env = process.env) {
  if (claudeEntryInUse(env)) return claudeEndpointOrNull(env)?.mode ?? null;
  const v = String(env.LOOM_MODE || "")
    .trim()
    .toLowerCase();
  return MODES.includes(v) ? v : "both";
}

/** Whether the install's mode runs `plane`. Every hook script names its
 *  plane in a call to this (tests/plugin-modes.test.mjs holds each to it). */
export function planeEnabled(plane, env = process.env) {
  if (!PLANES.includes(plane)) throw new Error(`unknown plane ${plane}`);
  const mode = pluginMode(env);
  return plane === "ledger" || mode === "both" || mode === plane;
}

// --- what a prompt gets -------------------------------------------------------
// Two lookups can answer a prompt before the model reads it: the code index's
// pointers (hooks/loom-prompt-pack.mjs) and the memory recall
// (hooks/loom-prompt-recall.mjs). Each reads its switch here, the environment
// above the install option, and `prompt_context` rules both out. It rules out
// the test cost, command conventions and command cost lines of a bug report too
// (hooks/loom-prompt-rows.mjs), whose script sends no prompt text.

/** Whether the plugin may add anything to a prompt: on unless
 *  LOOM_PROMPT_CONTEXT, else the `prompt_context` option, turns it off, for a
 *  session whose prompt already carries Loom's answer. */
export function promptContextOn(env = process.env) {
  return envSwitch("LOOM_PROMPT_CONTEXT", envSwitch("CLAUDE_PLUGIN_OPTION_PROMPT_CONTEXT", true, env), env);
}

/** A setting's word as written: trimmed and in lower case, "" when unset or blank. */
const settingWord = (v) =>
  String(v ?? "")
    .trim()
    .toLowerCase();

/** The setting of the code index's pointers, `auto`, `on` or `off`:
 *  LOOM_PROMPT_PACK, else the `prompt_pack` option. `auto` when neither is
 *  set, `on` for any word `envSwitch` reads as on, and `off` for every other
 *  value. A blank variable is unset and leaves the option in force. The
 *  repository's instruction block follows this answer and the checkout's
 *  index, never `prompt_context` (lib/agent-instructions.mjs): the block is a
 *  committed file, and `prompt_context` off is one session's or one
 *  pipeline's choice. */
export function promptPointersSetting(env = process.env) {
  const v = settingWord(env.LOOM_PROMPT_PACK) || settingWord(env.CLAUDE_PLUGIN_OPTION_PROMPT_PACK) || "auto";
  if (v === "auto") return v;
  return ON_WORDS.has(v) ? "on" : "off";
}

/** What a prompt's code pointers do in this session: the setting
 *  (`promptPointersSetting`), and `off` with the prompt's context off. `on`:
 *  the hook looks the checkout up and searches where it is indexed. `auto`:
 *  it searches only where the plugin's last lookup of the checkout found it
 *  indexed, and asks nothing where it did not (hooks/loom-prompt-pack.mjs). */
export function promptPointersMode(env = process.env) {
  return promptContextOn(env) ? promptPointersSetting(env) : "off";
}

/** The recall's setting as written: LOOM_PROMPT_RECALL, else the
 *  `prompt_recall` option, trimmed and in lower case; "" when neither is set.
 *  A blank variable is unset, as for `envSwitch`, and leaves the option in force. */
function promptRecallValue(env) {
  return settingWord(env.LOOM_PROMPT_RECALL) || settingWord(env.CLAUDE_PLUGIN_OPTION_PROMPT_RECALL);
}

/** The prompt recall's mode, `first`, `on` or `off`: `first` when nothing is
 *  set, `on` for any word `envSwitch` reads as on, and `off` for every other
 *  value (`unknownRecallValue` names one that is no word of either kind). */
export function promptRecallMode(env = process.env) {
  const v = promptRecallValue(env) || "first";
  if (!promptContextOn(env)) return "off";
  if (v === "first") return v;
  return ON_WORDS.has(v) ? "on" : "off";
}

/** Whether the person asked for full session transcripts (`record_sessions`):
 *  LOOM_RECORD_SESSIONS, which `loom install --record-sessions` writes into
 *  Claude Code's settings, else the plugin option, else `record_sessions` in
 *  ~/.loom/config.json (Codex has no plugin options); off when none is set.
 *  It turns recording on once, in an own namespace nobody set it in. */
export function recordSessions(env = process.env, config = loomConfig()) {
  const fromFile = config.record_sessions === true;
  return envSwitch("LOOM_RECORD_SESSIONS", envSwitch("CLAUDE_PLUGIN_OPTION_RECORD_SESSIONS", fromFile, env), env);
}

/** A recall setting that names no mode, "" when it names one or nothing is
 *  set. `prompt_recall` is free text at install: such a value turns the recall
 *  off, and the status check prints it, so only its first characters: text
 *  pasted into the wrong option is not shown whole. */
export function unknownRecallValue(env = process.env) {
  const v = promptRecallValue(env);
  return !v || v === "first" || ON_WORDS.has(v) || OFF_WORDS.has(v) ? "" : v.slice(0, 24);
}

// --- the test gate -------------------------------------------------------------
// Read here and not in lib/test-gate.mjs: the launcher asks whether the gate
// holds stops to leave its script unloaded at a Stop.

/** What the test gate does (hooks/loom-test-gate.mjs), from LOOM_TEST_GATE,
 *  else the `stop_test_gate` option. `advise`, when nothing is set: an edited
 *  file's own test is named on the tool call that edited it, and no stop is
 *  held. `stop` (the option on): it is named, and the stop of a session
 *  that ran no test since its last code change is held once. `block`: nothing
 *  is named at edit time, and a stop is held until the named tests ran.
 *  `off`: neither. An on-word, or any other word, reads as nothing set. */
export function gateMode(env = process.env) {
  const v = String(env.LOOM_TEST_GATE ?? "")
    .trim()
    .toLowerCase();
  if (["advise", "stop", "block"].includes(v)) return v;
  if (OFF_WORDS.has(v)) return "off";
  return envSwitch("CLAUDE_PLUGIN_OPTION_STOP_TEST_GATE", false, env) ? "stop" : "advise";
}

/** Whether the gate names a file's own test, at edit time and with a prompt. */
export function gateAdvises(env = process.env) {
  return ["advise", "stop"].includes(gateMode(env));
}

/** Whether the gate may hold a stop: it asks nothing at Stop otherwise. */
export function gateHoldsStop(env = process.env) {
  return ["stop", "block"].includes(gateMode(env));
}

// --- auth + scoping ----------------------------------------------------------

// ~/.loom/config.json may hold { url, token, namespace, org }. Claude's
// configured MCP endpoint selects its destination; the file can supply its
// token and scope. Other clients use the file's URL beneath environment
// overrides. A hook's process reads it once and a host's at every call
// (loomConfig); missing files do not throw.
/** ~/.loom/config.json, or LOOM_CONFIG_FILE. */
export function loomConfigPath(env = process.env) {
  return env.LOOM_CONFIG_FILE || join(homedir(), ".loom", "config.json");
}

/** ~/.loom/token, or LOOM_API_KEY_FILE. */
export function loomTokenPath(env = process.env) {
  return env.LOOM_API_KEY_FILE || join(homedir(), ".loom", "token");
}

/** The config object in `path`; {} when it is missing or not a JSON object. */
export function readConfigFile(path) {
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8"));
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

/** Write `text` to `path` atomically, the file 0600 and a new directory 0700.
 *  Throws on failure; the caller decides what a failed write means. */
export function writePrivateFile(path, text) {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const tmp = `${path}.${process.pid}.tmp`;
  writeFileSync(tmp, text, { mode: 0o600 });
  renameSync(tmp, path);
  chmodSync(path, 0o600);
}

/** Merge `patch` into the config file at `path` (created 0600 if absent). */
export function writeConfigMerged(path, patch) {
  const next = { ...readConfigFile(path), ...patch };
  writePrivateFile(path, JSON.stringify(next, null, 2) + "\n");
  return next;
}

// Set by markHostProcess: this is a host's process, not a hook's.
let _hostProcess = false;

/** Mark this process as that of a host running the hook in it (OpenCode),
 *  whose process.execPath starts the host, not Node, and which lives as long
 *  as the host: from now on loomConfig reads the file at every call, and an
 *  agent token is renewed in this process, never by a child of it. */
export function markHostProcess() {
  _hostProcess = true;
}

// A hook's process is short-lived and reads the file once. A host's process
// (markHostProcess) reads it at every call, so a token, URL or scope saved
// while the host runs (`loom login`, `loom install`) serves its next request.
let _loomConfigCache;
export function loomConfig() {
  if (_hostProcess) return readConfigFile(loomConfigPath());
  _loomConfigCache ??= readConfigFile(loomConfigPath());
  return _loomConfigCache;
}

/** The token in the token file (`loomTokenPath`), "" when it is missing or empty. */
function tokenFileToken() {
  try {
    return readFileSync(loomTokenPath(), "utf8").trim();
  } catch {
    return "";
  }
}

/** The Loom bearer token and the lookup that supplied it (`kind`: "env",
 *  "agent", "option", "config", "file", or "" for none), in this order: env,
 *  an agent's exchanged token, the install option, the file
 *  LOOM_API_KEY_FILE names, ~/.loom/config.json, and with that variable
 *  unset ~/.loom/token. */
export function tokenLookup() {
  const fromEnv = (process.env.LOOM_API_KEY || "").trim();
  if (fromEnv) return { token: fromEnv, kind: "env" };
  // An agent signs in as itself or not at all: never as a credential a person left here.
  if (agentMode()) {
    const exchanged = agentToken();
    return { token: exchanged, kind: exchanged ? "agent" : "" };
  }
  // The plugin's install-time option: Claude Code exports
  // `userConfig` values to hook processes as CLAUDE_PLUGIN_OPTION_<KEY>.
  const fromOption = (process.env.CLAUDE_PLUGIN_OPTION_TOKEN || "").trim();
  if (fromOption) return { token: fromOption, kind: "option" };
  // A file named by environment outranks a saved token, like LOOM_API_KEY.
  const named = process.env.LOOM_API_KEY_FILE ? tokenFileToken() : "";
  if (named) return { token: named, kind: "file" };
  const fromCfg = String(loomConfig().token || "").trim();
  if (fromCfg) return { token: fromCfg, kind: "config" };
  const fromFile = tokenFileToken();
  return { token: fromFile, kind: fromFile ? "file" : "" };
}

export function resolveToken() {
  return tokenLookup().token;
}

/** Where a `tokenLookup` kind found the token, in words. */
export function tokenSourceName(kind) {
  if (kind === "config") return loomConfigPath();
  if (kind === "file") return loomTokenPath();
  return { env: "LOOM_API_KEY", agent: "the workload-token exchange", option: "the plugin's install option" }[kind];
}

// --- an agent with no Loom token of its own ------------------------------------
// LOOM_CLIENT_ID names a workload trust (`loom bot create --agent-claim`), and
// LOOM_WORKLOAD_TOKEN or LOOM_WORKLOAD_TOKEN_FILE holds the OIDC token the
// agent's control plane issued it. exchangeAgentToken exchanges that for a
// Loom token (RFC 8693; it never outlives the workload token) and saves it
// here, so nothing long-lived sits on the agent's machine.

export function agentMode(env = process.env) {
  return Boolean(env.LOOM_CLIENT_ID && (env.LOOM_WORKLOAD_TOKEN || env.LOOM_WORKLOAD_TOKEN_FILE));
}

/** The workload token as the agent holds it now; "" when unreadable. */
export function workloadToken(env = process.env) {
  try {
    return (env.LOOM_WORKLOAD_TOKEN || readFileSync(env.LOOM_WORKLOAD_TOKEN_FILE, "utf8")).trim();
  } catch {
    return "";
  }
}

export function agentTokenPath(env = process.env) {
  const key = createHash("sha256").update(String(env.LOOM_CLIENT_ID)).digest("hex").slice(0, 16);
  return join(env.HOME || homedir(), ".loom", `agent-token-${key}.json`);
}

/** The saved token is bound to the workload token it was exchanged for, so it
 *  serves only the agent holding that proof: one sharing this home, or one
 *  handed another agent's token, never gets it. A new proof is a new exchange
 *  (the Loom token never outlives the proof anyway). */
export function proofHash(env = process.env, token = workloadToken(env)) {
  return createHash("sha256").update(token).digest("hex");
}

// Renewed halfway through its life, at most five minutes before it runs out
// (a workload token may live only minutes), and used to its last half-minute
// while Loom is away; a failed renewal is not tried again for half a minute.
const AGENT_RENEW_S = 300;
const AGENT_LAST_S = 30;
const AGENT_RETRY_S = 30;

function usable(saved, env, now, minLeft) {
  // saved.server is the exchange child's resolveServerUrl(), which may differ
  // from this process's by a trailing slash.
  const ours =
    saved.client_id === env.LOOM_CLIENT_ID &&
    normalizeUrl(saved.server) === normalizeUrl(resolveServerUrl()) &&
    saved.proof === proofHash(env);
  return ours && Number(saved.exp) - now > minLeft && Boolean(saved.token);
}

function renewDue(saved) {
  return Math.min(AGENT_RENEW_S, Number(saved.ttl) / 2 || AGENT_RENEW_S);
}

// The exchange a host's process has running, so that one runs at a time.
let _exchanging = null;

/** Note on the saved token that a renewal for this proof failed at `now`:
 *  none is tried again for AGENT_RETRY_S. The mark names the proof that
 *  failed, never the saved token's. */
function markRetry(path, env, now) {
  try {
    const saved = readConfigFile(path);
    writePrivateFile(path, JSON.stringify({ ...saved, retry_proof: proofHash(env), retry_at: now + AGENT_RETRY_S }));
  } catch {
    // nowhere to note it: the next call tries again
  }
}

/** In agent mode, the saved token, renewed first when it is due. In a host's
 *  process (markHostProcess) the renewal runs in the background, one at a
 *  time (`exchange`), and the saved token serves meanwhile while it is
 *  usable. */
export function agentToken({
  env = process.env,
  renew = renewAgentToken,
  exchange = exchangeAgentToken,
  now = Date.now() / 1000,
} = {}) {
  if (!agentMode(env)) return "";
  const path = agentTokenPath(env);
  let saved = readConfigFile(path);
  if (usable(saved, env, now, renewDue(saved))) return String(saved.token);
  if (!(Number(saved.retry_at) > now && saved.retry_proof === proofHash(env))) {
    if (_hostProcess) {
      _exchanging ??= exchange({ env })
        .catch(() => false)
        .then((ok) => ok || markRetry(path, env, now))
        .finally(() => (_exchanging = null));
    } else {
      renew(env);
      saved = readConfigFile(path);
      if (usable(saved, env, now, renewDue(saved))) return String(saved.token);
      markRetry(path, env, now);
    }
  }
  return usable(saved, env, now, AGENT_LAST_S) ? String(saved.token) : "";
}

const TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange";

/** Exchange the agent's workload token for a Loom token and save it 0600
 *  where agentToken reads it. Resolves true when it did; writes nothing
 *  else. */
export async function exchangeAgentToken({ env = process.env, fetchImpl = httpFetch, now = Date.now() / 1000 } = {}) {
  const workload = workloadToken(env);
  if (!workload) return false;
  const server = resolveServerUrl();
  // httpFetch follows no redirect: one would carry the workload's proof elsewhere.
  const r = await fetchImpl(`${server}/oauth/token`, {
    method: "POST",
    headers: { "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      grant_type: TOKEN_EXCHANGE,
      client_id: env.LOOM_CLIENT_ID,
      subject_token: workload,
      subject_token_type: "urn:ietf:params:oauth:token-type:jwt",
    }).toString(),
    signal: AbortSignal.timeout(2500),
  });
  const body = r.ok ? await r.json() : {};
  if (!body.access_token) return false;
  const ttl = Number(body.expires_in || 0);
  const saved = {
    server,
    client_id: env.LOOM_CLIENT_ID,
    proof: proofHash(env, workload), // the proof sent, not the file as it is now
    token: body.access_token,
    exp: now + ttl,
    ttl,
  };
  writePrivateFile(agentTokenPath(env), JSON.stringify(saved));
  return true;
}

function renewAgentToken(env) {
  // A child, so every caller stays synchronous; once per half-life of the token.
  // A path, not the URL's pathname: that is percent-encoded (a space) and,
  // on Windows, starts with a slash before the drive.
  const script = fileURLToPath(new URL("../bin/loom-agent-token.mjs", import.meta.url));
  try {
    execFileSync(process.execPath, [script], { env, timeout: 3000, stdio: "ignore", windowsHide: true });
  } catch {
    // Loom away or the workload token refused: what is saved still serves.
  }
}

// A plugin may ship `plugin-defaults.json` at its root
// ({"server_url": "https://…"}) — the server its bundled MCP entry points at.
// The Codex plugin does (Codex has no install-time option to ask for a URL);
// the Claude Code plugin does not. Read once, never throws.
let _pluginDefaultsCache;
export function pluginDefaults(path = new URL("../plugin-defaults.json", import.meta.url)) {
  if (_pluginDefaultsCache !== undefined) return _pluginDefaultsCache;
  try {
    const parsed = JSON.parse(readFileSync(path, "utf8"));
    _pluginDefaultsCache = parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    _pluginDefaultsCache = {};
  }
  return _pluginDefaultsCache;
}

/** The repository whose code index the session uses when one is named:
 *  LOOM_CODE_REPO, the plugin's `code_repo` option (Claude Code exports it as
 *  CLAUDE_PLUGIN_OPTION_CODE_REPO), then `code_repo` in ~/.loom/config.json
 *  (the one place a Codex user can set it). `owner/name` or a remote URL; ""
 *  when none, and the checkout's own remotes decide. It is what lets a
 *  session outside any git checkout use a repository's index. */
export function resolveCodeRepo(env = process.env) {
  return String(env.LOOM_CODE_REPO || env.CLAUDE_PLUGIN_OPTION_CODE_REPO || loomConfig().code_repo || "").trim();
}

/** A base URL as the hooks compare and send it: trimmed, no trailing slash. */
export function normalizeUrl(url) {
  return String(url || "")
    .trim()
    .replace(/\/+$/, "");
}

/** Whether this process belongs to Claude Code's configured plugin entry. */
export function claudeEntryInUse(env = process.env) {
  return (
    !pluginDefaults().server_url &&
    hookClient(process.argv, env) === "claude-code" &&
    Boolean(
      env.CLAUDE_PLUGIN_ROOT ||
        env.CLAUDE_PLUGIN_OPTION_SERVER_URL !== undefined ||
        env.CLAUDE_CODE_MCP_SERVER_URL !== undefined,
    )
  );
}

/** The base a `server_url` option names for a client that reads it as a base
 *  URL: a complete MCP endpoint's base (Claude Code's plugin under another
 *  client name), else the value as given. */
export function optionBase(value) {
  if (!value) return "";
  try {
    return parseEndpoint(value).base;
  } catch {
    return value;
  }
}

let hooksBase = "";

/** For a command in the agent's shell: the hooks' base exactly as their
 *  endpoint gives it (`useHooksServer`), which `resolveServerUrl` returns
 *  unnormalized, as the hooks use it. */
export function useHooksBase(base) {
  hooksBase = base;
  process.env.LOOM_BASE_URL = base;
}

/** Claude's endpoint selects its control-plane base. Other clients keep the
 *  environment/config/default base-URL contract. */
export function resolveServerUrl() {
  if (claudeEntryInUse()) return claudeEndpoint().base;
  if (hooksBase) return hooksBase;
  return normalizeUrl(
    process.env.LOOM_BASE_URL ||
      optionBase(process.env.CLAUDE_PLUGIN_OPTION_SERVER_URL) ||
      loomConfig().url ||
      pluginDefaults().server_url ||
      "http://localhost:7777",
  );
}

/**
 * Best-effort decode of a JWT's claims — read-only, NO signature check (the
 * server verifies; this is just to read org/namespace so the user doesn't
 * have to re-declare identity the token already carries). Returns {} on any
 * malformed input.
 */
export function decodeTokenClaims(token) {
  try {
    const part = (token || "").split(".")[1];
    if (!part) return {};
    const b64 = part.replace(/-/g, "+").replace(/_/g, "/");
    const padded = b64.padEnd(Math.ceil(b64.length / 4) * 4, "=");
    return JSON.parse(Buffer.from(padded, "base64").toString("utf8")) || {};
  } catch {
    return {};
  }
}

/** The token's `jti`, the id Loom revokes it by: what a cache or a spool names
 *  a token by, so nothing derived from its secret is hashed or kept. "" for a
 *  token without one, such as an outside issuer's. */
export function tokenId(token) {
  const { jti } = decodeTokenClaims(token);
  return typeof jti === "string" ? jti : "";
}

/**
 * Project-scoping resolver. The git-toplevel basename becomes the project
 * name; sibling repos stay isolated. Precedence:
 *   1. LOOM_PROJECT_NAME (explicit override)
 *   2. `git rev-parse --show-toplevel` basename
 *   3. cwd basename
 * Bounded git call — never blocks the hook for more than ~1s.
 */
export function resolveProject(cwd, { top } = {}) {
  const dir = dirOf(cwd);
  const override = (process.env.LOOM_PROJECT_NAME || "").trim();
  if (override) return override;
  const root = top === undefined ? gitToplevel(dir) : top;
  return basename(gitSpelling.get(root) || root || dir) || "default";
}

// --- the repository's stable identity -------------------------
// The project name is the checkout's folder name: two clones of different
// repositories both called `app` share it, and a renamed clone forks its own
// history. The git remote is what stays the same across clones and renames,
// so every capture also carries `repo:<10 hex of sha256(normalised remote)>`
// and the readers can scope on it. The normalisation folds every URL shape of
// one repository onto one string: scheme, user, `.git`, trailing slash and
// case are dropped; ssh `host:owner/name` and https `host/owner/name` agree.

/** {id, slug, canonical} for a git remote URL, or null when it has no host/owner/name. */
export function repoIdentity(remoteUrl) {
  let u = String(remoteUrl || "").trim();
  if (!u) return null;
  u = u.replace(/^[a-z+]+:\/\//i, ""); // https://, ssh://, git+ssh://
  u = u.replace(/^[^@/]+@/, ""); // git@ / user@
  u = u.replace(/:(\d+)?\//, "/"); // host:port/ → host/ ; host:owner → host/owner
  u = u.replace(/:/, "/");
  u = u
    .replace(/\/+$/, "")
    .replace(/\.git$/i, "")
    .replace(/\/+$/, "")
    .toLowerCase();
  const parts = u.split("/").filter(Boolean);
  if (parts.length < 3) return null;
  const canonical = parts.slice(0, 3).join("/");
  const id = createHash("sha256").update(canonical).digest("hex").slice(0, 10);
  return { id, slug: `${parts[1]}/${parts[2]}`, canonical };
}

/** A payload's `cwd` when it is a non-empty string, else this process's. */
function dirOf(cwd) {
  return typeof cwd === "string" && cwd.trim() ? cwd : process.cwd();
}

/** The directory the session opened (the payload's `cwd`), else `fallback`:
 *  hooks start in whatever directory the host chose. */
export function checkoutDir(payload, fallback = process.cwd()) {
  const cwd = payload && typeof payload.cwd === "string" ? payload.cwd.trim() : "";
  return cwd || fallback;
}

/** One bounded git call's stdout, trimmed unless `raw` (a diff or porcelain
 *  output keeps its bytes); `fallback` when git is missing, the directory is not a
 *  repository, or the call fails, times out or writes past `maxBuffer`. */
export function git(args, cwd, { timeoutMs = 1500, raw = false, maxBuffer = 16 * 1024 * 1024, fallback = "" } = {}) {
  try {
    const out = execFileSync("git", args, {
      cwd: dirOf(cwd),
      encoding: "utf8",
      timeout: timeoutMs,
      maxBuffer,
      stdio: ["ignore", "pipe", "ignore"],
      windowsHide: true,
    });
    return raw ? out : out.trim();
  } catch {
    return fallback;
  }
}

/** `p` as the file system names it: symlinks resolved, letter case on macOS
 *  and Windows and, on Windows, long names and backslashes. Two spellings of
 *  one place (macOS /tmp and /private/tmp, a Windows 8.3 temp path, git's C:/
 *  form) come out equal. The part of `p` that does not exist yet is kept as
 *  given. */
export function realPath(p) {
  let head = resolve(String(p));
  const rest = [];
  for (;;) {
    try {
      return join(realpathSync.native(head), ...rest);
    } catch {
      const up = dirname(head);
      if (up === head) return resolve(String(p));
      rest.unshift(basename(head));
      head = up;
    }
  }
}

export function isDirectory(p) {
  try {
    return statSync(p).isDirectory();
  } catch {
    return false;
  }
}

function isSymlink(p) {
  try {
    return lstatSync(p).isSymbolicLink();
  } catch {
    return false;
  }
}

/** `p` relative to `root` with `/` separators ("" for the root itself), or
 *  null when `p` lies outside it. Both are compared as realPath names them,
 *  so a payload path and git's toplevel agree however each is spelled; when
 *  `p` itself is a symlink to a file its own name is kept, so one in the
 *  checkout (a virtualenv's bin/python) stays where it is. */
export function pathUnder(root, p) {
  if (!root || !p) return null;
  const abs = resolve(String(p));
  const keepName = isSymlink(abs) && !isDirectory(abs);
  const rel = relative(realPath(root), keepName ? join(realPath(dirname(abs)), basename(abs)) : realPath(abs));
  if (rel === ".." || rel.startsWith(`..${sep}`) || isAbsolute(rel)) return null;
  return rel.split(sep).join("/");
}

// The toplevel as git printed it, by its realPath: the project name is that
// folder's name as git spells it, so a changed spelling (letter case, an 8.3
// name on Windows) never moves a project to another namespace.
const gitSpelling = new Map();

/** The checkout root for `cwd`, as realPath names it; "" outside a
 *  repository. `timeoutMs` bounds the git read (`git`'s default when
 *  unset). */
export function gitToplevel(cwd, { timeoutMs } = {}) {
  // Scripts sharing a process ask about one directory: one git call for all.
  const key = String(cwd ?? "");
  if (shared && shared.tops.has(key)) return shared.tops.get(key);
  const top = git(["rev-parse", "--show-toplevel"], cwd, { timeoutMs });
  const real = top ? realPath(top) : "";
  if (real) gitSpelling.set(real, top);
  if (shared) shared.tops.set(key, real);
  return real;
}

/** The state file of `kind` that every process shares for the checkout at
 *  `root`: $TMPDIR/loom-<kind>-<sha1(root)[0:12]>.json. A root path is keyed
 *  as realPath names it, so every spelling of one checkout shares the file. */
export function checkoutStatePath(kind, root, tmp = tmpdir()) {
  return tmpStatePath(kind, rootKey(root), { tmp });
}

/** A checkout's key: its root as realPath names it; any other key as it is. */
const rootKey = (root) => (isAbsolute(String(root)) ? realPath(root) : String(root));

/** The state file of `kind` for what one server answered one token about the
 *  checkout at `root`: named, as every state file is, by a short hash of its
 *  key (`tmpStatePath`), here the checkout's root, the server's URL and the
 *  token's `tokenId` (the token itself for one without a jti). Which
 *  repositories a lookup lists depends on all three, so two sessions in one
 *  checkout that talk to different servers, or as different principals, never
 *  read each other's answer.
 *  `asked` is {serverUrl, token}; unset, this process's own. */
export function askedStatePath(kind, root, tmp = tmpdir(), asked = {}) {
  const server = normalizeUrl(asked.serverUrl ?? resolveServerUrl());
  const token = asked.token ?? resolveToken();
  return tmpStatePath(kind, `${rootKey(root)}\n${server}\n${tokenId(token) || token}`, { tmp });
}

/** The repository cache the hooks of one checkout share for one server and
 *  one token (lib/repo-scope.mjs reads and writes it). */
export function shuntCachePath(root, tmp = tmpdir(), asked = {}) {
  return askedStatePath("shunt", root, tmp, asked);
}

/** The remote URL of the repository the checkout's index
 *  resolved to, from the shared cache (no network call): the remote that
 *  matched (`upstream`, `remote:<name>`), or the GitHub upstream of a fork
 *  (`fork_of`); `origin` for an origin or override match, or when the entry names
 *  none. "" when
 *  the cache holds no indexed entry. */
function indexedRemoteUrl(dir, tmp, root, timeoutMs) {
  if (!root) return "";
  const c = readJsonFile(shuntCachePath(root, tmp), null);
  if (!c || c.indexed !== true || !c.repo) return "";
  const via = String(c.matchedVia || "origin");
  if (via === "fork_of") return `https://github.com/${c.repo}`;
  const name = via === "upstream" ? "upstream" : via.startsWith("remote:") ? via.slice(7) : "origin";
  return git(["config", "--get", `remote.${name}.url`], dir, { timeoutMs });
}

/** The URL of the first remote in `git remote` order that has one, the order
 *  the index lookup tries the remotes other than `origin` and `upstream` in
 *  (lib/repo-scope.mjs); "" with none. */
function firstRemoteUrl(dir, timeoutMs) {
  for (const name of git(["remote"], dir, { timeoutMs }).split("\n").filter(Boolean)) {
    const url = git(["config", "--get", `remote.${name}.url`], dir, { timeoutMs });
    if (url) return url;
  }
  return "";
}

/** The URL the checkout's repository identity comes from ("" when not a repo
 *  / no remote); bounded. `LOOM_REPO_REMOTE` wins; else checkoutRemote. */
export function resolveRemote(cwd, opts = {}) {
  return (process.env.LOOM_REPO_REMOTE || "").trim() || checkoutRemote(cwd, opts);
}

/** The URL of the checkout's own remote that resolveRemote takes when no
 *  `LOOM_REPO_REMOTE` is set ("" when not a repo / no remote): the remote the
 *  shared index resolution matched (a fork's upstream); else the `upstream`
 *  remote over `origin`, so a fork and an upstream checkout tag their
 *  memories with one `repo:<id>`; else the first remote, so a checkout that
 *  names its remotes otherwise has an identity whether or not an index match
 *  is cached. `timeoutMs` bounds each git read (`git`'s default when
 *  unset). */
export function checkoutRemote(cwd, { tmp = tmpdir(), top, timeoutMs } = {}) {
  const dir = dirOf(cwd);
  return (
    indexedRemoteUrl(dir, tmp, top === undefined ? gitToplevel(dir, { timeoutMs }) : top, timeoutMs) ||
    git(["config", "--get", "remote.upstream.url"], dir, { timeoutMs }) ||
    git(["config", "--get", "remote.origin.url"], dir, { timeoutMs }) ||
    firstRemoteUrl(dir, timeoutMs)
  );
}

/** cwd relative to the git toplevel ("" at the root or outside a repo). */
export function resolveRelDir(cwd, { top } = {}) {
  const dir = dirOf(cwd);
  const root = top === undefined ? gitToplevel(dir) : top;
  if (!root) return "";
  return pathUnder(root, dir) ?? "";
}

/**
 * How the project maps onto Loom's identity tuple. Loom's governance
 * (org/namespace/agent) is unchanged; this only adds the per-repo
 * convenience scoping the coding agent gets for free.
 *
 * LOOM_PROJECT_SCOPE:
 *   "tag"       (default) — one shared namespace, project carried as a tag.
 *   "namespace" — project basename becomes the namespace itself.
 *
 * `repo` ({id, slug} from the remote, or null) and `relDir` ride along in
 * both modes; the `repo:<id>` tag joins the project tag in tag mode. `top`:
 * the checkout's root (gitToplevel), when the caller has looked it up.
 */
export function resolveScope(cwd, { top } = {}) {
  if (!shared) return scopeFor(cwd, top);
  // Scripts sharing a process ask about one directory: its git lookups run
  // once, not once per script with the others' requests waiting behind them.
  const key = String(cwd ?? "");
  if (!shared.scopes.has(key)) shared.scopes.set(key, scopeFor(cwd, top));
  const scope = shared.scopes.get(key);
  return { ...scope, tags: [...scope.tags] };
}

// The toplevel is looked up once: project, remote and relDir all need it.
function scopeFor(cwd, top = gitToplevel(cwd)) {
  const project = resolveProject(cwd, { top });
  const repo = repoIdentity(resolveRemote(cwd, { top }));
  const relDir = resolveRelDir(cwd, { top });
  const mode = (process.env.LOOM_PROJECT_SCOPE || "tag").trim();
  // Identity defaults derive from the token's own claims, so a user only
  // needs a token — no LOOM_ORG / LOOM_NAMESPACE to export. Explicit env
  // still wins. A wildcard ('*') namespace claim is skipped (not a real
  // workspace) so we fall back to the 'coding' default.
  const claims = decodeTokenClaims(resolveToken());
  const claimNs = Array.isArray(claims.namespaces) ? claims.namespaces.find((n) => n && n !== "*") : "";
  // An agent's identity is its own token's: never the scope a person saved here.
  const cfg = agentMode() ? {} : loomConfig();
  const org = (process.env.LOOM_ORG || String(cfg.org || "") || claims.org || "default").trim();
  const agent = (process.env.LOOM_AGENT || String(cfg.agent || "") || hookClient()).trim();
  const baseNs = (process.env.LOOM_NAMESPACE || String(cfg.namespace || "") || claimNs || "coding").trim();
  if (mode === "namespace") {
    return { org, namespace: project, agent, project, repo, relDir, tags: repo ? [`repo:${repo.id}`] : [] };
  }
  const tags = [`project:${project}`];
  if (repo) tags.push(`repo:${repo.id}`);
  return { org, namespace: baseNs, agent, project, repo, relDir, tags };
}

const _RUN_PREFIX = { "claude-code": "cc", codex: "cx" };

/** The run-id prefix for a client: `cc-<session>` for Claude Code,
 *  `cx-<session>` for Codex, `cc-` for anything else. */
export function runPrefixFor(client) {
  return _RUN_PREFIX[String(client || "")] || "cc";
}

// The clients whose instruction files the server knows how to read.
const _INSTRUCTION_CLIENTS = new Set(["claude-code", "codex"]);

/** The headers that tell the server which repository and coding agent a
 *  request comes from, so it leaves out the memories that repository's
 *  instruction files already carry for that agent: `X-Loom-Repo: repo:<id>`
 *  for a scope with a repository, and `X-Loom-Client` beside it for
 *  `claude-code` or `codex`. {} without a repository. A caller passes the
 *  scope it resolved: one process can resolve several directories, so the
 *  headers are never kept anywhere between requests. A server that does not
 *  read them ignores them. */
export function repoHeader(scope, client = hookClient()) {
  if (!scope?.repo) return {};
  const headers = { "X-Loom-Repo": `repo:${scope.repo.id}` };
  if (_INSTRUCTION_CLIENTS.has(client)) headers["X-Loom-Client"] = client;
  return headers;
}

// --- tool-input shapes across clients -----------------------------------------
// Codex edits files through `apply_patch`, whose input is the patch text; the
// shell tool's name and command are read by lib/shell-command.mjs.

/** File paths named by an apply_patch envelope (`*** Update File: path`,
 *  `*** Add File:`, `*** Delete File:`), in order, bounded. */
export function patchFiles(text) {
  const out = [];
  const re = /^\*\*\* (?:Update|Add|Delete) File: (.+)$/gm;
  let m;
  while ((m = re.exec(String(text || ""))) !== null && out.length < 16) out.push(m[1].trim());
  return out;
}

// --- heuristic typing (ZERO-TOKEN; no LLM on the capture path) ---------------
// Capture runs no model: type and file extraction are heuristics over the
// tool name and inputs. LLM extraction/embedding/conflict-detection
// is deferred to Loom's async worker / session-end batch, server-side.

const _EDIT_TOOLS = new Set(["Edit", "Write", "MultiEdit", "NotebookEdit", "str_replace_editor", "apply_patch"]);
// PowerShell is Claude Code's shell tool on Windows without Git Bash.
const _RUN_TOOLS = new Set([
  "Bash",
  "BashOutput",
  "PowerShell",
  "Shell",
  "command_run",
  "shell",
  "exec_command",
  "local_shell",
]);
const _FETCH_TOOLS = new Set(["WebFetch", "WebSearch", "Fetch"]);
const _READ_TOOLS = new Set(["Read", "Grep", "Glob", "LS"]);

/** Map a tool name + error flag to an episodic action type. */
export function inferActionType(toolName, isError) {
  if (isError) return "error";
  const name = normalizeToolName(toolName);
  if (_EDIT_TOOLS.has(name)) return "file_edit";
  if (_RUN_TOOLS.has(name)) return "command_run";
  if (_FETCH_TOOLS.has(name)) return "web_fetch";
  if (_READ_TOOLS.has(name)) return "file_read";
  return "tool_action";
}

/** Pull file paths out of a tool-input object (best-effort, bounded). */
export function extractFiles(toolInput) {
  if (!toolInput || typeof toolInput !== "object") return [];
  const keys = ["file_path", "path", "filePath", "notebook_path", "file", "filename"];
  const out = new Set();
  for (const k of keys) {
    const v = toolInput[k];
    if (typeof v === "string" && v.trim()) out.add(v.trim());
  }
  // apply_patch: the paths are inside the patch text
  for (const k of ["input", "patch"]) {
    const v = toolInput[k];
    if (typeof v === "string" && v.includes("*** Begin Patch")) for (const p of patchFiles(v)) out.add(p);
  }
  // MultiEdit / batch shapes
  if (Array.isArray(toolInput.edits)) {
    for (const e of toolInput.edits) {
      if (e && typeof e.file_path === "string") out.add(e.file_path);
    }
  }
  return [...out].slice(0, 16);
}

/** Truncate a narrative to a bounded length (no token spend). */
/** Text of one content block. A text block is its text. An image block is a
 *  placeholder that keeps the pointer and drops the bytes — "[image: image/png]"
 *  or "[image: image/png https://…]" for a URL source — so the turn records that
 *  a picture was shown where it was shown (0.03–0.14% of coding-agent turns
 *  carry one; dropping them would be silent). Other kinds
 *  (tool_use, thinking, tool_result) are scaffolding and yield "". */
export function blockText(b) {
  if (!b || typeof b !== "object") return "";
  if (b.type === "text" && typeof b.text === "string") return b.text;
  if (b.type === "image") {
    const src = b.source && typeof b.source === "object" ? b.source : {};
    const mediaType = typeof src.media_type === "string" && src.media_type ? src.media_type : "image";
    const where = src.type === "url" && typeof src.url === "string" ? ` ${src.url}` : "";
    return `[image: ${mediaType}${where}]`;
  }
  return "";
}

/** A message's content as text: a string read whole, an array as its blocks'
 *  text joined by newlines (image placeholders included), where `read` reads
 *  a string and each text block. */
function readContent(content, read) {
  if (typeof content === "string") return read(content);
  if (!Array.isArray(content)) return "";
  return content
    .map((b) => (b?.type === "text" && typeof b.text === "string" ? read(b.text) : blockText(b)).trim())
    .filter(Boolean)
    .join("\n");
}

const asWritten = (text) => text;

/** The readable text of a message's content: a string as-is, an array as its
 *  blocks' text joined by newlines (image placeholders included). */
export function contentText(content) {
  return readContent(content, asWritten);
}

/** A Claude Code user row's text, trimmed. A prompt the person typed reads
 *  each text without the client blocks that open it (`typedText`), so an
 *  IDE's open-file or selection block or a system reminder before the prompt
 *  neither hides the prompt nor joins it. A row the client wrote (`isMeta`)
 *  reads as written: one that opens with a tag still opens with it, and the
 *  readers pass it over. */
export function userRowText(o) {
  return readContent(o?.message?.content, o?.isMeta ? asWritten : typedText).trim();
}

/** Image blocks carried inside tool_result blocks — a Read of a PNG, a
 *  screenshot tool. Zero when the content holds none. */
export function toolResultImageCount(content) {
  if (!Array.isArray(content)) return 0;
  let n = 0;
  for (const b of content) {
    if (!b || b.type !== "tool_result" || !Array.isArray(b.content)) continue;
    n += b.content.filter((x) => x && x.type === "image").length;
  }
  return n;
}

/** Placeholder turn for tool results that returned images: the pointer that
 *  "an image came back here", as its own `tool` turn, or null when none did. */
export function toolImageTurn(content) {
  const n = toolResultImageCount(content);
  if (!n) return null;
  return { role: "tool", content: `[image: ${n} image result${n === 1 ? "" : "s"} returned by a tool]` };
}

export function truncate(text, max = 2000) {
  const s = typeof text === "string" ? text : JSON.stringify(text ?? "");
  if (s.length <= max) return s;
  return s.slice(0, max - 14).trimEnd() + "\n…[truncated]";
}

const _hookEntryHeaders = entrypointHeaders(process.argv[1], fileURLToPath(new URL("../hooks/", import.meta.url)));
// The hook call this process's requests serve, as attributeHook set it: its
// payload, which names the line of work, and the headers that name the call.
const NO_CALL = Object.freeze({ payload: null, headers: _hookEntryHeaders });
let _hookCall = NO_CALL;
// The script a shared hook process is running (runHooksTogether), so each names itself.
const _hookScript = new AsyncLocalStorage();
// Set in asHookScript: the requests serve no hook call.
const _noCall = new AsyncLocalStorage();
const hookCall = () => (_noCall.getStore() ? NO_CALL : _hookCall);
// The line of work of each payload, read on the first request that needs it:
// a hook that sends nothing runs no git.
const _hookLines = new Map();
const _lineHeaders = new WeakMap();
// A host's process judges calls of many sessions and directories for as long
// as it runs: past this many lines the memo starts again.
export const HOOK_LINES_MAX = 256;

/** The line of work of `payload`'s session and checkout (lib/line-of-work.mjs),
 *  computed once per session and directory in a process: `PreToolUse` runs on
 *  every tool call. A null line without a payload. */
export function hookLine(payload = hookCall().payload) {
  if (!payload) return null;
  const key = `${String(payload.session_id ?? "")}\0${dirOf(payload.cwd)}`;
  if (!_hookLines.has(key)) {
    if (_hookLines.size >= HOOK_LINES_MAX) _hookLines.clear();
    _hookLines.set(key, lineOf(payload, { git, resolveScope, lineageOf }));
  }
  return _hookLines.get(key);
}

/** The line headers a hook's requests carry: repository, branch and lineage,
 *  and the client beside a repository, as `repoHeader` names it; computed once
 *  per line. The client is the one promptHeaders names (clientOf): the code
 *  hook's call's, else the hook's own, since a hook run inside its host's
 *  process has no arguments of its own. {} outside a hook, and on any error: a
 *  request is never held back by its line. */
function hookLineHeaders() {
  try {
    const { payload } = hookCall();
    const line = hookLine(payload);
    if (!line) return {};
    if (!_lineHeaders.has(line)) {
      const headers = lineHeaders(line, (value) => redactSecrets(value));
      const client = clientOf(payload);
      if (headers["X-Loom-Repo"] && _INSTRUCTION_CLIENTS.has(client)) headers["X-Loom-Client"] = client;
      _lineHeaders.set(line, headers);
    }
    return { ..._lineHeaders.get(line) };
  } catch {
    return {};
  }
}

// --- transport ----------------------------------------------------------------
// Every request the plugin makes goes through requestJson: one bound, one
// header set, one error shape. Endpoint validation can throw before requestJson.

const require = createRequire(import.meta.url);

/**
 * One request over node:http or node:https, by the URL's scheme, answered in
 * the part of fetch's shape the plugin reads: `status`, `ok` and `json()`.
 * Not fetch itself: a process that called fetch stays alive tens of
 * milliseconds after its last write, and a hook's client waits for its exit.
 * It sends the headers fetch added that a server or a proxy in front of it
 * acts on, and reads a gzip answer. A redirect is answered as its 3xx status
 * and never followed, so nothing sent reaches another host. The modules load
 * at the first request, through require: importing node:http as an ES module
 * loads fetch's client with it.
 */
export function httpFetch(url, { method = "GET", headers = {}, body, signal } = {}) {
  return new Promise((resolve, reject) => {
    const target = new URL(url);
    const { request } = require(target.protocol === "https:" ? "node:https" : "node:http");
    const sent = { accept: "*/*", "accept-encoding": "gzip", "user-agent": "node", ...headers };
    const req = request(target, { method, headers: sent }, (res) => {
      const read = new Promise((done, failed) => {
        const chunks = [];
        res.on("data", (chunk) => chunks.push(chunk));
        res.on("end", () => done(Buffer.concat(chunks)));
        res.on("error", failed);
      });
      read.catch(() => {}); // a caller that reads no body must not see a broken one as an unhandled rejection
      resolve({
        status: res.statusCode,
        ok: res.statusCode >= 200 && res.statusCode < 300,
        json: async () => {
          const raw = await read;
          const gzip = res.headers["content-encoding"] === "gzip";
          return JSON.parse(String(gzip ? require("node:zlib").gunzipSync(raw) : raw));
        },
      });
    });
    req.on("error", reject);
    // The signal's own reason, so a timeout reads as one; this ends a body still arriving too.
    signal?.addEventListener("abort", () => req.destroy(signal.reason), { once: true });
    req.end(body);
  });
}

/**
 * One bounded JSON request: `{ status, body, error }`, status 0 when no
 * response arrived (refused, reset, timed out); body null when the response
 * was not JSON. The bound covers reading the body too.
 */
export async function requestJson(
  url,
  { method = "POST", body, token = "", timeoutMs = requestTimeoutMs(), headers = {}, fetchImpl = httpFetch } = {},
) {
  // A session off the record sends only its ledger mark (lib/off-record-gate.mjs).
  const blocked = sendBlocked(url, body);
  if (blocked) return blocked;
  // Only past the gate: a blocked request spawns no git for its line.
  const line = hookLineHeaders();
  try {
    const res = await fetchImpl(url, {
      method,
      headers: {
        ...(body === undefined ? {} : { "content-type": "application/json" }),
        ...(token ? { authorization: `Bearer ${token}` } : {}),
        ...hookCall().headers,
        ...hookNameHeaders(_hookScript.getStore()),
        ...line,
        ...headers,
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    let parsed = null;
    try {
      parsed = await res.json();
    } catch {
      /* an error body may not be JSON */
    }
    return { status: res.status, body: parsed };
  } catch (e) {
    // A host whose every address refused fails with an error that has no message: its causes are in `errors`.
    const cause = e?.message || e?.errors?.map((one) => one.message).join(", ");
    return { status: 0, body: null, error: String(cause || e) };
  }
}

/** The op's URL on `serverUrl`, else on the hooks' server. Under Claude Code's
 *  entry a caller's server must be the endpoint's base: the token goes to no
 *  other, and an invalid endpoint throws before any request. */
function opUrl(opName, serverUrl) {
  const configured = resolveServerUrl();
  if (claudeEntryInUse() && serverUrl && serverUrl !== configured) throw new EndpointError();
  return `${serverUrl || configured}/v1/${opName}`;
}

/**
 * POST a wire op and RETURN IMMEDIATELY: the request is detached, bounded by
 * requestTimeoutMs() (or a tighter `timeoutMs`), and its outcome ignored. A
 * capture hook never awaits it; its unref'd exit timer (scheduleExit) keeps
 * a slow socket from holding the host.
 */
export function postFireAndForget(opName, body, { token, serverUrl, timeoutMs } = {}) {
  const bearer = token || resolveToken();
  if (!bearer) return; // no credential: do nothing
  const bound = Math.min(Number(timeoutMs) > 0 ? Number(timeoutMs) : requestTimeoutMs(), requestTimeoutMs());
  void requestJson(opUrl(opName, serverUrl), {
    body,
    token: bearer,
    timeoutMs: bound,
    headers: { "x-request-id": `loomhook-${Date.now()}-${Math.random().toString(36).slice(2, 8)}` },
  });
}

/**
 * POST a wire op whose answer the caller needs (the primer, a gate's
 * verdict): the parsed body of a 2xx answer, else null. `timeoutMs` may
 * exceed the default for a caller that runs rarely (the repository lookup).
 */
export async function postBounded(opName, body, opts = {}) {
  const res = await postBoundedResult(opName, body, opts);
  return res.status >= 200 && res.status < 300 && res.body && typeof res.body === "object" ? res.body : null;
}

/** postBounded's answer with its status: 0 for no token, a timeout or a network error.
 *  `headers` are added to this one request (repoHeader). */
export async function postBoundedResult(opName, body, { token, serverUrl, timeoutMs, headers } = {}) {
  const bearer = token || resolveToken();
  if (!bearer) return { status: 0, body: null };
  const bound = Number(timeoutMs) > 0 ? Number(timeoutMs) : requestTimeoutMs();
  return requestJson(opUrl(opName, serverUrl), { body, token: bearer, timeoutMs: bound, headers });
}

// --- diagnostics ------------------------------------------------------------

// Best effort, not a guarantee: common credential shapes only. A secret in
// another shape still reaches the server, whose blacklist and sensitivity
// sweep are the next line. Every open-ended run is bounded ({0,64} and the
// like): an unbounded one retried from each start is quadratic on a long
// tool output.
const PRIVATE_KEY_RE = /-----BEGIN [A-Z ]{0,40}PRIVATE KEY-----[\s\S]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)/g;
const TOKEN_SHAPES_RE =
  /\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}|(?:ghp|gho|ghs|ghu|ghr)_[A-Za-z0-9]{20,}|github_pat_\w{20,}|xox[abeprs]-[A-Za-z0-9-]{10,}|sk-(?:ant|proj)-[\w-]{20,}|glpat-[\w-]{20,})\b/g;
// `password=…`, `"api_key": "…"`, `AWS_SECRET_ACCESS_KEY=…`: the name stays, the value goes.
const SECRET_ASSIGNMENT_RE =
  /\b([\w.-]{0,64}?(?:password|passwd|secret|secret[_-]?key|token|api[_-]?key|access[_-]?key|private[_-]?key)\b["']?\s*[=:]\s*)("[^"]*"|'[^']*'|[^\s"'\\,;}]+)/gi;
// A JWT's header and payload limits, shared by the pattern and redactJwts.
const JWT_HEADER_MAX = 512;
const JWT_PAYLOAD_MAX = 8192;
export const JWT_RE = new RegExp(
  String.raw`\beyJ[\w-]{0,${JWT_HEADER_MAX}}\.[\w-]{1,${JWT_PAYLOAD_MAX}}\.[\w-]{0,1024}`,
  "g",
);
const JWT_AT = new RegExp(JWT_RE.source, "y");
const JWT_START = /\beyJ/g;
const WORD_RUN = /[\w-]*/y;

/** `s` with JWT_RE's matches replaced, in one pass. JWT_RE alone retries its
 *  header and payload scans from every `eyJ` in a long [\w-] run; but each
 *  part ends only where its run does, so each run is scanned once and a start
 *  is tried only when its header run ends in a dot within 512 characters and
 *  the payload run after it is 1 to 8192 characters ending in a dot. */
export function redactJwts(s) {
  let out = "";
  let last = 0;
  let runEnd = -1;
  let payloadOk = false;
  JWT_START.lastIndex = 0;
  for (let m = JWT_START.exec(s); m; m = JWT_START.exec(s)) {
    const i = m.index;
    if (i >= runEnd) {
      WORD_RUN.lastIndex = i + 3;
      WORD_RUN.exec(s);
      runEnd = WORD_RUN.lastIndex;
      // The payload is the next run: 1 to 8192 characters, then a dot.
      WORD_RUN.lastIndex = runEnd + 1;
      WORD_RUN.exec(s);
      const payload = WORD_RUN.lastIndex - runEnd - 1;
      payloadOk = s[runEnd] === "." && payload >= 1 && payload <= JWT_PAYLOAD_MAX && s[WORD_RUN.lastIndex] === ".";
    }
    if (!payloadOk || runEnd - i - 3 > JWT_HEADER_MAX) continue;
    JWT_AT.lastIndex = i;
    const jwt = JWT_AT.exec(s);
    if (!jwt) continue; // the checks above imply a match; a pattern edit must not throw in a hook
    out += s.slice(last, i) + "[redacted]";
    last = i + jwt[0].length;
    JWT_START.lastIndex = last;
    runEnd = -1;
  }
  return out + s.slice(last);
}
const BEARER_RE = /\b(Bearer)\s+[^\s"'\\]+/gi;
const BASIC_AUTH_RE = /(\bAuthorization["']?\s*[:=]\s*["']?Basic)\s+[^\s"'\\]+/gi;
// `https://user:pass@host`: the scheme and host stay, the credentials go.
const URL_CREDENTIALS_RE = /\b([a-z][a-z0-9+.-]{0,31}:\/\/)[^\s/@"']{1,256}:[^\s/@"']{0,256}@/gi;

/** `replacement` in the quotes `value` had, so redacted JSON still parses. */
function quoted(value, replacement) {
  const q = value[0] === '"' || value[0] === "'" ? value[0] : "";
  return q + replacement + q;
}

/** `text` with private keys, cloud/GitHub/GitLab/Slack/OpenAI/Anthropic
 *  tokens, secret assignments, bearer and basic credentials, URL passwords,
 *  JWTs and the resolved token itself replaced. */
export function redactSecrets(text, token = resolveToken()) {
  let s = String(text ?? "");
  if (token && token.length >= 8) s = s.split(token).join("[redacted]");
  s = s
    .replace(PRIVATE_KEY_RE, "[redacted private key]")
    .replace(TOKEN_SHAPES_RE, "[redacted]")
    .replace(SECRET_ASSIGNMENT_RE, (_, name, value) => name + quoted(value, "[redacted]"));
  return redactJwts(s)
    .replace(BEARER_RE, "$1 [redacted]")
    .replace(BASIC_AUTH_RE, "$1 [redacted]")
    .replace(URL_CREDENTIALS_RE, "$1[redacted]@");
}

// Room past a cut for the longest bounded pattern (a JWT is under 10 KB), so
// a secret that straddles the cut is still matched whole.
export const REDACT_MARGIN = 16 * 1024;

/** `redactSecrets` over the head of `text` its caller keeps (`max` chars, plus
 *  a margin): a multi-megabyte tool output is not scanned only to be cut. */
export function redactHead(text, max, token = resolveToken()) {
  const s = String(text ?? "");
  let cut = max + REDACT_MARGIN;
  // A secret split by the cut is not matched and stays, unredacted, at the
  // very end. Earlier redactions shorten the text and could pull it inside
  // `max`, so the last margin of the redacted text is always dropped; when
  // that leaves less than `max`, scan further (a few times at most).
  for (let tries = 0; tries < 4 && cut < s.length; tries++) {
    const out = redactSecrets(s.slice(0, cut), token);
    const keep = out.length - REDACT_MARGIN;
    if (keep >= max || tries === 3) return out.slice(0, Math.max(0, keep));
    cut += max - keep + REDACT_MARGIN;
  }
  return redactSecrets(s, token);
}

/** `redactSecrets` over the end of `text` its caller keeps (`max` chars, plus
 *  a margin), as `redactHead` does for the start. A secret split by the cut
 *  is not matched and stays at the very start, so the margin is dropped. */
export function redactTail(text, max, token = resolveToken()) {
  const s = String(text ?? "");
  const cut = max + REDACT_MARGIN;
  return s.length <= cut ? redactSecrets(s, token) : redactSecrets(s.slice(-cut), token).slice(REDACT_MARGIN);
}

// What a hook's `git diff` passes so the user's diff settings cannot change what is
// sent: no external tool, colour or textconv program, git's own path prefixes, a
// submodule as one line rather than its commit subjects, and nearby hunks kept
// apart (`diff.interHunkContext` would merge them into one wider range).
export const DIFF_ARGS = [
  "--no-ext-diff",
  "--no-color",
  "--no-textconv",
  "--src-prefix=a/",
  "--dst-prefix=b/",
  "--submodule=short",
  "--inter-hunk-context=0",
];

// A hunk header: its ranges, then the function context git appends to it.
const HUNK_HEADER_RE = /^(@@+(?: [-+]\d+(?:,\d+)?)+ @@+)(.*)$/;
// TOKEN_SHAPES_RE without its global flag, so `test` keeps no position between calls.
const TOKEN_SHAPE_RE = new RegExp(TOKEN_SHAPES_RE.source);
const ACCESS_SPECIFIERS = new Set(["public:", "protected:", "private:"]);
const NOT_FUNCTION_NAMES = new Set(["if", "for", "while", "switch", "return", "catch", "sizeof", "decltype"]);
// Python's whitespace (`str.split()`, `str.strip()`) and line ends other than `\n`
// (`str.splitlines()`), so the client reads a header the way the server does.
const PY_SPACE = String.raw`\t\n\v\f\r \x1c-\x1f\x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000`;
const PY_SPACE_RE = new RegExp(`[${PY_SPACE}]+`);
const PY_TRIM_RE = new RegExp(`^[${PY_SPACE}]+|[${PY_SPACE}]+$`, "g");
const PY_LINE_END_RE = /[\r\v\f\x1c-\x1e\x85\u2028\u2029]/;
// Files whose hunk headers can name a function the code index holds. A hunk
// header elsewhere (Markdown, YAML, `.env`) quotes whatever line came before the
// change, so no name is sent for it. The list errs short: a code file left out
// (an extensionless script) loses only the name, and the server matches its hunks
// by line range.
const FUNCTION_FILE_RE =
  /\.(c|cc|cpp|cxx|h|hh|hpp|hxx|ipp|inl|py|pyi|pyw|ts|tsx|mts|cts|js|jsx|mjs|cjs|rs|go|java|vue|svelte|astro|proto|prisma|jsonnet|libsonnet|sh|bash|zsh|ksh|dash|mksh|bats|command)$/i;

/** The function name in a hunk header's context, as the server reads it
 *  (`_hunk_context_name` in server/code/app/symbol/diff.py): the last word before
 *  the first `(`, template arguments dropped, when it is a (scope-qualified)
 *  identifier. Empty when there is no such identifier, when the word before it ends
 *  in `=` or in a single `:` other than a C++ access specifier (`x = getpass(`,
 *  `Password: value (`), or when it has a credential's shape (`token ghp_… (`). */
export function hunkFunctionName(context) {
  const ctx = String(context ?? "").replace(PY_TRIM_RE, "");
  if (!ctx.includes("(")) return "";
  // two passes drop one level of nested template arguments, as the server does
  const head = ctx
    .slice(0, ctx.indexOf("("))
    .replace(/<[^<>]*>/g, "")
    .replace(/<[^<>]*>/g, "");
  const tokens = head.split(PY_SPACE_RE).filter(Boolean);
  if (!tokens.length) return "";
  const name = tokens[tokens.length - 1].replace(/^[&*]+|[&*]+$/g, "");
  const before = tokens[tokens.length - 2] ?? "";
  if (/(^|[^:]):$|=$/.test(before) && !ACCESS_SPECIFIERS.has(before)) return "";
  if (NOT_FUNCTION_NAMES.has(name)) return "";
  if (!/^~?[A-Za-z_][\p{L}\p{N}_]*(::~?[A-Za-z_][\p{L}\p{N}_]*)*$/u.test(name)) return "";
  // only the token shapes: SECRET_ASSIGNMENT_RE would read a `Secret::get` scope as an assignment
  return TOKEN_SHAPE_RE.test(name) ? "" : name;
}

/** The part of a unified diff that code.impact and code.test_gate read, at most
 *  `max` chars of whole lines: each file's `diff --git`, `---` and `+++` lines, and
 *  each hunk header's ranges with only the function name the server would take
 *  from its context (`@@ -1 +1 @@ name(`), for a code file. The changed lines, the
 *  rest of the context and the other header lines (an `index` line's blob hashes)
 *  are left out, so nothing in them is sent. */
export function diffHeaders(diff, max) {
  const out = [];
  let built = 0;
  let inFileHeader = false;
  let skipFile = false;
  let path = "";
  for (const line of String(diff ?? "").split("\n")) {
    let kept = null;
    if (line.startsWith("diff --git ")) {
      inFileHeader = true;
      skipFile = false;
    }
    const end = line.search(PY_LINE_END_RE);
    const hunk = HUNK_HEADER_RE.exec(end < 0 ? line : line.slice(0, end));
    // a file header line the server would split is dropped with the file's hunks,
    // which would otherwise be read as the previous file's
    if (inFileHeader && end >= 0 && !hunk) skipFile = true;
    if (skipFile) continue;
    if (hunk) {
      inFileHeader = false;
      const name = FUNCTION_FILE_RE.test(path) ? hunkFunctionName(hunk[2]) : "";
      kept = hunk[1] + (name ? ` ${name}(` : "");
    } else if (inFileHeader && /^(diff --git |--- |\+\+\+ )/.test(line)) {
      kept = line;
      if (line.startsWith("+++ ")) path = line.slice(4).trim();
    }
    if (kept === null) continue;
    const cost = (out.length ? 1 : 0) + kept.length;
    if (built + cost > max) {
      // a file header cut off from its hunks would make the server read the whole file
      while (out.length && !out[out.length - 1].startsWith("@@")) out.pop();
      break;
    }
    out.push(kept);
    built += cost;
  }
  return out.join("\n");
}

// --- several hooks in one process --------------------------------------------
// hooks/loom-record.mjs runs an event's scripts in one process.
// While `shared` is set, a script's runHookMain keeps its main for
// runHooksTogether to start, readStdinJson answers the payload that was
// handed off, parsed once for all of them, resolveScope and gitToplevel look
// a directory up once for all of them, and scheduleExit does nothing: the
// process ends when every main has returned, not when the first one is done.
let shared = null;

/**
 * Import the hook scripts at `urls` and run their mains in this process, in
 * that order, each on the payload text `raw` as if the host had started it.
 * Resolves, when all of them have returned, to what each main returned (its
 * answer for the host, or undefined); nothing they throw escapes. The
 * sharing starts with the call: a scope the caller resolves before it
 * awaits the result is the one the scripts get. `payload` is `raw` as a
 * caller that read it already parsed it (`parsePayload`).
 *
 * `waits` is given by a caller that prints the answers: how long (ms) each
 * script's answer is waited for, by its place in `urls`, a second short of
 * the process's exit for a script with no wait of its own. A script still
 * running by then has no answer, and the others keep theirs. Each main is
 * called with a signal that is aborted then: a main that records what its
 * answer showed reads it, since it runs on while another holds the process.
 * Without `waits` every main runs to its end, or to the exit.
 */
export async function runHooksTogether(raw, urls, payload, waits) {
  // Past any one hook's own bound: a settle of at most five seconds, then two requests.
  const exitMs = 2 * requestTimeoutMs() + 10000;
  scheduleExit(0, exitMs);
  _hookCall = NO_CALL;
  _hookLines.clear();
  shared = { raw, payload, mains: [], scopes: new Map(), tops: new Map() };
  for (const [i, url] of urls.entries()) {
    shared.script = basename(url);
    // The exit prints nothing: the answers that have come are printed before it.
    shared.waitMs = waits && (waits[i] || exitMs - 1000);
    try {
      await import(url);
    } catch (e) {
      // A script that does not load records nothing; the others still run.
      reportSwallowed(e, shared.script);
    }
  }
  const run = async ({ main, script, waitMs }) => {
    const wait = new AbortController();
    let timer;
    const late = new Promise((_, reject) => {
      if (!waitMs) return;
      timer = setTimeout(() => {
        wait.abort();
        reject(new Error(`no answer within ${waitMs} ms`));
      }, waitMs);
    });
    try {
      return await Promise.race([_hookScript.run(script, () => main(wait.signal)), late]);
    } catch (e) {
      // Swallowed, as runHookMain does: a script that throws, or is late, has no answer.
      reportSwallowed(e, script);
      return undefined;
    } finally {
      clearTimeout(timer);
    }
  };
  const answers = await Promise.all(shared.mains.map(run));
  shared = null;
  scheduleExit(0); // the grace each hook gives its last fire-and-forget post
  return answers;
}

/** Print a hook's answer for the host: one line of JSON. */
export function printHookAnswer(answer, done) {
  process.stdout.write(JSON.stringify(answer) + "\n", done);
}

/** With LOOM_HOOK_DEBUG=on, the first line of an error `script` swallowed,
 *  redacted, to stderr: how a broken hook shows itself. */
function reportSwallowed(e, script) {
  if (!envSwitch("LOOM_HOOK_DEBUG", false)) return;
  const line = String((e && (e.stack || e.message)) || e).split("\n")[0];
  process.stderr.write(`loom hook ${script}: ${redactHead(line, 300).slice(0, 300)}\n`);
}

/**
 * Run a hook's `main` and print the answer it returns, if any. Whatever it
 * throws, the hook exits 0: a hook never fails the host session, and
 * LOOM_HOOK_DEBUG=on reports the error (reportSwallowed).
 */
export function runHookMain(main) {
  if (shared) {
    shared.mains.push({ main, script: shared.script, waitMs: shared.waitMs });
    return;
  }
  // Codex runs a plugin hook only once it is trusted: the status check reads these marks.
  noteHookRan(basename(process.argv[1] || ""), process.argv[2] || "", hookClient());
  Promise.resolve()
    .then(main)
    .then((answer) => {
      if (answer && typeof answer === "object") printHookAnswer(answer);
    })
    .catch((e) => {
      if (e instanceof EndpointError) {
        if (basename(process.argv[1] || "") === "loom-session-start.mjs") process.stdout.write(`${e.message}\n`);
        scheduleExit(0, DEFAULT_BOUND_MS);
        return;
      }
      reportSwallowed(e, basename(process.argv[1] || ""));
      scheduleExit(0);
    });
}

/**
 * Schedule a hard, unref'd process exit. The timer does NOT keep the event
 * loop alive (unref), so the process exits naturally once a request settles —
 * but if one hangs past the grace window, this guarantees termination.
 */
export function scheduleExit(code = 0, ms = exitGraceMs()) {
  if (shared) return;
  setTimeout(() => process.exit(code), ms).unref();
}

// --- the host payload ------------------------------------------------------
// Claude Code's field names are canonical. Other clients spell a few of them
// differently (hooks.generic.json promises the scripts accept these), and a
// malformed client may send a number or an object where a string belongs.
// normalizePayload folds both onto the canonical names once, at the boundary.
const PAYLOAD_STRINGS = {
  hook_event_name: ["hook_event_name"],
  session_id: ["session_id", "sessionId"],
  transcript_path: ["transcript_path", "transcriptPath"],
  cwd: ["cwd"],
  prompt: ["prompt", "user_prompt"],
  tool_name: ["tool_name", "toolName", "tool"],
  last_assistant_message: ["last_assistant_message"],
  reason: ["reason"],
};
const PAYLOAD_VALUES = {
  tool_input: ["tool_input", "toolInput", "input"],
  tool_response: ["tool_response", "tool_result", "output"],
};

/** `raw` with every canonical string field a string (or absent) and the
 *  tool input/response under their canonical names. */
export function normalizePayload(raw) {
  const p = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
  const out = { ...p };
  for (const [key, names] of Object.entries(PAYLOAD_STRINGS)) {
    let v;
    for (const n of names) {
      const x = p[n];
      if (typeof x === "string" && x) v = x;
      else if (typeof x === "number" && Number.isFinite(x)) v = String(x);
      if (v !== undefined) break;
    }
    if (v === undefined) delete out[key];
    else out[key] = v;
  }
  for (const [key, names] of Object.entries(PAYLOAD_VALUES)) {
    const n = names.find((k) => p[k] !== undefined && p[k] !== null);
    if (n !== undefined) out[key] = p[n];
  }
  return out;
}

/** The host's hook payload in `raw` (JSON text), normalized: a plain object,
 *  {} for empty text, malformed JSON and any non-object value. */
export function parsePayload(raw) {
  try {
    return normalizePayload(raw.trim() ? JSON.parse(raw) : {});
  } catch {
    return {};
  }
}

/** Set the attribution headers (conversation, prompt, tool call, hook event)
 *  that this process's requests carry from here on, outside asHookScript,
 *  from a hook payload's `session_id`, `prompt_id` or `turn_id`,
 *  `tool_use_id` and `hook_event_name`, and the line of work of its `cwd`. A
 *  value that would be redacted is not sent. */
export function attributeHook(payload) {
  const candidate = { ..._hookEntryHeaders, ...promptHeaders(payload) };
  _hookCall = {
    payload,
    headers: Object.fromEntries(Object.entries(candidate).filter(([, value]) => redactSecrets(value) === value)),
  };
  armSendGate(payload);
  // The status check compares Codex's tool hold with the Loom tool calls that
  // ran, and its start hook with the first prompt of a session with no record.
  noteToolRan(process.argv[2] || "", payload.tool_name, hookClient());
  notePromptUnrecorded(process.argv[2] || "", payload.session_id, hookClient());
  return payload;
}

/** Run `fn` as hook script `script` (its path) serving no hook call: its
 *  requests name the script (hookNameHeaders) and carry no conversation,
 *  prompt, tool call, hook event or line of work, as a process started as
 *  the script sends them. For a host that does a script's work in its own
 *  process while the hook judges calls there (lib/code-events.mjs
 *  startInlineFlush). */
export function asHookScript(script, fn) {
  return _noCall.run(true, () => _hookScript.run(script, fn));
}

/** Read the host's hook payload (JSON on stdin), normalized. Resolves to a
 *  plain object: {} on EOF, on malformed JSON, on any non-object value and
 *  on a payload readStdinText drops. Scripts that share a process share one
 *  parse: each gets an object of its own whose values are the others' too,
 *  and none changes them. Also sets the attribution headers (conversation,
 *  prompt, tool call, hook event) that this process's requests carry, and
 *  arms the send gate of a session off the record. */
export function readStdinJson() {
  if (!shared) return readStdinText().then(parsePayload).then(attributeHook);
  shared.payload ??= parsePayload(shared.raw);
  return Promise.resolve({ ...attributeHook(shared.payload) });
}
