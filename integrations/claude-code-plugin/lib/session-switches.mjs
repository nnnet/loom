// The `loom:` switches a person types as the first line of a prompt:
//
//   loom: off-record    the rest of this session is kept out of Loom
//   loom: on-record     back on the record from this prompt
//   loom: no-recall     this prompt (or the next, typed alone) gets no recall
//   loom: help          what the switches do and where this session stands
//
// also as the user-only skill (`/clickhouse-loom:loom-switch off-record`,
// Codex `$loom-switch off-record`). The prompt hook applies a switch to the
// session record (lib/session-lineage.mjs) and answers with one line for the
// person and one for the agent; no op and no tool sets it.
//
// The filters here keep what an off span covers out of every send: a turn
// whose time falls in a span, a turn after an `off-record` line in the same
// input (a switch the prompt hook did not see), copied history of a fork, and
// a compaction summary written over a span. They run on every send, also in
// a session that never went off, and drop the switch lines themselves.
//
// Imports only node: modules, tmp-state, attention and the other
// off-the-record modules (lib/loom-client.mjs imports the send gate).

import crypto from "node:crypto";

import { compose } from "./attention.mjs";
import { durablePath, updateDurable } from "./durable-state.mjs";
import {
  capSpans,
  keepCloses,
  mergeSpans,
  newRecord,
  offholdPath,
  sessionView,
  writeOffhold,
} from "./session-lineage.mjs";
import { removeFile } from "./tmp-state.mjs";

/** The normalized switch words (lowercase, runs of spaces and hyphens folded
 *  to one space) and the switch each names. */
export const SWITCH_FORMS = {
  off: "off-record",
  "off record": "off-record",
  "off the record": "off-record",
  on: "on-record",
  "on record": "on-record",
  "on the record": "on-record",
  "no recall": "no-recall",
  help: "help",
};

const PROMPT_READ_MAX = 64 * 1024;
// A switch word at the start of a `loom:` argument, its parts joined by spaces
// or hyphens and not run into another word, then any punctuation and text after it.
const SWITCH_HEAD = /^((?:off|on)(?:[-\s]+(?:the[-\s]+)?record)?|no[-\s]+recall|help)(?![\w-])[\s,:;.!?—–-]*(.*)$/i;
// A switch row stamped up to this long before the end its hook wrote is that end's own.
const CLOSE_SKEW_MS = 120000;
const NEAR_FORMS = ["offrecord", "offtherecord", "onrecord", "ontherecord", "norecall"];
// The forms whose near miss holds the text after it on its line (`heldForm`).
const HELD_FORMS = ["offrecord", "offtherecord"];
// The on-record forms a held form must be no nearer to: `onrecord fix this` runs.
const ON_FORMS = ["onrecord", "ontherecord"];
const SKILL_BODY_MARKER = "<!-- loom-switch skill body -->";
const SKILL_ECHO_RE = /<command-name>[^<]*loom-switch<\/command-name>/;
// The blocks a client writes before, around or in place of a typed prompt, the
// ones `loom ingest` strips before it reads a switch: the IDE's open file and
// selection, a system reminder, a local command's output, a shell command typed
// at the prompt and its output, a notice of an ended background task, subagent
// or turn, Codex's environment and instructions. The skill's command echo
// (`<command-name>`, `<command-args>`) is not stripped: SKILL_ECHO_RE reads it.
const PROMPT_BLOCK_TAGS = [
  "system-reminder",
  "environment_context",
  "local-command-stdout",
  "local-command-caveat",
  "user_instructions",
  "turn_aborted",
  "ide_opened_file",
  "ide_selection",
  "ide_context",
  "task-notification",
  "user_shell_command",
  "subagent_notification",
  "bash-input",
  "bash-stdout",
  "bash-stderr",
];
// One such block at the start of a text, and the space after it. A block ends
// at the first closing tag of its name, even one inside its own content.
const LEAD_BLOCK_RE = new RegExp(`^<(${PROMPT_BLOCK_TAGS.join("|")})\\b[^>]*>[\\s\\S]*?</\\1>\\s*`, "i");
const BLOCK_CLOSE_RE = new RegExp(`</(?:${PROMPT_BLOCK_TAGS.join("|")})\\s*>`, "i");

// --- the words the person and the agent read ----------------------------------

export const T_HOLD =
  "Off the record: not sent to Loom. To keep something, say `loom: on-record` and ask again; `loom: off-record` keeps the rest private.";
// Each agent line of an off session starts "Loom: off the record", the words the loom-memory skill names.
export const A_OFF =
  "Loom: off the record. Do not call Loom tools or save memories until the user types `loom: on-record`.";
const A_OFF_NOW =
  "Loom: off the record from this prompt on; no Loom tool calls or memory saves until `loom: on-record`.";
const A_STILL = "Loom: off the record (still); no Loom tool calls or memory saves until `loom: on-record`.";
const A_NR = "Loom: recall and file context skipped for this prompt; no Loom lookups for it.";
const A_ON = "Loom: back on the record from this prompt; Loom tools work again.";
const T_DURABLE =
  " Loom could not record this durably; it stays off until this session ends or the temp directory is cleared.";
const UNREAD = "Loom cannot read ~/.loom/state, so every session is off the record until it can; fix its permissions.";
const AUTO_MEMORY = {
  "claude-code": " Claude Code auto memory is not paused.",
  codex: " Codex memories are not paused.",
};
// Whether T-OFF says the agent's Loom tools are held: Claude Code and Cline run
// the tool hold, Codex only once the person trusts it, and the generic wiring
// has none. Cline can only cancel a held call, which ends the agent's turn.
const TOOLS_HELD = {
  "claude-code": " Nothing more from this session is kept, recall is paused and Loom tools are held.",
  cline:
    " Nothing more from this session is kept, recall is paused and Loom tools are held; a held call ends the agent's turn.",
  codex:
    " Nothing more from this session is kept and recall is paused; Loom tools are held once Codex trusts the plugin's loom-tool-hold hook (/hooks).",
};
const TOOLS_NOT_HELD =
  " Nothing more from this session is kept and recall is paused. The agent can still call Loom tools on this host; ask it not to.";

/** T-OFF: what an off switch stops, what it does not, and how to resume. */
function offText(ctx) {
  const enc = encodeURIComponent;
  const ns = ctx.namespace || "";
  const parts = ["Loom: off the record from this prompt on.", TOOLS_HELD[ctx.client] ?? TOOLS_NOT_HELD];
  if (ctx.priorPrompt && ctx.serverUrl) {
    const runs = `${ctx.serverUrl}/runs?run=${enc(ctx.runId || "")}`;
    parts.push(
      ctx.recording === true
        ? ` Earlier turns are already saved: ${ctx.serverUrl}/conversations?namespace=${enc(ns)}&thread=${enc(ctx.sessionId || "")} (memories: ${runs}).`
        : ` What Loom kept before this prompt: ${runs}.`,
    );
  }
  if (ctx.recording === false) parts.push(` Record conversations is already off in ${ns}; memory capture stops too.`);
  parts.push(AUTO_MEMORY[ctx.client] || "", " Other terminals are not affected.");
  if (ctx.shared) parts.push(` Teammates in ${ns} see that this session went off the record.`);
  if (ctx.durableFail) parts.push(T_DURABLE);
  parts.push(" `loom: on-record` resumes.");
  return parts.join("");
}

const TEXTS = {
  "T-OFF": offText,
  "T-DOUBLE": () =>
    "Loom could not record this durably or for this process, so this prompt was not run; nothing changed and this session stays on the record. Check that ~/.loom/state and the temp directory are writable, then send it again.",
  "T-ON": () =>
    "Loom: back on the record from this prompt. Nothing from the time this session was off is sent, now or later.",
  "T-ON-NOOP": () => "Loom: back on the record; nothing changed (it was not off).",
  "T-ON-FAIL": () =>
    "Loom: still off the record: Loom could not record the switch; nothing changed. Check that ~/.loom/state and the temp directory are writable, then type `loom: on-record` again.",
  "T-STILL": () => "Loom: still off the record; `loom: on-record` resumes.",
  "T-STILL-NR": () => "Loom: still off the record; recall is paused anyway. `loom: on-record` resumes.",
  "T-NR": () => "Loom: recall and file context skipped for this prompt; memories shown earlier stay in context.",
  "T-NR-NEXT": () =>
    "Loom: recall and file context skipped for the next prompt; memories shown earlier stay in context.",
  "T-NR-PART": () =>
    "Loom: recall and file context skipped for this prompt's own lookup; Loom could not record it, so its tool calls may still get file context.",
  "T-NR-FAIL": () =>
    "Loom: no-recall not applied: Loom could not save it, so your next prompt gets recall as usual. Put the prompt on the same line: `loom: no-recall <prompt>`.",
  "T-REFUSE": (ctx) =>
    `Loom: "${ctx.typed || ""}" is not a switch; nothing changed. Switches: off-record, on-record, no-recall, help.`,
  "T-HELP": (ctx) =>
    "Loom switches: `loom: off-record` keeps the rest of this session out of Loom; `loom: on-record` resumes; `loom: no-recall` answers one prompt without recall. " +
    `In Claude Code also /clickhouse-loom:loom-switch <switch>; in Codex $loom-switch <switch>. This session: ${ctx.state || "on the record"}.`,
  "T-UNREAD": () => `Loom: still off the record: ${UNREAD}`,
  "T-UNREAD-OFF": () =>
    `Loom: off the record from this prompt on. ${UNREAD} This session stays off after that, until \`loom: on-record\` or until the temp directory is cleared.`,
  "T-UNREAD-DOUBLE": () =>
    "Loom: still off the record while ~/.loom/state cannot be read, but Loom could not record this switch in the temp directory either, so once ~/.loom/state can be read this session is on the record again, turns typed until then included. Check that the temp directory is writable, fix ~/.loom/state, then type `loom: off-record` again.",
};

/** The agent's line for each outcome; an outcome that changed nothing has none. */
const AGENT_LINES = {
  "T-OFF": A_OFF_NOW,
  "T-UNREAD-OFF": A_OFF_NOW,
  "T-STILL": A_STILL,
  "T-STILL-NR": A_STILL,
  "T-ON-FAIL": A_STILL,
  "T-UNREAD": A_STILL,
  "T-UNREAD-DOUBLE": A_STILL,
  "T-ON": A_ON,
  "T-NR": A_NR,
  "T-NR-NEXT": A_NR,
  "T-NR-PART": A_NR,
};

/** The person's line for a switch's `outcome` (a T- id). `ctx`: {client,
 *  serverUrl, namespace, sessionId, runId, priorPrompt, recording, shared,
 *  durableFail} for T-OFF, `typed` for T-REFUSE, `state` for T-HELP. */
export function confirmationText(outcome, ctx = {}) {
  return TEXTS[outcome]?.(ctx) ?? "";
}

/** The agent's line for `outcome`; "" where nothing changed. */
export function agentLine(outcome) {
  return AGENT_LINES[outcome] ?? "";
}

export const STILL_NOTICE = "Loom: still off the record; `loom: on-record` resumes.";
export const UNREAD_NOTICE =
  "Loom: cannot read ~/.loom/state, so every session is off the record until it can; fix its permissions.";
export const DURABLE_NOTICE = `Loom: off the record for this session.${T_DURABLE} \`loom: on-record\` resumes.`;
/** A start that could keep no record of an off or copied session reads on, and says so. */
export const START_LOST_NOTICE = {
  priority: 2,
  key: "off-record",
  always: true,
  text: "Loom could not record this durably or in the temp directory, so this session reads as on the record although it continues an off-the-record session or holds history Loom must not send; turns from it may be sent. Check that ~/.loom/state and the temp directory are writable.",
};
/** Once per version on this machine, whatever the scope: the switches exist. */
export const SWITCHES_NOTICE = {
  priority: 4,
  key: "switches",
  once: true,
  version: 1,
  machine: true,
  text: "Keep the rest of a session out of Loom: `loom: off-record`. Skip recall once: `loom: no-recall`.",
};

/** The primer's line at every start where the client applies switches: the
 *  agent asked to keep something out of Loom gives the person the switch,
 *  which it cannot set. Always in context, unlike a skill the model may not
 *  load for such a request. */
export const SWITCHES_LINE =
  "# Loom: asked not to save or recall something, give the user the line to type, which you cannot set yourself: `loom: off-record` keeps the rest of the session out of Loom, `loom: no-recall` skips recall for one prompt.";

/** The start of an off session, which sends nothing: the agent's slot-1 line
 *  and the person's notice, `compose`d (lib/attention.mjs). */
export function offStartAnswer(view, { systemMessage = false } = {}) {
  const text = view.unreadable
    ? UNREAD_NOTICE
    : view.durableFail
      ? DURABLE_NOTICE
      : view.carried === "clear"
        ? "Loom: still off the record after /clear; `loom: on-record` resumes."
        : STILL_NOTICE;
  return compose({
    items: [{ slot: 1, key: "off-record", line: A_OFF, noun: "off-the-record session" }],
    notices: [{ priority: 2, key: "off-record", always: true, text }],
    systemMessage,
  });
}

// --- the grammar --------------------------------------------------------------

/** Levenshtein distance of `a` and `b`, two rows, stopping once it passes `max`. */
function editDistance(a, b, max) {
  let prev = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const row = [i];
    for (let j = 1; j <= b.length; j++) {
      row[j] = Math.min(prev[j] + 1, row[j - 1] + 1, prev[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
    }
    if (Math.min(...row) > max) return max + 1;
    prev = row;
  }
  return prev[b.length];
}

/** Optimal string alignment distance: an adjacent transposition is one edit. */
function osaDistance(a, b) {
  const d = Array.from({ length: a.length + 1 }, (_, i) => [i, ...Array(b.length).fill(0)]);
  for (let j = 0; j <= b.length; j++) d[0][j] = j;
  for (let i = 1; i <= a.length; i++) {
    for (let j = 1; j <= b.length; j++) {
      d[i][j] = Math.min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1])
        d[i][j] = Math.min(d[i][j], d[i - 2][j - 2] + 1);
    }
  }
  return d[a.length][b.length];
}

/** The fewest edits from `word` to one of `forms`, exact up to 2. */
const nearest = (word, forms) => Math.min(...forms.map((form) => editDistance(word, form, 2)));

/** Words within two edits of a multi-word switch form, spaces removed. */
const nearForm = (norm) => nearest(norm.replaceAll(" ", ""), NEAR_FORMS) <= 2;

/** A switch word mistyped closely enough that it must not reach the model as text. */
function nearMiss(norm) {
  if (norm.split(" ").length <= 3 && norm.length <= 24 && nearForm(norm)) return true;
  return /^[a-z]{2,5}$/.test(norm) && norm !== "on" && ["off", "help"].some((form) => osaDistance(norm, form) <= 1);
}

/** A mistyped off-record form whose first word is `off` or one edit from it, no nearer
 *  an on-record form, or a no-recall one edit off whose first word is `no`; either may be
 *  typed as one word. `now recall`, `ok record`, `soft record` and `onrecord` are text. */
function heldForm(norm) {
  const parts = norm.split(" ");
  const word = parts.join("");
  // One edit from `off` is two to four letters; the length check keeps a long word cheap.
  const off = parts.length === 1 || (parts[0].length <= 4 && osaDistance(parts[0], "off") <= 1);
  const no = parts.length === 1 || parts[0] === "no";
  const offBy = off ? nearest(word, HELD_FORMS) : 3;
  return (offBy <= 2 && offBy <= nearest(word, ON_FORMS)) || (no && editDistance(word, "norecall", 1) <= 1);
}

/** A near miss whose text after it on its line must not run: running it would keep or
 *  search what the person meant to hide. A mistyped on-record or help word runs as a
 *  prompt, which hides nothing, and words such as `recall` or `held` stay text. */
function heldNearMiss(norm) {
  return heldForm(norm) || (/^[a-z]{2,5}$/.test(norm) && osaDistance(norm, "off") <= 1);
}

// What a refusal may quote of a switch argument: no quotes or control characters, at most 40.
// biome-ignore lint/suspicious/noControlCharactersInRegex: control characters are what it removes
const quotable = (text) => text.replace(/["'`\u0000-\u001f\u007f]/g, "").slice(0, 40);
// The punctuation SWITCH_HEAD accepts after a switch word. A mistyped form is read only
// before the first of them: `of-record,keep this` reads `of-record`, `No, recall …` reads `No`.
const PUNCTUATION = /[,:;.!?—–]/;

/**
 * The switch a prompt's first non-blank line names:
 * {kind: "off-record" | "on-record" | "no-recall" | "help" | "refused" | null,
 *  typed, rest, skill}. `rest` is what follows the switch: the rest of its
 * line after any punctuation, then the lines after it. A one-word form (`off`,
 * `on`, `help`) with text after it on its line is refused, since that line
 * may be ordinary text, and so is a near miss (`nearMiss`), or, with text after
 * it on its line, a held near miss in the first one to three words before any
 * punctuation (`heldNearMiss`). A `loom:` line that names no switch and is no near miss is
 * null: pasted text such as `loom: Node.js 18+ is required` passes through.
 */
export function parseSwitch(prompt) {
  const none = { kind: null, typed: "", rest: "", skill: false };
  const text = String(prompt ?? "").slice(0, PROMPT_READ_MAX);
  // Only the first non-blank line is read until it names a switch: most
  // prompts, and most rows a send filters, do not.
  const start = text.search(/\S/);
  if (start < 0 || text.startsWith("<task-notification>", start)) return none;
  const end = text.indexOf("\n", start);
  const line = text.slice(start, end < 0 ? text.length : end).trim();
  let arg;
  let skill = false;
  let m = /^loom\s*:\s*(.*)$/i.exec(line);
  if (m) arg = m[1];
  else if ((m = /^[/$](?:[\w-]+:)?loom-switch(?:\s+(.*))?$/i.exec(line))) {
    arg = m[1] ?? "help";
    skill = true;
  } else return none;
  const after =
    end < 0
      ? ""
      : text
          .slice(end + 1)
          .replace(/\r\n/g, "\n")
          .trim();
  const typed = quotable(arg);
  const head = SWITCH_HEAD.exec(arg);
  if (head) {
    const form = head[1].toLowerCase().replace(/[-\s]+/g, " ");
    const text = head[2].trim();
    // The refusal quotes the word alone: the text after it may be what the person meant to hide.
    if (text && !form.includes(" ")) return { kind: "refused", typed: `${head[1]} …`, rest: after, skill };
    return { kind: SWITCH_FORMS[form], typed, rest: [text, after].filter(Boolean).join("\n"), skill };
  }
  // The words before the first punctuation mark. A held near miss in the first one to
  // three of them, with text after it on its line, refuses the line.
  const cut = arg.search(PUNCTUATION);
  const words = (cut < 0 ? arg : arg.slice(0, cut)).split(/\s+/).filter(Boolean);
  const lead = (n) => words.slice(0, n).join(" ");
  const fold = (n) =>
    lead(n)
      .toLowerCase()
      .replace(/[-\s]+/g, " ")
      .trim();
  let held = 0;
  for (let n = Math.min(3, words.length - (cut < 0 ? 1 : 0)); n >= 1 && !held; n -= 1) {
    if (heldNearMiss(fold(n))) held = n;
  }
  while (held > 1 && heldForm(fold(held - 1))) held -= 1;
  const norm = arg
    .toLowerCase()
    .replace(/[-\s]+/g, " ")
    .trim();
  // A refusal quotes no more than the mistyped words: the text after them may be private.
  // A near miss quotes its shortest lead still near a form, else its first word.
  const first = cut < 0 && words.length === 1 ? typed : quotable(`${words[0] ?? ""} …`.trim());
  if (nearMiss(norm)) {
    const n = words.findIndex((_, i) => nearForm(fold(i + 1))) + 1;
    return { kind: "refused", typed: n ? quotable(lead(n)) : first, rest: after, skill };
  }
  if (held) return { kind: "refused", typed: quotable(lead(held)), rest: after, skill };
  if (skill) return { kind: "refused", typed: first, rest: after, skill };
  return none;
}

/** The prompt without a switch line, recognised or refused. */
export function stripSwitch(prompt) {
  const sw = parseSwitch(prompt);
  return sw.kind ? sw.rest : String(prompt ?? "");
}

/** A row that holds a switch: its first line, the skill's command echo, or the skill's body. */
export function isSwitchRow(text) {
  const t = String(text ?? "");
  return parseSwitch(t).kind !== null || SKILL_ECHO_RE.test(t) || t.includes(SKILL_BODY_MARKER);
}

/** The prompt a no-recall is bound to: the host's id for it, else a hash of its text. */
export function promptKey(payload) {
  const id = payload?.prompt_id || payload?.turn_id;
  if (id) return String(id);
  const text = stripSwitch(String(payload?.prompt ?? ""));
  return `p:${crypto.createHash("sha1").update(text).digest("hex").slice(0, 16)}`;
}

/** A turn's time in ms (`timestamp` of transcript rows, `at` of journal rows); NaN when unknown. */
export function turnMs(t) {
  return Date.parse(t?.timestamp ?? t?.at ?? "");
}

/** Whether a turn at `ms` is off the record in `view`. A turn with no time
 *  is off in a session that ever went off or holds copied history. */
export function offAt(view, ms) {
  if (view.unreadable) return true;
  if (!Number.isFinite(ms)) return view.everOff || view.inheritedBeforeMs > 0;
  if (ms < view.inheritedBeforeMs) return true;
  return view.spans.some(([s, e]) => s <= ms && (e === null || ms < e));
}

/** Whether a span of `view` accounts for an `off-record` line at `ms`: one
 *  covers it, or starts up to CLOSE_SKEW_MS after it (its prompt hook's).
 *  A line with no time is accounted for by none. */
function lineRecorded(view, ms) {
  return Number.isFinite(ms) && (offAt(view, ms) || view.spans.some(([s]) => s >= ms && s - ms <= CLOSE_SKEW_MS));
}

/** The person's `off-record` lines in `turns` that no span of `view` accounts
 *  for: a prompt hook that did not run (an untrusted Codex hook). */
export function unrecordedLines(turns, view) {
  return (turns || []).filter(
    (t) =>
      t.role === "user" && parseSwitch(String(t.content ?? "")).kind === "off-record" && !lineRecorded(view, turnMs(t)),
  );
}

/** `sessionView` of the payload's session, read toward off only: an
 *  `off-record` prompt, or a job the launcher stamped off
 *  (`loom_off_record`) and replayed later, is off before or whatever its
 *  record says, and any other prompt reads as stored, so a hook beside a
 *  failed or not yet written `on-record` stays off. */
export function offView(payload, { env = process.env, now = Date.now() } = {}) {
  const view = sessionView(String(payload?.session_id ?? ""), { env });
  const off = payload?.loom_off_record === true || parseSwitch(String(payload?.prompt ?? "")).kind === "off-record";
  if (!off || view.off) return view;
  return { ...view, off: true, everOff: true, spans: [...view.spans, [now, null]] };
}

/** "" for blank text, else the first 16 hex of sha1 of it with whitespace folded. */
export function restKey(rest) {
  const text = String(rest ?? "")
    .replace(/\s+/g, " ")
    .trim();
  return text ? crypto.createHash("sha1").update(text).digest("hex").slice(0, 16) : "";
}

/** The indexes of the `on-record` rows whose own prompt hook closed a span
 *  of `view`: a host may stamp such a row before the end its hook wrote, and
 *  its rest was typed on the record. Only the nearest switch or echo row
 *  before the first row after the end can be one, and only with the rest
 *  key its hook stored with the end; a bare close stored "" and excepts
 *  nothing. */
function closingTurns(turns, kinds, view) {
  const out = new Set();
  for (const [, e] of view.spans) {
    if (e === null || offAt(view, e)) continue;
    const want = view.closes.find(([end]) => end === e)?.[1] ?? "";
    if (!want) continue;
    const after = turns.findIndex((t) => turnMs(t) > e);
    if (after < 0) continue;
    for (let i = after; i >= 0; i--) {
      const t = turns[i];
      const text = String(t.content ?? "");
      if (t.role !== "user" || (kinds[i] === null && !isSwitchRow(text))) continue;
      const ms = turnMs(t);
      if (kinds[i] === "on-record" && ms <= e && e - ms <= CLOSE_SKEW_MS && restKey(parseSwitch(text).rest) === want) {
        out.add(i);
      }
      break;
    }
  }
  return out;
}

/** `{role, content, timestamp | at, compact?}` turns that may be sent, every
 *  field kept and a switch line stripped from a user turn's content. An
 *  `off-record` line no span accounts for is off up to the next `on-record`
 *  line; one a span accounts for is off as far as that span reaches, since
 *  a bare `on-record` that ended it may leave no row. */
export function keptTurns(turns, view) {
  const list = turns || [];
  const kinds = list.map((t) => (t.role === "user" ? parseSwitch(String(t.content ?? "")).kind : null));
  const closers = closingTurns(list, kinds, view);
  const out = [];
  let lineOff = false;
  let lineEver = false;
  list.forEach((t, i) => {
    const text = String(t.content ?? "");
    const ms = turnMs(t);
    if (kinds[i] === "off-record") {
      lineEver = true;
      if (!lineRecorded(view, ms)) lineOff = true;
      return;
    }
    if (kinds[i]) {
      if (kinds[i] === "on-record") lineOff = false;
      const rest = stripSwitch(text);
      if (rest && (closers.has(i) || !(lineOff || offAt(view, ms)))) out.push({ ...t, content: rest });
      return;
    }
    if (t.role === "user" && isSwitchRow(text)) return;
    if (lineOff || offAt(view, ms)) return;
    if (t.compact === true && (lineEver || (view.spans.length && ms >= view.spans[0][0]))) return;
    out.push(t);
  });
  return out;
}

/** A text block as typed: without the client blocks that open it. Where one
 *  of them held a closing tag of such a block in its own content, the strip
 *  ended there and what is left may be that block's text, such as a file a
 *  shell command printed: text that still holds such a closing tag reads as
 *  nothing unless it is an `off-record` line, which only keeps more out. */
export function typedText(block) {
  let text = block.trim();
  let stripped = false;
  for (let m = LEAD_BLOCK_RE.exec(text); m; m = LEAD_BLOCK_RE.exec(text)) {
    text = text.slice(m[0].length);
    stripped = true;
  }
  if (stripped && BLOCK_CLOSE_RE.test(text) && parseSwitch(text).kind !== "off-record") return "";
  return text;
}

/** The text a prompt's switch is read from: a string, or the text blocks
 *  (`text`, Codex `input_text`) of its content, each without the client
 *  blocks that open it (`typedText`), joined by newlines. The text after
 *  them stays as typed, so the rest of a switch matches the key its prompt
 *  hook stored. */
export function promptText(content) {
  let blocks = [];
  if (typeof content === "string") blocks = [content];
  else if (Array.isArray(content)) {
    blocks = content
      .filter((b) => (b?.type === "text" || b?.type === "input_text") && typeof b.text === "string")
      .map((b) => b.text);
  }
  return blocks.map(typedText).filter(Boolean).join("\n");
}

/** A raw transcript row's user text (Claude Code or Codex shape, read by
 *  `promptText`), or null for another row. */
function userText(o) {
  if (o?.type === "user" && o.message) return promptText(o.message.content);
  const p = o?.payload;
  if (p?.type === "message" && p.role === "user" && Array.isArray(p.content)) return promptText(p.content);
  if (p?.type === "user_message") return promptText(String(p.message ?? ""));
  return null;
}

const isSummary = (o) => o?.isCompactSummary === true || o?.type === "compacted";

/** Whether a raw transcript row can hold the person's switch: not a
 *  subagent's prompt (`isSidechain`), which the model wrote, nor text the
 *  client injected (`isMeta`, such as a skill's body). Such a row that reads
 *  as a switch is still dropped, but never starts or ends a span. */
export function personRow(o) {
  return !o?.isSidechain && !o?.isMeta;
}

/** Raw row `o`, which `userText` reads, with its user text replaced by `text`. */
function withUserText(o, text) {
  if (o.type === "user" && o.message) return { ...o, message: { ...o.message, content: text } };
  if (o.payload.type === "user_message") return { ...o, payload: { ...o.payload, message: text } };
  return { ...o, payload: { ...o.payload, content: [{ type: "input_text", text }] } };
}

/** `keptTurns`' rules over raw transcript rows (either host's shape): a row
 *  kept whole, or the person's switch row as a copy that holds only the text
 *  after its switch. A row that is not the person's (`personRow`) and reads
 *  as a switch is dropped, and starts or ends no span. */
export function keptObjs(objs, view) {
  const turns = [];
  for (const o of objs || []) {
    const text = userText(o);
    if (text !== null && !personRow(o) && isSwitchRow(text)) continue;
    turns.push({
      role: text === null ? "" : "user",
      content: text ?? "",
      timestamp: o?.timestamp,
      compact: isSummary(o),
      row: o,
    });
  }
  const whole = new Set(turns);
  return keptTurns(turns, view).map((t) => (whole.has(t) ? t.row : withUserText(t.row, t.content)));
}

/** The person's prompts among raw transcript rows (either host's shape), as
 *  the `{role, content, timestamp}` turns `noteLineSpans` reads. */
export function personTurns(objs) {
  return (objs || []).flatMap((o) => {
    const content = personRow(o) ? userText(o) : null;
    return content === null ? [] : [{ role: "user", content, timestamp: o.timestamp }];
  });
}

/** Keep, as spans of the record, the `off-record` lines in `turns` that no
 *  span covers yet (a prompt hook that did not run): each up to the next
 *  `on-record` line, or open. Returns the view as it now stands. */
export function noteLineSpans(sessionId, turns, view, { env = process.env } = {}) {
  const list = turns || [];
  const found = [];
  for (const t of unrecordedLines(list, view)) {
    const ms = turnMs(t);
    if (!Number.isFinite(ms)) continue;
    const close = list
      .slice(list.indexOf(t) + 1)
      .find((u) => u.role === "user" && parseSwitch(String(u.content ?? "")).kind === "on-record");
    const end = close ? turnMs(close) : null;
    found.push([ms, Number.isFinite(end) ? end : null]);
  }
  if (!found.length || !sessionId) return view;
  const done = updateDurable(durablePath("sessions", sessionId, { env }), (rec) => {
    const base = rec ?? newRecord({ session_id: sessionId }, Date.now(), "");
    // Only the lines the record does not account for either: a Stop script
    // beside this one may have kept a line since `view` was read, closed at an
    // `on-record` this one did not read, which is never reopened here.
    const stored = { spans: base.spans, inheritedBeforeMs: base.inherited_before_ms };
    const fresh = found.filter(([s]) => !lineRecorded(stored, s));
    if (!fresh.length) return base;
    const spans = mergeSpans(base.spans, fresh);
    const open = fresh.some(([, e]) => e === null);
    return { ...base, spans, closes: keepCloses(base.closes ?? [], spans), ever_off: true, off: base.off || open };
  });
  return done.ok ? sessionView(sessionId, { env }) : view;
}

/** Whether recall and file context skip `event` of this payload: a
 *  `loom: no-recall` prompt, a switch-only prompt, the prompt a pending
 *  no-recall is bound to, and the tool calls before the next prompt. */
export function noRecallNow(payload, view, event) {
  const nr = view.noRecall;
  if (event === "UserPromptSubmit") {
    const sw = parseSwitch(payload?.prompt);
    if (sw.kind === "no-recall" || (sw.kind && !sw.rest)) return true;
    if (sw.kind) return false;
    return Boolean(nr) && (nr.turn === "next" || nr.turn === promptKey(payload));
  }
  return Boolean(nr) && nr.turn !== "next";
}

const CLEARED = { turn: "", at_ms: 0 };

/**
 * Apply the switch on a UserPromptSubmit payload. `client` is the caller's
 * `hookClient()`; `context()` gives what T-OFF names (`confirmationText`) and
 * is called only for it. Returns {sw, view, person, agent, block, stripped}:
 * the person's and the agent's lines ("" for none), whether the prompt is not
 * run (a switch with nothing after it, and an `off-record` written nowhere,
 * whose prompt's later events would read the session on), the payload with
 * the switch line removed, and the session as it now stands, read as
 * `offView` reads it: the prompt that carries an `off-record` is off
 * whatever could be written, as the hooks beside a Codex writer read it.
 * Without a switch, a pending no-recall is bound to this prompt or cleared,
 * and an off session's agent line is A-OFF on every host but Claude Code,
 * the one whose hold surely runs and lets the agent go on: Codex runs it only
 * once the person trusts it, and under Cline a held call ends the agent's turn.
 */
export function applyPromptSwitch(
  payload,
  { client = "", env = process.env, now = Date.now(), context = () => ({}) } = {},
) {
  const sid = String(payload?.session_id ?? "");
  const sw = parseSwitch(payload?.prompt);
  const view = sessionView(sid, { env });
  const file = sid ? durablePath("sessions", sid, { env }) : "";
  const key = promptKey(payload);
  const nr = view.noRecall;
  // At every prompt: a no-recall bound to an earlier prompt is cleared, and a
  // pending one is bound to a prompt with no switch. It goes in the switch's
  // own write, which sets its own no_recall over it, or alone where the
  // prompt writes nothing else.
  const noRecall =
    nr && nr.turn !== "next" && nr.turn !== key
      ? CLEARED
      : nr?.turn === "next" && sw.kind === null
        ? { turn: key, at_ms: now }
        : null;
  let wrote = false;
  const write = (change) => {
    wrote = true;
    return updateDurable(file, (rec) => ({
      ...(rec ?? newRecord(payload, now, client)),
      ...(noRecall && { no_recall: noRecall }),
      ...change(rec),
    })).ok;
  };
  if (!sid || !sw.kind) {
    if (sid && noRecall && !view.unreadable) write(() => ({}));
    const agent = view.off && client !== "claude-code" ? A_OFF : "";
    return { sw, view, person: "", agent, block: false, stripped: payload };
  }
  let outcome;
  let durableFail = false;
  if (view.unreadable) {
    if (sw.kind === "off-record")
      outcome = view.durableFail || writeOffhold(payload, now) ? "T-UNREAD-OFF" : "T-UNREAD-DOUBLE";
    else outcome = sw.kind === "help" ? "T-HELP" : "T-UNREAD";
  } else if (sw.kind === "off-record") {
    if (view.off) outcome = "T-STILL";
    else {
      const done = write((rec) => {
        const spans = capSpans([...(rec?.spans ?? []), [now, null]]);
        return { off: true, ever_off: true, spans, closes: keepCloses(rec?.closes ?? [], spans), no_recall: CLEARED };
      });
      durableFail = !done && writeOffhold(payload, now);
      outcome = done || durableFail ? "T-OFF" : "T-DOUBLE";
    }
  } else if (sw.kind === "on-record") {
    if (!view.off) outcome = "T-ON-NOOP";
    else {
      // The view folds the offhold file: a record that never held its span gets it here.
      const spans = capSpans(view.spans.map(([s, e]) => [s, e ?? now]));
      const done = write((rec) => ({
        off: false,
        ever_off: true,
        spans,
        closes: keepCloses([...(rec?.closes ?? []), [now, restKey(sw.rest)]], spans),
        no_recall: CLEARED,
      }));
      // An offhold that cannot be removed still holds the session off.
      outcome = done && removeFile(offholdPath(sid)) ? "T-ON" : "T-ON-FAIL";
    }
  } else if (sw.kind === "no-recall") {
    if (view.off) outcome = "T-STILL-NR";
    else if (write(() => ({ no_recall: { turn: sw.rest ? key : "next", at_ms: now } })))
      outcome = sw.rest ? "T-NR" : "T-NR-NEXT";
    else outcome = sw.rest ? "T-NR-PART" : "T-NR-FAIL";
  } else outcome = sw.kind === "help" ? "T-HELP" : "T-REFUSE";
  if (noRecall && !wrote && !view.unreadable) write(() => ({}));
  const state = view.unreadable
    ? "off the record because ~/.loom/state cannot be read"
    : view.off
      ? "off the record"
      : "on the record";
  const ctx = {
    client,
    durableFail,
    typed: sw.typed,
    state,
    ...(outcome === "T-OFF" ? context() : {}),
  };
  return {
    sw,
    view: offView(payload, { env, now }),
    person: confirmationText(outcome, ctx),
    agent: agentLine(outcome),
    block: !sw.rest || outcome === "T-DOUBLE",
    stripped: { ...payload, prompt: sw.rest },
  };
}
