// Cursor's (Grok Build's) side of the code hook: its preToolUse payload as the
// policy's call, and the verdict as the hook output Cursor reads. Cursor names
// the session `conversation_id` (and `session_id`, the same id) and the prompt
// `generation_id`, runs a shell command in `tool_input.cwd`, a relative one
// under the workspace root (`workspace_roots[0]`), and passes an MCP tool as
// `MCP:<tool>`.
//
// A Read payload carries no offset or limit, so a ranged Read would be judged
// as a whole-file one: a Read is only observed (`enforce: false`). So is a
// Shell command with no `cwd`: Cursor runs it where the conversation's shell
// stands, which an earlier `cd` moves and the payload does not name. Grok
// Build 3.34.23 sends an empty `cwd` for a Shell call a background subagent
// runs (Multitask Mode), as a recorded session shows. A Grep payload names its
// `pattern`, the file or directory it searches as `file_path` and its
// `output_mode`, as a recorded Grok Build 3.34.14 session shows: one with no
// pattern is not judged, and one of a directory, or with no path, searches a
// tree, which is never refused. Every payload carries the person's
// `user_email`, which `parse` never reads, so the hook neither records nor
// sends it.

import path from "node:path";
import { ALLOW_BY_CLIENT } from "../allow-output.mjs";
import { answerToolOp, field, loomTool, toolInput } from "./claude-code.mjs";

export const CLIENT = "cursor";
export const ALLOW_OUTPUT = ALLOW_BY_CLIENT[CLIENT];
// An event names a shell segment `Shell:<program>`, after Cursor's shell tool.
export const SHELL_PREFIX = "Shell";

// Its model sees a Loom op's MCP tool as the server lists it.
export const mcpTool = loomTool;

// Cursor documents no limit on what one call shows the model.
export const READ_CAPS = Object.freeze({});

/** The session a preToolUse or sessionEnd payload names. */
export function sessionOf(payload) {
  return field(payload.conversation_id) || field(payload.session_id);
}

/** The policy's call for a Read, a Grep, a Shell command, or a call of a Loom
 *  tool a hook answer names (`tool_call`: Cursor's MCP calls carry no
 *  session); null for any other tool, for a call that lacks the field it is
 *  judged by, and for a payload that names no directory (a user hook runs in
 *  ~/.cursor, never the checkout). */
export function parse(payload) {
  const tool = field(payload.tool_name);
  const roots = Array.isArray(payload.workspace_roots) ? payload.workspace_roots : [];
  const root = field(roots[0]);
  const cwd = field(payload.cwd) || root;
  if (!cwd) return null;
  const call = {
    client: CLIENT,
    session_id: sessionOf(payload),
    tool_use_id: field(payload.tool_use_id),
    prompt_id: field(payload.generation_id),
    cwd,
    tool,
    enforce: true,
  };
  const op = answerToolOp(tool);
  if (op) return { ...call, tool: loomTool(op), kind: "tool_call", tool_call: { op } };
  const input = toolInput(payload);
  if (tool === "Read") {
    const file = field(input.file_path);
    return file ? { ...call, kind: "read", read: { path: file }, enforce: false } : null;
  }
  if (tool === "Grep") {
    const pattern = field(input.pattern);
    if (!pattern) return null;
    const grep = {
      pattern,
      path: field(input.file_path),
      glob: field(input.glob),
      output_mode: field(input.output_mode),
      wants_lines: false,
    };
    return { ...call, kind: "grep", grep };
  }
  if (tool === "Shell") {
    const command = field(input.command);
    if (!command) return null;
    const at = field(input.cwd);
    if (!at) return { ...call, kind: "shell", shell: { command, cwd }, enforce: false };
    const dir = path.resolve(root || cwd, at);
    return { ...call, cwd: dir, kind: "shell", shell: { command, cwd: dir } };
  }
  return null;
}

/** The hook output Cursor reads for a verdict: a deny carries the refusal in
 *  both messages, since Cursor hands the agent `user_message` on a deny and
 *  `agent_message` is the field meant for it; anything else is allow. */
export function reply(verdict) {
  if (verdict.action !== "deny") return { stdout: ALLOW_OUTPUT, exitCode: 0 };
  const { text } = verdict;
  return { stdout: JSON.stringify({ permission: "deny", user_message: text, agent_message: text }), exitCode: 0 };
}
