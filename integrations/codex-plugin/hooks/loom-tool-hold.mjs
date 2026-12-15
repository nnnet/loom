#!/usr/bin/env node
// loom-tool-hold — PreToolUse on the Loom MCP tools.
//
// While the session is off the record (`loom: off-record`, or a session
// record that cannot be read), a Loom tool call is denied with a line that
// says nothing was sent and how to keep something: the agent's own save or
// search would otherwise carry the session's text to Loom. Any other tool,
// and any call of a session on the record, gets no answer. Sends nothing.
// Cline's PreToolUse hook (integrations/cline) runs it too and cancels a
// denied call.

import { planeEnabled, readStdinJson, runHookMain, scheduleExit } from "../lib/loom-client.mjs";
import { isLoomTool } from "../lib/mentor-hint.mjs";
import { T_HOLD, offView } from "../lib/session-switches.mjs";

async function main() {
  scheduleExit(0);
  if (!planeEnabled("ledger")) return undefined;
  const payload = await readStdinJson();
  if (!isLoomTool(payload.tool_name) || !offView(payload).off) return undefined;
  return {
    hookSpecificOutput: { hookEventName: "PreToolUse", permissionDecision: "deny", permissionDecisionReason: T_HOLD },
  };
}

runHookMain(main);
