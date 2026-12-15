// What the code hook prints for a call it lets run, per client: the only allow
// literals, so every path that lets a call run prints the same bytes. No
// imports: the code hook's entry loads this before anything that could fail or
// hang, and each adapter's ALLOW_OUTPUT is read from it. Claude Code and Codex
// read empty output as allow, Copilot CLI an object with no decision as its
// default. Gemini CLI reads stdout as JSON only, so its allow is an empty
// object; OpenCode runs the hook in its own process, where an allow prints
// nothing and returns.

// Cursor (Grok Build): its hook reference lists `permission` as the one
// required preToolUse output and says output its schema rejects blocks the
// call. `{}` names no permission, so it grants none, where
// `{"permission":"allow"}` would grant one past the user's own rules. With
// `{}` printed, Grok Build 3.34.14 runs Shell, Grep and Read calls, and Grok
// Build 3.34.23 still asks before a Shell call when the user's run mode asks
// for that command (the Allowlist run mode, the command off the allowlist),
// as recorded sessions show.
export const CURSOR_ALLOW = "{}";

export const ALLOW_BY_CLIENT = Object.freeze({
  "claude-code": "",
  codex: "",
  cursor: CURSOR_ALLOW,
  copilot: "{}",
  gemini: "{}",
  opencode: "",
});
