# Agent use and session timelines

A coding agent reaches the code index in two ways: it calls a code op itself, or its code hook checks a local file read or search before the agent runs it and answers it from the index when it can. Loom records each code op call with the client and the person behind it, and with the session when the call names one. A code hook that records its decisions posts them to `code.hook_events`, which stores each one with its session, client and person. This page covers what a hook event holds, which clients have a code hook, the adoption report built from those records, the sessions behind it and the timeline of one session, the dashboard tab that shows them, the dashboard page for one session's timeline, and how to turn recording off. How the server stamps, stores and erases these rows is in [agent-use telemetry](../../architecture/agent-use-telemetry.md).

## What a code hook records

A code hook that records its decisions posts one event per checked read or search to [`code.hook_events`](../../reference/operations/code.md#codehook_events), up to 200 events of one session at a time. An event holds what the hook decided and the call it decided about, never file content:

| Field           | Holds                                                                                                                                                                | Rule                                                                                                                                                  |
| --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `event_id`      | the event's id, made by the hook                                                                                                                                     | required: 20 lowercase hex digits, 12 of the time in milliseconds then 8 random; once per batch                                                       |
| `ts_ms`         | when the hook judged the call, in Unix milliseconds                                                                                                                  | required: from 30 days before to 10 minutes after the server's clock                                                                                  |
| `tool`          | the agent's tool, such as `Read` or `Grep`; a shell call names its program, as `Bash:cat`                                                                            | required: 1 to 32 ASCII letters or `_`, or `Bash:` or `Shell:` and a program name: a lowercase letter, then up to 23 lowercase letters, digits or `-` |
| `path`          | the repository-relative path read or searched                                                                                                                        | up to 1,024 characters, with no leading `/`, `~` or `\`, drive letter, `..` segment or control character; a leading `./` is dropped                   |
| `start_line`    | the first line of a ranged read                                                                                                                                      | 0 or more                                                                                                                                             |
| `end_line`      | the last line of a ranged read                                                                                                                                       | 0 or more; when not 0, not before `start_line`                                                                                                        |
| `pattern`       | the search pattern, with secrets redacted by the hook                                                                                                                | up to 256 characters                                                                                                                                  |
| `decision`      | `answered` from the index; `ran_locally`; `no_full_answer`, the index had none; or `observed`, a call not judged                                                     | required: one of the four                                                                                                                             |
| `reason`        | why the call ran locally, why the index had no full answer, or why it was only observed                                                                              | one of the decision's reasons, listed below                                                                                                           |
| `tokens`        | estimated tokens of the local result replaced or read                                                                                                                | 0 to 50,000,000                                                                                                                                       |
| `answer_tokens` | estimated tokens of the answer the hook gave instead                                                                                                                 | 0 to 1,000,000                                                                                                                                        |
| `answer_op`     | the code op that produced the answer                                                                                                                                 | up to 64 characters                                                                                                                                   |
| `answer_tool`   | the op the answer told the agent to call next                                                                                                                        | up to 64 characters                                                                                                                                   |
| `as_of_commit`  | the indexed commit the answer was read at                                                                                                                            | 40 lowercase hex digits                                                                                                                               |
| `base_commit`   | the merge base the hook diffed against, when the checkout lacks the indexed commit                                                                                   | 40 lowercase hex digits                                                                                                                               |
| `follow`        | what the agent did after an answer: `followed` it, `worked_around` it, `re_ran` the call, or `fell_back` after an MCP answer; `none` when the call follows no answer | one of the five; any but `none` needs exactly one of `follows_event` and `follows_trace`, and `none` neither                                          |
| `follows_event` | the `event_id` of the hook answer this call follows                                                                                                                  | an `event_id`                                                                                                                                         |
| `follows_trace` | the `trace_run_id` of the MCP answer this call follows                                                                                                               | up to 64 characters                                                                                                                                   |
| `trace_run_id`  | the answer op's trace id, for an answered call                                                                                                                       | up to 64 characters                                                                                                                                   |

Only `event_id`, `ts_ms`, `tool` and `decision` are required. A text field left out is `''`, a number 0, and `follow` is `none`.

| Decision         | Reasons                                                                                                                                                                                                                                                                                                                                       |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `answered`       | `''` only                                                                                                                                                                                                                                                                                                                                     |
| `ran_locally`    | `modified`, `untracked`, `targeted_span`, `under_max_lines`, `not_indexed`, `binary`, `single_file_grep`, `file_grep_lines`, `tree_content_grep`, `file_list_grep`, `compound_command`, `cap_spent`, `symbol_grep_spent`, `budget_unrecorded`, `changed_since_index`, `index_base_unknown`, `base_diff_capped`, `repeat_allowed`, `shunt_off` |
| `no_full_answer` | `index_timeout`, `index_empty`, `index_partial`, `index_ambiguous`, `index_error`                                                                                                                                                                                                                                                             |
| `observed`       | `refusal_unverified`, `tool_follow`                                                                                                                                                                                                                                                                                                           |

The server adds the session the request names, the client, and the principal of the token (`actor`), which no request body can set. On a restricted namespace it stores the path and the pattern as digests; elsewhere a pattern that still reads as a secret is stored as its digest. Rows are kept for 180 days, and a namespace or user erasure deletes them ([retention and erasure](../memory/retention-and-erasure.md)).

Each event is kept or dropped on its own, and the reply counts both:

| Dropped as       | When                                                                                |
| ---------------- | ----------------------------------------------------------------------------------- |
| `invalid`        | a field breaks its rule, the path is not repository-relative, or the id is repeated |
| `unknown_reason` | the reason is not one of the decision's reasons                                     |
| `stale_ts`       | the event is more than 30 days old                                                  |
| `future_ts`      | the event is more than 10 minutes ahead of the server's clock                       |
| `log_off`        | the deployment records no code calls (`LOOM_CODE_TRACE_LOG_ENABLED=false`)          |

A batch posted again, after a reply that did not arrive, stores each event once.

## Clients with a code hook

The Claude Code and Codex hooks ship with the Loom plugin. The Cursor (Grok Build), Copilot CLI, Gemini CLI and OpenCode hooks are experimental: their adapters are in the code hook bundle (`integrations/code-hook/`), which the server package ships, and `loom install --client <client>` installs their hook entries ([code hook in other clients](../../guides/code-hook-in-other-clients.md)). Cursor puts the person's email address in every hook payload (`user_email`); the hook neither records nor sends it. Cursor leaves a `Read`'s line range out of the hook's payload, so a ranged read would be judged as a whole-file one, and Copilot CLI does not document the arguments of `view`, `grep` and `rg`: those calls are only observed. So are a Cursor `Shell` command that names no directory and a Copilot CLI `bash` command run in an earlier shell (`shellId`): an earlier `cd` may have moved that shell, and the payload does not say where it stands. A call a Copilot CLI program makes (`run_program`) is judged like any other call, since no recorded payload shows how Copilot CLI marks one, and a refusal of one reaches the program, not the model.

Gemini CLI starts the bundle's entry before `read_file`, `grep_search` and `run_shell_command`, and before a call of the Loom tool an answer named, and OpenCode loads its plugin module, `opencode/plugin.mjs`, in its own process. Under OpenCode a subagent's calls are judged under the subagent's own session, and the model calls the Loom tools through Code Mode, OpenCode's default for an MCP server, so a refusal names them as `tools.loom.<tool>`.

<!-- client-table:start -->

| Client              | Code hook    | Calls refused                                                          | Calls observed only  | MCP calls attributed                                                  | Versions checked |
| ------------------- | ------------ | ---------------------------------------------------------------------- | -------------------- | --------------------------------------------------------------------- | ---------------- |
| Claude Code         | yes          | `Read`, `Grep`, `Bash`                                                 | —                    | client and session                                                    | —                |
| Codex               | yes          | `Bash`                                                                 | —                    | client; session not attributed                                        | 0.177.3          |
| Cursor (Grok Build) | experimental | `Shell`, `Grep`                                                        | `Read`               | client if the MCP entry sends `X-Loom-Client`; session not attributed | 3.34.14, 3.34.23 |
| GitHub Copilot CLI  | experimental | `bash`                                                                 | `view`, `grep`, `rg` | client if the MCP entry sends `X-Loom-Client`; session not attributed | 1.0.125          |
| Gemini CLI          | experimental | `read_file`, `grep_search`, `search_file_content`, `run_shell_command` | —                    | client if the MCP entry sends `X-Loom-Client`; session not attributed | 0.73.0           |
| OpenCode            | experimental | `read`, `grep`, `shell`                                                | —                    | client if the MCP entry sends `X-Loom-Client`; session not attributed | 2.5.1            |

<!-- client-table:end -->

"Calls refused" are the tools whose calls the hook can answer from the index in place of the local call. "Calls observed only" are recorded and never refused. "MCP calls attributed" says what the server learns of a code op the agent calls over MCP: the client and the session, or the client alone, whose calls then have no session. A client whose cell names `X-Loom-Client` is named only by an MCP entry that sends that header with its id (`cursor`, `copilot`, `gemini`, `opencode`), which `loom install --client <client>` writes; without it its calls count as "Other MCP client". "Versions checked" are the client versions whose hook input and output the hook was checked against: recorded sessions of Gemini CLI and OpenCode; for Cursor (Grok Build), recorded sessions in which Cursor ran `Shell`, `Grep` and `Read` calls whose `preToolUse` hook printed the hook's allow output (3.34.14) and still asked before a `Shell` command the user's run mode asks for (3.34.23), with no refusal recorded; and the hook reference of GitHub Copilot CLI, in which the hook has not run.

## The adoption report

[`code.agent_use`](../../reference/operations/code.md#codeagent_use) reports how coding agents used the code index, per repository, client and ISO week (UTC). It is served over HTTP and the SDKs (`POST /v1/code.agent_use`), not as an MCP tool. Any reader of a repository can read its report: it holds counts, never a session id or a person.

| Scope              | Request                                 | Covers                                                                                    |
| ------------------ | --------------------------------------- | ----------------------------------------------------------------------------------------- |
| One repository     | `namespace`, any branch namespace of it | every indexed branch of the repository that you can read                                  |
| One branch         | `namespace` and `branch`                | that branch alone                                                                         |
| A repository group | `repo_group`                            | the repositories of the group's members; a group with a member you cannot read is refused |
| Every repository   | neither                                 | every repository you can read, the 50 most active first                                   |

`since_days` (1 to 180, default 28) sets the window and `client` narrows the report to one client. A namespace you cannot read gives an empty report, never a refusal.

An SDK `Agent` sends its own namespace with every call. For a group or every repository, blank it, or the request names that namespace:

```python
await agent.client.code.agent_use({"namespace": "", "repo_group": "core"})
await agent.client.code.agent_use({"namespace": ""})
```

Each row counts one repository, client and week. `totals` sums each client's rows, and counts each of its sessions once across repositories and weeks:

| Field                                                   | Counts                                                                                                                  |
| ------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `checked`                                               | local reads and searches a code hook checked; a call of the op an answer named is not one                               |
| `eligible`                                              | `answered` plus `no_full_answer`: the calls the index could have answered                                               |
| `answered`, `ran_locally`, `no_full_answer`, `observed` | the calls by decision; `ran_locally_reasons` and `no_full_answer_reasons` say why, with the tokens of the local results |
| `outcomes`                                              | answers by what the agent did next: `followed`, `worked_around`, `re_ran` or `none`                                     |
| `tokens_saved_net`                                      | estimated tokens the answers saved, net of their size and of the reads that followed them; `null` when not measured     |
| `sessions`                                              | sessions with a hook event or a code call; one that names no session is in none                                         |
| `mcp`                                                   | the code ops the agent called itself, and the MCP answers a local read followed or a grep fell back from                |
| `new_ops`                                               | the agent's own calls of `code.rename_plan`, `code.diagram`, and `code.read` on a directory                             |

An answer is `followed` when the agent read the answered path within 10 minutes or called the op the answer named, `worked_around` when it read the path another way, and `re_ran` when it ran the refused call again; the strongest of these counts. `top_paths` lists up to 20 answered paths that agents re-ran or worked around most, and never a restricted namespace's path.

The net saving of an answer is the local result it replaced, less the answer's size and the reads that followed it, floored at 0. An answer the agent re-ran or worked around counts minus its size, and a grep answer counts 0, since the size of a grep's local output is unknown. A total can therefore be negative. `method` states the rule with how tokens are estimated. A client whose refusals Loom has not verified reach the model, such as an experimental client or an older plugin, shows "not measured" (`null`): its agent may have read the file anyway.

`notes` say what the counts leave out and the next step: a client that calls the index over MCP with no code hook (`mcp_without_hook`), events from a plugin too old to name its client (`client_unknown_events`), the first day the scope has data (`data_starts`), a client whose support is experimental (`client_experimental`), a figure not measured (`savings_not_measured`, `follow_by_tool_unmeasured`), or repositories left out of an org-wide report (`repositories_truncated`); `no_hook_events` and `trace_log_off` also appear beside rows, and `no_own_sessions` says none of your own sessions are in the window when you do not maintain every repository the report shows. An empty report names why in `empty_reason`:

| `empty_reason`             | Meaning                                                                    |
| -------------------------- | -------------------------------------------------------------------------- |
| `trace_log_off`            | the deployment records no code calls (`LOOM_CODE_TRACE_LOG_ENABLED=false`) |
| `no_readable_repositories` | the scope holds no code repository you can read                            |
| `no_hook_events`           | no code hook event or code call in the window                              |

`sessions_visible` says whose sessions the scope shows you: everyone's when you maintain every repository in it (admin on each namespace), else your own. A report is cached for 60 seconds. A scope too large to report within the op's latency budget (3 seconds by default) answers 422 `SCOPE_TOO_LARGE`, which names how to narrow it: fewer days, one branch or one client.

## Sessions

[`code.agent_sessions`](../../reference/operations/code.md#codeagent_sessions) lists the coding-agent sessions behind a report, latest activity first; a hook event or code call that names no session is in none, as in the report's `sessions`. It takes the report's scope and filters (`namespace`, `branch`, `repo_group`, `since_days`, `client`) and is served over HTTP and the SDKs, not as an MCP tool. You see every session on a namespace you maintain (admin on it) and your own sessions elsewhere; another person's session on a repository you only read is never listed, and a namespace you cannot read gives an empty list, never a refusal. `visible` is `all` when you maintain every repository in the scope, else `own`, as `sessions_visible` in the report.

Each session row holds:

| Field                     | Holds                                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------------------------ |
| `session_id`              | the session id the client sent                                                                         |
| `client`, `actor`         | the client and the principal of the session's latest event or call                                     |
| `own`                     | `true` when the session is yours: its actor is one of your spellings, folded as the server stores them |
| `first_ts`, `last_ts`     | the session's first and latest activity in the window                                                  |
| `namespaces`              | the session's namespaces in the scope, the first 16 by name                                            |
| `checked`, `answered`     | local reads and searches a code hook checked, and those the index answered                             |
| `re_ran`, `worked_around` | answers the agent ran again, and answered paths it read another way                                    |
| `mcp_calls`               | code ops the agent called itself                                                                       |

A page holds `limit` sessions (1 to 200, default 50). When more follow, `next_cursor` is set: send it as `cursor` with the same filters for the next page, and change `limit` if you want. Every page reads up to the minute page 1 read up to, so activity after it does not move a session from one page to another. A cursor sent with other filters answers `CURSOR_FILTERS_CHANGED`, and one that cannot be read `CURSOR_INVALID`: start again without it. The cursor holds a position only, so who may see which session is decided again on every page.

An empty page 1 names why in `empty_reason`: `trace_log_off`, `no_readable_repositories`, `no_own_sessions` (you maintain no repository in the scope and none of your sessions is in the window) or `no_hook_events`. A scope too large to list within the op's 2-second budget answers the same 422 `SCOPE_TOO_LARGE` as the report, which names how to narrow it.

## One session's timeline

[`code.session_timeline`](../../reference/operations/code.md#codesession_timeline) shows one coding-agent session in order: each code op the agent called (`code_call`) and each local read or search its code hook checked (`local`), across every code namespace you read. It is served over HTTP and the SDKs, not as an MCP tool. Name the session (`session_id`) or a run whose session it is (`run_id`), not both. `-` in either field names nothing: it is the identity tuple's value for no session or run, and an SDK `Agent` and `loom call` send it in whichever of the two you leave out:

```bash
loom call code.session_timeline session_id=<session>
loom call code.session_timeline run_id=<run>
```

```python
await agent.client.code.session_timeline({"session_id": session_id})
await agent.client.code.session_timeline({"run_id": run_id})
```

`since_hours` (1 to 4,320, default 720) sets how far back the timeline reaches, and `client` narrows it to one client. A run is read from an hour before it began to an hour after it ended, but no further back than `since_hours`: a run that ended more than an hour before then answers `no_such_session`.

You see a session's steps on a namespace you maintain (admin on it) and your own steps elsewhere, as in the session list. A session you see no step of answers as a missing one, with `empty_reason` `no_such_session` (`trace_log_off` when the deployment records no code calls), never a refusal; for a run, `session_id` is then `''`, so the answer does not name the run's session.

A step holds what it did and when:

| Field                                     | Holds                                                                                                                                                                                                                                                                     |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kind`, `ts`, `repo`                      | `code_call` or `local`; when, in whole seconds for a code call and milliseconds for a local step; the repository                                                                                                                                                          |
| `op`, `query`, `route`, `returned_paths`  | the code op called, its query, how the index answered and the first 10 paths returned; on a local step, `op` is the op that answered it                                                                                                                                   |
| `tool`, `path`, `start_line`, `end_line`  | a local step's tool, path and line span                                                                                                                                                                                                                                   |
| `decision`, `reason`, `follow`, `follows` | what the hook decided and why, and on a follow-up what the agent did after the answer it names (`follows`: its event id or trace id)                                                                                                                                      |
| `outcome`                                 | on an answer, its strongest follow-up, by the [report's rules](#the-adoption-report); on a code call the agent made, `followed` or `fell_back` when a local read or search followed it up (`fell_back`: a search after the index abstained or found nothing), else `none` |
| `redacted`                                | a restricted repository's step, whose path and query are digests                                                                                                                                                                                                          |

Within one second the code calls come before the local steps, since a code call's time has no milliseconds. `unattributed` lists, beside the steps and never among them, up to 200 code calls the session's person made in the session's time span that named no session: a client that sends no session id leaves its calls there. `compare_with` names a second session: `compare` lists the paths and symbols only one of the two touched, up to 200 of each, and `only_here` marks each step that touched a path or symbol the other session did not. A compared session you see no step of gives no `compare`.

A page holds `limit` steps (1 to 500, default 200), and `next_cursor` continues it as in the session list. Each replica caches the whole timeline for 30 seconds, so a page it serves within them is cut from the timeline page 1 read and runs none of its statements again (a `run_id` is still looked up on each page). A page rebuilt later reads the same window, but it also holds the steps stored since page 1 with a time inside that window (a code hook posts its events in batches), so it can repeat or skip a step at its edge. A session of more than 5,000 steps shows its first 5,000 and sets `truncated`.

## Compare repositories from the terminal

`loom agent-use` prints the report one line per repository, so you can compare the repositories of a group, or every repository you can read, at a glance:

```bash
loom agent-use                                    # every repository you can read
loom agent-use --repo-group platform --days 7
loom agent-use --namespace code-api --branch code-api-release --client codex
```

It prints the report's `summary`, then one line per repository, busiest first, adding up the repository's rows of every client and week:

```text
REPO          CHECKED  ANSWERED (OF ELIGIBLE)  RE-RAN OR WORKED AROUND (OF ANSWERS)  EST. TOKENS SAVED
acme/app          900  280 of 300              12 of 280                                        61,200
acme/billing      300  30 of 40                3 of 30                                    not measured
```

"not measured" stands where no client of the repository has a measured saving. The report's notes and its `method` follow the table, and `--json` prints the answer as served. `--days` takes 1 to 180 (default 28), and `--namespace` and `--repo-group` exclude each other. The command uses the session `loom login` stored, in its org unless `--org` names another. It exits 0 for an answer, an empty one included, 1 when the server refuses the request, `SCOPE_TOO_LARGE` included (narrow it with fewer `--days`, one `--branch` or one `--client`), and 2 for `--branch` without `--namespace` or with no stored session and no `--org`.

## The Agent use tab

A repository's **Agent use** tab on the dashboard's **Repositories** page (`/repositories?repo=<namespace>&tab=agent-use`) shows its adoption report. It covers every indexed branch of the repository that you can read, over the last 28 days, and when the repository's data starts inside the window, a line under the tab's introduction names that day. The filters narrow it:

- **Window**: the last 7, 28, 90 or 180 days.
- **Branch**: every branch, or one.
- **Client**: every coding agent client, or one; a client's name in the **By client** table picks it too. People's own code calls from the dashboard are not part of the report.

**Refresh** reads the report and the **Sessions** list again; the server caches the report for 60 seconds. When the repository has too much activity to report in time and nothing is on screen, the tab offers **Last 28 days** when the window is longer, and **Retry**; with a report on screen, it keeps that report and says the read was too big.

The funnel draws three steps: the reads and searches the code hook checked, the share of them the index could have answered, and the share it answered. Under it come the calls that ran locally by design, the calls the index had no full answer for, the answers the agent re-ran or worked around, the estimated tokens saved (with how they are estimated), the sessions, and the calls only recorded, when there are any.

The **By client** and **By week** tables share their columns, whose header tips give these definitions:

| Column                     | Definition                                                                                                                                                                                                                                       |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Reads and searches checked | Every local read or search the code hook judged in a checkout of this repository.                                                                                                                                                                |
| Eligible                   | Calls the index could have answered: answered plus index had no full answer.                                                                                                                                                                     |
| Answered from the index    | The hook refused the local call and gave the index's answer in its place.                                                                                                                                                                        |
| Ran locally by design      | Not eligible: the file differs from the indexed commit, the read is a range, the file is short, the search covers the whole tree, the command has several parts, and so on.                                                                      |
| Index had no full answer   | Eligible, but the index timed out, found nothing or answered in part, so the call ran.                                                                                                                                                           |
| Re-ran or worked around    | Within 10 minutes of an answer, the agent repeated the refused call or read the same unchanged file another way.                                                                                                                                 |
| Est. tokens saved (net)    | Per answer: the local result it replaced, minus the answer and the agent's follow-up reads of that file, floored at zero; an answer the agent re-ran or worked around counts minus its own size; searches count zero. The total can be negative. |

A client whose savings are not measured shows "not measured", and a week's total names the clients it excludes. A badge beside a client says its support is experimental, or that its "followed" count is a lower bound because its hook cannot see which tool the agent called next; with the client filter set, which hides the **By client** table, these show as alerts above the report. An alert above the report names a client that calls the code tools with no code hook, with a link to [install one](#clients-with-a-code-hook), and events from a plugin too old to name its client.

**Why calls ran locally** lists the reasons by count. The four a person can fix come first, as warnings under "Can be fixed:", with the fix in their tip; the rest are by design. **Why the index had no full answer** lists the index's reasons:

| Reason                | Badge                                           | Meaning                                                                                                          |
| --------------------- | ----------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `shunt_off`           | the code hook is turned off                     | Can be fixed: a developer turned the hook off (`LOOM_CODE_SHUNT`, `local_first` or git config `loom.codeShunt`). |
| `index_base_unknown`  | the server does not know this checkout's commit | Can be fixed: push or pull in that checkout, then the index can answer.                                          |
| `base_diff_capped`    | too many changes since the indexed commit       | Can be fixed: the checkout is far from the indexed commit; pull, or index the branch it is on.                   |
| `budget_unrecorded`   | the hook could not keep count                   | Can be fixed: the hook could not write its session state; check that the temp directory is writable.             |
| `modified`            | changed in the working tree                     | The file has uncommitted changes in the checkout, so the index cannot describe it.                               |
| `untracked`           | a file git does not track                       | Git does not track the file (new or ignored), so the index never held it.                                        |
| `targeted_span`       | a read of chosen lines                          | The read named a line range: the agent already knew where to look.                                               |
| `under_max_lines`     | a short file                                    | Reading a short file costs less than an answer about it.                                                         |
| `not_indexed`         | a path the index does not cover                 | The path is outside the paths this repository indexes.                                                           |
| `binary`              | a binary file                                   | A binary file has no symbols to answer with.                                                                     |
| `single_file_grep`    | a search in one file                            | A search inside one file is already targeted.                                                                    |
| `file_grep_lines`     | a one-file search for lines                     | A search in one file that asks for matching lines or context runs as it is.                                      |
| `tree_content_grep`   | a search of the whole tree                      | A search of every file for matching lines costs less than redirecting it.                                        |
| `file_list_grep`      | a search that lists files                       | A search that lists files or counts matches returns no lines to replace.                                         |
| `compound_command`    | a command of several parts                      | Refusing a command of several parts would hold back every part.                                                  |
| `cap_spent`           | this file was answered already                  | The index already answered reads of this file as often as it may in a session.                                   |
| `symbol_grep_spent`   | this symbol was answered already                | The index already answered a search for this symbol in this session.                                             |
| `changed_since_index` | changed since the indexed commit                | The file changed between the indexed commit and this checkout.                                                   |
| `repeat_allowed`      | asked again after an answer                     | The index answered this file or symbol within the last 10 minutes, so the hook lets a second request for it run. |
| `index_timeout`       | the index took too long                         | The index did not answer in time, so the call ran.                                                               |
| `index_empty`         | the index found nothing                         | The index had no answer for this call.                                                                           |
| `index_partial`       | the index answered in part                      | The index's answer was not complete, so the call ran.                                                            |
| `index_ambiguous`     | more than one match                             | The name matched more than one definition, so the call ran.                                                      |
| `index_error`         | the index failed                                | The index answered with an error, so the call ran.                                                               |

**After an answer** counts what the agent did next, out of every answer: followed it, re-ran the refused call, worked around it by reading the file another way, or nothing related.

**Code tool calls** counts the calls the agent made to the code tools itself, not through the code hook: the calls and their sessions, the times the index abstained, the answers after which the agent read a returned file, the searches it ran after the index abstained, and the calls from a client whose connection does not say which session they belong to.

**Newer tools** counts the agent's own calls of rename plans (`code.rename_plan`; a call through `loom rename-plan`, which a plan's `patch_command` runs, counts under the **SDK or HTTP** client), diagrams (`code.diagram`) and scope reads (`code.read` on a directory).

**Answers agents re-ran or worked around** lists the files whose answers agents re-ran or worked around most, with the branch and the counts: the replies to improve first. It leaves out a restricted namespace's files and a search that named no path; when it can list none of those answers, the section says why.

An empty report says why: no code hook event or code call in the window, with a link to [the clients with a code hook](#clients-with-a-code-hook); a deployment that records no code lookups; or no repository you can read. With a client or branch filter set, it says nothing from that client or on that branch was recorded, and offers to clear the filter.

**Sessions**, at the bottom of the tab, lists the [sessions](#sessions) behind the report with the tab's window, branch and client, latest activity first: each row's session id, client, latest activity, who ran it, its branches, the reads and searches checked and answered, the answers re-ran or worked around, and its code tool calls. A maintainer of the repository sees everyone's sessions; anyone else sees their own, and a line above the list says so. Open a row for [its timeline](#a-sessions-timeline), or select two rows and choose **Compare** to open the first with the second compared. **Load more** reads the next page. A filter change clears the rows and the selection; **Refresh** keeps them on screen until the new list arrives, and when it fails the list keeps them and says so.

## A session's timeline

The dashboard draws [one session's timeline](#one-sessions-timeline) at `/repositories?session=<id>`. Open it from a row of the **Sessions** list on the Agent use tab, or from **Code lookups in this session** on a run's detail on the **Runs** page, for a run that names its session. **Back** returns to the list or the run it was opened from. Opened from the list or a run, the page reads back to the session's first activity or the run's start; an address without `hours` reads the last 30 days.

Each row is one step, in order: its time after the session's first step, the operation or tool, and the query or the path with its line span. A local step whose tool is a shell command reads as a shell read or search with the program's name. The line under it holds the hook's decision and reason, what the agent did after an answer, how many results a code call returned, a mark when the index abstained, and the repository when the steps and the **Session unknown** calls are on more than one. Open a row for its details: its time, repository and operation; on a code call its route, returned files and symbols and its trace id; on a local step its decision, reason and the answer it follows, which opens that answer's row when it is on the page. A query only its author and the repository's maintainers read says so in place of the text, and a restricted repository's step shows neither its path nor its query.

**Session unknown**, folded under the steps, lists the code tool calls the session's person made in its time window that named no session. They may belong to this session or to another one that ran at the same time, so they are never counted or compared with the steps.

**Compare with…** picks a second session from the sessions of this repository or of every repository you read over the last 28 days, filtered by person or branch, or takes a pasted session id. The page then lists the files and symbols only one of the two sessions touched, and marks each step that touched one the other did not "only in this session". **Stop comparing** on the compared session's chip removes it, and **Open** opens the compared session's own timeline.

When the page shows no step, it says why: the deployment records no code lookups, or nothing of the session is recorded in the repositories you read within the window, with **Look back 180 days** to read further back. When a read fails after the page has shown the session, the page keeps what it showed, says the read failed, and offers **Try again**.

## What the numbers do not say

The tab describes how agents used the index, not whether their tasks succeeded: a high answered share does not show that an agent finished its work sooner or better. The tokens saved are an estimate, from the server's character-rate token counts, net of what the agent read after each answer ([agent-use telemetry](../../architecture/agent-use-telemetry.md#outcomes)). To measure the index's effect on a task, run the paired code benchmarks ([running the benchmarks](../../benchmarks/running.md#code-index)).

## Who sees what

- Every reader of a repository sees its tab's counts, which include everyone's sessions.
- The **Sessions** list and the timeline show your own sessions; a repository's maintainers (admin on its namespace) see every session on it.
- A code call's query text is shown only to its author and the repository's maintainers.
- The paths list leaves out a restricted namespace's files, and a timeline shows no path or query of a restricted repository's steps.

## Turning it off

The operator turns recording off for the whole deployment with `LOOM_CODE_TRACE_LOG_ENABLED=false`: the server then records no code lookups and stores no hook event, and `code.hook_events` answers with every event it was sent dropped as `log_off`.

## Related

- [Agent-use telemetry](../../architecture/agent-use-telemetry.md)
- [Code operations](operations.md)
- [Retention and erasure](../memory/retention-and-erasure.md)
- [Operations reference: code](../../reference/operations/code.md)
