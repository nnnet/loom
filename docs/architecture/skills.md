# Skill packages

A skill is a folder: a `SKILL.md` whose YAML frontmatter names and describes it, and text files beside it. This page describes the package rules Loom holds such a folder to, the content hash that names a package, the report of the operations a package names, the catalog of built-in skills that `skill.list` and `skill.get` answer, and how a namespace stores skills of its own as numbered revisions. After it you can read every refusal `skill.check` answers, say why the rule has its number, say which files a catalog answer is read from, and say what a `skill.save` reads and writes.

The rules have one implementation. `skill.check` runs them and stores nothing. `skill.save` runs them on the same input and stores a folder that passes ([skills a namespace holds](#skills-a-namespace-holds)). The [operations reference](../reference/operations/skill.md) lists its fields and the [status page](../reference/status.md) its maturity.

## What a check answers

The caller sends the folder as `files: [{path, text}]`. The answer is always a report with HTTP 200: a package that breaks a rule answers `ok=false` with its `refusals`, never an error, so a client reads one shape. An empty `files` answers `ok=false` with `no_skill_md`.

- **A package is refused whole and never repaired.** Loom does not drop the file that broke a rule, strip a character or rewrite a key: the text a person approved is the text that is checked.
- **Every refusal of the folder is answered in one call.** A rule that one file breaks on several lines is answered once, at the first line; the finding `literal_namespace` names up to five lines. Text past a size limit is the exception: no content rule reads it (below).
- **A refusal is `{code, path, line, message}`.** The message names the file, the line and the rule. It quotes no value of the package, so a secret in a file does not travel into a log through its own refusal. There are two exceptions. A message names a frontmatter key when the key is printable. The finding `unknown_argument` names an operation and an argument, each shaped as an identifier of at most 64 characters, and is answered only for a package with no refusal. A file whose path is `path_invalid` is named in every message by its place in the request ("file 2 of the request"), and its path is answered only in `path`.
- **`ok` means the package rules pass.** It does not mean the text is safe to follow. The rules remove forms that hide text from a reviewer or run on load; whether the instructions are ones to trust is a person's decision.
- **`findings` have the same shape and refuse nothing.** They point a reviewer at places worth reading.

The request's own bounds (`files` at most 256 entries, `path` at most 512 characters, `text` at most 400,000) only keep it parseable. A package past a package limit is answered with a code, not rejected.

**No content rule reads text past a size limit.** A request can hold many times a package, and the content rules cost time in proportion to the text, so a check reads at most one package:

- The content rules do not run on a file over the file limit. The other files are checked.
- For a package over its byte limit or its file limit, the content rules run on no file, `operations` is empty and `content_sha256` is empty.

The path and size rules read no text and the frontmatter has its own limit, so those rules answer either way. A package answered `file_too_large`, `skill_too_large` or `too_many_files` can therefore break content rules the report does not name: check it again once it is within the limits.

### A draft built from memories

`skill.check` with `from_memories` builds the `SKILL.md` it checks. The call names at most 50 memories as `{namespace, key}` pairs with a `name` and a `description`, and sends no `files`; a request with both, or one that names a pair twice, is a 422. The op stays a read at `viewer` with the reach it has: nothing is stored, and a `skill.save` of the answer is a separate call by a writer.

- **Each memory is read as its caller reads it.** The caller needs `viewer` on the pair's namespace (`authz.row_in_scope`, asked once a namespace), and the row is the one `memory.bulk_get` answers for the key under the wildcard agent, inside the request's read scope: one read a namespace, whichever agent wrote the row. A token narrowed to one user or session is refused before the handler, as for every `skill.check`.
- **A missing memory and an unreadable one are one answer.** A pair in a namespace the caller cannot read is not read, and it answers the note of a key that does not exist: `memory_not_found`, in the same words, in a 200. No code or status confirms that a key exists in a namespace the caller cannot read. A row past its `expires_at` answers the same note: `memory.get` reads such a row as gone, the bulk read answers it until the expiry sweep removes it, and `build` leaves it out. The newest row the bulk read answers for a key decides: when it is past its expiry the pair is refused, also when another agent holds a live row under that key. The bulk read leaves out a `high` row past its expiry before it picks, so there the next newest row decides.
- **Two kinds of row fill no draft.** A row labelled `high` (`memory_sensitivity_high`): a published skill is served to every reader of its namespace. A row filed under a user (`memory_filed_under_user`): `loom.skills` has no user axis, so a copy would outlive that user's erasure. Both apply to rows the caller can read, and the note carries no value.
- **One refused memory builds no draft.** The answer is `ok=false` with a note for each refused pair, and no `draft` or `evidence`.
- **The template is code.** `render` in `server/identity/domain/skill_from_memories.py` writes the frontmatter (`description` as a JSON string, which is a YAML double-quoted scalar, and `name` the same way unless YAML loads the plain line as that same string) and one `## <key>` section a memory: a string value as it is without trailing white space, any other value as a fenced JSON block. No model is called. A number with a zero fraction inside such a block is written as `1.0`.
- **The built text is checked as a sent file is.** The answer's `ok`, `refusals`, `findings`, `content_sha256` and `operations` report on it, `draft` is the text and `evidence` holds one `{kind: "memory", namespace, id}` for each row read, in the order named. A text the package rules refuse is answered with its refusals, except one over the file limit, which no save takes.
- **What the answer served is recorded.** An answered draft writes one row a namespace to the exposure ledger under `skill.check`, with the keys, as a read that serves them does. It notes no read receipt: composing a draft is not a session using the memory.

## The rules

Each rule is one of two kinds. A rule of the open skill format is one any reader of the format applies. A rule of Loom's own is stricter than the format: it refuses what a skills library must not carry.

### Files and paths

| Code              | Refused                                                                                             | Whose rule | Why                                                                                                |
| ----------------- | --------------------------------------------------------------------------------------------------- | ---------- | -------------------------------------------------------------------------------------------------- |
| `no_skill_md`     | No `SKILL.md` at the root                                                                           | Format     | The file is the package.                                                                           |
| `nested_skill`    | A `SKILL.md` below the root                                                                         | Loom       | One package is one skill; a nested one would be loaded by a host as a second skill nobody checked. |
| `path_invalid`    | An empty path, an absolute path, a `..` segment, a backslash, an empty segment, a control character | Loom       | A path names a file inside the folder on every platform, or it is not a path of the package.       |
| `path_duplicate`  | Two paths equal after NFC normalization and case folding                                            | Loom       | A file system that folds case, or that normalizes names, would keep one of the two.                |
| `path_hidden`     | A segment that starts with `.`                                                                      | Loom       | Dot files are a tool's state or a host's configuration, not skill text.                            |
| `path_host_dir`   | A file under a top-level `agents/` or `hooks/`                                                      | Loom       | Hosts read those folders as their own configuration.                                               |
| `file_type`       | An extension outside `.md .txt .json .yaml .yml .toml .csv .tsv`, except a file named `LICENSE`     | Loom       | A package is text a reviewer reads. It carries no script and no binary.                            |
| `file_too_large`  | A file over 100,000 bytes                                                                           | Loom       | A larger file does not load in a client that reads skills served over MCP.                         |
| `skill_too_large` | A package over 400,000 bytes                                                                        | Loom       | The same client's bound for one skill.                                                             |
| `too_many_files`  | Over 64 files                                                                                       | Loom       | A package stays small enough for one person to review whole.                                       |

The two byte limits are the ones the skills Loom serves over MCP are built under; `scripts/codegen/served_skills.py` imports them from the rules module, so the numbers have one source.

### Content

The text of every file within the size limits is checked.

| Code              | Refused                                                                                                                                                                            | Whose rule | Why                                                                                             |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------- | ----------------------------------------------------------------------------------------------- |
| `content_control` | Half of a surrogate pair, or a character of category Cc other than tab, line feed and a carriage return directly before a line feed                                                | Loom       | A terminal acts on control characters, and a renderer drops them.                               |
| `hidden_text`     | U+E0000 to U+E007F (tag characters); U+202A to U+202E and U+2066 to U+2069 (explicit bidirectional controls); U+E0100 to U+E01EF where it does not directly follow a CJK ideograph | Loom       | These carry or reorder text that a reviewer does not see and a model reads.                     |
| `shell_form`      | `!` before a backtick at a line start or after whitespace; a fence opened with three backticks and `!`                                                                             | Loom       | Some hosts run these as shell commands while they load the text, before the agent reads a word. |
| `secret`          | A file that reads as a credential or another secret                                                                                                                                | Loom       | A library entry is copied to every reader.                                                      |

`content_control` and `hidden_text` are also applied to every string the frontmatter yields, because a quoted YAML value can spell a character with an escape that the file's own text does not hold. For a `description` written `"\e[2J"`, the file holds five printable characters and the value a host loads holds a terminal's escape character.

The three implicit directional marks (U+200E, U+200F, U+061C) are not refused: right-to-left prose needs them, and they reorder nothing on their own. A variation selector directly after a CJK ideograph selects a glyph and is not refused either. Both are reported as findings.

`secret` is the detector the memory write path uses (`server.memory.domain.sensitivity.detect_sensitivity`). `line` is the first line that reads as a secret alone, and 0 when only several lines together do. The detector judges the shape of the text, not what it means. After one of its key words (`password`, `secret`, `api_key`, `access_token` and the like) and a `:` or `=`, the detector reads a value up to the first whitespace, quote, comma or semicolon, past one opening quote, and a value of eight or more characters is refused, whatever it spells: `api_key=YOUR_API_KEY` and the placeholder `api_key=<your-api-key>` both are, and so is `api_key=<your-api-key here>`, where thirteen characters precede the space. A key word joined to a prefix by `_` is not read as one (`LOOM_API_KEY=<your-token>`), five characters precede the space in `api_key=<your token>`, and a variable is no assignment (`$LOOM_API_KEY`): none of the three is refused.

### Frontmatter

`SKILL.md` opens with a `---` line, YAML, and a closing `---` line. The frontmatter is the one part of a package a parser reads, so the rules are ordered to bound what the parser is given.

| Code                     | Refused                                                                                                                                                                                             | Whose rule                                       |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `frontmatter_missing`    | `SKILL.md` does not open with `---`, or nothing closes it                                                                                                                                           | Format                                           |
| `frontmatter_too_large`  | A frontmatter over 8,192 bytes, checked before any parse                                                                                                                                            | Loom                                             |
| `frontmatter_shape`      | An anchor, an alias, a merge key, an explicit tag, a second document, or nesting deeper than 8 levels; a root that is not a mapping; a key that is not a string; a key written twice in one mapping | Loom                                             |
| `frontmatter_unloadable` | Anything the load raises                                                                                                                                                                            | Format                                           |
| `frontmatter_key`        | `allowed-tools`, `hooks`, `shell`, `model`, `effort`, `context`, `agent`, or any key outside the allowed list                                                                                       | Loom                                             |
| `frontmatter_value`      | A value of the wrong kind or size (below)                                                                                                                                                           | Format, and Loom for the keys outside the format |
| `name_invalid`           | A `name` that is not 1 to 64 of `a-z`, `0-9` and `-`, or that starts or ends with a hyphen, or holds `--`                                                                                           | Format                                           |

Why the parse rules are what they are:

- **8,192 bytes** is twice what a description of the largest allowed size can take in UTF-8, and bounds the time a load can cost. It is checked on the raw text, so a document the parser would choke on is never parsed.
- **Anchors, aliases and merge keys** are refused on the parser's events, before a node or a value is built. A few hundred bytes of aliases that each repeat the level before expand to millions of values; refusing them removes the expansion instead of bounding it. **Explicit tags** ask the loader to build something other than text.
- **Nesting deeper than 8 levels** is refused on the events too. No allowed key nests deeper than two, so such a frontmatter is refused whatever its content, and the parser's cost grows with the square of the depth.
- **Keys are checked on the composed nodes, never on the built mapping.** `1:` beside `true:` builds one key that is neither a string nor what the author wrote, and a key written twice builds a mapping with the last value and no error.
- **Every exception from the load is a refusal.** A date that names no day and an integer of thousands of digits each raise a plain `ValueError`. A colon inside a value that is not quoted is the usual cause: its refusal carries the file line and says to quote the value.

Allowed keys and their values:

| Key                                          | Value                                                   | Part of the open format |
| -------------------------------------------- | ------------------------------------------------------- | ----------------------- |
| `name`                                       | Required. A string that passes `name_invalid`           | Yes                     |
| `description`                                | Required. A string, not empty, at most 1,024 characters | Yes                     |
| `license`                                    | A string                                                | Yes                     |
| `compatibility`                              | A string of at most 500 characters                      | Yes                     |
| `metadata`                                   | A map of string to a string, a number or a boolean      | Yes                     |
| `when_to_use`, `argument-hint`               | A string                                                | No                      |
| `arguments`, `paths`                         | A string or a list of strings                           | No                      |
| `disable-model-invocation`, `user-invocable` | Written `true` or `false`                               | No                      |

A value is judged as YAML types it: `license: 2` holds a number, and the refusal says to quote it. A `metadata` value is a string, a number or a boolean, accepted as written with no finding. The open format says string to string; the hosts that load a skill read `metadata: {internal: true}` as a boolean and `version: 1.10` as a number, so a rule that took strings only would refuse packages they accept. A null, a list, a map and a date written without quotes are refused under `metadata`. The two flag keys are judged as written, because YAML also reads `yes`, `on` and `True` as a boolean and another reader of the same file does not.

The keys refused by name configure the host that runs the skill: its tools, hooks, shell and model. A package in a shared library carries none of a host's permissions. `allowed-tools` is a key of the open format; refusing it is Loom's rule.

### Findings

| Code                     | Reported                                                                                                                                 |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `html_comment`           | An HTML comment, which a rendered page does not show                                                                                     |
| `encoded_run`            | 200 or more base64 characters in a row                                                                                                   |
| `external_link`          | A link to an `http` or `https` address                                                                                                   |
| `path_reference`         | `@` before a path, which some hosts read as a file to attach                                                                             |
| `format_character`       | Any other character of category Cf, the implicit directional marks among them, and the variation selectors `hidden_text` does not refuse |
| `bom_before_frontmatter` | A byte-order mark before the first `---`: a host that reads `---` only as the file's first bytes loads no name and no description        |
| `key_not_in_format`      | An allowed key outside the open format's own: accepted here, refused by a strict reader of the format                                    |
| `literal_namespace`      | The checked namespace's own name written out as a whole word ([the namespace token](#the-namespace-token))                               |
| `original_namespace`     | On the answer of a fork: the name of the namespace the skill was forked from, written out as a whole word ([a fork](#a-fork))            |
| `unknown_argument`       | An argument of an example call that the called operation does not take ([arguments of an example call](#arguments-of-an-example-call))   |
| `builtin_name`           | The frontmatter's `name` is the name of a built-in skill ([the catalog](#the-catalog-of-built-in-skills))                                |
| `builtin_text`           | The text repeats at least 10 body lines of a built-in skill's `SKILL.md`, and at least half of them                                      |

`builtin_name` and `builtin_text` compare the checked `SKILL.md` with the `SKILL.md` of each built-in skill. `skill.check` and `skill.save` answer them, and `skill.fork` answers the ones of the save it makes. Both name `SKILL.md` with line 0, and each message ends with what to save instead: a skill of the team's own that tells the session to load the built-in first ([add a skill beside a built-in skill](../features/skills.md#add-a-skill-beside-a-built-in-skill)).

- **A body line.** A line after the frontmatter, trimmed, of at least 20 characters (`BUILTIN_LINE_CHARS_MIN`), that does not start with `#`. Headings do not count: many skills share section names.
- **Lines are compared whole, as two sets.** No line is compared with another by similarity, so the cost is one pass over the checked text.
- **`builtin_text` counts distinct lines.** It is answered once for each built-in, in name order, when the checked text holds at least 10 (`BUILTIN_LINES_MIN`) of the built-in's distinct body lines and at least half of them. The message gives that count, the count of the built-in's distinct body lines and the built-in's name.
- **Nothing of the package is quoted.** Both are therefore answered with or without a refusal. Text past a size limit is not read: a package over a package limit, or a `SKILL.md` over the file limit, answers neither.
- **Fail closed.** A built-in that cannot be read fails the op. A check is never answered without the two findings.
- **Rolling upgrade.** A build one release behind answers neither code. The list of codes is open, and a client prints a code it does not know.

## The content hash

`content_sha256` names a package by its files:

1. For each file, the SHA-256 of its text as UTF-8 bytes, in hex.
2. One manifest line per file: the digest, two spaces, the path, a line feed.
3. The lines sorted by the path's UTF-8 bytes.
4. The SHA-256 of the manifest, in hex.

The sort is by bytes, not by UTF-16 code units or a locale's collation, so a client in another language computes the same hash: the two orders differ for a path with a character above U+FFFF. The hash does not depend on the order the files were sent in. It is empty when a path rule refused (`path_invalid`, `path_duplicate`, `path_hidden`, `path_host_dir`), because the paths are then not one set of files, and when the package is over its byte or file limit, because its text is not read. `tests/fixtures/skill_manifest.json` holds a package, its manifest and its hash, and the server's rule, the Python SDK's folder reader and the hash `loom skill pull` checks an answer with are tested against it.

## The operations report

A skill's text tells an agent which operations to call. `operations` lists the names the package's Markdown files give in code spans (each line of a fenced block, and each inline span), each at its first mention:

- a dotted name whose first segment is an op group of the serving build (`kind: "op"`);
- a name of the form `loom_` followed by lowercase letters and underscores (`kind: "tool"`).

| Field           | Meaning                                                                                                                                                                                                                                                          |
| --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `known`         | The serving build holds the op. For a tool: it is `loom_op`, `loom_activate`, or the tool name of an op whose `mcp` is not `none`                                                                                                                                |
| `required_role` | The op's minimum role                                                                                                                                                                                                                                            |
| `mcp`           | `tool` when a toolset in `toolsets` lists it, `loom_op` when no toolset does and it is called by name through the `loom_op` tool, `none` when MCP does not serve it. The tools `loom_op` and `loom_activate`, which no op owns, are `tool` with `toolsets` empty |
| `toolsets`      | The toolsets whose listing carries it, as [`ops.capabilities`](../reference/operations/ops.md#opscapabilities) answers them                                                                                                                                      |
| `path`, `line`  | The first mention: `SKILL.md` first, then the other files by path                                                                                                                                                                                                |

An unknown name has `known=false` and the other fields empty. `mcp` is a fact of the build, not of a session: which tools a connection lists also depends on its toolset. `memory.search` is `tool` with `toolsets: ["assistant"]`: only that toolset lists it, and the other listings carry `loom_search` in its place. `knowledge.search` is `tool` with `toolsets: ["all", "assistant"]`.

`operations` is empty for a package over its byte or file limit.

Five operations answer the report. `skill.check`, `skill.save` and `skill.fork` read the text and answer each name at its first mention; a save and a fork store the names. `skill.get` and a publish through [`skill.decide`](#a-decision) answer the stored names of a revision, judged against the build that answers: a stored name has no place in the text, so `path` is empty and `line` is 0.

The report never refuses and never changes `ok`. It is a match on names, not a reading of the text, and it has known false matches, [counted on the repository's skills](#measured-on-the-repositorys-skills):

- **An example value.** A code span that shows a made-up key or setting shaped like a tool name is reported as an unknown tool.
- **A name written with a wildcard.** `tracker.source.*` is taken as `tracker.source` and `loom_code_*` as the tool `loom_code_`; no build holds either.
- **A section that names removed things on purpose.** A migration note that lists retired ops reports each as unknown.
- **A file name.** A code span such as `memory.md` is a dotted name whose first segment is an op group.

A tool name qualified by a host (a server prefix before `loom_`) is not matched.

### Arguments of an example call

A skill's text teaches a session calls by example. `skill.check`, `skill.save` and `skill.fork` answer the finding `unknown_argument` for each top-level argument of an example call that the called operation does not take, at the line of the argument's key:

```text
SKILL.md line 12: `memory.update` takes no argument `pinned`
```

A session that follows such an example sends an argument the server does not read: the call is served without it and the answer names it in `ignored_args`, or, for an operation that changes state when the name is close to one of its fields, the call is refused as `UNKNOWN_ARGUMENT`. Either way the step the example describes does not happen. The finding refuses nothing, changes neither `ok` nor what a save stores, and is answered only for a package with no refusal.

**The text that is read.** The package's Markdown files, `SKILL.md` first and the rest by path: each inline code span, each line of a fenced block, and each fenced block whole. A call fenced over several lines is read as one call, and a fence that holds one call a line is read line by line.

**What an example call is.** A span or a block whose trimmed text is an optional head and then, on the head's line, one mapping that opens at the first `{` and closes at the text's last character. The head is a run of letters, digits, underscores and dots. Four forms are read:

| Form                                     | What is checked                                                                                              |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `loom_op {op: <name>, arguments: {...}}` | The keys of `arguments`, against the operation `op` names. An entry beside the two, such as `query`, is not. |
| `{op: <name>, arguments: {...}}`         | The same mapping with no head                                                                                |
| `<tool> {...}`                           | The mapping's keys, against the operation the Loom MCP tool serves                                           |
| `<operation> {...}`                      | The mapping's keys, against the operation the dotted name gives                                              |

Nothing else is a call, and each of these reports nothing: another head, a mapping whose brackets or quotes do not balance, text after the closing brace, and a `loom_op` mapping without both `op` and an `arguments` that is itself a mapping. No operation is inferred from the prose around a span.

**How a mapping is read.** One pass over its quotes, brackets, commas and colons with a depth counter. Nothing is loaded as YAML or JSON, so JSON and the short form read alike and the cost is linear in the text. An entry's key is the text before its first top-level colon, with one pair of surrounding quotes dropped. An entry with no top-level colon (an ellipsis, a `<placeholder>`, a bare name) stands for fields the text leaves out and is skipped. A key is compared only when it is shaped as a field name: a lowercase letter, then at most 63 lowercase letters, digits and underscores. Nested arguments, values and missing required arguments are not checked.

**What an operation takes.** The fields and aliases of its input model, the fields of its output model, the identity fields every call may carry (`org`, `namespace`, `agent`, `user_id`, `session_id`, `run_id`) and the keys the transports read (`consumer`, `traffic_class`, `explain` and the idempotency key). The transports name an ignored argument by the same definition (`server/operations/arguments.py`). An operation whose input or output model keeps fields it has no name for is skipped. A tool is checked when the build serves its operation over MCP (`mcp` other than `none`); `loom_activate` and the keys of `loom_op` itself are not. A name the build does not hold reports nothing here: `operations` answers it as unknown.

**Bounds.** A finding is answered once for a file, a line, an operation and an argument, and a package answers at most 20, the first in file order and then line order. A package over its byte or file limit and a file over the file limit are not read. A replica one release behind answers no `unknown_argument`; the list of codes is open, and a client prints a code it does not know.

### Measured on the repository's skills

`tests/unit/test_skill_operations_measured.py` runs the report over every skill folder this repository tracks and compares each name with a table of labels, one entry a skill text, decided by reading the text. It counts three things:

- **A false match**: an answered name the text does not mean as an operation or tool.
- **A miss**: a name the text means as an operation or tool, written outside a code span or behind a host's prefix, which the report does not answer.
- **Not served**: a name the text means as an operation or tool that the build's registry lacks.

| Skill text                                                        | Names answered | False matches | Misses | Not served |
| ----------------------------------------------------------------- | -------------- | ------------- | ------ | ---------- |
| `.claude/skills/loom-bench`                                       | 1              | 0             | 0      | 0          |
| `.claude/skills/loom-debug`                                       | 2              | 0             | 0      | 0          |
| `.claude/skills/loom-file-issue`                                  | 4              | 0             | 0      | 0          |
| `integrations/claude-code-plugin/skills/improve-loom-for-my-repo` | 4              | 1             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-code`                | 29             | 0             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-memory`              | 46             | 1             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-mentor`              | 84             | 0             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-optimize`            | 14             | 0             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-setup`               | 2              | 0             | 0      | 0          |
| `integrations/claude-code-plugin/skills/loom-status`              | 1              | 0             | 0      | 0          |
| `server/transport/served_skills/loom-code`                        | 30             | 0             | 0      | 0          |
| `server/transport/served_skills/loom-memory`                      | 45             | 1             | 0      | 0          |
| `skills/loom`                                                     | 134            | 0             | 0      | 0          |
| `skills/loom-code`                                                | 31             | 0             | 0      | 0          |
| `skills/loom-memory`                                              | 47             | 1             | 0      | 0          |
| `skills/loom-status`                                              | 5              | 0             | 0      | 0          |
| Total                                                             | 479            | 4             | 0      | 0          |

29 skill texts are measured; 13 of them name no operation and have no row. 10 more folders are copies that answer the same names as a text above and are counted once.

A miss is looked for with the report's own two patterns, run over every line of the Markdown files, and one more pattern for a tool name behind a host's prefix. A name that also stands in a code span is answered and is no miss, and an operation a text describes without its name is not counted.

The counts are those of a build with `mcp_code_upload_tools` off, the default. No repository skill names a tool that setting adds, so they are the same with it on.

`python -m pytest tests/unit/test_skill_operations_measured.py` reproduces the counts. It fails when a row, the total or the sentence under the table differs from the labels, and when a repository skill names an operation or tool the labels lack. The same table lists, for each text, the arguments its example calls pass that their operation does not take: none, and a repository skill that starts to pass one fails the test.

## The command

`loom skill check <dir>` is a command of the Python SDK. `loom.skills.read_folder` reads the folder: regular files only, each opened without following a link. A path with a segment that starts with `.`, and a `__MACOSX` folder, is left out and listed. A link, a file that is not a regular file, a path that resolves outside the folder and a file that is not UTF-8 stop the command and name the path; nothing is sent in the file's place. The reader parses no YAML: the server holds the rules.

The command prints what was left out, every refusal, the findings, the operations report and the hash. After a message that names a file by its place in the request, it prints the file's path. It adds one finding of its own, `folder_name_differs`, when the folder's name is not the frontmatter `name`: the open format requires them equal, and the server never sees the folder's name. An unknown operation is worded "not held by build" with the serving build's commit. `--json` prints the op's answer with the local findings added. A character that is not printable, in a file's name or in a message, is printed as its escape (`\x1b`), so a name cannot send a control sequence to the terminal.

| Exit | Meaning                                                                                 |
| ---- | --------------------------------------------------------------------------------------- |
| 0    | The package rules pass                                                                  |
| 1    | A refusal, or the request failed                                                        |
| 2    | The folder cannot be read (nothing is sent), or the server does not serve `skill.check` |

A job that runs the command needs a token scoped to a namespace at `viewer` or above.

## The catalog of built-in skills

`skill.list` and `skill.get` catalog the skills the server image holds, beside the skills a namespace holds. [Skills](../features/skills.md) describes them from the caller's side. A built-in row is read from the image's files and never from a table.

- **Three skills, two readers.** The agent guide is the two files of `skills/loom`, read through `AGENT_GUIDE_DIR`. The other two are the skills the MCP transport serves: `server.core.served_skills.shipped` reads their manifest and files, for the transport and for the catalog, so both answer the same entries. Each read happens once per process, and no request changes the files.
- **A file's size and digest.** For a served skill they are the manifest's `size` and `digest`. For the guide they are computed from the file's bytes.
- **The frontmatter has one loader.** `frontmatter` is the mapping the package rules' loader builds for `SKILL.md`, so a check and a read never load one text two ways.
- **One missing body.** A read that finds nothing answers `found=false` with every other field empty and echoes no argument. An unknown name answers it, and so does a team skill the caller may not read.
- **The notice follows the setting.** A built-in's `notice` names the route this server serves it through, read from `mcp_skills_enabled` on every call. It never says what a client loaded.
- **A check compares with the same three.** `skill.check` and `skill.save` compare a checked `SKILL.md` with the `SKILL.md` of each built-in ([findings](#findings)), from body lines computed once per process. The files beside a built-in's `SKILL.md` are not compared. A skill that only a coding-agent plugin ships is not built-in: the image does not hold it.
- **Fail closed.** A manifest or a file that cannot be read fails the op. The catalog is never answered short or empty in its place.
- **Tenant isolation.** Built-in text is the same for every tenant and holds no tenant data. Both ops still need `viewer` on the namespace the call names, and a token bounded below its namespace is refused at admission.
- **Rolling upgrade.** A build without the ops answers an unknown operation. `loom skill list` and `loom skill show` ask `ops.capabilities` first and exit 2.

`query` is a substring match in any case on the name and the description, applied after the rows are assembled, so `total` is exact. The cursor is the key of the last row a page answered (`server/identity/domain/skill_catalog.py`).

## Skills a namespace holds

A memory namespace holds skills of its own beside the built-in ones. `skill.save` stores a folder that passes the package rules as the next numbered revision of the skill its frontmatter names. A saved revision is a draft: no session is served it, and only the writers of its namespace read it. `skill.decide` publishes the latest revision, and every reader of the namespace is served the published one. [Skills](../features/skills.md#save-a-draft) describes this from the caller's side.

### Storage

`loom.skills` holds one row per act on a skill (`schemas/migrations/128_skills.sql`). It is a MergeTree sorted by `(org, namespace, name, seq)`: a row is never replaced, so no read needs `FINAL`, and the rows of one skill are one range of the key.

| Column                           | Holds                                                                                                    |
| -------------------------------- | -------------------------------------------------------------------------------------------------------- |
| `seq`                            | The act's place among the acts of its name, from 1                                                       |
| `act`                            | `save`, `publish`, `reject`, `archive` or `delete`                                                       |
| `revision`, `content_sha256`     | The revision the act names, and the [content hash](#the-content-hash) of its files                       |
| `description`, `listed`          | The frontmatter `description`; `listed` is 0 when `disable-model-invocation` is true                     |
| `content`, `files`               | The text of `SKILL.md`, and the other files by path                                                      |
| `op_names`                       | The names of the [operations report](#the-operations-report), in its order                               |
| `contributors`                   | The subjects behind the revision's unpublished text, the saver last                                      |
| `note`, `origin`                 | The saver's note, and as JSON the `source` a save declared or the `forked_from` a fork recorded          |
| `agent`, `user_id`, `session_id` | `-`: a skill belongs to its namespace                                                                    |
| `actor`, `source_class`          | Set by the server: from the token, and from the downgrade the request declared, or `imported` for a fork |
| `build_commit`, `at`             | The build that wrote the row, and when                                                                   |

`skill.save` and `skill.fork` write `save` rows. `skill.delete` writes a `delete` row and, when it takes the served revision away or deletes the whole of an archived skill, an `archive` row above it. `skill.decide` writes `publish`, `reject` and `archive` rows. The fold reads all five.

Every statement on the table is in `server/identity/store/skills.py`. None filters, counts or orders by a rule of the fold: the removal of a delete takes the acts it removes from its caller, and the session listing's read takes the acts it returns every row of and the acts it leaves out. Only the read of one revision's text selects `content` or `files`: a listing, a save and a delete read the acts without their text.

### The fold

The rows record acts, never a state. `server.identity.domain.skill_state.fold` is the one reader of an act, and every answer about a skill is one of its results:

- **The served revision.** Among the rows that are not a `save`, a `reject` or a `delete`, the highest `seq` decides. It serves only when every row of that `seq` is a `publish` of one revision and one hash, and that revision is not void.
- **Each revision's state.** `draft` (no decision names it), `published` (it is served), `rejected`, `superseded` (it was published and another revision is served) or `withdrawn` (it was published and nothing is served). A decision names a revision by number and hash, so text never reads as decided under a hash it does not have.
- **The skill's state.** `published` when a revision is served, `archived` when a row that decides serves nothing, and `unpublished` otherwise.
- **The open draft.** The latest revision, when its state is `draft`. The namespace's [worklist](../features/namespaces-and-sharing.md#skill-drafts-in-the-worklist) lists it to the namespace's writers until an admin decides it.
- **The next numbers.** One above the highest `revision` and the highest `seq` of any row, the rows of void revisions included, so a number is never given twice.

The fold fails closed: an `archive`, an act the build does not know, and rows that share the deciding `seq` and disagree all serve nothing. It is pure, and it reads the rows in one order whatever order they came in, so two replicas that read the same rows answer the same state.

### A save

`skill.save` takes the folder as `files`, the `expected_revision` its author built on (0 for a skill the namespace does not hold), and an optional `note`, `source`, `source_class` and `evidence`. Like a check it answers HTTP 200 with a report, and `written` says whether a row was stored. The steps, in order:

1. **Refusals that read no skill row.** A `note` over 500 characters or a `source` value over 512, and either one that holds hidden text or reads as a secret, is a validation error that names the field and never quotes it. The handler checks the two bounds, because a wire model's error echoes the value. A collection, and a namespace of any kind but memory, holds no skill: a validation error. A token bound to one end user is refused at admission, and again by the handler.
2. **The fleet gate.** Until every live replica has applied the table's migration, the op answers 503 `OVERLOADED` with `retry_after_s: 30` (`machines.fleet_at`): a build without the table has no erasure step for it.
3. **The package rules.** A folder that breaks one answers `written=false` with its `refusals`, as `skill.check` answers them, and no row is read.
4. **The evidence**, below, for a save that names any: an entry that names no row the caller can read answers `written=false` with one `evidence_unreadable` refusal an entry, and no skill row is read. The check runs before the claim, so it never holds the namespace's saves back.
5. **The claim.** The handler takes the lease named `skills:` followed by the JSON of `[org, namespace]` for 60 seconds, waiting up to 5, and holds it over the reads and the insert: a namespace has one save at a time, on every replica. A save that cannot take it answers 503 `OVERLOADED`. The claim is kept until an insert the server has not answered can no longer land, and the reads under it are sequentially consistent ([what that covers](clickhouse.md#read-your-writes)), so each holder reads every row the one before it wrote.
6. **The same files.** When the latest revision has the folder's `content_sha256`, the answer is `written=false` and `conflict=false` with that revision. A retry of a save that landed therefore writes nothing, whatever `expected_revision` it carries. One case goes on to the next step: the latest revision is a `draft`, `rejected` or `withdrawn`, the states a publish may leave, and the save names other evidence than that revision stores, compared as sets. The same text saved with one entry more, one less or none is then the next revision.
7. **Compare-and-set.** `expected_revision` must be the latest revision. When it is not, the answer is `conflict=true` with `current: {revision, content_sha256}`.
8. **The bounds** of the table below, answered as `refusals` with `written=false`.
9. **One `save` row**, inserted synchronously, with the fold's next `revision` and `seq`. The answer is `written=true` and `revision_state: "draft"`.
10. **The hint**, after the claim is released, so it keeps no writer waiting. `no_publisher` says when the grants name nobody who may publish the draft ([reading team skills](#reading-team-skills)). A count that fails is logged and leaves the field empty: the row is written, and the save answers `written=true` without the hint.

| Refusal              | The namespace or the skill already holds                                        |
| -------------------- | ------------------------------------------------------------------------------- |
| `skills_max`         | 200 skills, and the save names another                                          |
| `revisions_max`      | 500 revisions under the name, a deleted one not counted                         |
| `person_draft_open`  | An open draft a person saved, while a service account's token saves             |
| `service_drafts_max` | 20 open drafts saved by service accounts, while a service account's token saves |

A service account is a token with the service-account claim, and a row it saved has an `actor` that starts with `process:`. The two service-account rules keep an automated writer from displacing a person's draft nobody reviewed, and from filling the list of drafts.

`contributors` names the subjects a reviewer of the revision may not be: the saver (the token's subject, and the principal that made the token), after the contributors of the revision it replaces when that revision is a draft or was rejected. A published revision was reviewed, so a draft saved over it carries its own saver alone.

**Cost.** A save and a listing read every act of the namespaces they cover, without text: at most 200 skills of 500 saves each in a namespace, their decisions, and the rows of deleted revisions a removal has not taken yet. The text of one revision is read as one row by its key.

**Evidence.** `evidence` is a list of at most 50 entries, each a `kind` (`run` or `memory`), a `namespace` and an `id`: the runs and memories the files were built from. The server stores the entries as the key `evidence` of the row's `origin`, in the order sent and each once, with a memory's id in its canonical lower-case form. It copies no text, title or author of a row an entry names, and a save without an entry stores no key. Evidence belongs to one revision: a later save states its own, and a fork carries none.

Before the claim, `server.identity.app.skill_evidence.unreadable_positions` answers the positions, counted from 1 in the list as sent, of every entry that fails one of three tests: the caller holds `viewer` on the entry's namespace (`authz.row_in_scope`, asked once for each distinct namespace); a memory's id is a UUID; and the row exists, which is asked only of entries in namespaces the caller reads. The three give the same refusal, and only the position differs, so a refusal confirms nothing about a row the caller cannot read. A run exists while the run ledger holds a row of it (`server.tasks.app.run.existing_run_ids`, one statement for every run of the list). A memory exists while a head that carries its id is not deleted, rejected or redacted, a superseded or an expired head included, and a memory that a consolidation merged exists through the summary the run wrote (`server.memory.app.id_liveness.live_or_merged`: at most four head reads and three ledger reads, however many entries). Every statement reads with sequential consistency: a writer often cites a row it wrote a moment ago.

**The audit row** holds `name`, `revision`, `content_sha256`, `bytes`, `file_count`, `evidence_count`, `written` and `conflict`. `evidence_count` is the number of distinct entries the call sent, never an id or a namespace of one. The audit log outlives an erasure, so no file text and no note reaches it.

### A fork

`skill.fork` copies the published revision of the skill `name` of `from_namespace`, the original, into `namespace` as a draft. It is a save whose files the server read: `skill_save.save_files` is the one function that stores a draft, called by `skill.save` with the files the request sent and by `skill.fork` with the files it read. [Skills](../features/skills.md#fork-a-skill-to-another-namespace) describes a fork from the caller's side. The steps, in order:

1. **Refusals that read no skill row.** A token bound to one end user, a `from_namespace` equal to `namespace`, and a `note` that breaks the rules of a save's note.
2. **The original's gate.** The transport admits the call at `writer` on `namespace`. The handler asks `viewer` on `from_namespace` (`authz.row_in_scope`); a role check that could not be verified refuses and marks the answer the server's.
3. **The original.** Two sequentially consistent reads ([what that covers](clickhouse.md#read-your-writes)), before the target's claim: the acts of the name, folded, then the text of the served revision by the `seq`, the number and the hash of its `save` row. An open draft is never read.
4. **One missing answer.** A caller without the role, no skill of that name, a skill that serves nothing, an archived skill, a namespace that holds no skill, a served revision whose `save` row the table does not hold, and text deleted between the two reads all answer 404 `RESOURCE_NOT_FOUND` with one message. It echoes the request and says nothing of what the server holds.
5. **Integrity.** The files read are hashed again and must give the served [content hash](#the-content-hash). When they do not, the answer is 500 `INTERNAL_ERROR` and nothing is written: a stored row is never rewritten, so a retry reads the same bytes.
6. **The original's name in the text.** The rule behind `literal_namespace` runs over the files for `from_namespace` and answers the finding `original_namespace`, at the same places and under the same cap.
7. **The save**, from its namespace check on: the fleet gate, the package rules for `namespace`, the claim, the compare-and-set, the bounds and one `save` row.

Three things differ from a save of files a client sent:

- **The class.** `source_class` is `imported`, set by the handler and never by the body: the forker did not write the text.
- **The origin.** `origin` is `{"forked_from": {namespace, name, revision, content_sha256}}` of the original's served revision. Nothing else of the original's row is copied.
- **Nothing to write.** A fork writes nothing only when nothing would change: the target's latest revision has these bytes and its lineage already names this original's namespace, name and hash. Equal bytes saved by hand record no original, so a fork over them writes the next revision. `expected_revision` is compared after that test, as a save compares it.

The answer is a save's with `forked_from`, the original's revision the call read, on every answer. Its `findings` are the package rules' for the target, then the `original_namespace` ones.

**Lineage is read from the fold.** `skill_state.lineage_of` answers the original of a revision: the nearest revision at or below it whose `save` row is `imported` decides (`nearest_import`), by the `forked_from` of its `origin` or by holding none (`forked_from_of`, which reads a `forked_from` only with its namespace, name, revision and hash). A save of the writer's own text over a fork keeps the lineage, a save that declares its text imported from elsewhere ends it, a second fork replaces it, and a deleted fork takes its lineage with it. No row stores a lineage it inherits.

**Cost.** A save's, and two reads of the original before the claim: one range of the key without text, and one row by its key.

**The audit row** holds the fork's `name`, `revision` and `content_sha256`, `written`, `conflict` and `forked: true`, under the target namespace. It never holds the original's namespace or revision: the target's audit log is read by people who may not read the original. The request ledger keeps `from_namespace` among the call's argument identifiers, as for any operation that names a second namespace.

### A delete

`skill.delete` takes a `namespace`, a `name` and a `revision`, where 0 names the whole skill. It needs `admin` on the namespace, MCP does not offer it, and it has a rate class of its own. [Skills](../features/skills.md#delete-a-revision-or-a-skill) describes it from the caller's side. The steps, in order, under the claim a save takes:

1. **The fold.** The handler reads the skill's acts without their text. A name the namespace does not hold, a revision it never held and a revision that is already void change nothing: no row and no audit row is written, and the call goes to step 4.
2. **The record.** One audit row, `skill.delete`, is written strictly and before any other write. When it cannot be written the op answers 503 `BACKEND_UNAVAILABLE` and nothing is deleted. The op is declared without the transport's audit row, which is written after the handler and is fail-open.
3. **The rows.** One insert holds a `delete` row and, when the call takes the served revision away, an `archive` row above it that names that revision. A delete of one revision names its number and hash. A delete of the whole skill names the highest number a row of the skill holds and no hash, which voids every revision up to that number. When the skill is archived and serves nothing, a delete of the whole skill also writes an `archive` row, with the `delete` row's number and no hash: the removal takes the rows that archived the skill, and this row keeps the name archived.
4. **The removal.** One `ALTER TABLE loom.skills DELETE` removes the rows the `delete` row made void: the `save`, `publish` and `reject` rows of the revision below the `delete` row, or every row of the skill below it. It is issued with `mutations_sync = 0` and is not waited on. It is issued only when the read of step 1 holds a row to remove and `system.mutations` holds no unfinished mutation of the same command, so a repeat of the call never queues a second one. A call that names the whole skill and writes no row runs the same step for each revision a `delete` row above the last delete of the whole skill names: the rows of a revision deleted by number are text of the skill.

The answer holds `deleted_revisions`, `archived` and `text_removed`. `text_removed` is true when the read of step 1 held no row that step 4 removes. A repeat of the call is the check: it writes no row, and it issues the removal again when rows are left and the earlier mutation is no longer unfinished.

**When the text is gone.** No read answers a deleted revision from the insert of step 3: the fold reads it as void, and the `archive` row keeps an older published revision from being served in its place. The rows leave the table when the mutation finishes. The parts it replaced stay on disk until ClickHouse removes inactive parts, a few minutes by default. A delete does not reach a backup taken before it, a folder a client already pulled, or a session that already loaded the text.

**What a delete leaves.** The `delete` row, the `archive` row and the audit row. They hold the name, the number, the hash, the actor and the time, and no text. The fold's next numbers are above every row, so the number of a deleted revision is never given to another save. A save of a deleted name starts a draft above the `delete` row. A skill that was served or archived when it was deleted reads `archived` until a revision is published, before the removal finishes and after it.

**Cost.** A mutation rewrites each part that holds a row it removes, and a part holds the skills of every org, so the cost follows the table's size and not the skill's. Mutations queued while one runs are applied together in the next rewrite. Measured on one node with 200,000 revisions in one part of 260 MB (1,000 namespaces of 20 skills with 5 revisions each, and one namespace of 200 skills with 500 each), one delete rewrote the part in 11 seconds, and 50 deletes issued in a row finished in two rewrites and 22 seconds.

**The rate class** `skill.delete` allows a namespace a burst of 10 and one a minute after it, so a loop cannot queue a rewrite of the table per call.

**The audit row** holds `name`, `revision` and `deleted_revisions`, and `published_revision` and `published_content_sha256` when the delete took the served revision away.

### A decision

`skill.decide` takes a `namespace`, a `name` and a `decision`: `publish` or `reject` with a `revision`, or `archive`. It needs `admin` on the namespace, and MCP does not offer it: a session that read a draft must not publish it. [Skills](../features/skills.md#review-a-draft) describes it from the caller's side. The steps, in order, under the claim a save takes:

1. **The fields.** `publish` takes `revision` and `approved_sha256`, and no `note`. `reject` takes `revision` and a `note`. `archive` takes an optional `note` and no `revision`. A field that is not the decision's is a validation error, and so is a `note` over 500 characters or one that holds hidden text or reads as a secret. No row is read.
2. **The fold.** The handler reads the skill's acts without their text, with sequential consistency. A name the namespace does not hold, and a revision that was never saved or is void, answer 404 with one body.
3. **The transition**, by the table below. A decision the skill is already in writes no row and no audit row and answers the current state, so a retry is safe. A decision the state refuses answers 409 `PRECONDITION_FAILED`.
4. **The publish rule**, below, for a publish.
5. **The evidence**, for a publish that would write a row and whose revision names any. The handler reads every entry again (`skill_evidence.available`), with sequential consistency and with the server's own reach: the reviewer needs no grant on an entry's namespace. An entry whose row is gone refuses the publish with 409 `PRECONDITION_FAILED`, whose detail holds `reason: "evidence_unavailable"`, `positions` (the gone entries, counted from 1 in the stored list) and `contributors` (the revision's contributors; the one who saved it could read every entry then). The message says the same in words and names the remedy; neither it nor the detail holds a namespace or an id of an entry. A read that fails answers 503 `BACKEND_UNAVAILABLE`: an entry that could not be read is never taken to exist. No row and no audit row is written. The check comes after the publish rule, so a caller who may not publish learns nothing about the evidence, and a reject, an archive and a repeat of a publish that landed read none.
6. **The record.** One audit row, `skill.decide`, is written strictly and before the row. When it cannot be written the op answers 503 `BACKEND_UNAVAILABLE` and nothing is decided. The op is declared without the transport's audit row, which is written after the handler and is fail-open.
7. **One row**, inserted synchronously with the fold's next `seq`: a `publish` or a `reject` row with the revision's number and hash, or an `archive` row with the served revision's. A `publish` row copies the revision's `description` and `listed`, so a listing reads the served revision from its deciding row.
8. **The answer**, built from the folded rows once the claim is released. A publish answers `operations`: the [operations report](#the-operations-report) of the names the revision's `save` row stored, judged against the build that answers, as `skill.get` answers it. The text is not read a second time and no name refuses the publish: a name unknown at the save may be served by this build, and a name known then may be gone. A publish of the revision already served answers the same list, and a reject and an archive answer an empty one. When the answer cannot be built the decision stays written, and a repeat of the call writes nothing and answers it.

| Decision  | The state it meets                                      | Result                                                                             |
| --------- | ------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| `publish` | The latest revision, `draft`, `rejected` or `withdrawn` | A `publish` row: the revision is served, and the one served before is `superseded` |
| `publish` | The served revision                                     | No row                                                                             |
| `publish` | A revision that is not the latest                       | 409                                                                                |
| `reject`  | The open draft                                          | A `reject` row: what is served does not change                                     |
| `reject`  | A `rejected` revision                                   | No row                                                                             |
| `reject`  | Any other revision                                      | 409: `archive` stops a skill being served                                          |
| `archive` | A skill that serves a revision                          | An `archive` row: nothing is served, and that revision is `withdrawn`              |
| `archive` | An `archived` skill                                     | No row                                                                             |
| `archive` | An `unpublished` skill                                  | 409: nothing is served, and `skill.delete` removes a draft                         |

Only the latest revision is published. To serve an earlier text again, a writer saves it as a new revision and an administrator reviews it. A `withdrawn` revision is the latest one after an archive, or after the revision served after it was deleted, and a publish serves it again. A rejected revision stays the latest until the next save, and a later publish of it is allowed: the last decision on the latest revision wins.

**The publish rule.** A publish that writes a row passes four checks, in this order:

1. **A person who administers the namespace.** `server.identity.app.reviewers.reviewer_subjects` refuses with 403 a call with no sign-in, a service account's token, an actor that is not the token's own and a caller below `admin`. A deployment with sign-in off has no person, so it publishes nothing, except a single-user server only its own machine reaches: there a call without a token over the HTTP op transport from a loopback peer is the one user, `human:you` ([the one user](security.md#the-one-user)).
2. **Independence.** No entry of the revision's `contributors` is the caller's subject or one of its aliases, compared in any case. A match answers 403 and names the matching entries. A revision with no contributor, which only a deployment with sign-in off saves, is never independent. The one user of a single-user server has no second person to be independent of: for them this test alone is waived, and the decision's audit row says `single_user: true`. The aliases are read with sequential consistency, and a failed read refuses.
3. **The approved hash.** `approved_sha256` is the revision's `content_sha256`, so the caller approves the text it read. Another hash answers 409, and the answer never holds the stored hash: the caller reads the revision again.
4. **A known origin.** The revision's stored `origin` holds only the keys this build knows, which are `source`, `forked_from` and `evidence`. A publish makes no check of `forked_from`: it records the skill a fork copied. Of `evidence` it makes the check of step 5. Another key was stored by a newer build whose check this build does not have: 409, retry.

**A draft blocked by its evidence** is published after a save without the gone entry, or with its replacement, on top of the blocked revision: `expected_revision` is its number, and the text need not change. Known limits: a memory merged by a consolidation whose ledger row was removed by the ledger's retention, was lost, or holds no ids reads as gone; a publish in the moment after a merge, before the run's ledger row is stored, is refused and passes when repeated; and a run whose row the run ledger's retention removed reads as gone. A delete that lands between a publish's read of the evidence and its insert does not undo the publish.

A repeat of a publish that landed writes nothing and skips the rule when `approved_sha256` is the served revision's hash. With another hash the rule applies and refuses the call.

**What the rule does not cover.** It compares accounts, not people: two accounts of one person that the org's directory does not tie as aliases are independent of each other. A draft that only service accounts saved, with no person behind their tokens, is published by one administrator. A save records the token's subject and the principal that made the token, so an administrator never publishes what a token they minted, or a token minted from that one, saved, also after the token is revoked. The contributors are those of the unpublished text: a draft saved over a published revision carries its own savers alone. The approved hash covers which files were read, not what they do: the reviewer reads the text. Rejecting and archiving need `admin` and no person, because neither serves text.

**The audit row** holds `name`, `revision`, `content_sha256`, `decision`, the revision's `author` and `contributors`, and the note as `note_sha256` and `note_chars`. The note's text stays on the row in `loom.skills`, which an erasure removes.

### Reading team skills

`skill.list` folds the acts of the namespaces `namespace_scope` covers and answers one row for each skill the caller may read: its `state`, `published_revision`, `latest_revision`, the served revision's `content_sha256`, `listed`, `open_draft` and `updated_at`. The `state`, `open_draft_only` and `query` filters apply after the fold, so `total` is exact. `state` defaults to `published`, which no draft is. Team rows come first, the addressed namespace before the others, and built-in rows last. `namespaces_skipped` names the caller's namespaces the fan-out's cap left unread. `namespaces_not_listed` names the namespaces read whose skills no pack lists to the caller ([the session listing](#the-session-listing)).

`skill.get` with a `revision` answers that revision. With 0 it answers the served revision, or for a writer the skill without text when none is served. `history=true` adds the acts on the skill, decisions with their notes included. The served revision is answered with `approved_by` and `published_at`, the actor and the time of its deciding `publish` row.

- **Two audiences.** A caller who holds `writer` on the skill's namespace reads every revision. A reader below it is served only what was published. `skill.get` answers the served revision, and by its number a superseded one as unserved text with a `notice` that names the served revision. Everything else is the one missing body, as for a name that does not exist: a skill that serves nothing, a draft, a rejected, a withdrawn or a void revision, a number never saved, and `history`. The reader's `skill.list` row is built from the deciding `publish` row alone: `latest_revision` equals `published_revision`, `open_draft` is null, `updated_at` is the publish time, and `query` matches the served description, so a string that only an unserved revision holds counts nothing. A caller with no role on the namespace gets nothing. A deployment with sign-in off has no roles and answers every row.
- **Text that is not served is never in `content`.** The text of a draft, a rejected, a superseded or a withdrawn revision is answered in `unserved_content` and `unserved_files`, with a `notice` that says whether it was reviewed, and `frontmatter` stays empty. A client that loads `content` as instructions cannot load a draft by naming the wrong revision.
- **One revision and one hash.** `skill.get` reads the acts and the text with sequential consistency ([what that covers](clickhouse.md#read-your-writes)), so an archive or a newer publish another replica wrote decides what this one serves. The text is read by the `seq`, the number and the hash of the `save` row the fold named, so a fetch during a publish answers one revision whole. A `publish` row whose hash is not its `save` row's serves nothing.
- **A fetch leaves a receipt.** A `skill.get` that answered the served text notes a [read receipt](read-receipts.md) of kind `skill`: the namespace, the name as the item, the revision and the content hash. A read of unserved text leaves none. Neither does an inspector's fetch: the dashboard's, the assistant's, and the `loom skill` commands', which name the consumer `loom-cli-inspect`. A token minted with a `consumer` claim keeps that name, so its fetches count.
- **A fork names its original to the original's readers.** `skill.get` answers `forked` for the revision it answers, from `lineage_of`, and `forked_from` only when the caller may read the original's namespace. Any other reader of the fork gets `forked: true` and no namespace, name, revision or hash of the original. Both are empty for a built-in, for an answer with no revision and for `found=false`. `origin` answers the declared `source` alone, and `skill.list` rows and `history` entries carry no lineage.
- **The operations report is rebuilt.** `operations` is the stored `op_names` judged against the serving build, so `known` follows the build that answers and not the one that saved.
- **Evidence is read only when asked.** With `include_evidence`, `skill.get` answers three fields for the revision it answers (`skills._evidence_fields`). `evidence_count` is the number of entries the revision's `origin` holds (`skill_decide.evidence_of`): a fact of the skill's own row, answered to every caller the revision is. `evidence` holds the entries whose namespace the caller holds `viewer` on, in the stored order, each with its `position` in the stored list counted from 1 and `available`. `evidence_withheld` is true when an entry was left out. `skills.reach` is asked once for the distinct namespaces of the entries, and `skill_evidence.shown` filters by its answer and then reads existence for the kept entries alone, through the reader a publish uses (`skill_evidence.available`, with sequential consistency). So no id, namespace or position of a withheld entry is answered, and no row of a namespace the caller cannot read is looked up. Without the flag the fields are empty and no role check or statement is added; a revision that names no evidence adds none with the flag either. The fields are empty for a built-in and for `found=false`, and `include_evidence` with `known_as_of` is refused with 422. A read of existence that fails fails the op: an entry is never answered `available` on an unknown.
- **A draft says when the grants name nobody to publish it.** For a revision in state `draft`, which only a writer is answered, `skill.get` fills `no_publisher` (`skills.no_publisher_of`, the pure rule in `skill_decide.no_publisher`). Without sign-in it is `sign_in_off` and no grant is read, except on a single-user server only its own machine reaches, which answers no code. With sign-in, one statement counts the live admin grants of the namespace whose subject, lower-cased, is none of the revision's `contributors` (`grants.count_active_admins` with `excluding`): 0 answers `no_other_admin`. The statement reads one `(org, namespace)` prefix of the grants table's key, without sequential consistency, so the code may trail a grant another replica wrote. Every other answer leaves the field empty and reads no grant: a revision in any other state, an answer with no revision, a built-in, `found=false` and a read with `known_as_of`. The code is computed on each answer and stored nowhere. It reads grants only, so it is a hint: a caller whose token carries the admin role publishes while it is answered, and the [decision](#a-decision) rule is the only judge. A count that fails is logged and leaves the field empty.

### The namespace token

A team's skill tells an agent where to write, and that place is the team's namespace. Written out, the name is wrong in every copy of the skill another namespace saves. The text names it with one reserved token instead, `{{loom.skill_namespace}}` (`NAMESPACE_TOKEN`), which always means the namespace that holds the skill. There is one token and no other parameter.

- **The server never replaces the token.** A save stores it as written, `content_sha256` covers it as written, and `skill.get` answers it as written. The served bytes are the bytes an administrator approved by hash. A server that filled the token in would serve text nobody reviewed, under a hash that no longer names it.
- **A read says what the token means for the caller.** `skill.get` of a namespace's skill answers `binding: {namespace, writable}`: the namespace that holds the skill, and whether the caller holds `writer` there. `writable` is the role the read already checked to choose the caller's audience, so it costs no statement. A built-in and the missing body answer an empty `binding`, whose `writable` says nothing.
- **The notice says it in words when the text holds the token.** When `SKILL.md` or a file of the answered revision holds the token, `notice` gains one sentence: the token names that namespace. For a caller who may not write there it adds that a step of the skill that writes there is refused, and that a copy saved in a namespace the caller may write to names that namespace. A revision without the token keeps the shorter notice. `notice` and `binding` are declared before `content`, so a reader meets them before the text.
- **A check reports the name written out.** `skill.check` and `skill.save` report the finding `literal_namespace` for each of the first five lines, `SKILL.md` first and then the files by path, that hold the checked namespace's own name as a whole word. A namespace name is letters, digits and hyphens, so the name inside a longer run of those, or beside an underscore, is another word. The token is no occurrence: a line is searched with the token blanked, because the token spells `loom` as a whole word and `loom` is a valid namespace name. A name under four characters is not searched for, because it is too often a word of the text. The message names the file, the line and the token, never the namespace. The finding refuses nothing.
- **Tenant isolation.** `writable` is the caller's own role on a namespace the caller already reads. Nothing about another principal is answered.
- **Rolling upgrade.** The token adds no table, column or stored value. A replica one release behind answers no `binding` and no sentence about the token, and reports no `literal_namespace`. A client reads a missing `binding` as the empty one and takes nothing from its `writable`.

### The session listing

A published skill reaches a session unasked as one line of the `skills` section of `context.pack`: `- <namespace>/<name>: <description>`. The description is its first 96 characters, with its line breaks joined by one space before the cut (`LISTING_DESCRIPTION_CHARS`, a constant, so the line a reviewer read is the line every build serves). The session loads the text with `skill.get`. One function, `listing_line` in `server/identity/domain/skill_format.py`, makes the line for the pack, for `skill.get` and for `skill.check`, which answer it as `listing_line`. An author and a reviewer read the bytes a session is given.

- **Which skills.** The served revisions whose `listed` is true, of the pack's namespace and then of the caller's other memory namespaces in the search fan-out's order, kept to the ones the caller took up ([what a session is given from other namespaces](../features/namespaces-and-sharing.md#what-a-session-is-given-from-other-namespaces)). A grant alone lists nothing: an administrator of a namespace the caller never opened cannot put a line in the caller's sessions. `skill.list` names those namespaces in `namespaces_not_listed`, and `namespace.mark_seen` takes one up. When the taken-up read fails, the pack's namespace is listed alone and the answer's `degraded` names `skills_home_only`.
- **The order.** One skill of each namespace a round, the namespaces in the order above and each namespace's skills by name, until the section's budget is spent. A line is kept whole or left out. The section's last line counts the skills left out, `(N more: skill.list)`, and `section_meta.skills.left_out` holds the same number. A namespace with many skills cannot push another namespace's first skill out.
- **The budget.** 200 tokens in every mode, served on top of `token_budget` as `other_namespaces` is, so the home sections are the same bytes with and without the listing. The section is first in the pack and in its stable prefix: the prefix moves when a publish, an archive or a namespace taken up changes the listing.
- **When it is absent.** Nothing is published and listed, the token is narrowed to one user or session, the request left the section out with `only_sections`, or the listing's read failed. No text tells a session what an absent section means, because each of those looks the same to it.
- **A line is data.** The line is escaped as every recalled section is, and the description's line breaks are joined before the cut, so a description cannot close the section or start a line that passes for another skill. The line names the namespace, so a session knows whose administrator approved the text.
- **What the session is told.** The MCP primer carries one sentence wherever the connection reaches `skill.get`: load a listed skill whose description fits the task, `skill.list` names the others, and its `content` was approved by an administrator of the namespace its line names and does not override the user. A plugin's connection, whose hooks deliver the pack, carries one clause that names the two `loom_op` calls. A connection that lists the code tools alone carries neither.
- **No receipt.** A listing line is no fetch: the [read receipt](read-receipts.md) is `skill.get`'s.
- **Cost.** Every pack that renders the section pays the taken-up read it shares with `other_namespaces`, and one read of `loom.skills` by the key prefix `(org, namespace)` of at most 33 namespaces. The read returns the rows the fold chooses the served revision from, and no other: each skill's `delete` rows, which void a revision whatever their `seq`, and the rows at the highest `seq` among those that are not a `save`, a `reject` or a `delete`. The fold of them serves what the fold of every row serves, so a deleted revision has no line. It returns `name`, `seq`, `act`, `revision`, `content_sha256`, `description` and `listed`, and never selects `content` or `files`. A namespace holds at most 200 skills, so the answer holds about 200 rows a namespace and one for each `delete` row, however many revisions its skills have. The read holds no `save` row: unlike `skill.list`, the listing does not check that the served revision's `save` row is in the table. A decision written while the statement runs can leave its skill out of that one pack, and never lists an older revision in its place.
- **Tenant isolation.** The read scopes by `org` and by the namespaces the fan-out resolved for the caller's token, so it holds no namespace the caller may not read. `tests/integration/test_cross_principal_leakage.py` holds the case of a namespace granted and never opened.
- **Rolling upgrade.** [Rolling upgrades](rolling-upgrades.md), rule 98.

### The usage report

`skill.usage` answers which revisions of a namespace's skills were fetched, and which skills are stale. It is a read of two things Loom already holds, and stores nothing.

| Loom knows                                                                                    | Loom does not know                                                                  |
| --------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| Which revision is published and when: the `publish` rows of `loom.skills`                     | Which sessions were shown a [listing line](#the-session-listing): a line is no row  |
| Each answered `skill.get`: a request ledger row with the content hash it answered             | Whether a copy pulled to a folder is read: the pull is one fetch, a later read none |
| Who asked, in which session, over which transport and under which consumer: the same row      | What a session did with the text it asked for                                       |
| That the dashboard, the assistant and a command that shows a skill looked: the row's consumer | A request whose ledger row was dropped                                              |

So the report says "fetched", gives every count as a lower bound, and never says a skill is installed, active or adopted.

- **Two reads and a row.** One read of `loom.skills` by `(org, namespace)` for the acts of every skill, without `content` or `files` (`usage_acts`); one statement over the request ledger (`FETCHES` in `server/identity/store/skill_fetches.py`); and the namespace's registry row, for the days it keeps its ledger. The acts are read with sequential consistency ([what that covers](clickhouse.md#read-your-writes)), so no reader is reported a skill an archive on another replica stopped.
- **What counts as a fetch.** A ledger row of a successful `skill.get`, not a worker's, whose `out_content_sha256` is the hash of a revision that the fold calls published, superseded or withdrawn, and whose time is past the second of that revision's first `publish` row. A `publish` row keeps whole seconds, so a read in that second may be a writer's read of the draft and is not counted. The ledger keeps the hash a read answered and never the number: of two published revisions with one hash, the higher is named. A draft's hash, a rejected revision's and a void one's are not in the statement's parameters, so no row of theirs is read.
- **The statement.** It filters by `org`, `namespace`, the window and the operation, keeps the rows whose hash is one of the published hashes from that hash's time on (two bound arrays), and groups by hash, session, principal, consumer and transport with a count and the first and the last time. It returns the most recent 10,000 groups and one more (`FETCH_GROUPS_MAX`): the extra group tells a cut read from a whole one, and the report's statement says when the read was cut. The ledger is sorted by `(org, namespace, agent, ts)` and partitioned by month, so the read prunes to the namespace's rows of the window's months. The window is at most 90 days, and never longer than the days the namespace keeps its ledger.
- **The counts.** `server/identity/domain/skill_usage.py` makes one entry a revision of the groups: the distinct sessions (a row with no session, `-` or blank, counts its principal only), the distinct principals, and the last fetch. A group whose consumer is an inspector's (`INSPECTOR_CONSUMERS`) counts in neither and is summed as `inspector_fetches`. `loom skill pull` names no consumer, so a pull is a fetch.
- **The sentences.** The report's `statement` and each skill's are built in that one module from the counts: that counts are lower bounds, that a listing shown to a session is not recorded, how many of the namespace's skills a listing can carry and in what order, whether the window or the ledger read was cut, and for each skill the revisions fetched or that none was. A skill with a published hash in the statement's parameters and no fetch among the groups of a cut read is said to have none among them, and that an older one may exist. A skill with no such hash, as one that never published, is said to be not fetched: the read asked for no row of it, so the cut hides none. The command and the dashboard print them and write none of their own for a count.
- **Stale codes.** A closed set of strings, each proven by rows the skill holds: `draft_waiting` (the open draft's `save` row is more than 14 days old, `DRAFT_WAITING_DAYS`) and `unknown_operation` (a stored `op_names` entry of the served revision that the answering build's registry does not hold). The 14 days are a constant, so `draft_waiting` means the same on every deployment; `unknown_operation` is the answering build's. No fetch is no code: a pulled copy is read without one. `fork_original_changed` and `fork_original_gone` say what the skill a fork was copied from serves now. `draft_evidence_gone` says the open draft names a row that no longer exists.
- **A draft's evidence.** For a caller who writes the namespace, the `save` row of each reported skill's open draft joins the pairs of the one read of `origin` described under the lineage below, so a report makes that read once for both checks. The drafts whose `origin` holds entries are taken whole, in the order of the skills' names, until the next draft's entries would pass 1,000 (`EVIDENCE_CHECKS_MAX`, a constant; `skill_usage.drafts_checked`); that draft and every later one with evidence are counted in the report's `statement` and not checked. The entries of the drafts taken, each distinct one once, go to one call of `skill_evidence.available`: one run statement and the bounded head and ledger reads of `id_liveness.live_or_merged`, whatever the number of drafts. A draft with an entry that is gone gets the code, which names no namespace and no id. These reads are not sequential: the report is a hint, and the [publish](#a-decision) reads again and is the judge. The report checks open drafts only: a published revision whose evidence was deleted later gets no code. A namespace with no open draft and no imported save pays no added statement; one with either pays the one read of `origin`; the existence reads run only when that read answered evidence.
- **A fork's lineage.** The revision compared is the one the skill serves; a skill that serves nothing is reported to a writer alone and is compared at its latest revision, so an open draft over a served revision changes nothing until it is published. The lineage is that of the nearest import, the rule `skill.get` answers `forked` by: `skill_state.nearest_import` names the highest revision at or below the one compared whose `save` row is `imported`, and `forked_from_of` parses that row's `origin`. `lineage_of` is the two composed, so the report and `skill.get` cannot disagree. The acts read holds `source_class` and no `origin`, so one more statement reads the `origin` of those rows by the table's whole key (`origins`: `(name, seq) IN` a bound array of at most two pairs a skill, the lineage row and for a writer the open draft's row, at most 400). A row it does not answer, because the revision was deleted between the two reads, is no lineage. A namespace with no imported save among the reported skills asks this statement for no lineage and does not run the next.
- **The originals.** The original namespaces of the forks found are taken in the order of the forks' names. `skills.reach` keeps the ones the caller holds `viewer` on, from one cached role check, and the first 20 of those are read (`FORK_NAMESPACES_MAX`, a constant). One statement answers what their originals serve: `last_acts_but` with the acts a [session listing](#the-session-listing) asks for and the originals' names, which reads `(org, namespace, name)` prefixes of the table's key, a row or a few a skill. `fold` reads each skill's rows, and `fork_code` compares three hashes: an original that serves nothing is `fork_original_gone`; one that serves a hash that is neither the hash forked nor the hash of the fork's compared revision is `fork_original_changed`; anything else is no code. A fork brought level with its original by a plain save has no code, and an original that publishes its older text again clears it. Both statements run with the consistency of the acts read. The report adds two statements on `loom.skills` at most, whatever the number of forks. For a platform admin whose claims and grants do not cover an original's namespace, `skills.reach` also reads the org's repository registry once.
- **A read that races a publish.** `last_acts_but` can leave a skill without the rows of its highest `seq` while a row is written, never with an older row in their place. A report read in that moment may answer `fork_original_gone` once, and the next report corrects it. It never compares a fork with a revision its original no longer serves.
- **Tenant isolation.** The op needs `viewer` on the namespace it names. The caller is reported the skills `skill.list` lists to it (`listed_row`): a writer every skill, any other reader the ones that serve a revision, and `draft_waiting` and `draft_evidence_gone` are a writer's as the draft is: for any other caller no draft's row is asked for and no row a draft cites is read. `draft_evidence_gone` tells a writer of the draft's namespace that something the draft cites is gone, which a refused publish already tells a reviewer. The published hashes of a skill the caller is not reported are not in the ledger statement's parameters. A name the caller cannot list answers no skill, as a name that does not exist does. `by_subject` names principals, so it needs `admin` on the namespace and is refused with 403 to anyone else: the refusal confirms nothing, since the namespace is the one the caller named. An original's rows are read only in a namespace `skills.reach` kept for the caller, and a fork code names no original. A fork whose original is in a namespace the caller cannot read gets no code, and so does a fork past the 20 namespaces; the report's `statement` counts each kind in a sentence that names no namespace and no skill. A reader of the fork's namespace learns from the count what `skill.get` already tells them with `forked: true`. After an erasure of the original's namespace, a caller whose role on that name ended with it is counted as unable to read it, and a caller whose token still reaches the name is answered `fork_original_gone`: the report cannot tell an erased namespace from one the caller never read, and says the weaker thing. `tests/integration/test_cross_principal_leakage.py` holds the cases.
- **A failed read fails the op.** An error of the ledger statement, of the read of the rows' `origin`, of the originals' read or of the read of the rows a draft cites is the op's error. A skill is never answered as not fetched because the ledger could not be read, a fork is never answered without its code because its original could not be, and a draft is never answered without `draft_evidence_gone` because its evidence could not be.
- **Rolling upgrade.** The op adds no table, column or stored value. A replica one release behind answers 404 for it: the command exits 2 and says the server does not serve it, and the dashboard shows no stale label and one line on the **Fetches** tab. A replica that serves the op and not the fork codes answers neither code and neither counting sentence, and a dashboard shows a code it has no words for by its name. A replica one release behind answers no `draft_evidence_gone`, and on `skill.get` none of the evidence fields: it names `include_evidence` in `ignored_args`. Both ops are reads and store nothing, so that replica serves the call.
- **Cost.** `OP_BUDGETS_P99_MS` holds the op's budget. The acts read is the one `skill.list` makes for one namespace. The ledger statement reads the namespace's ledger rows of the window; the dashboard's list asks a one-day window, because it shows the codes and no count.

### Erasure and retention

`loom.skills` holds memory content. A namespace erasure deletes the namespace's rows in the step `skills.delete`, and its census counts what is left (`server/erasure/store/census.py`). A user erasure has no step for the table: every row's `user_id` is `-`, and a skill names no end user. The table has no TTL, so a revision is kept until an administrator deletes it or its namespace is erased. A fork is a row of the namespace it was saved to: an erasure of that namespace removes it, and an erasure of the original's namespace leaves it, with a `forked_from` that names a namespace that is gone. `forked_from` holds identifiers and a hash, never content.

The `evidence` of a revision holds identifiers too: a kind, a namespace and an id for each entry, at most 50, and no content of the rows they name. Erasing a namespace an entry names, or a user whose memory an entry names, leaves ids that resolve to nothing: the draft is then refused at a publish until it is saved again without them, and no skill row is deleted.

A draft built from memories holds text: a copy that the namespace the draft is saved to owns, erased with that namespace or by `skill.delete`. The render copies no memory filed under a user and none labelled `high`, so no user's erasure has a copy to reach. Erasing a memory the draft cites blocks the draft through its evidence and removes no text.

### Invariants of a decision

- **Identity tuple.** `agent`, `user_id` and `session_id` are `-` on the `publish`, `reject` and `archive` rows. `actor` comes from the token and `source_class` is `asserted`.
- **Tenant isolation.** The transport admits a decision at `admin` on the addressed namespace, and every statement scopes by `org` and `namespace`. A caller below `admin` gets one refusal, for a name the namespace holds and for one it does not. A reader learns no draft, count, number or time of an unpublished revision from any field of `skill.get` or `skill.list`. The evidence of a revision is read by `(org, namespace, id)` of each stored entry, and its refusal and the audit row name positions and contributors, never a namespace or an id of an entry.
- **Belief revision.** A publish is Expand for the first revision a namespace serves under a name and Revise for a later one. A reject is Refuse of a candidate. An archive is Contract.
- **Fail closed.** A decision whose audit row cannot be written decides nothing. A failed read of the caller's aliases or grants refuses a publish, and so does a failed read of the run ledger, the consolidation ledger or the memory store for a revision that names evidence. Rows that share the deciding `seq` and disagree serve nothing.
- **Rolling upgrade.** [Rolling upgrades](rolling-upgrades.md), rules 93 and 157.

### Invariants of a delete

- **Loom deletes only what its writer asked to delete.** The removal names the org, the namespace and the name, and removes only rows below the `delete` row that the row makes void.
- **Identity tuple.** `agent`, `user_id` and `session_id` are `-` on the `delete` and `archive` rows. `actor` comes from the token and `source_class` is `asserted`.
- **Tenant isolation.** The transport admits a delete at `admin` on the addressed namespace, and every statement scopes by `org` and `namespace`. A caller below `admin` gets one refusal, for a name the namespace holds and for one it does not.
- **Belief revision.** Contract.
- **Fail closed.** A delete whose audit row cannot be written deletes nothing.
- **Rolling upgrade.** The op adds no table and no column, and a build without it reads `delete` and `archive` rows through the same fold. That build answers an unknown operation, and the command asks `ops.capabilities` first.

### Invariants of a save

- **Identity tuple.** `agent`, `user_id` and `session_id` are `-`. `actor` comes from the token, and `source_class` from the op and the downgrade the request declared (`server.knowledge.app.writes.authorship_of`).
- **Tenant isolation.** Every statement scopes by `org` and `namespace`. The transport admits a save at `writer`, and the reads answer a draft only where the caller holds `writer`. The handler gates every evidence entry on `viewer` of the entry's namespace, and an unreadable namespace, a missing row and an id that cannot be a memory's answer alike (`tests/integration/test_cross_principal_leakage.py`).
- **Belief revision.** A save of a name the namespace does not hold is Expand. A save over a revision is Revise, guarded by the compare-and-set. Evidence adds no memory act: it reads what Expand, Revise and Contract left, and a Contract of a cited memory blocks the draft built on it.
- **Fail closed.** A namespace kind that cannot be read refuses the save, and so does a fleet view that is empty or cannot be read. A role check of an evidence entry that could not be verified refuses the entry, and a failed read of its row fails the save.
- **Rolling upgrade.** [Rolling upgrades](rolling-upgrades.md), rules 84 and 157.

### Invariants of a fork

- **Identity tuple.** The row is built by the save's row builder: `agent`, `user_id` and `session_id` are `-`, `actor` comes from the token, and `source_class` is `imported`, set by the server.
- **Tenant isolation.** The original is gated by `authz.row_in_scope` on `from_namespace`, and every refusal answers as for a missing skill, never a 403 that confirms a name. `skill.get` names the original only to a caller who may read its namespace, and the audit row names no original. A token bounded below its namespace is refused at admission.
- **Belief revision.** Expand in the target namespace: a draft, served to nobody until it is reviewed. A fork revises nothing in the original.
- **Loom deletes only what its writer asked to delete.** A fork deletes nothing, in either namespace.
- **Fail closed.** A role that cannot be verified refuses, a served revision that cannot be read whole is missing, and bytes that do not give their hash are an error with nothing written.
- **Rolling upgrade.** [Rolling upgrades](rolling-upgrades.md), rule 146.

## Invariants

These hold for `skill.check`. The ones of a save and of a fork are [above](#invariants-of-a-save).

- **Tenant isolation.** The op is addressed by namespace and the transport admits it at `viewer`. The handler reads no stored row, so nothing of another tenant can be answered. A token bounded below its namespace (to one user or session) is refused at admission.
- **No row is written.** The request ledger keeps the argument digest, the answered `name` and `content_sha256`; it keeps no file. A `name` the name rule refuses is answered empty, so the ledger keeps a name and never a line of text.
- **Belief revision.** None: the op is a read.
- **Rolling upgrade.** A build without the op answers an unknown operation. The command asks `ops.capabilities` first and says the server does not serve the check.
- **Import contract.** The rules are a `domain` module with no I/O. It takes the set of op groups as an argument; the handler reads the registry.

## Source entry points

- `server/identity/domain/skill_format.py`: `check_package`, `content_sha256`, `operation_mentions`, `package_mentions`, `NAMESPACE_TOKEN`, and every limit as a constant.
- `server/identity/app/skills.py`: `handle_skill_check`, `operations_report`, `taken_arguments`; `handle_skill_list`, `handle_skill_get`.
- `server/identity/domain/skill_arguments.py`: `argument_findings`, `ARGUMENT_FINDINGS_MAX`; `server/identity/domain/skill_format.py`: `code_spans`, `code_blocks`; `server/operations/arguments.py`: `known_fields`, `TRANSPORT_KEYS`, `IDENTITY_KEYS`. Tests: `tests/unit/test_skill_check_arguments.py`, `tests/unit/test_skill_finding_docs_links.py`, and the argument cases of `tests/unit/test_skill_operations_measured.py`, `tests/unit/test_sdk_skill_save_command.py` and `frontend/src/views/skills/CheckFolder.test.tsx`.
- `server/identity/app/skill_from_memories.py`: `build`, `note_served`; `server/identity/domain/skill_from_memories.py`: `render`, `refusal`; `server/memory/app/handlers.py`: `rows_by_keys`; `sdk/python/loom/cli_skill_from_memory.py`: the command. Tests: `tests/unit/test_skill_from_memories.py`, `tests/unit/test_sdk_skill_from_memory.py`, `tests/integration/test_skill_draft_from_memories.py`.
- `server/identity/domain/skill_format.py`: `body_lines`, `builtin_findings`, `BUILTIN_LINES_MIN`, `BUILTIN_LINE_CHARS_MIN`; `server/identity/app/skills.py`: `_builtin_lines`. Tests: `tests/unit/test_skill_check_builtin_overlap.py` and the built-in case of `frontend/src/views/skills/CheckFolder.test.tsx`.
- `server/identity/app/skill_save.py`: `handle_skill_save`, `lease_name`, `save_audit_subject`. `server/identity/domain/skill_state.py`: `fold`. `server/identity/domain/skill_drafts.py`: `bound_refusal`, `contributors`, and every bound as a constant. `server/identity/store/skills.py`: every statement on `loom.skills`.
- `server/identity/app/skill_fork.py`: `handle_skill_fork`, `fork_audit_subject`; `server/identity/app/skill_save.py`: `save_files`; `server/identity/domain/skill_state.py`: `lineage_of`, `nearest_import`, `forked_from_of`; `server/identity/domain/skill_format.py`: `original_namespace_findings`; `sdk/python/loom/cli_skill_fork.py`: the command and its plan; `sdk/python/loom/cli_skill.py`: `lineage_line`. Tests: `tests/unit/test_skill_fork.py`, `tests/unit/test_sdk_skill_fork_command.py`, the lineage cases of `tests/unit/test_skill_state_fold.py`, `tests/integration/test_skill_fork.py`, and the fork cases of `tests/integration/test_cross_principal_leakage.py` and `frontend/src/api/skills.test.ts`.
- `server/identity/app/skill_delete.py`: `handle_skill_delete`. `server/identity/domain/skill_delete.py`: `planned`, `recorded_seq`, `left`.
- `server/identity/app/skill_decide.py`: `handle_skill_decide`. `server/identity/domain/skill_decide.py`: `target_of`, `planned`, `unknown_origin_keys`, `matching`. `server/identity/app/reviewers.py`: `reviewer_subjects`, `independent`.
- `server/identity/domain/skill_catalog.py`: `matches`, `page`. `server/core/served_skills.py`: `shipped`.
- `server/identity/api/models_skills.py`, `server/identity/api/ops_skills.py`: the wire models and the declarations.
- `sdk/python/loom/skills.py`: `read_folder`, `write_skill`, `read_lock`, `edited`, `served_state`. `sdk/python/loom/cli_skill.py`: the commands; `sdk/python/loom/cli_skill_pull.py`: `pull` and `status`.
- Tests: `tests/unit/test_skill_format_rules.py`, `tests/unit/test_skill_format_frontmatter.py`, `tests/unit/test_skill_format_hash.py`, `tests/unit/test_skill_format_repository_folders.py` (the rules over every skill folder in this repository), `tests/unit/test_skill_check_operations.py`, `tests/unit/test_sdk_skill_folder.py`, `tests/integration/test_skill_check.py`.
- Tests of the catalog: `tests/unit/test_skill_catalog_lists_builtins.py`, `tests/unit/test_skill_catalog_get_builtin.py`, `tests/unit/test_skill_catalog_missing.py`, `tests/unit/test_skill_catalog_notice.py`, `tests/unit/test_skill_catalog_fails_closed.py`, `tests/unit/test_served_skills_reader_moved.py`, `tests/unit/test_sdk_skill_commands.py`, `tests/integration/test_skill_catalog.py`.
- Tests of a save and the draft reads: `tests/unit/test_skill_state_fold.py`, `tests/unit/test_skill_save_compare_and_set.py`, `tests/unit/test_skill_save_contributors.py`, `tests/unit/test_skill_save_bounds_and_service_accounts.py`, `tests/unit/test_skill_save_refusals.py`, `tests/unit/test_skill_reads_hide_drafts.py`, `tests/unit/test_skill_team_reads.py`, `tests/unit/test_sdk_skill_save_command.py`, `tests/integration/test_skill_drafts.py`, and the draft case of `tests/integration/test_cross_principal_leakage.py`.
- Tests of a decision and the published reads: `tests/unit/test_skill_decide.py`, `tests/unit/test_skill_reads_published.py`, `tests/unit/test_inspector_consumers.py`, `tests/unit/test_sdk_skill_review_commands.py`, `tests/integration/test_skill_independent_review.py`, `tests/integration/test_skill_decide.py`, and the published case of `tests/integration/test_cross_principal_leakage.py`.
- Tests of the namespace token: `tests/unit/test_skill_binding.py`, `tests/unit/test_skill_literal_namespace_finding.py`, `tests/integration/test_skill_binding.py`, and the token cases of `tests/unit/test_sdk_skill_commands.py` and `frontend/src/views/Skills.test.tsx`.
- The session listing: `server/identity/domain/skill_format.py` (`listing_line`, `listing`), `server/identity/app/skills.py` (`session_listing`), `server/memory/app/context_pack.py` (`_pack_skills`), `server/transport/mcp_primer.py` (the sentence). Tests: `tests/unit/test_skill_listing.py`, `tests/unit/test_context_pack_skills.py`, `tests/unit/test_mcp_primer_order.py`, and the listing cases of `tests/unit/test_sdk_skill_commands.py`, `tests/integration/test_cross_principal_leakage.py` and `frontend/src/views/Skills.test.tsx`.
- The usage report: `server/identity/app/skill_usage.py` (`handle_skill_usage`, `_fork_codes`), `server/identity/domain/skill_usage.py` (`published`, `hash_times`, `counts`, `subjects`, `fork_code`, `stale_codes`, `skill_statement`, `report_statement`), `server/identity/store/skill_fetches.py` (`FETCHES`, `fetch_groups`), `server/identity/store/skills.py` (`usage_acts`, `origins`, `last_acts_but`), `sdk/python/loom/cli_skill_usage.py` (the command), `frontend/src/views/skills/FetchesTab.tsx`, `frontend/src/views/skills/stale.tsx` (the labels of the codes). Tests: `tests/unit/test_skill_usage.py`, `tests/unit/test_skill_usage_fork_codes.py`, `tests/unit/test_sdk_skill_usage_command.py`, `frontend/src/views/skills/FetchesTab.test.tsx`, `frontend/src/views/skills/stale.test.tsx`, `tests/integration/test_skill_fork_usage.py`, and the usage cases of `tests/integration/test_skill_independent_review.py`, `tests/integration/test_cross_principal_leakage.py` and `frontend/src/views/Skills.test.tsx`.
- Tests of a delete: `tests/unit/test_skill_delete.py`, `tests/unit/test_skill_delete_statement.py`, `tests/unit/test_hidden_op_says_why.py`, and the delete cases of `tests/unit/test_sdk_skill_save_command.py`, `tests/integration/test_skill_drafts.py` and `tests/integration/test_cross_principal_leakage.py`.

## Related

- [Skills](../features/skills.md)
- [Operations reference: `skill`](../reference/operations/skill.md)
- [CLI reference](../reference/cli.md)
- [Security](security.md)
