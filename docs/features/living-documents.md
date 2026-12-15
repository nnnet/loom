# Living documents

A knowledge document that names code with [anchors](./knowledge.md#code-anchors) keeps
track of that code: when a trunk commit changes it, Loom marks the section, and every read
of the section says so. This page covers what a reader is told: the fields of a search hit
and of `knowledge.get`, the note, how a stale section ranks, what a caller who cannot read
the repository sees, where the text is fixed, which sections describe a file, the list
of stale documents and the dashboard's views of them; and how a person
[protects documents](#protected-documents) from agents' changes. Needs the anchor worker,
on by default (`LOOM_CODE_DOC_ANCHORS_ENABLED`), and the repository in the
[code index](./code-index/repositories.md).

## What a search hit says

Each `knowledge.search` hit, and each knowledge hit of `loom_search`, carries the state of
the code its section describes:

| Field                | What it holds                                                                                                                                                                                               |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `code_state`         | The worst state of the section's code: `fresh`, `moved`, `changed`, `unresolved`, `missing`, or `unknown` when Loom could not check its repository or read its marks; empty when the section tracks no code |
| `code_changed_since` | The commit that put `code_state` at `changed`, `unresolved` or `missing`                                                                                                                                    |
| `code_rev`           | The commit the worst anchor was anchored at                                                                                                                                                                 |
| `code_moved`         | The anchors whose code is now at another path or name                                                                                                                                                       |
| `stale_anchors`      | Every anchor of the section that left fresh: `declared`, `channel`, `state`, `change_kind` (`signature` or `body`), commits, author, and where the code is now (`place`)                                    |
| `text_owner`         | Where the document's text is changed (below)                                                                                                                                                                |
| `stale_note`         | One sentence: what changed, from which commit, what to check and where to fix the text; empty when nothing applies                                                                                          |

The names and meanings of `code_state`, `code_changed_since` and `code_moved` are those of
[memory hits linked to code](../concepts/memory.md#memories-linked-to-code). A section
tracks code through a name it cites (`` `charge` ``, `#charge`, `src/billing.py#charge`)
or a file whose names it cites. A glob, such as `paths: src/billing/**`, tracks no file's
content: a section anchored only by globs carries no code state while they match files,
whatever those files do. Once every file a glob matched is gone, what it anchors reads
`missing`.

A hit on a section whose cited function's body changed reads:

```json
{
  "source_uri": "docs/billing.md",
  "section_path": ["Billing"],
  "code_state": "changed",
  "code_changed_since": "08764caab60c51d2e4f3a1b0c9d8e7f6a5b4c3d2",
  "stale_anchors": [
    {
      "declared": "src/billing.py#charge",
      "channel": "inline",
      "state": "changed",
      "change_kind": "body",
      "change_readable": true,
      "place": {
        "path": "src/billing.py",
        "name": "src.billing::charge",
        "start_line": 1,
        "end_line": 2
      }
    }
  ],
  "text_owner": { "kind": "loom" },
  "stale_note": " (code_state=changed) (the code this section describes changed: `src.billing::charge` (body), anchored at 3f2a47067122, changed in 08764caab60c; check the code before relying on it; fix it with knowledge.upsert)"
}
```

The note starts with a space so a client can append it to the hit's line, as the MCP tool
does. It is a field as well as text, because a client that reads only a tool's structured
content never sees the rendered text.

The answer's `code_note` holds what a reply says once: that a code state describes the
repository as indexed, not the caller's checkout, and, when a repository document's
section is marked, that a mark a branch already fixes clears at the merge. A
`loom_search` lean result keeps the first two `stale_anchors` of a hit and counts the rest
in `stale_anchors_more`: the note already names what changed.

The [framework retrievers](./integrations/frameworks.md#langchain) put a hit's
`code_state`, `stale_note` and `use_guidance` into the metadata of the document they
return for it, each only when the hit carries it, so a program built on LangChain,
LlamaIndex, DSPy or the Python Google ADK service sees the stale signal too.

## Where the text is fixed

`text_owner.kind` says where a fix goes, and the note's last clause says it in words:

| `kind`       | The document is                           | The note says                                       |
| ------------ | ----------------------------------------- | --------------------------------------------------- |
| `loom`       | text written to Loom                      | fix it with `knowledge.upsert`                      |
| `repository` | a repository's Markdown file Loom mirrors | fix `repo_path` in `repo_name` and commit           |
| `source`     | a copy a source sync writes               | fix it at the source (`source_name`, `source_link`) |
| `file`       | an ingested upload                        | upload a new revision                               |

A repository document also carries `repo` (the id), `repo_name` (the trunk code
namespace, the name `--repo` takes), `repo_path` and the file's `link`.

## How a stale section ranks

In relevance order, a hit on a section with an open mark that ranks it lower moves below
the next `LOOM_MEMORY_SEARCH_CODE_CHANGED_PLACES` fresh hits (3 by default), as a memory
hit with changed code does. Both hits stay in the answer: with a stale and a fresh section
that match a query equally, the fresh one comes first. A hit placed by an exact key never
moves, and a stale hit never moves past a `noise` hit (a section of open questions or
undecided notes). An order by date moves nothing. A body change that a repository labels
instead of demoting (`code.repo.set_documents` `body_marks: label`) and a `moved` part do
not move the hit.

`context.pack` places the passage of a section an open mark ranks lower below its fresh
peers and leads it with the hit's note. `knowledge.synthesize` gives the model the first
passage of each such section led by a line that says what changed, and answers each cited
chunk's `code_state` in `cited_chunks`.

## A caller who cannot read the repository

Anchors carry code details of a repository. A caller who reads the document but not the
repository's trunk code namespace is told that the section may be stale and nothing of
the change:

```text
 (code_state=changed) (may be stale: the code this section describes changed since it was written; treat it as unverified, or ask someone who can read the repository)
```

Each of their anchors has `change_readable: false` and no commit, author, place or former
place; `code_changed_since` and `code_rev` are empty. `declared` stays: it is the
document's own text. A section anchored in two repositories shows the parts of the one
the caller reads in full and the other's redacted, and the mark's commits only to a
caller who reads both. Where a sentence names a repository to such a caller, it names it
as the document declares it (its `loom-repo:` value or its tag), never by an id the
document does not hold.

## When Loom cannot check a repository

A section in a repository that is not checked reads `unknown`, never `fresh`: the anchor
worker is off, the repository is not indexed, this replica has no mirror of it, its passes
fail, its first reconcile has not finished, or its checks trail the indexed head
([check state](../architecture/living-documents.md#marks-episodes-states-and-the-fetch-unit)).
When the marks cannot be read, the search still answers, every hit's code reads
`unknown` and the answer's `degraded` names `marks_unread`.

## The stale list

`knowledge.list` with `stale: true` lists only the documents with an open mark: a
section whose code changed, moved or went, or whose source changed. It combines with the
namespace, tag, date, `property_equals`, `exclude_replaced`, `uri_prefix` and
`include_superseded` filters, in every order, and not with `delimiter`.

```bash
loom call knowledge.list namespace=<ns> stale:=true order=stale_since
loom call knowledge.list stale:=true order=stale_since repo=acme/billing
loom call knowledge.list namespace=<ns> mine:=true
```

The Python client takes `knowledge.list(stale=True, order="stale_since", repo="acme/billing")`
and `knowledge.list(mine=True)`. It raises `NotAppliedError` when the server that answered
does not know `stale`, `repo` or `mine`, as a server a release behind answers.

| Field                  | What it does                                                                                                                                                                                                                                                                                                |
| ---------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `stale`                | Only documents with an open mark.                                                                                                                                                                                                                                                                           |
| `order: "stale_since"` | The oldest open mark first. A document whose open marks all sort last (moved code, or body changes its repository labels) comes after the others; ties by namespace, then `source_uri`.                                                                                                                     |
| `repo`                 | The stale documents of one repository (its id, owner/name or code namespace) in every namespace you can read that holds an open mark in it, at most 200, in place of `namespace` and `namespaces`. A repository this server does not know and one you cannot read both list nothing, with reason `unknown`. |
| `mine`                 | Only documents you are responsible for, as [`stewardship.list`](./memory/history-and-provenance.md) `mine` means it; with none, `mine_note` says why. Works without `stale`.                                                                                                                                |
| `cause`                | With `stale`: only documents with an open mark of this cause, `code`, `source` or `decision` ([resting on decisions](#resting-on-decisions)).                                                                                                                                                               |
| `rests_on`             | Only documents that rest on this decision: `<namespace>/decision:<hex>`, `memory:<namespace>/decision:<hex>`, or `decision:<hex>` in a list of one namespace. Works without `stale`.                                                                                                                        |

`repo`, `cause` and `order: "stale_since"` without `stale: true` answer 422 with
`reason: "repo_needs_stale"`, `"cause_needs_stale"` or `"stale_since_needs_stale"`. A
`rests_on` that names no decision answers 422 `rests_on_invalid`, and a bare key in a list
of several namespaces `rests_on_needs_namespace`. The `next_cursor` of a
page holds for the same order and namespaces, or with `repo` for the same repository
while the namespaces holding its open marks change; a cursor of another order answers 422
`CURSOR_ORDER_CHANGED`. A `stale_since` page can hold fewer rows than `limit` while a
`next_cursor` follows: a marked document with no live row is left out. A stale or `mine` list reads the namespaces' own
documents, not a [mirrored source's](./knowledge.md#who-reads-a-sources-copies) copies.

Every list row carries `text_owner`, its open `marks` (as `knowledge.get`'s
`stale_sections` holds them) and `tracks_code_in`, the repositories whose code its
sections track. A row of a stale or `mine` list also carries its `steward` and
`responsible`, `""` when nobody is named and null when its namespace's items could not be
read (the answer's `degraded` names `stewards_unread`). These fields come with a row
whatever `fields` names. When the marks cannot be read, every row's `marks` and
`tracks_code_in` are empty (left out when `fields` is set), `checked` leaves out the
repositories' check states, and the answer's `degraded` names `marks_unread`, so read
`degraded` before you take an empty `marks` for fresh; `text_owner`, `steward` and
`responsible` still come.

### Check state

`checked` holds the check state of each repository the rows' marks and anchors name,
and on a stale list also of each repository you can read that the namespaces' documents
are scoped to, or of `repo`. It is answered with no rows too, so an empty list on a server
that cannot check a repository never reads as nothing stale:

```json
{
  "repo": "0a1b2c3d4e",
  "state": "not_checked",
  "reason": "no_mirror",
  "reason_text": "no git mirror on this server",
  "name": "acme/billing",
  "code_namespace": "code-billing",
  "checked_commit": "",
  "indexed_head": "",
  "lag_s": 0,
  "error": "",
  "documents_off": false,
  "note": "code-billing: not checked: no git mirror on this server"
}
```

`state` is `checked` (marks follow the code up to `checked_commit`), `behind` (more than
30 minutes behind `indexed_head`, `lag_s` says by how much), `failing` (the last checks
failed, `error` says why), `backfilling` (existing documents are still being anchored) or
`not_checked`, with `reason` `no_mirror`, `worker_off`, `not_indexed` or `unknown`.
`documents_off` says the repository's own Markdown files are not documents. A repository
you cannot read is listed only when a row's open marks or tracked sections name it, with
its state and reason alone.

### Where else stale sections are counted

- `knowledge.inspect` answers `anchors`: the namespace's documents with an anchor, its
  anchors by state and channel, and its open marks by cause and state
  (`"code.changed": 3`). `repositories` holds each repository you can read that its
  documents are scoped to, with its check state, its open code marks in the namespaces you
  can read and their last 30 UTC days (open, raised and cleared per day). Each listed
  document carries its `anchors` and `marks`.
- `namespace.worklist` lists the `stale_section` kind to every viewer: each section with
  an open mark that alarms (one whose open parts are all back to the text is left out),
  the oldest first, with the document's address, the mark's id and worst
  state and the section, never a commit, author or code path
  ([the worklist](./namespaces-and-sharing.md#the-worklist)).
- A document's stewardship item carries `open_marks` in every `stewardship.list`,
  `stewardship.get`, `stewardship.assign` and `stewardship.review` answer, and the
  weekly reminder counts `stale_sections` with the age of the oldest
  ([stewardship](../architecture/stewardship.md#reminders)).

## Reading a document with `knowledge.get`

`knowledge.get` answers, for the document now:

- `text_owner`, as on a hit.
- `write_note`, one line on how to change it. For text written to Loom it names the
  revision to send ([writing over the revision you read](./knowledge.md#writing-over-the-revision-you-read)):

  ```text
  send expected_revision: 3 when you write this document
  ```

  For any other document it says where the text is owned:

  ```text
  edit docs/billing.md in code-billing and commit; if you are not working in that repository, tell the user
  ```

- `stale_sections`, every open mark of the document, the document level first, then in
  section order. Each names its `section` and `section_path`, its `state`, whether it
  ranks the section lower (`demotes`), its `parts` (each as in `stale_anchors`), the
  first and latest commit and author, its `note`, its `trust` class (`possibly_stale`,
  `code_changed_body`, `code_moved` or `back`), and `line`, the line of the section's
  heading in the text answered. A caller who cannot read a repository of the mark gets
  `change_readable: false` and a `cannot_check_note` naming who can check it. The list
  is empty when the document has no open mark, and null when Loom could not read its
  marks (the answer's `degraded` names `marks_unread`).

The three fields are null on a read with `known_as_of` or `revision`: they describe the
document now.

## What a write answers about marks

`knowledge.add`, `knowledge.upsert`, `knowledge.delete`, `knowledge.update_metadata` and
each written `knowledge.bulk_add` entry answer two lists:

- `marks_cleared`: each mark the call settled, with the anchors it closed (`parts`, as
  the text declares them). A write that changes a marked section's text, its anchor
  declaration, removes the section or deletes the document settles them.
- `marks_open`: the document's marks still open after the call, with their open anchors.
  A write that changes another section leaves the mark open and lists it here.

Each entry names the `mark_id`, the `section` address (`""` for the document level) and
the `cause`.

## Confirming a section still holds

When the code changed but the section still describes it, confirm it instead of
rewriting it: `knowledge.update_metadata` with `confirm`, one entry per section, each
with the commit you read (the mark's `latest_commit`, full or 7 or more hex
characters), and a `note` that says why the text still holds:

```json
{
  "source_uri": "doc://billing.md",
  "confirm": [{ "section": "Refunds", "seen_commit": "a1b2c3d4e5f6" }],
  "note": "refund still takes the amount in cents; only its logging changed"
}
```

`section` is the section's address as a read serves it: its heading, or the heading
path joined with `" > "` (`" › "` accepted), with `[2]` for a second same-named sibling,
or `""` for the document level. The confirm closes the mark `confirmed` with the note, and
settles each of its anchors: one whose code moved or changed is anchored again where
the code is now, one whose code is missing or no longer resolves is muted until its
declaration changes. The answer carries `confirm_results`, one per entry in order
(`cleared`, `conflict`, `skipped` or `not_open`, the `mark_id` and the mark's worst
`state`), and `marks_cleared` and `marks_open` as above.

The confirm is all or nothing:

| Case                                                                                        | Answer                                                                                                                                                                                                                |
| ------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The code changed again since the commit you sent                                            | `outcome: "conflict"`, the entry's `latest_commit`, and a `note`: `Not confirmed: Refunds changed again in a1b2c3d4e5f6. Read that change first.` Nothing of the call is stored, the title or tags it sends included. |
| An agent sends no `note`                                                                    | 422 `VALIDATION_FAILED`, reason `note_required`                                                                                                                                                                       |
| An address names no single section                                                          | 422, reason `section_unknown` with the entry's `index`                                                                                                                                                                |
| `seen_commit` is not 7 to 40 hex characters                                                 | 422, reason `seen_commit_required` with the entry's `index`                                                                                                                                                           |
| An entry names more than one of `seen_commit`, `seen_source`, `seen_decision` and `mark_id` | 422, reason `forms_combined` with the entry's `index`                                                                                                                                                                 |
| You cannot read a repository of the mark                                                    | 403 `AUTH_INSUFFICIENT`, reason `cannot_read_change`, naming no repository; someone who can read the change must check the section                                                                                    |
| A grant could not be read                                                                   | 503 `BACKEND_UNAVAILABLE`; nothing is stored                                                                                                                                                                          |

On a conflict, an entry whose mark would have closed answers `skipped`: its mark stays
open, so send it again with the entry you read again. An entry whose section has no open
mark answers `not_open`. Never confirm a section that your own unmerged branch changes:
its mark clears when the change reaches trunk.

Each close records who closed it (`by`, the actor), their kind (`person`, `agent` or
`worker`) and the client: `mcp` for any call over MCP, `worker` for a write made outside
any client request (Loom's own workers and background jobs), otherwise what the client
states in `client_channel` (`dashboard`, `cli`, `cli_unattended` for a terminal-less run,
`http` when it states none). The field is hidden from MCP tools, whose calls always
record `mcp`.

## From a terminal: `loom docs stale` and `confirm`

`loom docs stale` and `loom docs confirm` run with the session `loom login` stored, from
any terminal. They print the server's notes as served. A `loom docs` command that takes
the repository from the checkout names it by the URL of the checkout's `origin` remote,
and sends and prints that URL without the user info (`user@` or `user:password@`) of a
URL with a scheme; an origin in the `user@host:path` form is sent and printed as git
prints it.

```bash
loom docs stale                         # the repository of this checkout's origin remote
loom docs stale --repo acme/widgets --by-commit
loom docs confirm docs/auth.md --repo widgets --section 'Token validation' \
  --seen a1b2c3d4e5f6 --note "validate() still rejects expired tokens"
loom docs confirm --row 3 --note "only its logging changed"
loom docs confirm --commit a1b2c3d4e5f6 --moved --repo widgets --note "a rename only"
loom docs confirm knowledge:support/kb/customer-faq.md --document \
  --seen-revision knowledge:support/kb/refunds.md@4 --note "the FAQ quotes no refund window"
```

`stale` lists the marked sections of a repository's documents, or of `--namespace`'s:
a header with each repository's check state (and how many commits your local trunk is
ahead of what Loom checked), the count by class, then one numbered row a section with
its class, the served note, who made the change, and the confirm line to run once you
have read it. A page built from other documents gets one row for its sources, at the
document level, and a confirm line naming each changed source at its revision now. A
confirm line names the document, and each source, by its full address
(`<repo path> --repo <repo>` or `knowledge:<namespace>/<uri>`) and quotes each value, so
it runs as printed from any directory. A caller known to hold only `viewer` on the
document's namespace gets a line naming who can confirm in its place.
Run in a checkout of the listed repository, a row of a section of the repository's own
Markdown files also says what your copy of the section means
([checking a section against your checkout](#checking-a-section-against-your-checkout)):
`fixed in your checkout`, with `clears when your change reaches trunk; don't confirm` in
place of the confirm line, or `your checkout predates <commit>`.
`--cause code`, `source` or `decision` lists only the marks of that cause; a repository's
listing with `--cause decision` and no rows names `--namespace` for documents in another
namespace. `--mine` lists only the documents you are responsible for, `--by-commit` groups the rows
by the commit that marked them (a page's sources under `built from`), and `--refresh`
asks Loom to check the repository now (its hint shows only for a writer or admin of it;
a refused refresh still lists). The
listing printed as text is saved, readable by you only, for `confirm --row`; `--json`
removes the saved one, since its rows are not numbered. It exits 0 when it listed,
empty or not, and 2 for a repository the server does not know or you cannot read.

`confirm` takes one of four forms, each with a `--note`:

| Form                                                        | Confirms                                                                                                                                                                                                                                                                                           |
| ----------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `<document> (--section <heading> \| --document) --seen <c>` | one section, or the document level, with the commit you read; `--seen` is never filled in for you                                                                                                                                                                                                  |
| `<document> --document --seen-revision <source>@<n> ...`    | a page built from other documents: each changed source at the revision you read (`knowledge:<namespace>/<uri>@<n>`, or a source_uri in the page's namespace; `@<n>:deleted` for a deleted source's last revision), then `--mark <mark_id>` once for sources no longer available, or `--mark` alone |
| `<document> --document --seen-decision <decision>@<n> ...`  | a document resting on decisions: each changed decision at the version you read (`<namespace>/decision:<hex>@<n>`)                                                                                                                                                                                  |
| `--row <n>`                                                 | row `n` of the saved listing (a page's row sends the sources listed), refused (exit 2) for a listing of another server or org and for a row whose change you cannot read (printing who can check it), and (exit 1, printing the newer note) when the mark changed or closed since the listing      |
| `--commit <c> (--moved \| --body \| --returned)`            | each section the commit only moved, only changed in function bodies, or changed in code that is now back as the text describes it (`--returned`: name the reverted commit, not the revert), at most 50 sections a call, each mark with its own commit                                              |

`--commit` lists the sections before it writes and leaves out documents you are known
not to be able to write. A write records the client `cli` from a terminal and
`cli_unattended` from a script or an agent's shell. `confirm` exits 0 when every section
was confirmed, 1 when one was not (its mark changed or is no longer open, or `--commit`
left out a document you are known not to be able to write; a conflict prints the
server's note), and 2 when it could not run, a refusal of the server included. Against a
server that does not apply a field the command sends, both commands say so and exit 2.

## Checking a section against your checkout

A mark says trunk's text no longer matches the code. On a branch, your copy of the file
may already hold the fix, or may be older than the change that marked it. The coding
plugins' file hook and `loom docs stale` compare a section of the checkout's own
repository with your copy before they print it, locally, with no request:

1. They find the section in your copy of the file by its heading path and its place
   among headings of the same path, never by its key, and hash its text as the server
   does (the hook ports the server's section split to JavaScript; the SDK carries a
   generated copy of it). A heading with no text of its own hashes the text of the
   headings below it.
2. A copy whose hash equals trunk's prints the section as served, as does a file they
   do not read (missing, outside the checkout, or over 1 MiB).
3. Otherwise, for a marked section, git answers whether your branch changed it since the
   commit that marked it: the branch did when HEAD contains that commit, or when your
   copy differs from the section's text at the merge base of HEAD with that commit (with
   `origin/HEAD` when HEAD does not contain it). A section the branch changed **changes**
   with your branch, unless your copy still cites a name the mark says is gone, which
   **still names** it; a section the branch did not change **predates** the change.
   When git answers neither in time, the copy only differs.

The hook prints the server's line for each in place of the section's note, and never
prints trunk's text for a section your copy differs from:

```text
    docs/auth.md › Token validation: your checkout changes this section; the mark clears when your change reaches trunk, no confirm needed
    docs/auth.md › Token validation: your checkout changes this section but still names validateToken: …
    docs/auth.md › Token validation: your checkout predates a1b2c3d4e5f6, which marked this section: …
```

An unmarked section your copy differs from prints its line and where to read it.
`loom docs stale` prints `fixed in your checkout` for a section the
branch changes and `your checkout predates <commit>` for one it predates, and nothing
for a copy equal to trunk's, whose mark still holds. A comparison
costs at most four local git calls of 5 to 15 ms each (`rev-parse`, `merge-base
--is-ancestor`, `merge-base`, `show`), and the hook keeps the merge bases it read for the
session.

## From a terminal: `loom docs covering`

`loom docs covering` lists the document sections that describe a file or a symbol of a
repository, nearest first: symbol anchors, then file anchors, then globs. It runs with the
session `loom login` stored, and prints the server's notes as served.

```bash
loom docs covering src/auth/token.ts                 # the repository of this checkout's origin
loom docs covering --symbol Invoice.total --repo acme/billing
loom docs covering --changed                         # each file this branch changes against the trunk
loom docs covering --changed origin/release-2.4 --json
```

Each file prints a header (`src/auth/token.ts in code-widgets: 2 covering sections`), the
repository's check state, and one numbered row a section: its location, the anchor that ties
it to the code (`describes validateToken (automatic)`, `covers src/auth/** (frontmatter)`),
the mark's class (`[possibly stale]`, `[code changed (body)]`, `[code moved]`,
`[code back to anchored text]`) and note when the code changed since, and
`not in your hook:` with the reason when the coding plugins' file hook does not offer it
(`not taken up`, `loaded by the agent already`, `glob without a folder`). When more sections
cover it than `--limit` (default 10, at most 50) a last line gives the command that lists
more, or under `--limit 50` says `the nearest 50 of N covering sections are listed`. A path
that exists where you run it is read from the checkout's root; `--in` reads other namespaces
or collections too.

`--changed` checks every tracked file the branch changes since it forked from the base
(default the trunk, `origin/HEAD`), committed, staged or modified (a new file once you
`git add` it), at most 200 files; it lists only files with covering sections and ends with
how many changed files have none. Run it before opening a pull request. With `--json` it
prints `{"files": [{"path", "answer"}, …], "left_out": n}`: each file's path beside its
`knowledge.covering` answer, and how many files past 200 it left out. It asks about the
first file alone, then 8 at a time: a repository the server does not know stops it at the
first (the JSON lists that file only). The command exits 0 when it listed, none included,
and 2 when it could not run: a usage error, outside a checkout without `--repo`, a
repository the server does not know or you cannot read, or a server that does not support
the lookup.

## A document's history and outline

`knowledge.inspect` with `source_uri` answers `stale_history`: every episode of the
document's marks, open and closed, newest first, at most 200, with
`stale_history_more` when there are more. A closed episode carries `closed`: when, how
(`text_changed`, `anchor_changed`, `auto_anchors_off`, `confirmed`, `section_removed`,
`document_deleted`, `moved`, `scope_changed`), by whom, their kind and client, the note,
and for a text change the revision and, in a repository document, its commit and
author. Each part carries its own `closed`. `interrupted` marks an episode a write cut
off before it recorded the mark's state; a later state of the section holds. Code
details are redacted as on every read.

`knowledge.outline` serves each section's open mark on its entry (`mark`), and the marks
of the document level and of sections no entry lists in `document_marks`.

## Built from

A page made from other documents, such as a summary or an FAQ, names them in
`derived_from` on `knowledge.add`, `knowledge.upsert` or a `knowledge.bulk_add` entry: up
to 50 sources, each with the revision the text was made from. `namespace` names a source
in another namespace you can read (`@me` for your personal one); omitted, the page's own.

```json
{
  "source_uri": "kb/customer-faq.md",
  "content": "# Customer FAQ\n…",
  "expected_revision": 0,
  "derived_from": [
    { "source_uri": "kb/refunds.md", "revision": 3 },
    { "namespace": "support", "source_uri": "kb/shipping.md", "revision": 1 }
  ]
}
```

Sending the field replaces the stored list and stores the text as `derived`; omitting it
keeps the list; `[]` ends every link. A source that is missing, that you cannot read,
that is named at a revision above its live one, the page itself or one named twice is
refused with one 422, reason `derived_from_unknown`, whose text names only the entry
(`derived_from[1]`, `entries[2].derived_from[0]`), so it never says which. A revision
older than the live one is accepted, and the page is marked at once.

The recipe for a page Loom keeps fresh:

1. `knowledge.synthesize` over the sources. Each of its `cited_chunks` carries the
   `revision` it was read at; a chunk written before revisions were recorded reads 0, so
   read that source's `revision` with `knowledge.get`.
2. `knowledge.upsert` of the answer with `derived_from` and `expected_revision: 0`, which
   stores the page only when nothing is live at its address.
3. When a source gets a revision with another title or text, or is deleted, the page is
   marked: a document-level mark with `cause: "source"`, one part per changed source.
   The write marks it in the same call when it can; when more than 100 pages are built
   from the source, or another write holds the page, and after an erasure, the reconcile
   pass marks it shortly after. A reindex that keeps the title and text raises nothing.
   A title edit through `knowledge.update_metadata` keeps the revision and raises
   nothing by itself; the source's next revision, the edit's own `reindex: true`
   included, marks the page.
4. Rebuild: synthesize again and upsert over the page's `revision`, naming each source's
   new revision. The source's part closes `rebuilt` and the answer lists it in
   `marks_cleared`. Sent with the text the page already holds, the call answers
   `outcome: "unchanged"`, stores no revision, and still applies the list, unless it
   changes the page's class (the first list sent to a page stored without one, or `[]`
   to a `derived` page), which stores a revision. Without `expected_revision`, a rebuild
   whose page another write changed in the meantime answers 409; send it again.

A read of the page says what changed. `knowledge.get` answers `derived_from`, each source
with its `state` (`live`, `revised`, `deleted`, `gone` when no longer available,
`returned` when back to the text used), the `revision` used and `revision_now`. A search
hit carries the changed ones in `derived_from_changes`, and its note reads:

```text
built from kb/refunds.md, now revision 4, was 3: check it before relying on this page
```

The hit's `use_guidance.freshness.source` reads `changed` while a source is revised or
back, `missing` while one is deleted or gone, and `unchanged` once none is marked; for a
synced copy it is the worse of that and the copy's own state.

A source you cannot read is named by its state alone (`readable: false`, no address,
title or revisions), and its note says only that a source you cannot read changed.
`knowledge.inspect` with `source_uri` answers both directions: `derived_from`, and
`derived_into`, the live pages you can read built from the document (at most 100,
`derived_into_more` when there are more).

When the page still holds, confirm a source instead of rebuilding:
`knowledge.update_metadata` with `confirm` entries that name `seen_source`, the source and
the revision you read (its `revision_now`; for a deleted source its last revision and
`deleted: true`):

```json
{
  "source_uri": "kb/customer-faq.md",
  "confirm": [{ "section": "", "seen_source": { "source_uri": "kb/refunds.md", "revision": 4 } }],
  "note": "the FAQ quotes no refund window"
}
```

The part closes `confirmed` and the page counts that revision as the one it was built
from. Any other revision is a conflict and nothing of the call is stored; the entry's
`revision_now` and `deleted` say where the source is. A source you cannot read answers
403 `cannot_read_change` before any part is looked up. A part whose source is no longer
available names none: close it with `mark_id`, the mark's id, after the `seen_source`
entries of the same call (422 `mark_names_sources` while a part still names a source).
Each entry names one of `seen_commit`, `seen_source` and `mark_id`: an entry with two
answers 422 `forms_combined` with its `index`, and nothing of the call is stored. From a
terminal, `loom docs stale` lists the page and prints the `loom docs confirm` line that
sends these entries
([from a terminal](#from-a-terminal-loom-docs-stale-and-confirm)).

Erasing a source's namespace or user scrubs the address from every page that names it:
no row keeps the address, the page reads the source `gone`, and the reconcile pass that
follows marks it.

## Resting on decisions

A document rests on a decision of Loom's memory (a `decision:<hex>` key) through a
`rests_on` link. A change to such a decision marks the document: a document-level mark
with `cause: "decision"`, one part per changed decision, which ranks the document
`possibly_stale`. A caller who cannot read a decision of the mark gets
`change_readable: false` and a `cannot_check_note` naming who can check it. A stale list
narrows to these marks with `cause: "decision"`, and `rests_on` lists the documents that
rest on one decision ([the stale list](#the-stale-list)).

When the document still holds, confirm each decision at the version you read:
`knowledge.update_metadata` with `confirm` entries that name `seen_decision`:

```json
{
  "source_uri": "docs/billing.md",
  "confirm": [
    {
      "section": "",
      "seen_decision": { "namespace": "team", "key": "decision:0123456789abcdef", "version": 4 }
    }
  ],
  "note": "the billing rules do not depend on the new retry limit"
}
```

The part closes `confirmed` and the link records that version as the one the document
rests on. A `mark_id` entry closes every part of the mark whose decision you can read.

| Case                                             | Answer                                                                                                                                             |
| ------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| The decision changed again since your version    | 409 `PRECONDITION_FAILED`, reason `decision_changed` with the entry's `index`, `namespace`, `key` and `version_now`; nothing of the call is stored |
| `seen_decision` with a `section` other than `""` | 422, reason `section_not_document` with the entry's `index`                                                                                        |
| You cannot read the decision                     | 403 `AUTH_INSUFFICIENT`, reason `cannot_read_change`, naming no decision; so does a `mark_id` entry when you can read none of the mark's decisions |
| A grant could not be read                        | 503 `BACKEND_UNAVAILABLE`; nothing is stored                                                                                                       |

A part also closes `decision_dropped` when the document no longer names its decision
(a revision that removes the whole `decisions` frontmatter key ends the document's
`rests_on` links), `decision_returned` when the decision is back as the document last
saw it, and `decision_gone` when the decision holds no row: erased or removed for
privacy. From a terminal, `loom docs stale --cause decision` lists these marks and
`loom docs confirm --document --seen-decision` confirms them
([from a terminal](#from-a-terminal-loom-docs-stale-and-confirm)).

## Replaces and renames

A document that supersedes others names them in `replaces` on `knowledge.add`,
`knowledge.upsert`, a `knowledge.bulk_add` entry or `knowledge.update_metadata`: up to 10
addresses. A plain `source_uri` names a document in the same namespace;
`knowledge:<namespace>/<source_uri>` names one in another namespace, which you must be able
to write. A repository's own document may name another file of its repository by its path,
relative to its own (`../api/old.md`) or to the repository's root (`/docs/old.md`). The
frontmatter keys `replaces` and `supersedes` declare the same links in the text, as a list
or as one comma-separated value:

```markdown
---
replaces: [docs/billing-v1.md, knowledge:support/billing-faq.md]
---
```

Sending the field replaces the list the field declared; omitting it keeps it; `[]` ends
every link it declared. A link declared in both places is kept while either declares it.
An entry that names a missing document, one in a namespace you cannot write, a malformed
address, the document itself or the same address twice is refused with one 422, reason
`replaces_unknown`, whose text names only the entry (`replaces[1]`,
`entries[2].replaces[0]`). A frontmatter entry never refuses the write: the document is
stored and the answer's `link_warnings` says why the entry is not linked, each with its
`message`:

```text
Stored; supersedes: docs/old.md is not linked: it names no document you can write.
```

A frontmatter entry in another namespace that a sync or a worker wrote is linked by the
next save from a person or an agent, whose write grant can be checked.

When a link is made, every open mark of the replaced document closes as `replaced`, in the
writer's name, and in its history (`knowledge.inspect`) the close's `replaced_by` names the
replacing document as you may know of it. While a live document replaces it, no new mark
opens on it. The replaced document stays live and searchable, and a read says what
replaces it:

- A search hit carries `replaced_by` (`readable`, and for a document you can read its
  `namespace`, `source_uri` and `title`), ranks below its peers as a stale section does,
  and its note and `use_guidance` say to read the other document:

  ```text
  (replaced by [docs/billing.md] Billing: read that one instead)
  ```

- `knowledge.get` answers `replaced_by`, and `replaces`: each document this one replaces,
  who declared it (`field` or `frontmatter`) and whether it is still `live`.
- A `knowledge.list` row carries `replaced_by`; `exclude_replaced: true` leaves those rows
  out.

To rename a document, write it at the new address with `replaces` naming the old one, then
delete the old one. A get of the old address then answers `found: false` with
`replaced_by`, and `loom docs cat` of it names the new address. The link stays through
the new document's later saves while they still declare it. A replacer you cannot read
is named by `readable: false` alone. Deleting the replacer ends its links, and the
replaced document reads as before.

## Repository documents are edited in their file

A repository's Markdown file that `code.repo.set_documents` mirrors as a document is
changed in the file. `knowledge.upsert` or `knowledge.add` of new text to it answers
**423** `LOCKED` with `reason: "mirrored_from_repository"`, `repo` and `repo_path`, and
stores nothing:

```text
repo-doc:0a1b2c3d4e:docs/billing.md is mirrored from docs/billing.md in code-billing; edit that file and commit (if you are not working in that repository, tell the user). The mark clears when the commit reaches trunk; never confirm a section you changed in an unmerged branch.
```

A `knowledge.bulk_add` entry for such a document answers `refused` with `code: LOCKED`
and `reason: mirrored_from_repository`, and the other entries are stored. A
`knowledge.ingest` of one answers the same 423 and queues no job; a job queued before the
document became a repository's fails with `mirrored_from_repository` before it is parsed,
or when it publishes. A change without new text (`knowledge.update_metadata`, a delete, a
move, a restore) is allowed; the next mirror pass writes the file's text again.

## Coverage: which sections describe a file

`knowledge.covering` answers the sections that describe one file or one symbol of a
repository, nearest first. Name exactly one of `path` (from the repository root) and
`symbol` (`Invoice.total`, `auth::verify`, or `src/billing/invoice.py#Invoice.total`), and
the repository in `repo` (its id, a code namespace, owner/name or remote URL). It is an
experimental op on no MCP roster: agents reach it through `loom_op`.

```json
{ "namespace": "team", "repo": "acme/widgets", "path": "src/billing/invoice.py" }
```

Each row is one section, by the nearest anchor that ties it to the file:

1. a section anchored on a symbol of the file, then one anchored on the file, then one
   anchored on a glob that matches it; among globs, the longer literal directory first
   (`src/billing/**` before `src/**` before `**/*.py`), then the fewer wildcards;
2. inside each, sections with an open mark first, then sections before the document level,
   then by title.

A section three anchors match is one row. A symbol lookup reads the definitions the index
holds of the name, at most 50 in path order (a bare name defined in two files returns the
rows of each), the names that contain them (a section anchored on `Invoice` covers
`Invoice.total`), the file anchors of their files and the globs that match those files.
When the cut leaves a definition out, the answer notes `symbol_definitions_capped`.

| Field                                        | What it holds                                                                                                                        |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `namespace`, `source_uri`, `title`           | The document                                                                                                                         |
| `location`                                   | How lines name the section: `docs/specs/auth.md › Token validation` for a repository's document, else `[source_uri] Title › Heading` |
| `section`, `section_path`, `section_ordinal` | Its address, heading path and place among siblings of one heading path; empty for the document level                                 |
| `section_sha256`                             | The section's body hash on trunk                                                                                                     |
| `anchor`                                     | The nearest anchor: as written, its channel, kind, file or glob prefix, a symbol's name and lines, and whether it tracks code        |
| `rank_class`                                 | `symbol`, `file` or `glob`                                                                                                           |
| `mark`                                       | The section's open mark, as `stale_sections` serves it; null when unmarked                                                           |
| `text_owner`, `use_guidance`                 | As on a search hit                                                                                                                   |
| `in_hook`, `not_in_hook`                     | Whether the coding plugins' file hook offers the row, and why not                                                                    |

`total` counts the readable sections before `limit` (1-50, default 10), and `checked` is
the repository's check state with its line. An unknown repository and one you cannot read
answer alike: no row, the reference echoed in `repo`, and `checked` reads `not_checked`
for the reason `unknown`. A symbol the index does not hold answers no row.

A row is read only from a live document you may read: one deleted, a copy its source
withholds, or (under the Postgres authority) one deleted at its head is neither returned
nor counted. An anchor a writer who could not read the repository declared never covers.

### Where a document must live to reach the hook

A lookup reads the documents of the repository's trunk code namespace (its own Markdown
files, when they are documents), the session namespace, and the namespaces and collections
you took up, of the kinds a knowledge search spans (`LOOM_KNOWLEDGE_SEARCH_FANOUT_KINDS`).
`namespaces` adds other readable ones to one call; each is checked as a read (403 for the
first you cannot read). Those rows say `not_taken_up`: the coding plugins' file hook reads
the first three places only.

A collection is taken up by a visit: **Take it up** in the Library (the collection's
header or its menu), or `namespace.mark_seen`. A grant someone sent counts once you opened
the collection after it. Your own personal collection (**My files**) is always taken up,
so the hook reads its documents wherever the knowledge search spans personal collections.
`collection.list` and `namespace.list_mine` answer `in_sessions` for each collection the
knowledge search spans.

The hook also leaves out a section the coding agent loads by itself, a file of the
repository it runs in that its client reads at startup (`host_loaded`: `CLAUDE.md`,
`CLAUDE.local.md` and `.claude/rules/**/*.md` for Claude Code; `AGENTS.md` and
`AGENTS.override.md` for Codex; either when the client is unknown), and a section anchored
only by a glob with no literal directory, such as `**/*.ts` (`glob_without_prefix`).

## The file hook's documents

`memory.for_file` with `include_documents: true` also answers the sections that cover the
file, in the repository the request names (the trunk of an `extra_namespaces` entry, else
the first `repo:` tag), and `rendered` ends with them after a blank line:

```text
Docs covering src/auth/token.ts (Loom):
  - docs/specs/auth.md › Token validation (describes validateToken)
    Read it in your checkout: docs/specs/auth.md › Token validation
    (code_state=changed) (the code this section describes changed: …; fix docs/specs/auth.md in widgets and commit)
  - [specs/billing.md] Billing spec › Rounding (covers src/**)
    (nearer sections are possibly stale; showing [specs/billing.md] Billing spec › Rounding)
    Amounts are rounded half to even, to the cent, before tax is added.
  2 more covering sections: loom_op knowledge.covering {path: "src/auth/token.ts", repo: "widgets"}
A mark your branch already fixes clears at the merge: don't confirm it.
```

- At most three rows print, nearest first, each with its mark's note. Only the rows the
  hook offers count (`in_hook`), and the client the request names in `X-Loom-Client`
  decides which files it loads by itself.
- The text of one section prints: the nearest whose text holds no possibly stale
  section and fits the budget, whole or not at all. Text that holds a section with a
  demoting mark never prints (for a heading with no text of its own, its subsections are
  its text); the nearest row then prints where to read it, and the text shown in its
  place says so. A section written by an agent names it on its line
  (`, by ci-bot (agent)`).
- `document_token_budget` (0-2,000, default 300) caps the part; the line that names the
  sections left out, the pointer and the branch sentence print outside it. The marks and
  the sections each print, with their line naming the ones left out, only when the budget
  keeps at least one of them. 0 prints no section and still answers `anchored_symbols`.
- A read of a repository's Markdown file prints its open marks first, under
  `Marked sections in <path> (Loom):`, then any sections that cover the file.
- Characters that render as nothing (tag characters, bidirectional controls, zero-width
  characters, variation selectors, Hangul fillers) print as `⟨U+XXXX⟩`, and inside a
  ready-to-run call as a JSON `\uXXXX` escape, so the call still runs.
- The part is read beside the memory rows within 120 ms; past that the answer carries no
  documents field and `degraded` names `memory.for_file: documents_dropped`. An unknown
  repository, one you cannot read, and a request that names none answer no documents
  field.

| Field                                                            | What it holds                                                                                                                                   |
| ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `documents`                                                      | The rows printed: a `knowledge.covering` row with its `line`, `short_line`, `pointer`, `note`, `text`, `substituted`, writer and checkout lines |
| `documents_header`, `documents_more`, `documents_rendered`       | The part's header, the line naming the rows left out, and the part as `rendered` ends with it                                                   |
| `documents_tokens_estimate`                                      | The part's size at four characters a token                                                                                                      |
| `document_marks`, `document_marks_header`, `document_marks_more` | The open marks of a repository document read                                                                                                    |
| `anchored_symbols`, `anchored_more`                              | The symbols of the file sections describe, with their indexed lines and blob and the line to print before an edit of each                       |
| `repository_documents`                                           | The repository's Markdown files are not documents: who may turn them on, the notice for the person and, apart, the agent's instruction          |

Every documents field is absent when empty, so a request without `include_documents` gets
the answer it got before. The MCP result leaves out the fields `rendered` already prints
and the material only the plugins print (`anchored_symbols`, `anchored_more`,
`repository_documents`).

### In the Claude Code and Codex file hook

The file hook of the [Claude Code](./integrations/claude-code.md#what-the-hooks-do) and
[Codex](./integrations/codex.md#what-differs-from-claude-code) plugins asks for the
documents on every lookup and names its client in `X-Loom-Client`. Under Cline it asks for
none: the server's table of the files each client loads by itself has no row for Cline.

- The part prints after the file's memory rows, in the same recalled-data block. A section
  prints once per session and agent context (before an edit, once in 30 minutes), and again
  when its text or its note changes; a compaction clears that.
- Before an edit the hook prints, with no request and from the file's last answer, up to
  three lines naming the sections that describe the file's symbols: first those of the
  symbols the edit names, then those whose lines it changes, then the others, and a line
  naming the sections left out. An `apply_patch` looks up its first three files and ranks
  their lines together.
- Every lookup sends the document tokens the session printed (`session_document_tokens`).
  Past 3,000, a section prints its location alone and only the short edit lines of the
  symbols an edit names or changes print, at most 40 a session.
- When the repository's Markdown files are not documents and the checkout tracks Markdown
  the client does not load by itself, the notice shows once per repository on the machine:
  under Claude Code as a message to you that the model does not see, under Codex as a line
  the agent relays, with its own instruction on the next line.

`LOOM_FILE_CONTEXT_DOCS=off` turns all of this off; the budgets are among the plugin's
[tuning knobs](./integrations/claude-code.md#tuning-knobs).

## In the dashboard

The dashboard shows the same marks, notes and check states as the ops above. It prints
the server's notes (a mark's `note` and `cannot_check_note`, a check's `note` and
`reason_text`) as served and composes no wording of its own for them.

### Library

- **Trust word.** A row shows its open marks counted by class, worst first: **Possibly
  stale (n)**, **Code changed (body) (n)** for a body change its repository labels, and
  **Code moved (n)**. A repository the document tracks that Loom has not checked adds
  **Not checked:** with its `reason_text`. With no such word, a stewarded document shows
  its stewardship state, and any other document shows nothing. A mark whose code came
  back to its anchored text is counted in no word.
- **Filters.** **Possibly stale** lists with `stale: true, order: "stale_since"`, and
  **Mine to act on** with `mine: true`, alone or together. They show where they can
  apply: a listed document with a word or a tracked repository, or a filter already on.
  Above the stale list, each repository's check state is a line, with **Turn on repository
  documents** where the repository's documents are off, its remote names a host, owner and
  name, and `code.repos` says the caller can turn them on (`can_enable`); it asks with the
  repository's `enable_effects` as served, and a server that serves none offers no Turn on.
  **Confirm all back to anchored text (n)** follows per commit for the sections whose code
  came back and whose change the caller reads, where n counts the sections the caller may
  write. An empty **Mine to act on** says nothing listed is yours and opens the namespace's
  **Stewardship…**. Once a loaded row has a [frontmatter
  property](knowledge.md#frontmatter-properties) or a replacement, property filters and
  **Hide replaced** show too: a filter picks a key of the loaded rows' properties
  and the value it must equal, typed or picked from the values the loaded rows hold for that
  key (up to four, sent as `property_equals`), and **Hide replaced** sends
  `exclude_replaced: true`. The first property filter turns **Hide replaced** on, and it
  stays a switch the person can turn off. A server that ignores a filter, on any page, or
  refuses the order lists nothing and says
  `This server does not support <field>; nothing was listed.`
- **Replaced by.** A row, and the header of its document, that a live document replaces
  says **Replaced by** with the replacement's title, which opens it, or **Replaced by a
  document you can't read**, naming nothing.
- **Callouts.** A document with an open mark opens on its extracted text, with one
  callout directly above the first line of each marked section (the document level above
  the text). A document with no stored file shows that text in place of the file. Above
  the text, outside its fold, a jump list titled by the trust word lists every callout;
  an entry opens the text and moves focus to its callout. A callout names its class, the
  section, the server's note, the first two anchors and their channel and, for a reader of
  the change, the commits and their author. **View change** opens the changed file at the
  commit through the repository's link template, each path segment percent-encoded as the
  server fills the template. **Fix in …** opens where the text is owned: the repository
  file, the source page, **Upload a new revision**, or **Replace…** with the current text,
  stored only over the revision it was read at
  ([Library writes](./dashboard.md#library-writes-and-the-revision-you-opened)). When an
  open draft clears the section, **Review the draft** comes first and opens its
  [review](#reviewing-drafts), and the **Replace…** dialog of a document with open drafts
  says the new revision outdates them, with **Review the draft**. Each
  missing anchor offers **Update or remove the anchor** with its declaration. A page built
  from other documents has one callout for the document level, with the server's note on
  its sources and **View source**, which opens its first changed source the caller reads.
  A link with `?doc=<source_uri>&mark=<mark_id>` opens the document with focus on that
  mark's callout.
- **Still accurate.** The dialog lists every open part the confirm closes, with its
  state and kind of change, and requires a note. It sends `knowledge.update_metadata`
  with `confirm` at the mark's `latest_commit`, the revision read and
  `client_channel: "dashboard"`. For a built-from mark it sends one `seen_source` entry
  per open source at its `revision_now` (with `deleted` for a deleted one), then the
  mark's `mark_id` when a source is no longer available. When the section's code changed
  again, the dialog shows the server's note and **Reload the document**; when the
  document was written after the revision read, it says what is live now and offers
  **Reload**, as a Library write does. When every open part is missing or unresolved,
  **Ignore the missing anchors** takes its place and lists the anchors it mutes. A caller
  who cannot read the change sees the mark's `cannot_check_note` instead. A known viewer
  of the namespace sees these controls disabled with the writer role they need.
- **Panels.** Under the text, **Open outdated reports (n)** lists the first 20 of the
  document's open `outdated` reports, each linking to the Review queue, and counts them
  as 20+ when more are open (**Your open outdated reports** for someone who does not
  administer the namespace, who sees only their own). **Covers** lists each anchor with
  its channel, what it resolved to, its state and whether it tracks code changes, then
  the anchor warnings. When the document's scope names a repository, the caller reads
  every repository of that scope, and no wider switch (the repository, an excluded path,
  the namespace) turns automatic anchors off, it starts with **Automatic anchors for this
  document**, which sends `auto_anchors` with `knowledge.update_metadata` at the revision
  read and reads the outline again; a document written since says what is live now and
  offers **Reload**. A known viewer sees it disabled with the writer role they need.
  **Built from** lists each source with the revision used and its state (**Current**,
  **Revised to n**, **Deleted**, **No longer available**, **Back to the text used**), a
  source the caller cannot read as **A source you can't read** with no name, and opens a
  source in the Library. **Built into**, read when it first opens (`knowledge.inspect`),
  lists the pages built from the document that the caller reads, with **and more** past
  the first hundred, or says they could not be read. **Stale history** lists every
  episode: its anchors, or the sources the caller reads for a page built from others,
  when it opened and closed, how, and who closed it ("Dana (person, via CLI)"); only an
  open episode carries a trust word. A history the server did not serve is said to be
  unread, never shown as empty. Built into and Stale history opened together share one
  `knowledge.inspect` read. **Properties** lists the frontmatter properties
  `knowledge.get` serves; a copy of a source serves none and shows no panel.
- **Replaces….** The document view's **Replaces…** lists what the document's frontmatter
  declares it replaces, read-only, and edits the list its `replaces` field holds: a
  document of the namespace picked by its address, or any address typed as
  `knowledge:<namespace>/<address>`, up to ten. A listed document a rename deleted is
  marked **deleted**. Save sends `replaces`, stored only over the revision read; an entry
  the server refuses is marked in the list. A list holding a document the person cannot
  read is shown read-only and not saved, as sending it without that document would end
  its link.
- **Writes.** After a text write through **Add document**, the anchor warnings and the
  link warnings the write answered are shown as served, and so are the frontmatter values
  not served as properties.

### Elsewhere in the dashboard

- **Assistant worklist.** A `stale_section` entry is listed as **Possibly stale
  sections** and opens its document in the Library at the section's callout.
- **Stewardship.** On the Review queue's Stewardship tab, a document's row shows **Open
  marks: n** when its `open_marks` is above 0, and **n drafts waiting** when its
  `open_drafts` is.
- **Knowledge sources.** A source registered with the shared credential takes **Repository
  its documents describe**, chosen from the repositories the person reads and sent as
  `repo`, so the names its documents write as code become anchors there. A server that
  ignores `repo` adds the source without it, and the dashboard says the repository was not
  saved. The source's edit dialog leaves it as stored.
- **Explore.** On a repository's Explore tab each result has **Docs covering this file**,
  and an opened symbol **Docs covering** its name: the sections that cover it, nearest
  first (`knowledge.covering`, asked as the namespace picked at the top), each with its
  anchor, its mark's class and note, and why coding sessions' file hook does not offer it
  when it does not, as [`loom docs covering`](#from-a-terminal-loom-docs-covering) lists
  them.

### Repositories

On a repository whose Markdown files are documents, the card's **Documents** panel lists
each file with its trust word and its anchor warnings. A file opens with its callouts,
and **Fix in** opens the file. Above the files are the repository's check state as the
server words it and its open marks over the last 30 days, drawn as a line with a table
of the days. **Possibly stale, by commit** groups the marks on this repository's code by
the commit that changed it, oldest mark first. A mark served with no commit, as one
whose change the caller cannot read is, is listed under **Commit not shown**, with its
`cannot_check_note`. The documents' built-from marks follow under **Built from a source**.
A commit's group offers **Still accurate for every moved section of this commit** and
**Confirm all back to anchored text (n)** for the sections whose code came back, each
confirming every section at that commit; the other groups offer no action. A group
confirm sends only documents the caller may write and names the others; it sends up to
four documents at once, and a document's sections in calls of at most 50, one after
another, naming no revision.

**Markdown files as documents** takes the repository's **Automatic anchors**, its
**Excluded paths** and how **Body-only code changes** mark a section
([automatic anchors, exclusions and body-only changes](./code-index/repositories.md#automatic-anchors-exclusions-and-body-only-changes)).
With the documents off, it shows what turning them on does, the repository's
`enable_effects` as served. A maintainer turns them on with **Turn on repository
documents**, which asks with that sentence and keeps the stored paths and link template,
and anyone else is told to ask an admin. A repository whose remote names no host, owner
and name cannot have them on and shows neither. A namespace's settings, and a collection's
**Document rules…**, hold **Automatic anchors** and **Documents here describe repository**
for its own documents, with the chosen repository's exclusions shown read-only.

## The document check

`knowledge.inspect` checks a namespace's documents for anchors and links that lead
nowhere, sections repeated across documents, and documents and sections too large to
read in one go. Each check is a finding in `findings`, after the chunk checks, a clean
one at `info` with count 0, and each place it found is in `sections`: the document, the
section's address (`"(preamble)"` above the first heading, `""` for the whole document),
a `detail` and, for a link, its `line`.

| Code                      | Finds                                                                                                                                                                                                                                           |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `anchor_broken`           | An anchor resolving to nothing at the indexed head: a file or glob that matches no file (`missing`), a symbol whose definition is gone (`missing`), or a name with no definition or several (`unresolved`). A muted anchor is left out.         |
| `anchor_invalid`          | An anchor declaration a write could not use, as it answered it in `anchor_warnings`: `bad_syntax`, `no_repository_scope`, `limit_exceeded` or `repository_unknown`.                                                                             |
| `document_link_broken`    | A Markdown link to a Loom document that does not exist for you: a relative path in a repository document or a Loom page, or `knowledge:<namespace>/<source_uri>`. A target you cannot read counts as missing. External links are never fetched. |
| `derived_from_gone`       | A document built from a source that was deleted or is no longer available, until a write drops it from `derived_from`. The source is not named.                                                                                                 |
| `anchor_precision_low`    | A repository where, over 30 days, fewer than half of the closed marks of one anchor channel or one change kind were fixed in the text rather than confirmed. `repositories` names each such kind with the switch that turns it down.            |
| `near_duplicate_sections` | Sections of different documents whose stored embeddings are near-identical (at or above the embedder's calibrated duplicate threshold, 0.95 when uncalibrated), or whose text is the same. Sections under 400 characters are not compared.      |
| `document_over_budget`    | A document written as text, or a repository's document, larger than `document_budget_bytes` (32768 by default) in UTF-8 bytes. Ingested files and synced pages are not measured.                                                                |
| `section_over_budget`     | A section of such a document larger than `section_budget_bytes` (8192 by default) in UTF-8 bytes.                                                                                                                                               |

A link or a size is checked from the record a write or the anchor worker stores for the
document's text: a document whose record is older than the links or the sizes (written by
an earlier release) or behind its text is counted in `skipped` as not checked, never as
clean, and so are the links of a document past its first 500 and, for `anchor_broken` and
`anchor_precision_low`, the repositories past the first 200 by id that the documents are
scoped to. A link in a passage the original hid ([hidden text](./knowledge.md#hidden-text))
is not checked: an agent is never shown it. A detail names an anchor as declared and its
state, never a code path, commit or author.

`finding: <code>` reports that one check alone, with `sample_limit` places a page;
`next_sample_cursor` is set while more remain (not with `sample_limit: 0`, nor past a
document whose address is too long for a cursor, which `skipped` names), and passing it
as `sample_cursor` with the same `finding` returns the next ones (422 `VALIDATION_FAILED`
with `reason` `bad_cursor` for a cursor another finding answered, `unknown_finding` for a
code that is not one of the eight, `field_combination` for a cursor without `finding`).
With `source_uri` the checks cover that one document, and `anchor_precision_low` is not
judged.

Each repository in `repositories` carries `precision`: the closed code marks of the last
30 days by channel, state, change kind, definition kind and who closed them, each with
the closes by a text change and by a confirm and the ratio of the two (null under 10),
apart from text changes that changed no visible word, marks whose code returned and
other closes; the confirms by a person and by an agent; and the marks open for longer
than the window, which never close and so are never judged.

The dashboard's document card lists the checks under **Anchors and links**, each place
by document and section.

### Near duplicates and size budgets

`near_duplicate_sections` lists its sections by group: each `sections` entry carries the
`group` it belongs to, and its `detail` names the section of another document it repeats,
with the cosine of the two (``near-identical to `b.md` › Setup (cosine 0.97)``) or
``the same text as `b.md` › Setup``. A page never splits a group. Text found in 5 or
more documents is shared boilerplate, such as a license footer: its group is listed
once, its places carry `boilerplate: true`, and the finding does not count it. The rule
reads the chunks' stored embeddings and calls no model; chunks embedded by another model
than the server's are not compared, and `skipped` says how many documents hold some.
Chunks of a passage the original hid ([hidden text](./knowledge.md#hidden-text)) are not
compared either, nor counted in a section's 400 characters. Sections count as the same
text when their stored text matches, hidden passages included.
The full report compares up to 5,000 sections and otherwise skips the rule, saying so;
`finding: near_duplicate_sections` compares up to 20,000, and past that `skipped` names
the documents left out. A report of one document lists only that document's sections.
`skipped` also says when more than 2,000 sections were candidates or more than 10,000
texts are each in several documents; the count is then a floor.

`document_budget_bytes` (1024 to 16777216) and `section_budget_bytes` (256 to 4194304) set
the budgets for one call. A section's size is its body, from after its heading line to the
next heading.

Two switches keep a document out of these three checks, never out of the anchor and link
checks:

- `knowledge.update_metadata` with `check: false`, which holds across later writes,
  mirror passes and syncs until `check: true`; the answer echoes `check`. The dashboard's
  **Leave out of content checks**, on each place of a content finding, sends it.
- `loom-check: false` in the document's frontmatter.

### A branch's Markdown files: `check_texts`

`check_texts` checks Markdown files a branch adds or changes before they reach the trunk.
Each entry is a file's `repo`, `repo_path` and `content`, at most 50 entries and 1 MiB of
UTF-8 text a call. Loom parses each text as the repository's mirror would and resolves its
anchors and links against the trunk's indexed code, storing nothing. The answer holds
`check_results` alone, one per entry in the order sent:

- `known: false` when the repository is unknown to the server or you cannot read it,
  which answer alike, and nothing else is checked;
- `selected`: whether the repository's document paths select the file;
- `indexed_commit`: the trunk commit the anchors resolved at;
- `anchors`, each with `finding: "anchor_broken"` when it resolves to nothing there, a
  glob's `glob_re2` and the `declared_path` of a file or `path#Name` anchor;
- `warnings`: the declarations a write could not use (`anchor_invalid`);
- `links_broken`: links to Loom documents that do not exist for you, with the
  `target_path` a relative link resolves to.

As in the stored check, a call reads the first 5,000 link targets in other namespaces and
a text's first 500 links. A link past either is not checked, and `skipped` names the cut
under `document_link_broken`.

`check_texts` is sent without `source_uri`, `finding` and `sample_cursor` (422
`VALIDATION_FAILED`, `reason: "field_combination"`). More than 1 MiB of text answers
`check_texts_too_large`, and a `repo_path` that is not a repository's relative path
answers `bad_repo_path` with the entry's `index`.

### From a terminal: `loom docs check`

`loom docs check` prints every finding with every place it names, with the stored
session:

```bash
loom docs check --namespace team-arch            # a namespace's documents
loom docs check --repo widgets                   # a repository's documents
loom docs check docs/specs/auth.md --repo widgets # one document
loom docs check --changed                        # the branch's Markdown files
loom docs check --local docs/ README.md          # files at or under these paths
```

`--changed [<base>]` sends the Markdown files the branch adds or changes since its merge
base with `<base>` (the checkout's trunk by default), and the untracked ones; `--local`
the Markdown files at or under the paths. Both send them through `check_texts` in batches
of 50 files within 1 MiB, and check `anchor_invalid`, `anchor_broken` and
`document_link_broken` only. An anchor that names a file, glob or symbol the branch
brings resolves after merge and does not count, nor does a link to a file the checkout
holds. A file git ignores is not the branch's. Without the base, `--local` still checks
and counts only the untracked files as the branch's for a symbol anchor.

`--codes` names the findings that count, by default `anchor_broken`, `anchor_invalid`,
`derived_from_gone` and `document_link_broken`; the others are printed and do not count.
With `--changed` or `--local` it may name only the three codes those modes check. Under
each finding, `note:` lines say what its rule did not check, such as documents whose
parse record is older than the release, or a read cut at its bound.

The command exits 0 when no finding of `--codes` counts and 1 when one does. It exits 2
when the check could not run or a code of `--codes` was not checked: a usage error, a code
`--changed` or `--local` does not check, a file over 1 MiB, an unknown repository, a base
`--changed` cannot find, a refusal, or a server that does not support the check. `--json`
prints the answers.

In CI, check a pull request's Markdown with the full history, so the merge base is there.
With only the SDK installed, the command is `python -m loom docs check`:

```yaml
- uses: actions/checkout@v4
  with:
    fetch-depth: 0
- run: pip install clickhouse-loom
- run: python -m loom docs check --changed origin/${{ github.base_ref }}
  env:
    LOOM_BASE_URL: ${{ vars.LOOM_BASE_URL }}
    LOOM_API_KEY: ${{ secrets.LOOM_API_KEY }}
```

### In the dashboard

The Library's **Checks** button opens the document check of the namespace shown: links
and anchors, the repositories' flag precision, and the content checks. Each finding lists
its places, each opening its document, and **Load more** pages the rest. A check that did
not run says `Not checked:` with the reason, never clean, and shared boilerplate is
listed apart and not counted. **Leave out of content checks**, on each place of a content
finding and in a document's preview, sends `check: false` for that document. A
repository's card has **Check documents**, which runs the check of its trunk code
namespace when pressed and links to the Library's Checks of that namespace.

### Counted by the curator

The curator's daily pass counts the document check with its other reports: each code is
stored as `knowledge.<code>` in the pass's finding counts, which
`namespace.findings_history` serves with the code's meaning. The curator runs only on
shared memory namespaces whose curator mode is not `off`, so the daily counts never cover
repository documents, collections or knowledge namespaces: check those with
`loom docs check` on a schedule. The pass runs as no reader, so a daily count can differ
from your own check. A link into another namespace counts as resolved whenever a document
is at its target, where your check counts a link to a document you cannot read as broken.
Flag precision is computed from the marks of every namespace, where your check uses the
namespaces you read, so `anchor_precision_low` can be higher or lower.

## Protected documents

A person protects a document so that agents cannot change it: `knowledge.update_metadata`
with `protected: true`.

```json
{ "source_uri": "doc://billing.md", "protected": true }
```

An agent's change of the document then answers **423** `LOCKED` with
`reason: "document_protected"`, `protected_by`, `protected_at`, `refused_action` (the
op's last segment, such as `upsert` or `delete`, or `confirm`) and `prefix` (the
protected prefix that covers the document, null when none does), and stores nothing:

```text
knowledge.upsert refused: doc://billing.md is protected by dana (person); only a person can change it. Leave it as it is and tell the user what you would change. Don't look for another way to write it.
```

Every route an agent changes a document through is refused: new text (`knowledge.upsert`,
`add`, an `ingest` job, which fails `document_protected`, and a `bulk_add` entry, which
answers `refused` while the others are stored), `update_metadata` (a confirm included),
`delete`, `restore`, `move` (from or to the document), `dedup_resolve` and
`dataset_approve`. `knowledge.bulk_delete` and `knowledge.move` refuse the whole call when
one of their documents is protected, naming up to ten in `source_uris`. The protection is
kept through every later write, a person's move onto the address included, and on a
deleted document, so an agent can neither restore it nor write a new document at its
address. A person's writes, a source's sync, the repository mirror, `loom rechunk`, the
hidden-text recheck, erasure, retention and namespace deletion are never refused.

An agent's write whose `replaces` names a protected document, or one under a protected
prefix, is refused the same way, since it would close the document's marks and serve it
as replaced: `knowledge.upsert`, `add` and `update_metadata` answer 423 with
`refused_action: "replaces"`, the protection of the document named and `declared`, the
entry as sent, and a `bulk_add` entry answers `refused` with the same `reason`,
`refused_action` and `declared`:

```text
knowledge.upsert refused: policies/retention.md is protected by dana (person), and only a person can mark it replaced. Leave it out of replaces and tell the user what your document replaces. Don't look for another way to replace it.
```

A document the page replaces already is not judged: sending the page's stored `replaces`
again, as `knowledge.get` serves it, closes none of its marks.

### Protected prefixes

An administrator of a namespace protects every document under an address prefix, the
ones written later included: `namespace.register` with `protected_prefixes`, at most 20
prefixes of at most 1,024 characters each (`""` covers the whole namespace). The list
replaces the stored one, and leaving it out keeps it. A prefix matches the start of a
`source_uri`, case-sensitively; when several match, the longest one applies. An agent's
change of a document under a prefix answers as for a protected document, and its
create of one answers:

```text
Not created: documents under policies/ are protected (prefix set by dana (person)); tell the user what you would write. Don't look for another way to write it.
```

Under the prefix `""`, which covers the whole namespace, it names the namespace instead:
`Not created: every document in docs is protected (set by dana (person)); ...`.

`namespace.get` serves the prefixes in `document_rules.protected_prefixes`, each with
`set_by` and `set_at`.

### Settings that would close marks on protected documents

Some settings close the marks of many documents at once: `namespace.register`
`document_auto_anchors: false` or a changed `document_repo`, `code.repo.set_documents`
turning automatic anchors off or excluding a path from them, and `knowledge.source.update`
with a changed `repo`. When an agent changes one and a namespace it reaches has a
protected prefix or a protected document, the call answers 423 `document_protected`,
with `refused_action` naming the setting and no document, before anything is stored.
When the agent cannot read that namespace, it answers 403 `AUTH_INSUFFICIENT`,
`reason: "person_only"`, naming nothing of it. When the review settings of the
namespaces it reaches cannot be read, it answers 503 `OVERLOADED`,
`reason: "rules_unread"`, naming none of them.

### Who sets and removes protection

Only a person sets or removes a document's protection or a namespace's prefixes: a call
over HTTP with a person's token. An agent's token, and any call over MCP whatever its
token, answers 403 `AUTH_INSUFFICIENT` with `reason: "person_only"`
(`Only a person can change protection. Tell the user.`). Both fields are hidden from MCP
tools.

| Case                                                                     | Answer                                                                                              |
| ------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------- |
| `protected: false` from neither protector nor admin, both checks read    | 403, `reason: "protection_owner"`, with `can_remove`                                                |
| `protected: false` when a check cannot be read and none allows it        | 503 `BACKEND_UNAVAILABLE`, `retry_after_s: 1`; nothing is written                                   |
| `protected: true` on a repository's document                             | 409 `PRECONDITION_FAILED`, `reason: "mirrored_from_repository"`: protect the file in the repository |
| Turning protection on where the server does not require sign-in          | 422, `reason: "signed_out"`; on a single-user server, the user's own call is accepted               |
| Turning protection on before every replica runs a build that enforces it | 503 `OVERLOADED`, `reason: "rollout_incomplete"`, `retry_after_s: 30`                               |
| An agent's write whose namespace's review settings could not be read     | 503 `OVERLOADED`, `reason: "rules_unread"`, `retry_after_s: 5`; nothing is written                  |

`knowledge.get` serves `protected`, `protected_by`, `protected_at` and, when a prefix
covers the document, `protected_prefix`; a `knowledge.list` row carries them only for a
protected document, and an `update_metadata` answer carries the first three. On a
document written in Loom or uploaded, an agent's `write_note`, the notes of its marked
sections, wherever they are served, and the file hook's edit lines say the document is
protected and to tell the user. On a synced document they send the agent to fix it in its
source, and the `write_note` adds that Loom's copy is protected. When a user erasure
removed the protector, `protected_by` reads `<erased>`: the document stays protected, a
refusal names no one, and only an admin of the namespace removes the protection. On a
single-user server, `loom call` and the dashboard act as the user; any call over MCP
acts as the user's agent.

`knowledge.list` with `protected: true` keeps the documents protected one by one or
under a protected prefix of their namespace, a mirrored source's copies under a prefix
included: an agent lists what it must not write and tells the user what should change.
It reads the namespaces' prefixes first, and answers 503 `rules_unread` when it cannot;
it does not combine with `delimiter`. The dashboard's Library shows a lock on each
protected document, and its **Protected only** filter sends this
([dashboard](./dashboard.md#document-rules-and-protection)).

### What protection does not stop

Loom tells a person from an agent by the token alone: signing in, `loom login` and
`--user-token` tokens are people; Standard and My coding agent tokens are agents. An
agent that can run commands as you, in a shell holding your `loom login` session, acts
as you, and neither protection nor Agent drafts stops it. Give agents their own tokens.
`namespace.get` says so in `document_rules_note` when the caller's token writes as a
person in a namespace with a protected prefix or document, or with Agent drafts on.
`loom call` sends a protection change, a change of Agent drafts, a draft decision, a
choice of the hidden passages agents read (`hidden_visible`), or a confirm of a protected
document or one under Agent drafts, and `loom namespace set` a prefix change, only after
asking at a terminal: from a shell with no terminal they send nothing and exit 2.

A document's frontmatter `replaces` and `supersedes` are judged as its `replaces` field
is: an agent's write whose frontmatter names a protected document answers 423 with
`refused_action: "replaces"`, and one whose frontmatter names a live document under
Agent drafts is held as a draft. They are linked when the document is parsed, after its
write.

## Agent drafts

A person turns on Agent drafts for a namespace so that agents' edits of its published
documents wait for a person: `namespace.register` with `document_review: "agent_drafts"`
(`"off"` turns it off). Only a person sets it, as protection ([who sets
protection](#who-sets-and-removes-protection)): an agent's token or a call over MCP
answers 403 `person_only` (`Only a person can change document review. Tell the user.`).
Turning it on answers 503 `rollout_incomplete` until every replica runs a build that
holds drafts. `namespace.get` serves it in `document_rules.document_review`, with
`review_set_by` and `review_set_at`.

### What an agent's write does

An agent's new text for a live document (`knowledge.upsert`, `add`, or a `bulk_add`
entry) is stored as a draft and nothing is published: readers, search and the hook keep
serving the live revision, and no draft reaches them. The answer is `outcome: "draft"`,
`written: false`, the live `revision`, the draft's `draft_id` and `content_sha256`, and
a note for the user:

```text
Held as a draft for review; readers still get revision 4. Your next write to this document must build on this draft (expected_draft_sha256: 9f2c…). A person with writer role on docs publishes it in the Library: tell the user a draft waits: https://loom.example.com/library?namespace=docs&doc=doc%3A%2F%2Fbilling.md&draft=…
```

An agent's new document publishes as before, unless its `replaces`, or its frontmatter
`replaces` or `supersedes`, names a live document: replacing a document hides it from
readers as surely as editing it, so the write is held as a draft at the new address,
with `base_revision` 0. Its note starts `Held as a draft for review; readers find no
document at <uri> yet.` and ends `Publishing creates <uri> and marks <old> replaced.`
Readers find no document at the address until a person publishes the draft.

A draft keeps the `derived_from` and `replaces` its write sent, and a write that builds
on it and leaves either field out keeps the draft's; `replaces: []` drops the draft's
while the document's own `replaces` field links nothing. A write the live revision
already holds answers `outcome: "unchanged"` with no draft, unless it sends
`derived_from` or a non-empty `replaces`: then it is held as a draft of the live text
that carries them. A write without `expected_draft_sha256` opens one draft of a document
per author and session. The author's next write of the document sends
`expected_draft_sha256`, the `content_sha256` of one of its open drafts, and replaces
that draft, from any session: `your_draft` serves the author's newest open draft whatever
session wrote it. A write without the field while its session holds an open draft, or
with a hash none of the author's open drafts has while it holds one, answers `outcome:
"conflict"`, `conflict: true`, with the `draft_id` and `content_sha256` of the draft
`draft: "mine"` serves and a `note` that says to redo the edit on it (`Not written: your
draft of doc://billing.md waits for review. …`). A write naming a draft a person has
since decided, or that a newer revision outdated, while the author holds no open draft,
answers `outcome: "conflict"` with a `note` that says what became of it (`Not written:
the draft you built on was rejected: …`), and one naming a hash none of the author's
drafts has says so; both notes say to redo the edit on the live revision and send it
without `expected_draft_sha256`. None of these stores anything. A resend of the same
draft answers it again. A write answer also carries `last_decision`: what became of the
author's last draft of the document in the last 30 days.

An author holds at most 20 open drafts in a namespace, and a namespace at most 100: a
new draft past either answers 409 `DRAFT_LIMIT` (`reason` `author_drafts_max` or
`namespace_drafts_max`). An agent's other changes of a published document
(`update_metadata`, a confirm included, `delete`, `restore`, `move`, `dedup_resolve`,
`dataset_approve`, an `ingest` job over a live document, and a `learnings.review`
promotion onto a live `learning://` document) cannot be held as drafts and answer 403
`AUTH_INSUFFICIENT`, `reason: "review_required"`:

```text
knowledge.delete refused: agent changes to published documents in docs need a person's review; only text edits can be held as drafts. Leave it and tell the user; a person can do it in the Library. Don't do it yourself another way.
```

An agent's `ingest` over a live document fails with that refusal rather than storing a
draft, though the product requirements list an ingest's publish among the writes held as
drafts: a draft holds text, not the original file, its extraction artifact and its
datasets. An upsert that sends an original file (`original_bytes_b64`) is refused the
same way, and so is a write held for review that sends `replaces: []` while the
document's `replaces` field links others, which a stored draft cannot tell from a write
that leaves the field out, or that sends `replaces` for a live
document no write numbered (revision 0), whose draft would read as a new document's. A
setting that would close the marks of such documents (as for
[protected documents](#settings-that-would-close-marks-on-protected-documents)) answers
403 `review_required` with no document named.

### Publishing or rejecting a draft

A person with writer role on the namespace decides a draft with
`knowledge.draft_decide`, over HTTP only: an agent's token and any call over MCP answer
403 `person_only`. A publish sends `approved_sha256`, the `content_sha256` of the draft
text the person read (`knowledge.get` with `draft_id`); a reject sends a `note`, which
is required. The hash covers the draft's title and text only: its change note,
description, tags and metadata publish as the draft's newest version holds them.

```json
{
  "source_uri": "doc://billing.md",
  "draft_id": "…",
  "decision": "publish",
  "approved_sha256": "9f2c…"
}
```

A publish writes the draft text as a revision of its author, with `published_by` the
person and the author's `change_note`. It clears the stale marks the draft's text
settled when the draft was made; a section the draft left as it was keeps its mark. The
document's other open drafts become `outdated`. A draft decided again answers its
decision again.

A draft's links apply in the publish's claim, as its write would have applied them: the
publish resolves its `replaces` again and checks its `derived_from`. A document it
replaces that was deleted since, in another namespace or held by one user, answers 422
`replaces_unknown` and leaves the draft open, for the person to reject it or publish it
once the document is back; one of the draft's namespace that no user holds is linked, as
a rename that deleted it first. Protection does not refuse a publish, which is a
person's act: a protected document the draft names is marked replaced. Publishing a new
document's draft creates the document; publishing a draft of the live text writes no
revision and applies its links, and its `published_revision` is the live revision it
linked.

| Case                                                              | Answer                                                 |
| ----------------------------------------------------------------- | ------------------------------------------------------ |
| A revision was published after the draft was made                 | 409 `DRAFT_OUTDATED`: reject it or ask for a new draft |
| The live revision already holds what the draft proposes           | 409 `PRECONDITION_FAILED`, `reason: "draft_live"`      |
| The draft's title or text changed since the person read it        | 409 `PRECONDITION_FAILED`, `reason: "approved_sha256"` |
| A replaced document (another namespace's or a user's) was deleted | 422 `replaces_unknown`; the draft stays open           |
| Publishing a rejected draft, or rejecting a published one         | 409 `PRECONDITION_FAILED`, `reason: "draft_decided"`   |
| A reject without a note                                           | 422, `reason: "note_required"`                         |
| A draft id not of this document (of another namespace, too)       | 404                                                    |
| A namespace you cannot write                                      | 403 `AUTH_INSUFFICIENT`, as for any write              |

A draft is kept 30 days after its decision, or after a newer revision outdated it, and
then deleted with every version.

### Reading drafts

`knowledge.get` serves `your_draft` (your newest open draft of the document from any
session, else your last decided one), `draft` with its text (`draft_id` names one, which
a writer of the namespace or its author reads, and, for a draft with
`drafted_from: "code"` on a repository's trunk, a reader of the trunk, whose answer
leaves out `draft.review` and `drafts`; `draft: "mine"` reads that open one) and, to a
writer of the namespace, `drafts`: every draft of the document from the last 30 days,
open first. A viewer gets `draft: null` and `drafts: null` otherwise, as for an unknown
id. A draft serves `replaces`, the addresses its write named to replace; `creates`,
whether publishing it creates its document (a new document's draft, which
`knowledge.get` of its address serves with `found: false`); and `drafted_from`,
`"code"` for a draft Loom's code drafter wrote (agent `loom-code-docs`), whose author is
the person who asked for it.
When the drafts cannot be read, the document is still served, the three fields are null
and the answer's `degraded` names `drafts_unread`. A copy of an assigned source that
`knowledge.get` answers as missing, because nobody verified its connection in time, serves
no drafts either: `knowledge.list`, the worklist, the weekly reminder and
`namespace.list_mine`'s review counts list or count none of its drafts.
`knowledge.list` `has_open_draft: true` keeps the documents with an open draft in the
namespaces you write, and `my_drafts: true` those you hold a draft of; either answers
the drafts in `drafts`, and neither combines with `delimiter`.

### Reviewing drafts

A draft waits where a person who can publish it looks:

- **The Library.** A row with an open draft shows **Draft waiting**, and **Has draft**
  lists only those rows, above them each new document whose first draft waits (**New
  document, draft waiting**), whose **Review** opens that draft. A document's preview
  lists its drafts of the last 30 days, outdated and decided ones included, and
  **Review** opens one. The link in an agent's answer
  (`/library?...&doc=<uri>&draft=<id>`) opens the same review, and a new document's
  review on its own.
- **The Review queue.** The **Document drafts** tab lists the namespace's open drafts by
  document, each with its author, change note, age and size change, and links to its
  review; a new document's drafts follow, marked **New document, draft waiting**, with
  the documents publishing marks replaced.
  Its count joins the queue's badge for writers. **Document drafts in collections (n)**
  lists the collections, and the other namespaces you publish in, where drafts wait,
  whatever namespace is open.
- **The worklist and the reminder.** `namespace.worklist` lists the kind `document_draft`
  (writers only, settled by `knowledge.draft_decide`; an entry holds no text), and the
  namespace's weekly reminder counts `document_drafts_pending` with the oldest one's age.
- **Stale rows and stewardship.** To a writer of the namespace, a `knowledge.list` row
  carries `open_drafts`: each open draft's author, age, change note, base revision, size
  change and `clears_marks`, the sections publishing it clears. A mark an open draft
  clears carries the line `a draft waiting for review already changes this section:
leave it`. A `namespace.worklist` `stale_section` entry carries the same
  `open_drafts`, and a `stewardship.list` document item counts them in `open_drafts`.
  Viewers get null.

The review shows the author's change note first, then the draft beside the published
revision, rendered (an image is shown as its address, never fetched), or as source with
their diff; each side's author with its kind, the revision the draft builds on and its
age; and what publishing does, from `knowledge.get` with `draft_id`, whose `draft.review`
a writer of the namespace reads:

| `draft.review` field                                                         | Shown as                                                                                                                                                      |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `replaces`                                                                   | **Publishing marks replaced**: each document by its title, or `<address>: you can't replace it, so publishing is refused`                                     |
| `derived_from`                                                               | **Publishing records it built from**: each source at the revision named and what changed since, or `A source you can't read or record: publishing is refused` |
| `ends_replaces`                                                              | **Publishing no longer marks replaced**: each document the draft's `replaces` and text leave out, which readers find again, or `A document you can't read`    |
| `ends_derived_from`                                                          | **Publishing no longer records it built from**: each source the draft's `derived_from` leaves out, at the revision recorded                                   |
| `clears_marks`                                                               | **Publishing clears**: the open marks the draft settled when it was made                                                                                      |
| `after_draft_marks`                                                          | **Opened after this draft; publishing does not address it**: they stay open after publish                                                                     |
| `outdates`                                                                   | `Publishing outdates N other open drafts (<authors>)`; none when publishing writes no revision                                                                |
| `writes_revision`                                                            | `Publishing applies its links; revision N stays live` when false: the draft holds the live text, and publishing applies its links alone                       |
| `synced_from`                                                                | the source whose next sync overwrites a published edit: fix it upstream                                                                                       |
| `live_revision`, `published_author`, `published_author_kind`, `published_at` | the published side's revision and who published it                                                                                                            |

Every character that displays as nothing (zero-width, bidirectional and tag characters,
variation selectors and fillers) in the draft, its diff and its change note is shown as
`⟨U+XXXX⟩`, and a draft that adds any says how many above **Publish**. **Publish** takes
an optional note and **Reject** a required one; an outdated draft offers only **Reject**,
and a decided one shows its decision. A publish a required regression suite holds names
the suite and leaves the draft open.

`knowledge.inspect` serves each listed revision's `change_note` and `published_by`, for
the live revision and for those published from drafts in the last 30 days.

### Reviewing drafts from a terminal

```bash
loom docs drafts                                  # the namespace's open drafts, numbered
loom docs diff --row 1                            # the change note, what publishing does, the diff
loom docs diff 3f2a9c1e --uri knowledge:docs/doc://billing.md
loom docs publish --row 1 --note "checked the new limit"
loom docs reject --row 2 --note "the limit is 5, not 50"
loom docs protect --prefix rfc/
loom docs review-policy agent_drafts --apply
```

`drafts` lists the open drafts of `--namespace`'s documents (`--mine`: your own, open
and decided), then those outdated or decided in the last 30 days, and saves the listing
for `--row`; a new document's draft reads `a new document replacing <addresses>`. `diff`
prints the same lines as the Library's review and a unified diff of the published
revision and the draft, with the same escapes and count. A draft id, whole or its first
characters, finds its document through `--uri`, which matches it against the document's
drafts of the last 30 days, else through the saved drafts or `loom docs stale`
listing: `stale` prints `draft waiting (<author>, <age>): loom docs diff <id> --uri
knowledge:<namespace>/<uri>`, then the `--org`, `--server` and `--profile` the run was
given, under a marked section whose document holds an open draft.
`publish`, `reject`, `protect`, `unprotect` and `review-policy --apply` are a person's
acts: each needs a terminal and asks before it sends anything; under `--json` it prints
the answer of what it sent, and every other line on standard error. A decision, a
document's protection and a collection's rules record the client `cli`; a namespace's
rules go through `namespace.register`, which takes no client and records `http`.
`publish` approves the `content_sha256` of the draft text it printed. `protect` and
`review-policy` print what review does not stop and name the child collections that lack
the rule; on a prefix or a policy they refuse a namespace or collection that is not
registered. The commands exit 0 when done, also when `drafts` lists none, 1 when the
person answered no, and 2 without a terminal, on a refusal, or against a server that does
not apply a field they send.

### The change note

Every text write takes `change_note`: what it changes and why, up to 500 characters. It
is kept on the revision, or on the draft, and shown to reviewers. `knowledge.get` serves
the live revision's `change_note` and `published_by` (the person who published it from
a draft, `""` for a direct write); a later revision starts with neither.

## Rules of a collection

A collection takes the same rules as a namespace: protected prefixes, Agent drafts,
automatic anchors and a default repository. A person who administers it sets them with
`collection.document_rules_set`, over HTTP only, as protection: an agent's token and any
call over MCP answer 403 `person_only`
(`Only a person can change a collection's document rules. Tell the user.`).

```json
{
  "namespace": "col-architecture-1a2b",
  "document_review": "agent_drafts",
  "protected_prefixes": ["rfc/"]
}
```

A field left out or null keeps its stored value, and a call that sets none answers 422.
The answer carries the stored `rules` and `children_without`.

- **One collection.** The rules cover the collection alone, not the collections inside
  it. `children_without` names those, at any depth, that the caller reaches and that
  lack a rule the call set (at most 100): a prefix or Agent drafts they do not hold,
  or another automatic-anchors switch or repository. A collection that holds more than
  the call set is not named. The dashboard's **Apply to child collections** adds the
  collection's prefixes and Agent drafts to each one the person administers, and
  removes nothing they hold.
- **Copied on create.** A collection created inside one that has rules starts with a
  copy of them.
- **No weekly reminder.** The weekly reminder covers namespaces, not collections. A
  collection's open drafts and open marks are counted for the people who can publish in
  it: `namespace.list_mine` with `include_review_counts: true` answers
  `open_document_drafts` and `open_marks` on those rows, and null on the others.

`collection.list` serves each collection's `document_rules`: null for one that holds
none, and on every row when the rules could not be read, which `degraded` then names
`document_rules_unread`.

## Related

- [Code anchors](./knowledge.md#code-anchors): declaring anchors and what a write answers.
- [Markdown files as documents](./code-index/repositories.md#markdown-files-as-documents).
- [Unified search](./unified-search.md#loom_search): the knowledge section of `loom_search`.
- [Living documents architecture](../architecture/living-documents.md#reads-notes-ranking-and-privacy):
  the reads, the redaction point and the review of write routes.
- [Built from, architecture](../architecture/living-documents.md#built-from): the edge
  tables, the write effects and the links pass.
- [The document check, architecture](../architecture/living-documents.md#the-document-check):
  what each rule reads, paging and flag precision.
