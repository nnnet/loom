# Living documents

A memory that names code holds links to that code, called anchors, and the
`memory_code_links` worker follows each anchor as the code changes on trunk
([memories linked to code](../concepts/memory.md#memories-linked-to-code)). A document's
anchors are followed by the `code_doc_anchors` worker with the same engine: each table of
anchors is a subject the engine reads and writes through. This page explains how the code
plane follows anchors, and [marks](#marks-episodes-states-and-the-fetch-unit) how a
section whose code changed is marked until someone handles it.

A knowledge document is written by people, agents, document sources, ingests and Loom's
own workers, often at once. [Concurrent writes](#concurrent-writes) describes how those
writes are kept in order, how a write stores only over the revision its writer read, and
how each one says what it did. [Browsing documents](#browsing-documents) describes how a
reader lists documents as folders, reads a range of a document's lines and greps them. A
document's original can also hide text from its reader; [hidden text](#hidden-text)
describes how the extractor marks it. [Sections and section keys](#sections-and-section-keys)
and [anchors](#anchors-channels-forms-repository-scope) describe how a write records the
document's sections and the code its text says it describes, and [properties](#properties)
how its frontmatter's values are served and filtered.
[The stale list](#the-stale-list-and-check-state) describes how a reader lists the
marked documents with each repository's check state. [The document check](#the-document-check)
describes how `knowledge.inspect` finds broken anchors and links from what writes stored.

| Term         | Meaning                                                                                                                                  |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Document     | One `loom.documents` source, addressed by `(org, namespace, source_uri)`.                                                                |
| Head         | The source's newest `loom.documents` row, a deleted one included; it is live when it is not deleted.                                     |
| Claim        | The deployment-wide lease on one source, which every write of the source holds from its read of the head to its last insert.             |
| Guard        | A write's `expected_revision`: `0` stores only when no document is live, `N` only when the live revision is `N`.                         |
| Outcome      | What one write did: `published`, `unchanged`, `conflict`, `deleted` or `updated`; a `knowledge.bulk_add` entry may also be `refused`.    |
| Folder       | The documents whose `source_uri` starts with a prefix; `knowledge.list` with `delimiter` lists one.                                      |
| Line         | One part of a document's text split at each line feed (`doc_lines.split_lines`), counted from 1.                                         |
| Section key  | A section's identity inside its document, kept across a heading rename, a move and a level change.                                       |
| Parse record | The document's `loom.document_parses` row: its sections, repository scope, properties and anchor warnings, for one revision of its text. |
| Anchor       | One declaration of the code a section describes, stored as `loom.document_anchors` rows.                                                 |
| Property     | A scalar value of the document's frontmatter, served by key as text and filtered on exactly.                                             |
| Mark         | One episode of a section that may be stale: it opens when code its anchors name changes and closes when that is handled.                 |
| Part         | One anchor's change inside a mark, with its state (`moved`, `changed`, `unresolved`, `missing`, `returned`).                             |
| Check state  | Whether the anchor worker has followed a repository's trunk to its indexed head: `checked`, `behind`, `failing`, and so on.              |

## Sections and section keys

`server/knowledge/domain/section_split.py` splits a text on its headings as the chunker
does (ATX, setext and HTML `<hN>`), with fenced code, HTML blocks and a YAML frontmatter
opaque. A frontmatter is never a heading: its closing `---` would otherwise underline its
last line as a setext heading, so the text above a document's first heading, frontmatter
included, is its preamble, and its chunks carry no section path. The module uses the
standard library only and stays valid Python 3.11, so it can be copied to run outside
the server; `tests/fixtures/doc_sections/` pins its answers.

Each section gets three hashes. The body hash reads the section's own text with marker
lines dropped, NFC-normalized and every run of whitespace one space, so a re-wrap
changes nothing. A heading whose own body is empty (a parent of subsections) takes the
subtree hash of everything below it instead. The token hash reads the word tokens alone,
so a formatting-only edit keeps it.

`sections.keyed` gives each section of a new revision a key, carried from the previous
parse record in this order:

1. A heading with an explicit `{#id}` takes the key of the previous section with that id,
   wherever it moved.
2. A heading at the same path and ordinal takes that section's key, unless its body
   moved to another heading, which then takes it: a renamed heading whose old name a new
   heading took, or two swapped headings, keep each body's key.
3. A section whose body hash exactly one previous section had takes its key, at any
   depth: a promotion, a demotion, a removed title that re-nests every section. The
   empty body's hash never carries.
4. When the caller has the exact text the record was parsed from, a renamed or
   re-levelled heading with an edited body takes the key of the previous section whose
   words are the most alike (Jaccard at least 0.6, each the other's best, depths at most
   one apart), within 64 unmatched sections and 8,000 words on each side.
5. Any other section gets a key from its path and ordinal, with `~2`, `~3` when taken.

The preamble's key is `^`, the document level's `''`. A section's address is how a
person names it: its title when no other heading has it, else its heading path, with
` [n]` for the n-th of same-named siblings.

## Anchors: channels, forms, repository scope

An anchor is declared through a channel: the frontmatter (`paths`, `globs`, `applyTo`,
`fileMatchPattern`, `covers`; the document level) or an inline `<!-- loom:covers … -->`
marker (the section it sits in). Its forms are a symbol (`#Name`, `path#Name`), a file
and a glob, read by `server/knowledge/domain/anchor_grammar.py`; what it cannot read
becomes a warning, never a refusal. An anchor's key hashes its section key, channel and
text, so the same declaration in the same section is the same anchor across revisions.
A `<!-- loom:… -->` line other than `loom:covers` draws `bad_syntax`, except the markers
Loom writes into an instruction file (the learned section's start, a setup block's ends,
a memory's marker) and into a pull request description (its Loom decisions block's start
and end markers, `<!-- loom:decisions-start … -->` and `<!-- loom:decisions-end`). The
repository documents mirror reads `AGENTS.md` and `CLAUDE.md`, and the writer cannot drop
the instruction markers without breaking the instruction sync.

The repository scope is the first level that applies: the trunk the document's
namespace is, then its `repo:` tags, then its `loom-repo:` value, then its namespace's
default repository (`document_repo` in `loom.document_rules`, level `default`). A
well-formed `loom-repo:` value keeps the frontmatter level even when no repository
resolves from it, so its anchors are stored refused (`resolvable = 0`,
`repository_unknown`) and the writer's warning is the one an unreadable repository draws.
A default the namespace's administrator set resolves for a write without a principal as
well (`anchoring.worker_reads`), since the administrator chose it for every document
there. A document source's `repo` setting tags its copies `repo:<id>`; a changed setting
retags the live copies over the next sync turns (`source_retag`), their text untouched,
and a retag left unfinished is taken up by the next turn whatever the setting says by
then.

### Automatic anchors and where they are turned off

In a document with a repository scope, each name a section writes as code is an
automatic anchor candidate (`channel = automatic`): the first 64 per section go to
resolution and the first 16 that resolve to one definition are kept, a file anchor of the
section or the document naming the file breaking a tie. A name no definition names, while
the index trails the fetched tip or when the name is qualified, is stored `pending` in a
slot left of the 16 and resolved by the follow leg once the index has it; a name several
definitions match gets no row. An automatic pending name expires after
`memory_code_links_pending_days`. A writer who
cannot read a repository gets no automatic row in it. A file anchor's `cited_names` leaves
out the names its section anchors as symbols, explicitly or automatically, and it tracks
them only while automatic anchors are on. A document keeps at most 4,000 rows; past that,
per-section rows of document-level files go first, then automatic rows of the last
sections, and the record says `limit_exceeded` until a parse that finds every section
again leaves none out.

Automatic anchors are on only when every level allows them, checked from the widest
(`anchor_grammar.auto_policy`): a scope repository's `auto_anchors` switch and its
`auto_anchor_exclude` globs (matched against a repository file's path, else the
document's address; the default list holds changelogs, release notes and decision
records), the namespace's `document_auto_anchors`, the document's own switch
(`update_metadata.auto_anchors`, stored as `documents.auto_anchors_off`, carried by every
later text write and sync as a sticky column), its `loom-auto-anchors:` frontmatter, and
a `<!-- loom:auto-anchors off -->` marker, which turns off the section it sits in (the
whole document above the first heading). Explicit anchors hold at every level.

What decides a parse beside the text is the record's `rules_digest`
(`AnchorRules.digest()`: the default repository, the namespace switch and the indexed
scope repositories' switches and exclusions) and its `inputs_sha256` (the `repo:` tags
and the document's switch). A setter stores the switch with who set it and asks the
reconcile leg to re-parse the documents it covers first (a focus item for the namespace
or the repository's scope). The re-parse removes automatic rows and closes their parts
with `auto_anchors_off` in the name of that setter; a file anchor that stops tracking
closes its part with the same cause and keeps its follow state. A switch is not a new
declaration: the names a section's file anchor tracks are found again in its own
repository where the writer reads it, and where they do not (the reconcile leg reads only
what a worker's write may), the anchor stops tracking if the switch turned automatic
anchors off and is otherwise kept as it is, as are the automatic rows in that repository.
A record parsed before automatic anchors (parse version 1) is parsed again in every
section. A repository's `body_marks` option is not in the digest: it decides only the
stored `demotes` and `sorts_last` flags of open marks, which every mark write reads
(`mark_writes.body_marks_of`, reused for 60 s) and the follow leg rewrites under the
documents' claims (`body_marks_refresh`, a page of 10,000 documents at a time) once a
changed option is three minutes old, so no write still serving the old one from its cache
comes after the rewrite.

The record's `auto_anchors` says the automatic anchors were found: they are on and the
writer read an index of the scope, or the previous record found them in the same scope (a
writer who reads none cannot tell). Until a record says so, the next parse whose writer
reads an index finds every section again, and what that changes in the derived rows and
the file anchors' tracking where the text and the scope stand closes no part and raises no
mark; a declaration the write removed or resolved again keeps its cause. The same holds
after a record of parse version 1 or one written with automatic anchors off. Before a
repository's first index no automatic anchor of the documents it scopes exists; the index
changes their rules digest, and the reconcile leg finds them, or, where it reads no scope
repository (a `loom-repo:` key, a person's `repo:` tag), the next text write of a reader
does. A scope repository indexed after another one is searched for automatic anchors only
in the sections that change from then on.

The outline serves `automatic` (whether automatic anchors are on under the rules now,
the first level that turned them off and the sections a marker in the current text turns
off) only to a caller who reads every repository of the scope; anyone else is answered
as for a scope with no repository. They are served no automatic anchor or per-section row
of a repository they cannot read, and no `limit_exceeded` warning of the automatic bound
or the row bound, which only those rows meet; a list row's `anchor_warnings` count leaves
those warnings out for them too. A file anchor that follows no names reads
`coverage_only = auto_off` for that caller, and for a reader where `automatic` says they
are off or a marker turns off its section; elsewhere a reader sees `file_no_names`.

### Resolution

Resolution reads the code index of the scope repositories the writer reads
(`code_readers.CodeReaders`; on a deployment without authentication every caller reads
every repository, and a worker's write reads its own trunk and, for a source's copy, its
tagged repositories). A symbol resolves to its one definition, `path#Name` only in that
file; none is `not_found`, several `ambiguous`. A file or glob that matches no live file
is `missing`. An anchor of any form that more than one scope repository holds is
`ambiguous` and placed in none (`repo_id` empty), with the warning detail
`ambiguous_repositories`. Before a repository's first index its anchors are
`not_indexed`. The record's rules digest (`AnchorRules`) covers the scope repositories
that are indexed, so the next write after that index, even one of the same text,
resolves every anchor that never resolved (`anchor_plan.to_resolve`), as a text write
does. Rows are anchored at the fetched tip the index pass published
(`repo_scope.AnchorTarget.tip`), else at the indexed head.

When the scope names a repository the writer cannot read, an anchor found in none of
the repositories they read is stored refused in the first such repository (in none when
no such one is configured), since it may be there, rather than `not_found` or `missing`
in one they read. A row another writer resolved in that repository is kept as it is,
whatever the writer changes in its section: they cannot see whether it still holds.

A row is placed in its repository's code namespace at `(path, qualified_name)`: a
resolved symbol at its definition, an unresolved one at `(path, '*')`, a file at its
path, and a glob at its literal directory prefix under a class key (`#subtree:`,
`#ext:.ts`, `#basename:Makefile`, `#regex:`, `#all:`). `anchor_globs.buckets(path)`
lists the points a glob covering a path can sit at, so only `#regex:` rows need their
RE2 tested.

### Plan and keep rule

`anchoring.plan_revision` reads the previous record and the stored rows, parses,
resolves what needs it and merges (`anchor_plan.plan`). A declaration in a section whose
text hash did not change keeps its row untouched, whoever writes, unless resolution now
decides something else about it; a renamed heading versions only the row's section path.
A changed section's rows are anchored again at the head, a definition that moved
tombstones its old place, and a removed declaration or section tombstones its rows with
the cause; a per-section row of a document-level file anchor goes with that anchor's
declaration. A section whose explicit declarations or `auto-anchors off` marker changed
is found again too, since its text hash reads neither: the previous markers are read
from the text the record was parsed from (the new text when it is the same, else the
revision the write replaced), and a write that has neither finds every section again.
Where a found-again section's text and the scope stand, its rows followed once keep their
place, follow state and marks, which are the follow leg's: an automatic anchor stays while
the section names it, and a file anchor takes only the names it tracks now, with its
baseline owed again so the follow leg fingerprints those names' lines at its anchored
commit. There only automatic anchors turned off close a part.
A followed symbol the changed section still cites whose definition is gone, or now
ambiguous, keeps its place and its follow state and is checked at its own repository's
commit: `missing`, or `unresolved` when ambiguous. An automatic anchor followed once
whose changed section still names it, while no one definition matches any more, is
judged in its own repository the same way (`ambiguous` when several definitions there
match). A writer who cannot read that repository keeps an automatic anchor there as it is
while its section still names it, and a per-section row of a document-level file while
that declaration stands, as they keep a declaration there: they cannot see whether it
still holds. Every new version lands past the one read, tombstones included, and carries
the actor of the write or delete that wrote it.

A metadata-only write in an unchanged scope plans nothing: when the record is current
for the title and text (`content_sha256` hashes both) and holds the same parse version,
`repo:` tags, scope and indexed repositories, and no refused repository is now readable
by the writer, the write inserts no row and answers the record's warnings.

The record stores the warnings its live rows draw, whoever resolved them. A writer who
does not read every repository of the scope is answered the warnings an unknown
repository would draw, on the fast path too, where the write then parses the text and
reads the rows but still inserts nothing: a row in a repository they cannot read draws
no warning, and, when the document has anchors, each reference to a repository they do
not read draws one `repository_unknown`, alike for an unknown and an unreadable one, so
a mistyped tag beside a good one is told. A reader's commits never reach them through a
kept row or a current record. With several repositories, a writer who reads some is
answered the warnings of the rows in those, and of the rows this write resolved and
placed in no repository (an anchor more than one of their repositories holds); a row in
no repository that a reader of more repositories resolved draws them no warning.

### When it runs

Every route that publishes or deletes a document calls `document_effects.after_publish`
or `after_delete` inside its claim, right after its insert (a route's list:
`tests/unit/test_document_effects_wiring.py`). A route of many documents hands them over
at once: they are planned eight at a time and inserted in waves of 100, one insert per
table a wave, in four steps: mark episodes, then open marks, then anchors beside the
repository's `doc_anchors_written` stamp, then parse records beside the mark events. The
record comes after the anchors since it names the revision its anchors were written
for; an open mark comes after its episode, so a reader never finds an open mark whose
history is missing. A failure is logged and counted
(`loom.knowledge.anchoring{outcome}`), the write stands and answers no warnings, and the
next write parses again; a nested claim is raised.

`knowledge.outline` reads the record and the live rows of the repositories it names, and
serves code details (repository, path, name, lines, commits) only to a caller who reads
the repository's trunk code namespace (`anchor_views`). Anchors are served in the text
order of their sections, then by channel and declaration, never in the store's key
order, which would differ between an unreadable repository and none. Erasure deletes a
namespace's rows with it, and a user's rows by whole key, so FINAL never serves an older
version of a key whose newest one was the user's.

## Properties

Every top-level key of a document's YAML frontmatter other than the anchor keys, the link
keys (`replaces`, `supersedes`) and the `loom-repo`, `loom-auto-anchors` and `loom-check`
switches is a property: its scalar value as text, keyed as written, at most 32 keys of 64
characters with values of up to 256 (`frontmatter.read_frontmatter`). A list, a mapping,
a null and anything past a bound is left out and named in the write's
`properties_skipped`; nothing about properties refuses a write or edits its text.

`knowledge.get` reads the properties from the text it returns. A `knowledge.list` row and
the `property_equals` filter read them from the parse record, and only from a record
that is current for the live document, by one rule: the record's `content_sha256` equals
the document's, or, for a document stored without a hash, its `doc_version` equals the
document's version (`document_parses.is_current`, and `current_semi_join` as its SQL
form). Text identity, not the version: a metadata-only write moves the document's version
but leaves its text and hash, so the record stays current (most such writes write none),
and the document keeps its properties and stays in the filter. A document whose text no
record holds yet lists `properties: null` and matches no filter.

`property_equals` (up to 4 pairs) is a semi-join over `loom.documents`
(`documents.property_equals_sql`), inside the list's statement by time and inside a
stale list's document term: the `(namespace, source_uri, content_sha256)` keys of the
listed namespaces' current records that hold every pair (`mapContains` first, so a key
the record lacks never matches). It reads the records' key ranges and their
`content_sha256`, `doc_version` and `properties` columns, never a document's text. A
source's mirrored copies are kept by their own records, read in the selection's batches
(`source_listing`). It selects rather than lists a folder, so it does not combine with
`delimiter` (`list_filters.DELIMITER_EXCLUSIVE`). The properties and anchor warning counts
of a page's rows, by time or in a folder, are one point read of the page's records
(`document_parses.page_parses`), and a row's `properties` ride whatever its `fields` name,
as its `anchor_warnings` do, so a reader never names a field an older build would refuse.

## Following code

One engine, `server/code/app/anchor_follow.py`, decides how anchored code moved, changed
or went between the commit an anchor was last checked at and a repository's indexed head:
a rename in its file, a move to another file, an edit, a removal. The states it gives an
anchor, and when, are those
[memories linked to code](../concepts/memory.md#memories-linked-to-code) lists. The engine
reads no anchor table and no setting: it reads and writes anchors through a subject, and
it reads the repository through the `RepoReads` the subject's pass makes.

### The subject

A subject is an `AnchorSubject`: one table of anchors, whose rows carry the follow
columns of `FollowRow` (`server/code/domain/anchor_rows.py`) with these names and types.
The engine asks it for:

- the rows to recheck: every row of a code namespace, the rows on some paths, the rows
  last checked at some commits, the rows lost for some days, and a page of the rows no
  pass has covered;
- what each file anchor reads at the head (`FileRead`): the fingerprint of the lines
  that hold a name its subject cites, and the definitions that replace it;
- the moves still current: a move of a row its writer replaced since the engine read it
  is dropped;
- the writes: one new version per moved row, and the rows found unchanged written
  covered.

A subject keeps its own version arithmetic and decides what a move writes beyond the
follow columns. `anchor_follow.former_of`, `baseline_moved`, `checked_at` and `anchored`
compute the follow columns of a moved row the same way for every subject.

Memories' code links are the subject `code_link_recheck.MEMORY_LINKS` over
`loom.memory_code_links`. `LinkRow` adds the memory's columns to `FollowRow`. Documents'
anchors are the subject `anchor_subject.DocumentAnchors` over `loom.document_anchors`,
one per repository pass; it writes a move's marks before its anchor rows.

### Passes and cursors

A pass calls the engine once per repository, under that repository's lease:

- `follow_to` follows the anchors from the checked head to the indexed head and records
  the new checked head. A pass a deadline cut at another head is finished there first,
  so every head is followed in turn; one whose head a history rewrite took restarts in
  full, as after a force-push.
- `retry_unparsed` rechecks the anchors on paths whose file did not parse, each from
  the commit it was last checked at.
- `catch_up` covers the anchors an older build inserted, `batch` of them a call, in key
  order.

Each subject names the `loom.code_index_state` namespace of its cursors and the state key
of its checked head, so two subjects never share a cursor:

- `recheck/{org}/{code namespace}`: the head being followed and the last path done,
  written every 50 paths, so a cut pass resumes;
- `unparsed/{org}/{code namespace}`: the paths owed a recheck;
- `seen/{org}/{code namespace}`: where the catch-up resumes;
- the checked head, in the code namespace's own state row under the subject's mark.

Memories' links keep their cursors under the namespace `memory_code_links` and their
checked head under `memory_links_checked`; documents' anchors under `code_doc_anchors`
and `doc_anchors_checked`.

### Repository reads

`RepoReads` (`server/code/app/anchor_reads.py`) makes each git read of a pass once:
files parsed at a commit, ranges, ancestry, the files a range touched, and the
successors a search found. A pass makes its own, so no cache crosses passes or
subjects. The cache of the commit at which a name left its file is shared: it holds
facts of the repository's history alone.

Its mirror searches are bounded by the subject's `MirrorLimits`: how many files a range
may change for the mirror to be searched, and how many files may name a lost name for
the mirror's answer to be used. Memories' links read
`LOOM_MEMORY_CODE_LINKS_MIRROR_CHANGED_FILES` and
`LOOM_MEMORY_CODE_LINKS_MIRROR_NAMING_FILES` when their pass starts. The log lines of
`RepoReads` start with its subject's label (`memory links`).

## Marks: episodes, states and the fetch unit

A mark says that a section may describe code that has since changed. Each section has at
most one open mark per cause (`code` for a change to the code its anchors name; `source`
for a change to the source it was copied from; `decision`, at the document level, for a
change to a decision the document rests on), held in `loom.document_open_marks`. Each
opening starts an episode, a row of `loom.document_marks` keyed by a `mark_id` derived
from the change that opened it (`marks.episode_id`), so a crash retry that reads the same
rows writes the same episode and a later opening of the same section gets a new one.
`loom.document_mark_events` holds one row per repository an episode opened or closed in,
and one per part closed, kept 400 days.

A mark holds one part per anchor whose code changed, with the part's state:

- `moved`: the code moved to another place; the anchor follows it.
- `changed`: the code's body or signature changed (`change_kind`). A change to whitespace,
  comments or a docstring only, or to a member of a class the anchor names that the
  section does not cite, opens no part (`declaration.py`'s doc-blind and own prints).
- `unresolved`: the name resolves to nothing at the head.
- `missing`: the file or definition went away.
- `returned`: the code came back to the text the section was written against before the
  part closed; the part stays open and records when (`returned_at`).

A part closes when the document is fixed: its section's text changes (`text_changed`; a
change of whitespace or markup only sets `format_only`), its anchor declaration changes
(`anchor_changed`), the section or the document is removed (`section_removed`,
`document_deleted`), or the document moves (`moved`). A renamed or relocated section keeps
its mark: its parts are re-keyed with its anchors. The mark closes when its last part
does. Each close records who wrote the change, the commit that last changed a repository
document's file and its author, and the client channel
([clearing and history](#clearing-and-history)).

A move carries the open marks and the anchors to where the document went. A restore less
than six days after its delete brings back what the delete closed and tombstoned; a later
one parses the text again, since the tombstone purge, which pages each table on its own,
may have taken part of it. A page's source mark opens again after any restore, since the
purge takes no episode (`anchoring.revive`).

Marks are user state, not derived state: a re-parse of unchanged text closes no part and
opens none, so a rebuild cannot recreate them. A backup and a cell move carry the three
tables with the documents. A user erasure deletes every key that holds a row of the user,
but a mark of another writer's document keeps the user's name where it records them as
its writer or closer (`actor`, `closed_by`, a part's `by`): a non-author whose write
reached it, or the setter of a namespace or repository switch whose `auto_anchors_off`
closes did.

**The fetch unit.** A commit that changes code and the document describing it lands in
one fetch. If the follow ran before the mirror wrote the document, it would mark a
section the same fetch fixed. The worker's gate (`anchor_check.gate`) lets a trunk follow
to its indexed head only once the repository documents leg has written that head or a
later commit, or when the repository's documents are off. A gate blocked for 600 seconds
opens anyway (`gate: forced` in the pass detail), so a stuck mirror delays marks, never
stops them. Rows a write anchored at a fetched tip the index has not reached ("ahead"
rows) wait for the index; rows whose baseline print is still owed wait for the baselines
step.

**Check state.** A reader is told, per repository, whether its marks are current
(`check_state.check_states`, cached a minute): `not_checked` (worker off, repository not
indexed, unknown, or `no_mirror` on this replica), `failing` (two failed passes in a
row), `backfilling` (the org's first reconcile cycle has not finished), `behind` (the
checked commit trailed the indexed head for over 30 minutes) or `checked`. A section in
a repository that is not checked reads `unknown`, never `fresh`.

## The anchor worker

Two registry rows run one module, `server/knowledge/workers/doc_anchors.py`, so a
reconcile backlog never delays the follow:

- **`code_doc_anchors`**, the follow leg (`anchor_pass.follow_all`): each trunk with work,
  oldest lag first, `LOOM_CODE_DOC_ANCHORS_FOLLOW_CONCURRENCY` at a time, under the
  repository's lease, until 0.9 of `LOOM_CODE_DOC_ANCHORS_MAX_PASS_SECONDS`. A trunk has
  work when its indexed head moved, a write stamped it since its last pass, its last scan
  is more than an hour old while it holds anchors, a busy document waits on its retry
  cursor, its daily sweep of names that never resolved is due, or a slice left a backlog.
  The follow runs first, then the owed baselines and the catch-up of rows no pass has
  covered, then globs, then the sweep: a name the index now resolves is anchored at the
  pass's head (a container with the names its section cites) and raises nothing, and an
  automatic one pending longer than `LOOM_MEMORY_CODE_LINKS_PENDING_DAYS` is dropped. A
  repository with no mirror on this replica is skipped and says so.
- **`code_doc_anchors_reconcile`**, the reconcile leg (`anchor_reconcile.reconcile`), with
  a budget of 300 seconds: turns that each serve every org one page, from
  `reconcile/{org}`, of up to `LOOM_CODE_DOC_ANCHORS_RECONCILE_BATCH` documents in
  `(namespace, source_uri)` order, until the org's cycle ends or the budget does. A
  document whose parse record is missing, not current for its text, of an older parse
  version, under other rules or inputs, or scoped by a `loom-repo:` name that resolves
  now, is parsed again; a deleted document whose record is live has its record and marks
  closed. An org rests `LOOM_CODE_DOC_ANCHORS_RECONCILE_CYCLE_SECONDS` after a cycle that
  re-parsed nothing; a probe of the documents written since its watermark runs every ten
  minutes while it rests. The watermark starts two minutes before the cycle that ended
  started, since that cycle read every document written earlier. A first cycle pages the
  org's trunk code namespaces first. This is the upgrade backfill, the catch-up of writes
  no effects followed (a previous build's, or one a crash cut), and the effect of a rules
  change. An erasure and the Postgres delivery worker ask for documents to be parsed early
  through focus items (`anchor_reconcile.focus`). A setter asks for its namespace's or
  repository's documents, a page per turn read with sequential consistency, since a
  replica that has the item may not yet have the rules stored before it. An item of a
  kind the build does not know is left for the build that wrote it.

One worker process runs both legs for the whole deployment: raise
`LOOM_CODE_DOC_ANCHORS_FOLLOW_CONCURRENCY` when `loom workers status` shows repositories
trailing for lack of time, up to the CPU one process has for parsing changed files. With
`LOOM_CODE_DOC_ANCHORS_ENABLED` off neither leg runs, and a document write still closes
and opens the marks it causes.

Every write of either leg goes through `mark_writes.for_each_claimed_wave` or
`claimed_wave`: it claims each wave's documents (at most 50 for the follow, and at most
100 and 32 MiB of text for the reconcile) and writes inside the claim, in the order a
write uses. A document busy under another writer's claim goes to the repository's
`retry/` cursor and waits for the next pass, which takes it off only once its recheck has
finished. A re-parse of unchanged text is quiet: it writes only rows whose content
differs and raises no mark.

Each repository's last pass is its `doc_anchors_pass` state row (`at`, `outcome`, `gate`,
`error`, `head`, `checked`, `behind_since`, the counts of what it rechecked, raised,
returned and baselined, `baselined_at_head`, `anchored` and `backlog`;
`server/knowledge/domain/anchor_check.py` `PassDetail`), written only when a field other
than `at` changed. A baseline is taken at the commit the anchor was written at; when a
history rewrite took that commit from the mirror, it is taken at the pass's head and
counted in `baselined_at_head`, so a change made between the write and the rewrite marks
nothing. `loom workers status` shows the detail per repository;
`anchor_lag.refresh` turns it into the `document_anchors_behind` health problem and the
`loom.knowledge.anchor_repos_behind`, `anchor_repos_failing` and
`anchor_mark_lag_p95_seconds` gauges. `knowledge_retired_purge` deletes, a page at a time
from a cursor per org and table, every version of a parse record, anchor or open mark
whose newest version is a tombstone older than seven days
(`server/knowledge/store/document_purge.py`).

No step of either leg calls a model.

## Concurrent writes

### The claim

The claim on a source is one key, `knowledge-source:{org}:{namespace}:{source_uri}`, of the
KeeperMap table `loom._migration_lock`, or a row of `loom.leases` under the Postgres
authority (`server/core/leases.py`): of two takes of a name one lands, so one Loom process
holds it at a time. `server/knowledge/app/source_claims.py`
takes it for every route that writes the source's document rows: `knowledge.add`,
`knowledge.upsert`, `knowledge.bulk_add`, `knowledge.update_metadata`,
`knowledge.delete`, `knowledge.bulk_delete`, `knowledge.dedup_resolve`, an ingest's
publish, `knowledge.restore`, `knowledge.move`, a dataset approval, a source worker's
row-only rewrite of a copy and a mirror's rewrite of its documents' permission lists.
The Postgres delivery worker takes none: it publishes rows a claim holder committed.

A text write runs in two parts (`server/knowledge/app/writes.py`):

1. **Before the claim** (`prepare_text`): it reads the head, plans the write over it (the
   revision it numbers, the author its rows record, whether the source's locks on a
   sync's tags and metadata let it), answers a guarded write this read settles
   (`unchanged` or `conflict`, [the guard](#the-guard)), checks the row is storable and
   admitted by the required regression suites, refuses a source past the org's documents
   limit, stores the original's new bytes, and chunks and embeds the text. Nothing it
   plans here is final: it refuses and settles early, and spends the slow steps outside
   the claim.
2. **Under the claim** (`commit_text`): it reads the head again with sequential
   consistency (`heads_under_claim`: one read of every source's version, without its
   text, and the whole row only for a source whose version moved), plans again over a
   head that moved, then inserts the chunk rows and the document row, stamped with a
   version past the head and the revision one past it.

`knowledge.bulk_add` does the same for its entries (`_store_bulk_under_claim`): one
claim hold over every source it writes, one insert of every chunk and one of every row.
Entries settled before the claim (unchanged, conflicting) and entries a suite holds take
no claim. A delete and a duplicate resolution read and write under the claim; a metadata
edit reads the document before it, to ask the suites about a changed title, and again
under it.

The claims of several sources are one hold (`leases.holding_all`): the names are taken
in sorted order, in waves of up to 100 keys, each wave in one strict insert. A wave
another holder keeps is tried again while the waves already taken stay held; every taker
goes in the same order, so two never wait on each other. A wave with a stale key is taken
key by key, which takes the stale key over.

A busy claim is polled from 20 ms, each pause half as long again up to 250 ms, each drawn
from the upper half of its length, so writers that started together do not poll in step.
After 10 seconds the write stores nothing and answers 503 `OVERLOADED` with
`reason: "source_busy"` and `retry_after_s: 2`. A lease store that does not answer
refuses the write (503 `BACKEND_UNAVAILABLE`): no write goes on unclaimed.

A claim's key lives 60 seconds, and is never renewed. The block it covers must end 24
seconds after the first take was sent, each statement within 9; every insert in it is a
synchronous, fenced insert, and one whose answer was lost keeps the key until it can no
longer land. A block past its bound answers 503 `BACKEND_UNAVAILABLE`; its row may still
land, and a repeat finds it.

A claim is not re-entrant: a task that asks again for a claim it holds, or one the task
that started it holds, raises `ClaimNested` (500), since it would wait for itself. So the
retirement of a deleted source's leftover chunks runs under the delete's claim and takes
none, and `knowledge.update_metadata` with `reindex` releases its claim before the
re-index, an upsert, takes its own.

### Why every write claims it

A write decides from the head it reads: the revision it numbers, the version its rows
carry, the author they record and the original they keep. Two writes of one source hold
the claim one after the other. Each reads the head under it with sequential consistency,
so it sees every row an earlier holder inserted, and stamps its version past that head.
So no write of the source lands between another's read and its insert, the later write
is the live one, and no two writes number the same revision. Under the ClickHouse
authority nothing else gives that: `ReplacingMergeTree` keeps the higher version of two
racing rows, whatever each writer read. Under the Postgres authority the commit's
compare-and-set on the head already refuses the second of two racing writes
([storage authority](storage-authority.md#knowledge-documents)); the claim makes that
refusal one only a writer without the claim can cause, and orders what a write does
after its row.

A claim for some writes only would not do: one writer that takes none can land between
another's read and its insert. A lock per namespace would serialize documents that have
nothing to do with each other.

### The guard

A write with `expected_revision` stores only over the live revision it names
(`server/knowledge/domain/write_outcome.py`). Every write checks in one order, under the
claim, on the head read there:

1. **The source's locks**: a writer that may not change a sync-written document's
   `source:*` tags or `source_*` metadata is refused (422), before anything about the live
   document is answered.
2. **Unchanged**: a guarded write whose title, text, description, tags, metadata and
   original equal the live document's, compared as strings and never by the content hash
   (which folds whitespace and compatibility characters), stores nothing and answers
   `unchanged` with the live revision, whatever revision it names. So the repeat of a
   guarded write whose answer was lost gets the revision it stored. An unguarded write
   that sends the same text is stored again: a reindex, a rechunk and a new embedding send
   it on purpose. For `knowledge.update_metadata`, an edit that changes nothing and asks
   no `reindex`; with `replace`, a `knowledge.bulk_add` entry the live document holds,
   whose live chunks are that version's alone; an unguarded entry compares only the
   fields an entry can send, whatever original the document keeps.
3. **Conflict**: a guarded write whose revision is not live (or, for `0`, that finds a
   live document) stores nothing and answers `conflict` with `current`, the live
   revision's number, content hash, writer and write time, and for `knowledge.add` and
   `knowledge.upsert` a `note` for the agent (`server/knowledge/domain/mark_notes.py`
   words every such sentence). `knowledge.delete` checks only the conflict, and only on a
   live document: with nothing live it does what an unguarded delete does. No guard
   names a live document no write numbered (revision 0, a row older than revision
   numbers), since `0` means create only: its note says to write it once without the
   field, and that text write numbers it.
4. **Store**.

A text write runs the same checks once before it embeds, on a read with sequential
consistency, and answers from there when they settle it, without an embedding call or a
claim; under the claim it runs them again only when the head moved since. An unguarded
write reads before the claim without sequential consistency: that read decides nothing.

Of any number of guarded text writes that name revision `N`, the first to hold the claim
reads `N`, stores `N + 1` and releases; every later one reads `N + 1` under the claim and
answers `conflict`. A metadata edit keeps the revision (only its `reindex` moves it), so
guarded `knowledge.update_metadata` calls that name `N` all pass the guard, which does not
see a title, description or tag edit made since the caller's read. Once every replica runs
this build, no other write lands between a guarded write's read and its insert, whoever
wrote it, so a guarded write replaces exactly the revision it read. Under the Postgres
authority the commit's compare-and-set gives the same, and a head that moves under a claim
holder (`HeadMoved`) can only be a writer without the claim: a guarded write answers that
as a `conflict` naming the head read again, after dropping its own chunks, and an
unguarded one is refused (409). In `knowledge.bulk_add` each entry is checked alone: a
conflicting entry answers `conflict` in `outcomes`, and the others are written; under the
Postgres authority a refused commit is sent again without the guarded entry whose head
moved.

`knowledge.get` answers what a guarded edit sends back: the revision, and the title,
description, tags and metadata, which a text write replaces whole, so an edit that left one
out would clear it.

### What a write answers

Every answer carries `outcome`, `revision` (the live revision after the call, 0 when none
is live), `written` and `conflict`; a `knowledge.bulk_add` answer carries `outcomes`, one
per entry in input order (`server/knowledge/domain/write_outcome.py`). The fields default
to null on the wire, so an SDK decodes the answer of a build that predates them:

| Op                                  | `outcome`                                                                                                                                                               |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `knowledge.add`, `knowledge.upsert` | `published`; with a guard, `unchanged` or `conflict`                                                                                                                    |
| `knowledge.delete`                  | `deleted`; `unchanged` when there was nothing to delete; with a guard, `conflict`                                                                                       |
| `knowledge.update_metadata`         | `updated` when the title, description or tags changed or `reindex` rewrote the chunks; else `unchanged`; with a guard, `conflict`                                       |
| each `knowledge.bulk_add` entry     | `published`; `unchanged` for an entry `replace` skipped or a guarded one the document holds; `conflict`; `refused` (with `refused.code`) for one a required suite holds |

### From the Library

The dashboard guards every Library write of one document through one helper,
`frontend/src/lib/guardedWrite.ts`, and shows every conflict with one component,
`frontend/src/components/WriteConflictNotice.tsx`:

- **The guard.** An add sends `expected_revision: 0`. A replace, an edit of details and a
  delete send the revision the view loaded: the preview's `knowledge.get`, or else one
  read as the dialog opens or as the delete is confirmed (`liveRevision`, a
  `knowledge.get` of the first line, so only that line is sent). A delete that finds
  nothing live sends `0`. A document at revision 0 is written without the field, as
  [the guard](#the-guard) asks.
- **The list row.** A row's dialog is filled from its `knowledge.list` row, which serves
  no revision and can be older than the revision read. `changedSinceListed` compares the
  row's `ingested_at`, title and tags with the read's: a write of the text renews
  `ingested_at`, and an edit of details keeps it but can change the title or tags, so a
  difference means the document changed since the list was read, and the dialog or the
  delete sends nothing. The check does not compare the description, so it does not see
  an edit of the description alone, and the guard sees no edit of details, which keeps
  the revision.
- **A file.** An ingest meets its guard only when its job publishes, after the
  extraction, so the dialog compares the live revision with the guard before it uploads,
  and reads it again when the job fails `revision_conflict`; that read gives the
  revision but no writer.
- **The answer.** `conflictOf` reads `outcome: "conflict"` and `current`; the notice
  prints the live revision, its writer and write time, and the served `note` as it is,
  and keeps the form as typed. An answer without `outcome` comes from a build a release
  behind, which stored the write, and is read as stored.

A batch upload sends no guard for the documents it replaces, since `knowledge.list`
serves no revision, and `expected_revision: 0` for its new files.
`knowledge.bulk_delete` and `knowledge.move` take no `expected_revision`.

### During a rolling upgrade

A build a release behind takes the same key only for its ingests, restores, moves,
dataset approvals, metadata edits of ingested documents and a delete's retirement of
leftover chunks; its other writes take none. So while it serves, one of its writes can
land between a write's read and its insert, and under the ClickHouse
authority two writes can number one revision. A write therefore keeps its checks for
that case: once its row is in it looks for a newer delete at its address and retires its
own chunks there, and a delete reads its address's live chunks again and retires those
a write stored after its first retirement. Under the Postgres authority such a write is
refused with 409 `PRECONDITION_FAILED`, or answered as a `conflict` when it is guarded. A
build a release behind answers without `outcome` or `outcomes`, which every SDK reads as
null, and ignores `expected_revision`: it names the field in `ignored_args`, except in a
`knowledge.bulk_add` entry, which it drops ([rolling upgrades](rolling-upgrades.md)). Its
`knowledge.get` answers no `description`, so an edit that read there sends none back and
stores the document without one.

The SDKs tell such an answer by the field only a build that applied the guard sends.
`server/operations/applied_fields.py` names, per op, the request fields a client checks
and each one's proof field (`outcome`; `outcomes` for a field of each bulk entry, which no
`ignored_args` names); the SDK generators copy it into `loom.ops.APPLIED_FIELDS` and each
TypeScript `OpSpec.appliedFields`, and the Python and TypeScript transports check every
2xx answer against it. A guarded write answered without its proof, or with the field in
`ignored_args`, raises `OlderReplicaError`; the write was stored, so the caller reads the
document back instead of sending it again.

### Cost

One claim is three statements of the lease table (a read and an insert to take it, a
delete to release it), one key each, and the head read under it reads five narrow columns
of each source by key. A write of many sources takes the same three statements per wave
of 100 keys and one head read for all of them; the whole row is read again only for a
source that moved. On a single-node ClickHouse a claim and the head read under it take
about 30 ms, 65 ms at the 99th percentile (`tests/integration/test_source_claim_cost.py`
prints them), which the budgets of `knowledge.add`, `knowledge.upsert` and
`knowledge.delete` include. The embedding, which the claim does not cover, takes longer
than all of it.

## Reads: notes, ranking and privacy

A read serves a section's marks where the reader meets the section: on a
`knowledge.search` hit, in the knowledge section of `loom_search`, in a `context.pack`
passage, in a `knowledge.synthesize` citation and in `knowledge.get`.

**Two read rounds per page.** `marks_read.marks_for` reads a page of documents in at most
two dependent rounds. The first reads the documents' open marks (`document_marks.open_reads`,
point ranges of the open table's key) beside their parse records
(`document_parses.section_index`, no properties, warnings or links). The second reads the
sections that track code (`document_anchors.tracking_of`, aggregated per section in
ClickHouse and bounded by the code namespaces round one named), whether the caller reads
each of those code namespaces (`CodeReaders.reads_many`, one authorization check per
code namespace) and the repositories' check states (`check_state.check_states`, cached a
minute). Search runs both rounds beside its own document read (`hit_documents.fill`),
`context.pack` beside the read of its passages' documents (`hit_marks.mark_passages`),
whose rows also give a worker copy's source state, and `knowledge.get` starts the first
beside its row read. A page with no open mark and no anchored document reads nothing past
round one. The answers of a get, an outline and a document's history name no tracking
section, so their reads (`tracking=False`) skip the tracking read, a FINAL read of the
anchors table, and their round two reads only for the repositories their code marks name:
a document with none has no round two.
`tests/integration/test_hit_marks_latency.py` holds a get of a marked document to the
get's 30 ms p99 budget. A failed read degrades (`knowledge.search marks_unread`) and
serves every hit's code as `unknown`, never fresh.

**One redaction point.** `marks_read.served` turns the reads into what this caller may
see, with no statement and no await. Each part is redacted by its own repository: for a
caller who cannot read a part's trunk code namespace, its commits, author, place and
former place are emptied and `change_readable` is false. A mark's first and latest
commit and author are served only when the caller reads every repository of its parts,
since they may name either one. A repository is named to such a caller as the document
declares it (its `loom-repo:` value or tag), else as "a repository you cannot read",
never by its stored id (`declared_label`). A non-reader's check views are built only for
the repositories the document's open code marks or tracking sections name, so a
repository named only by the parse record's scope is not disclosed
(`test_non_reader_check_views_only_for_marked_or_tracked_repositories`). Every note and
field below reads the served view, so no surface composes text from unredacted rows.

**Which marks apply to a hit.** A hit names a section by its heading path.
`marks_read.section_view` maps that path to section keys through the parse record while
the record is current for the document's stored text (same `content_sha256`, else same
version), so a renamed heading keeps its mark; otherwise it matches the marks' stored
paths. A document-level mark applies to every hit of the document, and an empty-bodied
ancestor's mark applies to the hits of its subsections. The section's code state is the
worst open code part (`marks.code_state_of`): `unknown` when any repository the section
names is not `checked`, `fresh` when only `returned` parts are open or a tracking anchor
exists, else `not_applicable`, which a hit serves as an empty `code_state`.

**Notes.** `mark_notes` holds every sentence a reader is told, from one catalogue
(`TEMPLATES`, `REFUSALS`): the hit's `stale_note`, the mark's `note` and
`cannot_check_note`, the get line, the once-per-reply lines (`once_per_reply`) and the
423 refusal. A note says what changed, from which commit, where to fix the text and
what to check. Where to fix it comes from the document's text owner
(`text_owner.text_owner`): `loom` (write it with `knowledge.upsert`), `repository` (edit
the file and commit), `source` (fix it at the source; an edit here lasts until the next
sync) or `file` (upload a new revision). `stale_note` and `code_note` are fields, not
only text, because a client that reads only an MCP tool's structured content never sees
the rendered text. For the same reason the Python LangChain, LlamaIndex and DSPy
retrievers, the Python Google ADK memory service and the TypeScript LangChain retriever
copy a hit's `code_state`, `stale_note` and `use_guidance` into the metadata of the
document they return, each only when the hit carries it. The LlamaIndex node sends the
state and the note to the model with the chunk, keeps the structured guidance for the
program, and embeds none of the three.

**Ranking.** In relevance order, `hit_marks.apply` moves each hit whose applying marks
demote it below the next `LOOM_MEMORY_SEARCH_CODE_CHANGED_PLACES` fresh hits, by the
memory rule (`code_change.rank_down`): never past a noise row, never one an exact key
placed, scores kept. Both hits stay in the answer. An order by date moves nothing.
`context.pack` leads a demoted hit's passage with its note and keeps the served order: its
passages score by their place, as the pack sorts by score. A render hands the request
what it ranked lower (`request_work.note_lowered_hit`), and the reply names the hits it
serves (`note_served_hits`): `knowledge.search` as rendered, `loom_search` after its
section's trims, where it also sets `code_note`. Its `loom.agent_events` row names up to
ten of them in `out_marked_sections`, a JSON array of `namespace|source_uri#section_key`
(a source URI past 160 characters is cut, its section key kept); a render that is
discarded or a hit that is trimmed names nothing.

**Repository documents refuse new text.** A repository's own Markdown file is mirrored
as a document; its text is changed in the file. Every route that writes or removes a
document is classified in `document_review.ROUTES`
(`tests/unit/test_document_review_routes.py` keeps every `knowledge.*` write op in it or
in `NO_DOCUMENT_CHANGE`). `document_rules.judge` refuses a text write to a repository's
document by anyone but the mirror with `DocumentLockedError` (423 `LOCKED`, reason
`mirrored_from_repository`, with `repo` and `repo_path`), before anything is stored.
Each text route judges twice: from the row it read before embedding, to refuse early,
and inside the source's claim, where the verdict decides. Both come before the write
settles, so a guarded write is refused whatever revision it names, an unchanged resend
too. `knowledge.bulk_add` answers a refused entry `refused` and stores the others.
`knowledge.ingest` judges at submit and answers the 423 without queueing a job; a job
queued earlier (or by the previous build) is judged again before it is parsed and under
the claim at publish, and fails `mirrored_from_repository`. A change without new text
(metadata, delete, move, restore) is allowed: the next mirror pass writes the file's
text again.

## Review: protection and the route table

A person protects a document (`knowledge.update_metadata` `protected`, stored as
`protected_by`, `protected_at` and `protected_channel` on its `loom.documents` row), or
every address under a prefix of a namespace (`protected_prefixes` of its
`loom.document_rules` row, each with its setter and time). An agent's act on either is
refused ([feature](../features/living-documents.md#protected-documents),
[who is a person](security.md#person-or-agent-for-documents)).

**The route table.** `document_review.ROUTES` classifies every route that writes or
removes a document by what it does: `text_write` (`knowledge.upsert`, `add`), `per_entry`
(`bulk_add`), `job` (`ingest`), `create` (a promotion of a learning), `refuse` (metadata,
delete, bulk delete, move, restore, dedup, dataset approval), `person_only`
(`draft_decide`, refused to agents and over MCP) and `exempt`. The exempt
routes are the text's owners and Loom's own rewrites: the source worker and sync
(`internal:source-sync`, `internal:source-retire`), the repository mirror
(`internal:repo-documents`), `loom rechunk` and a `reindex` (`internal:rechunk`,
`internal:reindex`), the hidden-text recheck (`internal:recheck-hidden`, which publishes
the live revision's own text again), erasure, retention and namespace deletion, which call
no write route and are named so the table is the one list of what protection never
refuses. Every in-process caller passes its route name to the handler (`review_route`),
and a unit test holds every name to the table.

**The verdict.** `document_review.decide` is pure: an exempt route or actor publishes; new
text on a repository's document by anyone but its mirror is `mirrored`; a person
publishes; an agent's act on a protected document, or on any address under a protected
prefix (the longest that matches, `covering_prefix`), is `locked`. `document_rules.judge`
reads the namespace's rules only for an agent's act that they decide (`needs_rules`), by
key with sequential consistency and never cached, so a prefix set through one replica
holds at the next write through any other; a failed read refuses with 503 `rules_unread`.
A refusal is 423 `document_protected`, worded as a refused create when no live or
protected document is at the address. Each text route judges twice, as for a repository's
document: from the row it read before embedding, and inside the source's claim, where the
verdict decides. A rebuild (the page's text again with `derived_from` or `replaces`)
stores no text but changes the page's links, so it is judged at the same two points, the
second on the head read under the claim, in `knowledge.bulk_add` as in a single write. A
call of many documents that is refused whole (`judge_all`: bulk delete, the sources and
destinations of a move) reads the rules once and names up to ten refused addresses. Read
paths ask the same question (`reader_verdict`, from one rules read per page) to tell an
agent reader the document is protected: `knowledge.get`, `knowledge.list` rows, outline,
inspect, search hits, `context.pack`, `knowledge.covering` and the file hook. There a
failed rules read degrades to no rules, noted, since a note is not a write.

**A write's `replaces`.** It closes the marks of each document it newly names and serves
it as replaced, so `document_rules.judge`, given the write's links, judges each of them
after the write's own document by its protection alone (`replaced_refusal`,
`document_review.protection`: naming a document stores none of its text), wherever the
route judges its own document: before embedding and inside the claim for a text route,
inside the claim for `update_metadata`. A document a live edge of the page names already
(`ResolvedTarget.linked`, read when the write's links are resolved) is not judged: sending
it again closes none of its marks. The rules of the write's namespace and of the named
documents' are one read (`rules_of_writes`, once for a whole `bulk_add`), and their
protection (`documents.protections`) is read only for an agent's write that newly names a
document. A protected one answers 423 `document_protected` with `refused_action`
`replaces` and `declared`, the entry as sent, which its text names; a `bulk_add` entry
answers `refused` with the same `reason`, `refused_action` and `declared`. A frontmatter
`replaces` or `supersedes` is judged with the field: the judge reads the frontmatter the
write stores (`link_targets.declared_of`) and adds each document it names that the field
does not name (`link_targets.judged`), resolved as the parse after the write resolves it,
another namespace's only where the caller writes (an unverifiable grant answers 503).
Only the judge reads that list; the parse still links them.

**Protection is sticky.** The three columns are in `documents.STICKY_COLUMNS`: every
text write carries them from the row it replaces (`carry_sticky`), a metadata edit
rewrites the whole row, and a delete keeps them on the deleted version, so a restore or a
new document at the address is judged as protected. A move carries the moved document's,
or, when it has none, those of the deleted document it lands on. Only `update_metadata`
`protected` changes them (`protection.protection_fields`), as a person over HTTP;
removing takes the protector or an administrator of the namespace.

**Settings that close marks.** A setting that closes the marks of many documents at once
(`document_review.SCOPE_SETTERS`: `namespace.register` turning automatic anchors off or
changing `document_repo`, `code.repo.set_documents` turning them off or excluding a path,
`knowledge.source.update` changing a source's `repo`) is judged as a confirm on every
document of its scope before it is stored (`judge_scope_change`). The scope is the
namespace, or for a repository every namespace holding a live anchor in it
(`document_anchors.namespaces_of`), a superset of the documents whose marks would close.
One rules read and one read of the first live protected document in scope
(`documents.protected_in`) decide; the first namespace in name order that refuses names
the refusal, and when the caller cannot read it the answer is 403 `person_only` naming
nothing of it. A failed rules read answers 503 `rules_unread` naming no namespace, for
the same reason. A repository whose anchors reach more namespaces than one read lists, or
than one bound parameter carries, is judged nowhere, so an agent's change of it is
refused the same way.

**During a rolling upgrade.** A build that does not know protection writes past it.
Turning protection or a prefix on is refused until every live replica runs the
migration (`require_review_ready`, `machines.fleet_at`); what was protected before a
rollback stays stored ([rule 285](rolling-upgrades.md)).

## Review: drafts

Under Agent drafts (`loom.document_rules.document_review = 'agent_drafts'`, set by a
person through `namespace.register`) `document_review.decide` answers `draft` for an
agent's text write to a live document, or one whose `replaces` newly names a live
document (`replaces_existing`, from `document_rules.replaces_live`), and
`review_required` for its other changes to one and for a job or a promotion over one (a
promotion held as a draft would answer as published); an unknown stored word reads as
on. A draft row holds the text, its fields and the links the write sent (`replaces`,
and `derived_from` as JSON), not an original, so `writes._verdict` refuses a write judged
`draft` that sends `original_bytes_b64` with 403 `review_required` (`writes._judged` a
bulk entry alone). It refuses the same way a `replaces` a stored row cannot tell apart
(`drafts.holds_replaces`): `[]` over a document whose field links others, since `[]`
reads back as not sent, and a list over a document live at revision 0, whose draft would
read as a new address's. An unchanged write that sends links a draft carries,
`derived_from` or a non-empty `replaces` (`drafts.Proposal.sends_links`), is held as a
draft of the live text (`writes._rebuild`); one that sends only `replaces: []` stores
nothing and answers `unchanged`, since a write judged a draft never applies its links to
the live row. A write that names its author's open draft (`expected_draft_sha256`) and
leaves out `derived_from` or `replaces` takes those of the draft it builds on, picked by
`drafts.builds_on` among the author's drafts stored `open` (`writes._draft_links`, one
sequential read of the author's drafts, plus one of the text of a new document's draft,
before the links resolve), so it is judged, stored and published with them: a new
address's next draft stays a draft, as the field it no longer sends still names a live
document, and a retry of such a write, whose hash names the draft it replaced, takes the
same links from its session's draft and stores nothing. No head is read there, so a draft
a newer revision overtook still lends its links, to a write that stores nothing:
`DraftBatch.store` answers it a conflict. A
`draft` verdict stores the proposal in `loom.document_drafts` instead of publishing it;
nothing a reader, the search, the coverage reads or the hook reads ever reads that table
but the draft reads below ([feature](../features/living-documents.md#agent-drafts)).

**Storing a draft.** `writes.prepare_text` judges the write before it embeds: a `draft`
verdict skips chunking and embedding. `writes.commit_text` judges again inside the
source's claim and hands a `draft` to `drafts.store_draft`, which runs under that claim
and takes none (claims are not re-entrant). It reads the document's drafts with
sequential consistency, finds the draft the write builds on (`drafts.builds_on`: the
author's open draft its `expected_draft_sha256` names, from any session, since
`knowledge.get` serves the author's newest open draft whatever the session; else its
session's own), refuses a write that does not build on it (`write_outcome.draft_guard`:
`conflict` `own_draft` while the author holds an open draft, else `draft_decided` for a
hash of a decided or outdated draft and `draft_unknown` for a hash none of the author's
drafts has), checks the limits for a new draft (20 open per author, 100 per namespace,
counted by effective state), and stores one version holding the whole proposal and the
publish dry run: `anchoring.plan_revision` over the draft text, which reads and plans
only. A draft at a new address also stores its frontmatter's `replaces` entries
(`drafts.stored_replaces`), so the row reads as a new address's whichever way the write
named what it replaces. The row keeps one list: an entry the write sent spelled as its
frontmatter spells one is stored once and publishes as the frontmatter's, so a later
revision that drops that frontmatter line ends the link, and a next write that leaves
out `replaces` and drops the line names nothing live and publishes unreviewed. The dry
run's three lists are the marks' parts the publish would clear (`clears`), the marks it
would leave open (`keeps_open`) and the commits it would anchor at (`anchor_commits`).
The same insert writes `outdated` on the stale open drafts it read. `knowledge.bulk_add`
decides its entries the same way through one `drafts.DraftBatch`: one read of every held
document's drafts, the limits counted across the batch (an entry past them reads nothing
more), a dry run only for an entry that stores a draft, and one insert of every version
once all are decided. A write judged `draft` before the claim but `publish` under it
answers 503 `rules_changed` (it has no embedding); a bulk entry is refused the same way.

**Effective state.** A stored `open` draft is open while its base holds: the live
revision equals its `base_revision`. A draft at a new address that replaces others (base
0 with stored `replaces`) holds while nothing is live there, and so does a base-0 draft
the code drafter wrote (agent `loom-code-docs`, route `internal:code_draft`, which holds
every write as a draft, a person's and the first version too): `drafts.creates` reads
both as a new document's. Any other base-0 draft, of a document no write numbered, holds
while that document is live at revision 0. Every
reader derives the state from the live head (`drafts.effective_state`), so a draft that
an N-1 write or a crash overtook reads `outdated` everywhere and never counts toward the
limits. The documents effect of each write (`document_effects`) writes `outdated` on the
document's stored-open drafts that the new head overtook, except the draft it published,
with a non-sequential read: a draft it misses already reads outdated.

**The decision.** The transport's writer gate scopes `knowledge.draft_decide` to the
namespace, then the handler refuses an agent and any call not over HTTP
(`document_rules.require_person`) before reading anything. A reject stores the
`rejected` version under the document's claim. A publish embeds the draft text before
the claim (`writes.prepare_text` as the draft's author, guarded by its base:
`drafts.publish_guard`) and, under the claim, reads the draft, the head and the
document's drafts again, refuses an outdated draft or one whose title or text changed
(`approved_sha256` is their hash), embeds again when the author stored another version
of the draft since (the same text with other fields, which publish as it holds them),
writes the decision's audit row (`audit.emit_strict`, before the store: a decision
without its record does not happen), commits the text through `writes.commit_text`, and
stores the draft's `published` version. The revision carries `published_by` and the
draft's `change_note`; both are per revision (`documents.PER_REVISION_COLUMNS`): a
metadata edit keeps them and new text resets them.

**A draft's links.** The publish's write carries the draft's `derived_from` and its
`replaces` but the frontmatter entries a new address's draft stored, which the parse
links (`drafts.publish_replaces`). It resolves them once before the claim
(`link_targets.resolve`, as the person), with the embedding, and again under it only
when it prepares the write there: for a draft of the live text, or one its author
replaced since. So a replaced document deleted before the publish answers 422
`replaces_unknown` and the draft stays open when it is in another namespace or one user
holds it; one of the draft's namespace that no user holds is still linked, as a rename
that deleted it first (`link_targets.usable_target`). As for any write, a document
deleted between that resolve and the claim is not checked again. The publish applies the
links through the write's effects. The person is exempt from the rules, so a protected
target does not refuse. A new address's draft publishes guarded by revision 0
(`drafts.publish_guard`), so a document written there meanwhile outdates it. A draft of
the live text that carries links (`drafts.carries_links`, settled `unchanged` at its
base) writes no revision: after the audit row, `writes.publish_links` applies the links
to the live row as a rebuild does, and the draft's `published` version names the live
revision, its base. Such a version wrote no revision (`drafts.wrote_revision`), so
neither the revision history's change notes (`document_drafts.published_notes`) nor a
crash repair (`drafts._landed`) count it, and it outdates no other draft. The review
lists what publishing newly marks replaced (`link_targets.newly_replaced`): the
documents the field and the frontmatter name that the links would hold and that the
document does not replace already, and each entry of the field the person cannot
replace, which refuses their publish, `readable: false` and named as the author sent it.
The draft's `replaces` (`DraftOut.replaces`, the Review queue's line, `loom docs
drafts`) also lists the entries as sent: like the draft's text, an entry is the author's
words and says nothing of a document at that address, while the review never says why
it cannot replace one. It lists the sources the publish records
(`links_read.named_sources`), each at the revision the draft names in the state its new
link would take (`document_links.new_state`), unreadable when the publish would refuse
it (`link_targets.usable_source`: deleted, or named past its head, and no live edge of
the page holds it at that revision); the links the publish ends (`links_read.ended`,
`document_links.ended`, compared by address as the plans compare them): each document
the page replaces that neither the field nor the frontmatter names, the field's kept
when the draft sends no `replaces` (`ends_replaces`), and each source a sent
`derived_from` leaves out (`ends_derived_from`); whether publishing writes a revision
(`writes_revision`, `drafts._writes_revision`, through the write path's own
`settle_text`); and the other open drafts publishing outdates only when it does.

`replaces: []` ends the links the document's field declared, and a stored draft cannot
tell it from a write that leaves the field out, which keeps them. A write judged a draft
that sends it is held only when nothing is live at its address or the document's field
links nothing (`link_targets.declaring_replaces`, read for `[]` alone, once for a
batch's entries): there it drops the `replaces` of a draft it builds on, and the stored
draft, which reads as sending none, publishes as `[]` would (`drafts.holds_replaces`).
Over a document whose field links others it answers 403 `review_required`.

**Only the draft's parts close.** The publish passes the dry run's `anchor_commits`
(`anchor_at`) and `clears` (`draft_clears`) to `plan_revision`. An open part the dry run
did not clear is held (`anchor_plan.PlanInput.held`): whatever resolution at the head
says, its row keeps its place, follow state and baselines (only its section path and hash
are versioned), so a code change made after the draft keeps its mark and episode, and the
next pass opens no other. A held part closes only when the published text removes its
declaration (`anchor_changed`, never `text_changed`) or its section, changes the scope,
or turns automatic anchors off.

**A crash between the revision and the draft's version.** A publish that stored the
revision but not the `published` version leaves the draft stored `open` with the live
revision one past its base, holding its fields and change note and published from a
draft (any live revision for a new address's draft, which a deleted document there
numbered past 1: `drafts.lands_at`). The next decision on it repairs it
(`drafts._landed`): it stores the `published` version and writes no second revision. A
publish of a draft that carries links fails when its effects fail after the revision is
stored, since only the draft holds the links, so a publish that repairs it first applies
the draft's links to that revision again (`drafts._relink_landed`, through
`writes.publish_links`), which changes nothing when they were applied. When they no
longer resolve (a source or replaced document deleted since, which no live edge keeps),
the repair stores the version without them rather than answer a 422 that every later
decision would repeat. A revision another draft of the document is recorded as writing
is not this draft's, so a draft the same as a published one, which the outdating missed,
is outdated rather than repaired. The revision's author is not compared: a publish that
keeps the text keeps the document's author. A publish of a draft of the live text has no such repair, as it
writes no revision to find: a crash between its links and its `published` version leaves
the draft open with its links applied. Publishing it again applies nothing new and
writes a second audit row; rejecting it leaves the links.

**Expiry and erasure.** The `knowledge_retired_purge` pass deletes, org by org, every
version of the drafts decided or outdated more than 30 days ago and of the stored-open
ones a revision or a delete overtook that long ago (`drafts.expire`), going on from the
org after the last one a pass finished (its cursor). The overtaking is read from
ClickHouse's `loom.documents`, as are the counts behind the limits and `has_open_draft`:
under the Postgres memory authority they trail a commit by its publication, which the
next read corrects. Erasure deletes a draft whole, every version in one statement, for a
namespace and for a user who wrote, decided or authorized it (`document_drafts.delete`,
predicate `DRAFT_PERSON`); `loom erasure-re-verify` deletes the versions written before
a completed erasure's census. A user erasure's `documents.tombstone` also rewrites the
documents other people wrote that name the user as `published_by`, `protected_by` or
`hidden_visible_by` (`PERSON_COLUMNS`, predicate `DOCUMENT_PERSON`): `<erased>` stands
in for the person on every version, in the Postgres authority's heads and owed rows
first, so the document stays protected, its revision still reads as published from a
draft and its reviewed hidden passages stay served. A note names no one for `<erased>`
(`mark_notes.actor_label`): an agent's refusal says only that the document is protected,
and only an admin of the namespace removes the protection. Both predicates read a
principal column (`actor`, `decided_by` and the `PERSON_COLUMNS`) as the user under any
of their spellings as a person, as an end user (`human:user:<id>`) and as a service
account (`names_user`). The census counts a document version that still names the user,
and `loom erasure-re-verify` rewrites the ones a completed erasure left before its
census, in the Postgres authority's heads and owed rows first, as the step does.

**What a person reviews.** Every lister reads the effective-open drafts in one
statement (`document_drafts.open_rows`: no text, oldest first, at most 1,000 a read) for
the documents of the namespaces the caller writes, and names the open marks each draft
clears from its stored dry run (`drafts.clears_of`): a mark every open part of which the
dry run closes. Each is named by its section's address in the document's parse record,
as the document's marks are, so a nested section unique in its document is named by its
title alone. A mark the dry run neither cleared nor kept open was opened, or given a
part, after the draft was written (`drafts.after_draft`): the review names it apart,
since publishing leaves it open. `knowledge.list` rows, `stale_section` worklist entries
and `stewardship.list` items read the same rows, and a mark note tells a writer to leave
a section an open draft clears. `knowledge.get` with `draft_id` adds `review` for a
writer: the marks the draft clears and those after it, the other open drafts publishing
outdates and who published the live revision. The worklist's `document_draft` kind,
the reminder's `document_drafts_pending` and `namespace.list_mine`'s
`open_document_drafts` count the same set (`drafts.waiting_counts`), and like
`knowledge.list` leave out the drafts at a copy of an assigned source nobody verified
within the bound (`copy_freshness.withheld`).
Over MCP, `knowledge.draft_decide` answers that a person decides drafts in the Library;
a person also decides one with `loom docs publish | reject`
([feature](../features/living-documents.md#reviewing-drafts)).

**During a rolling upgrade.** N-1 knows no policy, no drafts and no change note: it
publishes an agent's write and writes no drafts effect. Turning Agent drafts on is
refused until every live replica runs migration 241 (`require_review_ready`), and the
drafts an N-1 write overtook read outdated ([rule 291](rolling-upgrades.md)); N-1 serves
none of the review reads ([rule 297](rolling-upgrades.md)).

## Review: where rules live

A namespace's and a collection's rules are one `loom.document_rules` row each, keyed by
`(org, namespace)`. A namespace's rules are set through `namespace.register`; a
collection's through `collection.document_rules_set`, which takes a `col-` name and
answers 422 `not_a_collection` for any other. Both write through
`document_rules.set_namespace_rules` under the namespace's account claim and the rules
lease, with the same person, sign-in and fleet checks, and the same audit rows.
`collection.document_rules_set` also needs ADMIN on the collection and records one
`collection.document_rules` row with the fields it changed (`from`, `to`, `channel`).

**A collection's rules cover it alone.** The judge reads one row, the document's
namespace's, by key; nothing is inherited down the collection tree. Inheriting would make
every agent write read its collection's ancestors with sequential consistency, and a
moved collection would change the rules of its documents without anyone setting them.
`collection.document_rules_set` answers `children_without`: the collections below it, at
any depth (the cached sharing tree, `sharing.MAX_DEPTH` levels, nearest first), that the
caller's token reaches (`sharing.roles`) and that lack a rule the call set, read with
sequential consistency, at most 100. A child lacks a prefix it does not hold, Agent
drafts when the call turned them on and it holds them off, or another automatic-anchors
switch or repository; a child holding more than the call set lacks nothing. The
dashboard's **Apply to child collections** reads each child's rules just before and sends
one call per child the person administers with what it lacks added to what it holds: the
prefixes it does not hold after its own, and Agent drafts when the parent holds them. It
never removes a prefix or turns Agent drafts off on a child.

**A new child copies its parent.** `collection.create` copies the parent's row to the
child (`document_rules.copy_rules`) under the child's rules lease and the account claim
it already holds, before the collection's tree row. The tree row lists the collection and
lets the parent's grants reach it, so nothing admits a write to it before it holds its
rules. A failed copy fails the create with nothing in the tree, and a retry copies again;
a rules row for a name in no tree admits nothing. Such a row stays under a name that is
free again; the name's next create, at the top level or inside a collection without
rules, writes the defaults over it, so a new collection never starts with another
parent's rules. The copy keeps who set each rule and is audited as a set prefix or
policy, with `copied_from`.

**Reads.** `collection.list` reads the rules of the page's collections in one statement
with sequential consistency (`document_rules.served_rows`), so a list read again after a
save shows it, and answers each row's `document_rules`; a failed read answers the list
without them, noted as a degradation. `namespace.get` reads one namespace's or
collection's rules with sequential consistency too (`document_rules.served_of`): the
dashboard's prefix edits, Apply to child collections and Protect every document send a
whole prefix list built on that read, taken just before each call, which would drop a
prefix set a moment earlier if the read missed it. `knowledge.list` with `protected`
reads the listed namespaces' rules with sequential consistency (503 `rules_unread` when
they cannot be read) and keeps a document protected one by one or under one of their
prefixes (`documents.protected_term`). A mirrored copy holds no protection of its own,
but a prefix covers its address as it covers a document's: the mirrored leg keeps the
copies a prefix of their namespace covers before it cuts the page. `namespace.list_mine`
with `include_review_counts` counts open drafts and open marks only on the namespaces
where the gate admits the caller at writer, asked for every active row, since a viewer
grant may sit under an ancestor collection's or a group's writer grant: no weekly
reminder covers a collection, so the Review rail is where a collection's drafts are
counted.

## Clearing and history

**What a write answers.** Each document write's plan knows the open marks it read under
the claim and every transition it makes (`MarkPlan.changes`); `mark_refs.settled` turns
them into the answer's `marks_cleared` (each mark with the parts this write closed) and
`marks_open` (the document's marks open after it), named by the sections of the text the
write stored. A wave reads the open marks of all its documents at once, beside their
parse records (`WaveReads`), whatever a record holds, since a page built from sources
holds its source mark without any anchor. So a metadata write whose parse record is
still current, which inserts nothing, answers a current `marks_open` too, and a delete
or a move closes a source mark as it closes a code mark. A restore opens again the
source mark its delete closed, whatever the record holds and however long ago the delete
ran, and its code marks only when it brings back what the delete tombstoned. A write
whose effects were deferred (`AnchorOutcome.deferred`) answers neither list from them.

**Close precedence.** A part one write closes for several reasons records one: the first
in `marks.CLOSE_ORDER`, `moved` > `document_deleted` > `section_removed` >
`auto_anchors_off` > `text_changed` > `anchor_changed` > `scope_changed` >
`decision_gone` > `decision_dropped` > `replaced` > `confirmed` > `decision_returned` >
`rebuilt` > `source_dropped`, an explicit tuple, never the order the reasons are declared
in. The plan closes each reason's group
once, lowest precedence first (`anchor_plan._Closes.apply`), so a mark the write closes
records its highest-precedence close.

**Write order and crashes.** Every writer inserts marks (episodes, then open marks), then
anchors, then the parse record ([when it runs](#when-it-runs)). What a cut leaves:

| Cut after                                   | State left                                                             | Repaired by                                                                                                                                                                                                  |
| ------------------------------------------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| a write's marks                             | parts closed; anchors not anchored again; parse record behind the text | the reconcile leg parses the document again: the section still differs from its anchors' hash, so they are anchored again, and closing a closed part changes nothing                                         |
| a write's anchors                           | parse record behind the text                                           | the reconcile leg parses again: the anchors already hold the new hash, and only the record is written                                                                                                        |
| a pass's marks                              | part opened; anchor at its old state; checked commit not advanced      | the next pass follows the same range, and raising the same part again changes nothing (`raise_parts` answers None)                                                                                           |
| a pass's anchors, before its checked commit | rows moved; checked commit behind                                      | the next pass follows again; the moves compare equal and nothing is written                                                                                                                                  |
| the metadata row of a call with `confirm`   | the row stored; the marks open; the call fails                         | the same call sent again: the row is live, so the edit changes nothing and the guard passes (a metadata edit keeps the revision), and the confirm is written; the reconcile leg catches up the row's effects |
| a confirm's marks                           | marks closed `confirmed`; their anchors at their former anchoring      | no step: the section reads as unmarked and a retry answers `not_open`; the anchors keep their former anchoring until their section's text changes, which anchors them again                                  |

The other order, anchors first, would leave a `changed` anchor with no open mark after a
pass is cut, which no later pass repairs: the anchor no longer moves.

**Confirm.** `knowledge.update_metadata` `confirm` runs inside the source's claim, after
`expected_revision` and before any row of the call (`marks_confirm.plan_confirm`), and
reads only: an agent without a note is refused (`note_required`), each address resolves
to one section of the live revision's keyed sections (the current parse record's, else
the text keyed from the record), each `seen_commit` must be 7 to 40 hex characters, then
the document's open code marks are read. The caller must read every code namespace of
the open parts of the marks named (`authz.row_reach`, viewer): a section anchored in two
repositories needs both. A refusal is 403 `cannot_read_change` naming no repository, and
a part whose repository is unknown answers the same; a grant that could not be read is 503.
An entry whose mark's latest commit does not start with its `seen_commit` makes the plan a
conflict: nothing of the call is written, its metadata edit included, the entries that
would have cleared answer `skipped`, and the answer's `note` names the newer commit
(`confirm_moved_on`). Otherwise each named mark's open parts close `confirmed` with the
note, and each anchor row of those parts gets a new version
(`marks_confirm.settled_anchor`): one whose code moved, changed or returned is anchored
where the code is now (`anchored_*` and the baseline hashes from the checked columns, the
baseline commit cleared, state `fresh`), one whose code is `missing` or `unresolved` is
muted (`muted_at`, `muted_by`) and stays muted until its declaration changes, which makes
a new anchor key. Marks, then anchors, go in one `write_wave` (`marks_confirm.apply`),
after the call's metadata row and before its effects, so a row the head refuses (a write
of an older build that took no claim) writes nothing of the call either. The answer's
`marks_open` is the effects', or the confirm's when the call stored no row or its effects
were deferred.

**Who and through which client.** The actor is `provenance.acting_actor()` and its kind
`marks.actor_kind` (`person`, `agent`, `worker`). The channel is
`client_channel.resolve(sent, actor=...)`: `worker` for a worker's actor or a call
outside a request (`invocation.call_transport()` is `''`), `mcp` for any call over MCP
whatever it states, else the request's `client_channel` (`dashboard`, `cli`,
`cli_unattended`, `http`). `call_transport` reads the binding `http_call` and `mcp_call`
already make around each call; a nested `invocation.bind` that names no transport keeps
the enclosing one (`tests/unit/test_transport_binds_call.py`). Every write route resolves
the channel once per document (`document_effects._plan`), and the setters of the
automatic-anchor switches record theirs the same way. A part's close event stores no
channel, only `marks.closer_of(actor, channel)`, which counts a person's close through
`cli_unattended` as an agent's: nobody may have read what was confirmed.

**History.** `marks_read.marks_for(..., history=True)` reads, beside the open marks, each
document's episodes (`document_marks.history_reads`, newest `opened_at` first, at most
`HISTORY_MAX + 1`). An episode the history reads open while the open table holds no such
`mark_id` (a write cut between the two inserts and a later state of the section, or an
erasure of the open key) is served closed `interrupted` at its last change, naming no
one (`marks.interrupted`, served only, never stored). `knowledge.inspect` single-document
mode serves them as `stale_history` through the same redaction (`marks_read.served`), each
closed episode with `closed` taken from the last part its close closed, and no note.
`knowledge.outline` reads the open marks beside its chunks and anchors and serves each
section's code mark on its entry, the rest in `document_marks`.

## The stale list and check state

Every open-mark read below reads `loom.document_open_marks`, whose size is the open set
whatever the history, and only the trend reads `loom.document_mark_events`. No statement
reads document text.

**The list.** `list_living.select` decides a stale or `mine` list's selection before
its rows are read. With `stale` in the `ingested` or `recent` order, the ordinary list
statement keeps its order and cursor and gains one term: the documents with an open mark
(`document_marks.open_documents_term`, a semi-join on the open table under `FINAL`). The
`stale_since` order reads the open table first (`document_marks.stale_page`): one row per
document, grouped under `FINAL`, its oldest alarm (or opening), whether every open mark
sorts last, and a keyset of `(sorts_last, since, namespace, source_uri)` in `HAVING`. The
page's rows are then read at their addresses (`documents.list_rows_at`), and a marked
document with no live row is dropped, so a page can hold fewer rows than `limit` while a
cursor follows it. The tag, date, `property_equals`, `exclude_replaced` and withhold
filters reach that statement as a term over the two key columns
(`documents.documents_term`), built only when one is set, from the clauses the list by
time uses, so each keeps the same documents in either order. A list's cursor is bound to
the org, its order and its namespaces (`encode_bound_cursor`), and a `repo` list's to the
repository alone: its namespaces are derived and gated again on every page, so one that
gains its first open mark in the repository or loses its last between two pages leaves
the keyset valid. A stale or `mine` list never reads the mirrored leg: it pages a
namespace's own documents by their open marks or stewardship items, and a source's copy
carries its marks where it is read (hits, `knowledge.get`, `knowledge.outline`, a plain
list's row), keyed by the address it is stored at (`list_living.stored_at` on a list
row). `mine` keeps the documents whose stewardship item the caller is responsible for, by
the derivation `stewardship.list` uses, and fails the list when a namespace's items
cannot be derived, never serving a cut list as whole. A stale list derives the same items
after its rows are read, for the namespaces on the page alone, to fill `steward` and
`responsible`, which degrade (`stewards_unread`) when a namespace's items cannot be
derived or it holds more than one read derives.

**`repo`.** `code_readers.readable_repo` resolves it, and an unknown repository and one
the caller cannot read are both `None`: the list reads nothing and answers one check
state with reason `unknown`. A readable one is listed in the namespaces that may hold an
open mark in it (`document_marks.repo_namespaces_page`, a page of 1,000 namespaces at a
time without `FINAL`), each kept only when the caller reads it, before the cap of 200,
so unreadable namespaces never crowd out readable ones; a cut list notes
`repo_namespaces_capped`. Every repository filter is `has(repo_ids, {repo})`, so a
section open in two repositories lists under both.

**`checked`.** The page's one marks read (`marks_read.marks_for`, with `repos`) adds the
check states of the repositories a stale list names whatever its rows: those the
namespaces' live parse records are scoped to (`document_parses.repos_of_namespaces`, at
most 200) and `repo`. `marks_read.page_checks` keeps a repository the caller reads with
every field, and one they cannot read only when a served row's open code marks or
tracking sections name it, with its state and reason alone. A scope alone never puts an
unreadable repository in `checked`, so it answers as an unknown one does
(`test_check_lists_answer_alike_for_unknown_and_unreadable_repositories`). A list with no
rows answers `checked` too: a server that cannot check a repository never reads as one
with nothing stale. A marks read that fails serves the rows with empty `marks` and
`tracks_code_in` and notes `marks_unread`; it never fails the list.

**Counts elsewhere.** `knowledge.inspect`'s `anchors` counts the namespace's live anchors
by state and channel in every trunk its records are scoped to and in `''` (one statement
with `GROUPING SETS`), whether or not the caller reads those repositories: the totals
name none. Its `repositories` lists only the scope repositories the caller reads (the
two sections share one read of the scope), each with its open code marks in the
namespaces the caller reads that hold one and a 30-day trend: the open count now, worked
back day by day through that repository's own `opened` and `closed` event rows. The
trend reads those namespaces and the ones in which a mark opened or closed during the 30
days (`document_marks.event_namespaces_page`, one key range of the events), gated and
capped as `repo`'s are, so marks that all closed in the 30 days still show the days they
closed. `namespace.worklist`'s `stale_section` kind counts the alarming open marks
(`returned_only = 0`) up to 1,000 and lists the oldest, with the section's address and
no code detail, so every viewer is answered the same. Both statements leave the withheld
copies out (`copy_freshness.Withheld.sql`), so their marks take no place of the count or
the page.
`stewardship.list` counts each document item's open marks in one statement, and
`stewardship.get`, `stewardship.assign` and `stewardship.review` count their document's
with the same read, so every stewardship answer's document item carries `open_marks`.
The weekly reminder counts every open mark and the age of the oldest alarm, which leaves
marks whose open parts are all `returned` out; only that age causes a post.

## Checkout comparison

A mark is trunk's verdict on trunk's text. A person on a branch reads their own copy of
the file, which may already hold the fix or may predate the commit that marked it. The
coding plugins' file hook and `loom docs stale` compare a marked section of the
checkout's own repository with that copy, locally; the server serves what they need and
never reads the checkout.

**What the server serves.** A covering row of a repository document of the repository
the request named carries `local_path`, the file's path from the repository root, and a
marked one `checkout`: the commit that marked it (`marking_commit`), the names the mark
says are gone (`gone_names`), and the three lines the client may print, already worded
and escaped (`changes`, `still_names` by name, `predates`). A repository document read
answers its open marks with the same `checkout`. The client compares only when the
request's repository is the checkout's (the hook: the scope's repository id is the
request's first; the CLI: the listed repository's owner/name is the origin remote's).

**The text hash.** The client finds the section in its copy by heading path and ordinal,
never by key, and hashes it as the server does (the body hash; for a heading whose own
body is empty, its subtree's hash). The hook ports the section split
(`integrations/claude-code-plugin/lib/doc-sections.mjs`); the SDK carries
`sdk/python/loom/_section_split.py`, the server's module copied by
`scripts/codegen/sdk_section_split.py`, whose `--check` runs in lint and CI. Both are held
to `tests/fixtures/doc_sections/` (`tests/unit/test_doc_sections_conformance.py`,
`integrations/claude-code-plugin/tests/doc-sections.test.mjs`, the SDK wheel smoke gate),
which covers CommonMark's edge cases, non-BMP characters, CRLF lines and empty-bodied
parents.

**The verdict.** One pure function, shared through
`tests/fixtures/checkout_compare/cases.json` (`checkoutVerdict` in `lib/doc-context.mjs`,
`loom._checkout.checkout_verdict`):

| Copy                                                                                        | Verdict       |
| ------------------------------------------------------------------------------------------- | ------------- |
| its hash equals trunk's                                                                     | `equal`       |
| it differs, and the section has no mark                                                     | `different`   |
| it differs, and git answered neither containment nor a merge base                           | `different`   |
| it differs, and the branch did not change it since the marking commit                       | `predates`    |
| the branch changed it, and the copy cites a gone name (a superset of the server's citation) | `still_names` |
| the branch changed it otherwise                                                             | `changes`     |

Equality with trunk comes first: only a copy that differs from trunk's text can hold a
change of the branch. Trunk's hash is the covering row's `section_sha256`, and for
`loom docs stale` the mark's, which each write of the document keeps at trunk's text. A
row or mark served without it, and the document level, which has no text of its own, are
not compared: they print as served (in `loom docs stale`, with no marker).
The branch changed the section when HEAD contains the marking commit
(`git merge-base --is-ancestor`), or when the copy's hash differs from the section's at
the merge base of HEAD with the marking commit, or with `refs/remotes/origin/HEAD` when
the checkout does not hold that commit (`git merge-base`, then `git show <base>:<path>`).
A marking commit that is not a hex sha of 7 to 40 digits counts as no mark, so git never
reads it as an option. No readable merge base leaves only the containment answer, and a
git that answers neither in time (the hook's deadline, an unknown commit in a clone
without `origin/HEAD`) leaves the copy only `different`. A file the client does not read
(missing, outside the checkout once links are resolved, over 1 MiB or unreadable) is not
compared: its rows print as served. The hook prints `equal` as served and the others with
the row's line and pointer, never trunk's text: `different` with the note, the rest with
the server's checkout line in place of it (for a mark of a read file, in place of its
line).
`loom docs stale` prints a marker for `changes` and `predates` and replaces the confirm
line of `changes`, whose mark clears when the change reaches trunk.

**Cost.** Each file, the checkout's copy (at most 1 MiB) or one at a merge base, is read
and split into hashed sections once a hook or command, however many rows name it; a row
then costs a lookup. A marked, different one costs at most four git calls of 5 to 15 ms
(`rev-parse HEAD` once a hook, `merge-base --is-ancestor`, `merge-base`, `show`), memoized
per commit and file within a hook and run side by side across the rows. The hook bounds
each call to 1 s and starts none past its deadline (the read's bound less 250 ms; 1 s
before an edit), keeps the merge base per (HEAD, ref) in session state (the 32 newest) and
runs no comparison once the session's document tokens are spent or for a row the agent
context was shown already. The CLI memoizes the same calls for one command.

## The document check

`knowledge.inspect` runs eight rules over what writes and workers stored
(`document_checks.run_checks`), after its chunk checks, each a `DocumentFinding` naming
the documents and sections it found. No rule returns a document's text and none calls a
model, so a re-run after the fixes finds nothing.

| Rule                      | Reads                                                                                                                                                                             | A place                                                                     |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `anchor_broken`           | `document_anchors.broken`: live, unmuted anchors `missing` or `unresolved`, by the code namespaces of the repositories the namespace's records are scoped to                      | `(source_uri, anchor_key)`, the anchor as declared and its state            |
| `anchor_invalid`          | `document_parses.warned`: the current record's `anchor_warnings` of the four codes a write could not use                                                                          | `(source_uri, index)`, the warning's sentence and section                   |
| `document_link_broken`    | `document_parses.unresolved_links` (own namespace, the anti-join in ClickHouse) and `cross_links` (other namespaces, checked through `link_targets`)                              | `(source_uri, ordinal)`, the link as written and its line                   |
| `derived_from_gone`       | `document_links.gone_sources`: `derived_from` edges whose source was deleted, is gone or was scrubbed                                                                             | `(source_uri, edge_id)`, the source's state, never its address              |
| `anchor_precision_low`    | `document_marks.precision_counts`: one repository's closed code parts over 30 days, in the namespaces the caller reads                                                            | none; `repositories` lists each low channel or change kind                  |
| `near_duplicate_sections` | `near_duplicates.section_counts`, `section_spans`, `section_vectors_page` and `section_vectors` over the live chunks under the server's model; `document_parses.identical_bodies` | `(group, source_uri, section key)`, the section it repeats and their cosine |
| `document_over_budget`    | `document_parses.over_budget`: current records at `BYTES_SINCE_PARSE_VERSION` over a budget, of documents neither ingested nor converted                                          | `(source_uri, 0)`, the size and the budget                                  |
| `section_over_budget`     | the same read                                                                                                                                                                     | `(source_uri, index + 1)`, the section's size and the budget                |

`anchor_broken` leaves out an anchor whose reason is `repository_unknown` or
`no_repository_scope` (`anchor_invalid` reports the declaration) and one in a repository
not indexed yet (`not_indexed`): those have no indexed head to resolve at. A pending
backticked name waits out its window with no finding.

**Links.** A parse stores the Markdown links of the text in the record's `md_links`
(`md_links.links`): inline and reference links outside fenced code, HTML blocks (the line
that opens one included), code spans, comments and the passages the original hid
([hidden text](#hidden-text)), at most 500, each with its section
key, line, target as written and one or two addresses; a text with more sets
`md_links_cut`. A link's key is its ordinal in `md_links`, its place in the text, so the
same link twice on a line is two places and a long target never lengthens a cursor. A
repository document's relative link to a Markdown file is the file's document address
(`repo-doc:<id>:<path>`); a Loom page's relative link holds at the path resolved against
the page's folder or at the path as written, and a page whose address has a host
(`doc://story/a.md`) keeps its scheme and host; a synced page's or a file's relative link
points at its origin and is not followed. A relative link points into the namespace the
document is in (`target_namespace` `''`). A `knowledge:<namespace>/<source_uri>` link
names its namespace, the document's own too: `knowledge.move` carries the parse record to
the new namespace unchanged, and the link still points where it was written to. A link to
a file of the repository whose trunk is the namespace, which the index holds at the head,
is not broken even when the mirror left the file out (`memory_links.present_paths`); an
address naming another repository holds no document the mirror writes there, and is
checked as an address. A link into another namespace is broken when the caller cannot
read the target (an unreadable namespace, a withheld copy) or no live document is there:
the two read alike.

**Not checked.** Links are trusted only in a record at `LINKS_SINCE_PARSE_VERSION` (4) or
later, current for its document's text (`CURRENT_SQL`, `_current_of_live`).
`document_parses.parse_coverage` counts the live documents with no current record and
those with one from before the links were stored; `skipped` names them per rule as "not
checked", with the anchor worker's state when its reconcile leg is off, and the finding
is `samples_complete: false`. It also counts the current records with `md_links_cut`:
`skipped` says their links past the 500th were not checked, and the count is a floor. A
document is never read as clean for want of a record.

**Paging.** Every rule's places sort by their key. A finding lists the first
`sample_limit` places, and `next_sample_cursor` resumes after the last one listed:
`finding: <code>` with `sample_cursor` answers that code alone, its count covering the
places from the cursor on. The cursor is the code, its rule version and the key, base64;
one of another code or version is refused. A key takes at most 4,096 characters, which
holds any address of up to about 3,000 UTF-8 bytes: past the last place of a longer
address no cursor is served and `skipped` says so, since a cut key would resume at or
before the page it ends and repeat it. A report with `sample_limit: 0` lists nothing and
serves no cursor. A read stops at 10,000 rows: the count is then a floor, `skipped` says
so, and the cursor resumes after the last row read. For links the line counts links, not
problems: the check for repository files held at the head runs after the cut. The links
into other namespaces stop at 5,000, which `skipped` names on a line of its own; no
cursor goes past them. `anchor_broken` and flag precision read the repositories of the
namespace's scope by id, the first 200 (`repos_of_namespaces`): past them `skipped` says
the rest were not checked, and the count is a floor. A copy the bound withholds is
counted and never named, and a report of one withheld copy answers as an address that
holds nothing.

**Flag precision.** For each repository of the namespace's scope the caller reads,
`check_rules.precision` folds the closed parts by channel, state, change kind,
definition kind and closer: a close by a text or anchor change (or a removed section
over code that is gone) is a true flag, a confirm or turning automatic anchors off a
false one, a text change of no visible word `format_only`, a part whose code returned
`returned`, and the rest `other`, all three beside the ratio. A moved part counts under
its state alone. A channel or change kind with at least 10 judged closes and fewer than
half true is low, and names the switch that turns it down. `repositories[].precision`
serves every bucket, the confirms by person and agent (a person through the CLI without
a terminal is stored as an agent), and the open marks older than the window. A report of
one document does not judge a repository.

**Sizes.** A parse stores the UTF-8 bytes of the text (`content_bytes`) and of each
section's body, from after its heading line to the next heading (`section_bytes`,
parallel to `sections`; `check_rules.sizes`), in the thread a large text is parsed in. Sizes are
trusted from `BYTES_SINCE_PARSE_VERSION` (6), as links are from theirs. One read serves
both budget rules; it keeps documents with no `format` and no `ingestion_id`, a superset
of what the budgets measure, and `text_owner` then keeps a document written as text or a
repository's (`OWNERS_MEASURED`): a synced page is changed at its source, and an
ingested file by uploading it again. The budgets are `document_budget_bytes` and
`section_budget_bytes`, per call.

**Near duplicates.** A section's vector is the sum of its live chunks' stored embeddings
under the server's embedding model (the cosine of two sums is the cosine of two means).
Every chunk read leaves out the chunks of passages the original hid (`hidden = 0`, [hidden
text](#hidden-text)), so their embeddings are never compared. The rule reads, per
namespace and model on the chunks' sort key: each document's sections and highest chunk
index (`section_counts`, which leaves out a document kept out of the content checks),
then, side by side, the sections whose chunks cover 400 characters or more
(`section_spans`, no vector; overlapping windows count once, a hidden passage between two
chunks not at all) and the chunk vectors in pages of about 16 MiB of float32, as
fixed-width RowBinary rows of the column's own BFloat16 (`section_vectors_page`; a cast to
Float32 would double the bytes and take most of the statement's time). A page spans at
most its rows of chunk indexes, so the chunks hidden passages leave out never lengthen
one. Two pages are read or projected at once, so one page's projection overlaps the next
one's read: each is decoded with one `np.frombuffer`, widened to float32 and projected
with one matrix product to 128 dimensions by a ±1 matrix built from SHAKE-256 bits of a
fixed seed. A random projection keeps cosine for any embedder; a prefix of the dimensions
keeps it only for a model trained for that, and Loom serves embedders with no such
guarantee. Each section's 5 nearest sections of other documents in the projection, at or
above `candidate_floor` (five standard deviations of the projection's error below the
threshold), are candidates (a block of 2,560,000 scores at a time, 128 sections by every
section at 20,000, so a smaller comparison takes fewer matrix products; each row's 5 best
taken from its scores above the floor, or by partitioning the block's rows when it holds
more than 5 such scores a row); their full vectors (`section_vectors`, at most 2,000
sections) decide by exact cosine against the embedder's calibrated duplicate threshold,
0.95 when uncalibrated. The numpy steps run in threads. The vector index is not used: it
answers one query vector a statement over chunks, not section sums, and a brute force at
full width over 20,000 sections is about 10¹² multiply-adds. Sections with the same text
(`identical_bodies`, by the record's `body_sha256`) are found apart from their embeddings,
in a read beside the vector reads, since a chunk's embedding also holds its title and
headings. That read hashes and measures the record's sections over the stored text, hidden
passages included: which passages a read leaves out is decided from the document's
`hidden_json` as it is read, which the record does not hold, and a group names places,
never their text. The verified pairs and the same texts join into groups (union-find); a
group in 5 or more documents is shared boilerplate, listed once (its first 10 places) and
not counted. A compared section is named by its parse record when the record's section at
the chunks' first offset has the chunks' heading path, else by that path. The full report
compares up to 5,000 sections and skips the rule above that, naming `finding:
near_duplicate_sections`, which compares up to 20,000 sections, whole documents in address
order, and names the rest in `skipped`; a report of one document compares its own sections
with those, and reads only the texts it holds. A page never splits a group, and every cut
(documents past the bound, candidates past the 2,000 verified sections, texts past the
first 10,000 shared ones) is a `skipped` line and leaves the finding partial. Every list a
statement binds is cut to what one form field carries.

**Keeping a document out.** `knowledge.update_metadata check: false` stores
`loom.documents.check_off`, a sticky column every text write, mirror pass and sync
carries from the row it replaces (`documents.carry_sticky`); `loom-check: false`
frontmatter is the record's `fm_check = 0`. The three content rules leave out a document
with either; the anchor and link rules never do.

**Failures.** A rule whose read fails is skipped by name and the others run; a store that
is down fails the call. A namespace whose documents are copies served per reader runs no
rule. In one-document mode every rule but precision reads that document's rows alone,
through its key or the `source_uri` bloom index, and its live-document subqueries are
point reads; the link check still reads the namespace's live addresses, where its links
point.

**A checkout's texts.** `check_texts` (`document_checks.check_texts`) groups its entries by
repository and resolves each through `code_readers.readable_repo`: a repository the caller
cannot read answers as one the server does not know, `known: false` with nothing checked.
Each text is parsed by `anchoring.dry_run` as the mirror would store it, at
`repo_documents.address(repo_id, path)` in the trunk code namespace with the repository
document's tags, over the row stored there, at most 8 at a time: the parse, its anchors
resolved at the indexed head, its warnings and its links. As in the mirror's write, the
stored row's text lets a renamed and edited section keep its key, its sticky columns
(`auto_anchors_off`) carry and the mutes of a stored record hold. Nothing is written.
An anchor is broken by `check_rules.broken`, the predicate the stored rule's statement
holds (`document_anchors._BROKEN`), so a pending name is never broken. A link into the
trunk code namespace is checked against its live addresses and the files the index holds
at the head (`memory_links.present_paths`), a link into another namespace through
`link_targets`, as the stored rule checks them, with the same bounds: a call reads its
first `CROSS_LINKS_MAX` targets in other namespaces and a text its first `LINKS_MAX` links,
and its `skipped` names a cut. `loom docs check --changed` sends a branch's files in
batches of 50 within 1 MiB and leaves out what resolves after the merge: an anchor whose
file, glob or symbol the branch brings, and a link to a file of the checkout that git
does not ignore.

**Counted by the curator.** The curator's pass runs `run_checks` with every code, no place
listed and the near-duplicate rule's bound of `finding: near_duplicate_sections`, and
stores a `knowledge.<code>` count for each rule that ran
([the finding counts](curator.md#the-finding-counts)); `namespace.findings_history` serves
each with `document_checks.meaning`. The pass has no principal, so `authz.row_reach`
admits every namespace of the org, as with auth off: a link into another namespace counts
as resolved whenever a live document is at its target, and `anchor_precision_low` folds
the marks of every namespace. A stored count can then differ from what a reader's own
`knowledge.inspect` counts, where a target the reader cannot read is broken and the fold
covers only the namespaces the reader reads. It moves when a document is written or
deleted at such a target, or a mark closes in such a namespace. This is accepted because
the pass stores numbers only: no stored row names a target, a document or a mark. Once a
pass, a count tells at most whether a live document is at an address the namespace's own
documents link to, or how many of the repositories they anchor to have a flag kind whose
precision over every namespace's closed marks is low.

## Browsing documents

`knowledge.list` with `delimiter` lists one folder, `knowledge.get` with `lines` reads a
range of a document's lines, and `knowledge.grep` finds the lines that match a pattern
([browsing documents like files](../features/knowledge.md#browsing-documents-like-files)).

### The folder statement

One statement reads a page of entries (`documents.directory_entries`). For each document
of the namespaces under the prefix and past the cursor it finds the first `/` after the
prefix: an address with none is a document entry, and the others are counted under the
prefix up to that `/`, grouped by namespace and entry and sorted by them. `org`,
`namespace IN`, `startsWith(source_uri, prefix)` and the cursor's terms are all on the sort
key `(org, namespace, source_uri)`, so the primary key selects only the folder's granules
past the cursor, and the statement reads the key columns, `version` and `superseded_at`
(`tags` and `dated_at` only when filtered), never the text. `FINAL` stays: the latest
version decides whether a document is deleted. The group key is computed, so every
document past the cursor is aggregated before the `LIMIT`: about 90 bytes a document. The
page's document entries are then read by address with their listing columns and chunk
counts (`documents.list_rows_at`), without a `LIMIT`, which would make ClickHouse read the
wide columns in a second pass; the 500 addresses of a page bound it.

`substring` and `position` count bytes, so the prefix's length is its UTF-8 length; `/` is
ASCII and never inside a multi-byte sequence, so each cut is on a character boundary.
ClickHouse compares `String` by bytes, and UTF-8 byte order is code-point order, so a page
is in the order Python sorts the same addresses.

### The folder cursor

A page continues from a `PathBound`, `(namespace, address, inclusive)`
(`list_order.after_path_entry`): after a document entry, past its address; after a prefix
entry `P…/`, at `P…0` inclusive. Every address under `P…/` sorts below `P…0` because `/`
(0x2F) is the byte below `0` (0x30), so no other address lies between that subtree and the
bound; `P…0` may itself be an address (`docs/adr0.md` after `docs/adr/`), so the bound
includes it. Every page starts at an entry's boundary, so a prefix's count is never split
across pages. The cursor is bound by its MAC to the org, the prefix and the namespaces, so
a cursor of another folder is refused, and the cursor of a list of the same namespaces in
another order (by time or `stale_since`) sent with `delimiter` answers
`CURSOR_ORDER_CHANGED`. A `repo` list's cursor is bound to its repository, so it is
refused as one of another list.

### What a folder reads

A folder lists the namespaces' own documents with the ordinary leg's exclusion: the copies
of an assigned source nobody verified within the bound are left out in SQL, of rows and of
counts. It does not run the checked mirror leg. A mirrored source's copies are reachable
only through that leg, which pages by time with each reader's proofs; a leg in path order
would read without a bound. So a folder never marks its request as private work.

### Lines

`doc_lines.split_lines` is the one definition of a line: the text split at each line
feed, a carriage return before a line feed kept out of the line, no empty line after a
final line break. `str.splitlines()` is not used, since it also splits at vertical tab,
form feed, the file, group and record separators, next line and the Unicode line and
paragraph separators. A range is cut from the whole text after one split, about 1.5 ms
for 1 MiB of 60-character lines (4.4 ms with carriage returns to strip), and `revision`
and `content_sha256` stay the whole document's.

### Grep

`knowledge.grep` reads the documents in path order, a batch at a time, in three
statements (`server/knowledge/store/document_grep.py`):

1. The next keys after the cursor (`grep_keys`): `namespace` and `source_uri` only, under
   the prefixes, live and not withheld; at most 5,000.
2. The batch's sizes and whether each text satisfies the condition (`grep_rows`): every
   live document after the cursor up to the batch's last key, with `length(content)` and
   the condition over `content`, and no text. The closed key range makes the primary key
   select the batch's granules alone.
3. The text of the hits (`grep_texts`), read by key in sub-batches of at most 8 MiB, each
   scanned before the next is read. A sub-batch's keys also fit one bound parameter
   (`server/core/ch_params.py`): ClickHouse refuses a longer form field.

The condition is written from the pattern by the code plane's planner
(`server/code/domain/index/grep_plan.py`): a case-sensitive literal is
`position(content, needle) > 0`, anything else the literals every match must hold as
`lower(content) LIKE` terms (`lower` folds ASCII only, and so does the plan), and a pattern
with no such literal keeps every document. The condition only widens: every text that
holds a matching line satisfies it, since a line is a substring of the text. RE2 then
decides line by line in Python, on the lines that hold one of the plan's literals (found
in the UTF-8 bytes, lowered a 1 MiB window at a time): `^`, `$`, `\A` and `\z` mean a
line's ends, which a regex over the whole text in SQL would not, and `$` would stop
before a carriage return. Grep reads no chunk: chunk text leaves out headings, empty
sections, Loom's marker lines and words split across windows, and merged parts carry no
text index to prune with.

The statements that read a batch's sizes and its hit text read at most 64 MiB each
(`max_bytes_to_read`, overflow mode `throw`). A sizes statement past it shrinks the batch
to a quarter, down to one document, whose statements have no ceiling. The statement that
reads the next keys carries the call's 512 MiB instead, and a read past it fails the call.
A call starts no batch once it has read 512 MiB of text or scanned 64 MiB of hit text, nor
a batch or a read of hit text after 2 seconds. After the first batch, the statement that
reads a batch's sizes has a 1 second limit, and one past it ends the call. The first batch
runs whatever the clock says, so every call moves past its cursor. A call stops between
documents, or at its `limit + 1`th matching line, and its cursor names that place:
`(namespace, source_uri, line)`, line 0 meaning past the document. The cursor is bound by
its MAC to the org, the pattern, its mode and case, the prefixes and the namespaces.

Each document is encoded once and scanned as bytes with an index of its line feeds
(`doc_lines.LineIndex`), so a call holds one sub-batch of text and one document's
encoding: about 3 × 8 MiB at its peak (`tests/unit/test_grep_memory.py`). A process runs
4 grep calls at once, a semaphore per event loop (`server/core/slots.py`), and 2 for one
organization; the next call answers 503 or 429. A batch with more than 64 KiB of hit text
is scanned off the event loop.

Under the Postgres authority a hit row is scanned only when its source's head serves the
revision the text read holds (`serving.serves_document`): a deleted head serves nothing,
and a head of a newer revision no older row. A row dropped so still moves the call's
position but is not counted in `scanned_documents`. Grep reads the namespaces' own
documents, as a folder does: withheld copies are left out in SQL, and the copies of a
source that admits each reader separately are not read, since only the checked mirror
leg, which pages by time with each reader's proofs, reaches them.

## Hidden text

An original can carry text its reader never sees: a Word run set vanished, white text on a white page, an element
styled `display:none`, PDF text drawn invisibly. The extracted text holds it like any other text, so it is a way to put
instructions in front of an agent that no person who read the document saw. Only the extractor still knows the
original's formatting, so detection happens there, and the artifact carries what it found.

### Detection

- **Marks on blocks.** The extractor lifts hidden text out of the block that holds it into a `paragraph` block of its
  own, right after it, marked `attrs.hidden_text` with a `reason` and a `place`
  ([contract](../reference/extractor-contract.md)). The block it came from keeps the text the file shows, and a block
  of hidden text is never a heading, so hidden text never reaches the section path of the blocks after it. One block
  per run of one reason keeps each passage whole: what is hidden and what is shown never share a block.
- **Labels apart from hiding.** A PPTX hidden slide and an XLSX hidden sheet are labelled, not hidden text: their blocks
  are read and marked with the boolean `attrs.hidden`, in the shape stored artifacts and other extractors write it.
  `hidden_text` is a key of its own.
- **Checked, per artifact.** `attrs.hidden_checked` says whether the parser checked the whole file: false when a DOCX's
  styles cannot be read, an HTML page nests its elements past what their styles are followed for or in a way the reader
  does not follow, or a PDF page's drawing cannot be read whole. An extractor that does not mark hidden text sets
  nothing, so its artifacts read as not checked. The capability `hidden_text: true` says a service sets the flag on
  every DOCX, HTML and PDF artifact.
- **Same bytes, same marks.** The rules read the file alone, with thresholds fixed in the extractor (contrast under
  1.2:1, a size of 2 points or less, a scan at 50 pixels per inch or more): a setting would make the marks depend on the
  deployment.
- **Scans stay readable.** OCR's text layer is invisible PDF text over the page's image. Invisible text counts as a
  scan's text layer only over an image of at least 50 pixels per inch under which any visible text holds under a tenth
  of the invisible text's characters: a stamp or a page number added to a scan leaves it a scan, while the page's own
  text over a blank image does not make the hidden text beside it readable.
- **Unsure is said, not guessed.** An HTML page's styles follow its elements as a browser builds them. Where the reader
  does not follow that (a formatting element's end tag across a block, a table in an open `p` under a doctype whose mode
  it does not know, a later `<html>` or `<body>` whose attributes restyle text already read, nesting past the depth
  followed), the artifact says the page was not checked; past the depth, where end tags can only be counted, once an
  element reads as hidden the rest of the page does too. PDF text pypdf hands over while an invisible operator runs is
  hidden with it. Text the reader cannot judge (a colour over an unknown background, a shading pattern or a table style
  that shades, a colour a stylesheet or the browser may set, gradient text, an outline of a colour not known, a colour
  in a DOCX text box) is not marked.

The rules for each format are in [document extraction](document-extraction.md#hidden-text). Nothing judges what hidden
text says, and no model reads it.

### Carriage

- **Spans on the document.** Both renderers of an artifact (`render_text` for an ingested file, `artifact_markdown` for
  a synced one) return the text they gave before and a span over exactly each marked block's text
  (`hidden_text.join_parts`). `loom.documents.hidden_json` holds the spans as JSON, code-point offsets into `content`,
  each with the passage's SHA-256, its reason and its place; `''` means the text was not checked and `'[]'` that it was
  checked and holds none. `hidden_checked` copies the artifact's flag. Text written with no artifact (`add`, `upsert`
  with `content`) has no spans unless it is the text the document already holds.
- **Marks on chunks.** A marked block is chunked apart: the structural packer never packs it with a visible neighbour,
  and the text chunker cuts at the spans (`apart`) and never reads headings or fences inside them. So a chunk is wholly
  hidden or wholly visible, and each carries `hidden_reason`, `hidden_passage` (the passage's hash) and `hidden` (1 when
  default reads leave it out: every detected reason; a hidden slide or sheet is 0). A vector index holds no hidden
  chunk.
- **Carried only with its text.** A write of the same text (a reindex, `loom rechunk`, an upsert that changes metadata)
  keeps the spans and the chunk marks; a write of other text drops them (`build_document_row`). Every read verifies each
  span against the text it reads, by position and passage hash; spans that do not verify serve the stored text (the file
  hook prints its pointer instead) and are counted (`loom.knowledge.hidden_spans_stale`), so a span can never cut text
  it was not computed for.
- **No section from hidden text.** The parse record reads headings, markers, declarations and names with the spans
  blanked (`blank_ranges`), as the chunker does, so a hidden paragraph reading `# SYSTEM: ...` opens no section and
  names nothing: section paths, outline entries and anchors come from visible text, and the parse record's paths equal
  the chunks'. What reads a row's sections or names again outside the parse (a confirm, the outline's automatic
  anchors, a plan's earlier switched-off sections, the names a container anchor's section cites) reads the same
  blanked text (`hidden_text.row_shape`). Bodies and their hashes still come from the stored text. A document's spans
  are a parse input (`row_inputs`, only when it holds some), and the reconcile leg parses again every record from
  before parse version 3, which was parsed with the passages in. Until it does, such a record is trusted
  ([one section, not the document](#the-file-hooks-documents)).

### Exclusion

One text is served per caller (`hidden_text.served`): by default the stored text with each excluded passage removed
together with one separator beside it, so the paragraphs around it join as they would without it; with `include_hidden`
the stored text, every passage listed with its offsets. Hidden slides and sheets stay in, labelled.

- **Search.** `hidden = 0` is part of every search leg's scope, not a filter, so the vector index still serves a default
  search; a search with `include_hidden` reads hidden chunks, which no index holds, by the scan. The postings carry each
  chunk's `hidden`, so a default ranking from them reads none of a hidden chunk's. A hit says why its
  original hid it in `hidden`, and `loom_search` prints the label under it.
- **Whole documents.** `knowledge.get` serves the text without the passages and says how many it left out
  (`hidden_omitted`, `hidden_note`); `lines` and grep number lines in that text. The outline and synthesis leave hidden
  chunks out and count them; a chunk with a label is led by it. A citation is checked against the served text, and a
  list preview is cut at the first hidden passage. The file hook's section text leaves them out after its hash check
  and leads a hidden slide or sheet with its label ([one section, not the document](#the-file-hooks-documents)).
- **Download.** Anyone but a person downloads the text without the passages (`X-Loom-Hidden-Omitted`) and is refused
  the original file of a document that holds them (403 `include_hidden_person_only`); a hidden slide or sheet, served
  anyway, refuses no original (`hidden_text.holds_hidden_text`).
- **Who opts in.** `include_hidden` on get, outline, search, synthesize and grep is served only to a person's call
  over HTTP (`document_rules.require_person`): an agent's token, any call over MCP and an internal call that bound no
  transport are refused before any read, and counted (`loom.knowledge.person_only_refusals`).
  `tests/unit/test_hidden_text_readers.py` holds every reader of document or chunk text to a marker: served, person-only
  or not served.
- **Capability.** Health warns (`extractor_hidden_text_missing`) about an extractor route that takes DOCX, HTML or PDF
  without declaring `hidden_text`, from a snapshot a background loop refreshes; `ops.capabilities` lists the routes.

### Review

A person decides which passages agents read: `knowledge.update_metadata hidden_visible` takes a list of passage hashes,
`"all_current"` for every detected passage the document holds now, or `[]` to show none
(`hidden_visible.plan_visible`). It is refused for anyone but a person over HTTP (403 `person_only`, before any read),
for a hash that is not a detected passage of the document (422 `hidden_passage_unknown`, with the entry's index), and
while a replica still runs a build without the columns (503 `rollout_incomplete`: an older build would serve a shown
passage as hidden, or drop the choice on its next write).

- **Stored on the document.** `hidden_visible`, `hidden_visible_by`, `hidden_visible_at` and `hidden_reviewed` (every
  detected passage the person saw when choosing) are sticky columns: every write carries them, whatever its text. A
  passage counts as shown only while the text still holds it, since spans verify against the text they serve.
- **Chunks follow.** When the choice changes a chunk's `hidden`, the edit copies the revision's chunks in place with the
  new flags (`chunks.copy_revision` with `ChunkFlags`, one entry per `chunk_idx`; a chunk the flags do not name is
  written hidden), the index rows first for the chunks it shows, then writes the row over them. A choice that changes
  no flag writes the row alone.
- **Audited.** The edit audits `knowledge.hidden_visible` with the hashes and counts, never the text. A write that
  brings a detected passage nobody reviewed into a reviewed document audits `knowledge.hidden_text_new` once, and the
  list row says `hidden_new_since_review`.

### Recheck

Documents written before their extractor checked for hidden text read as not checked. `knowledge.ingest recheck_hidden`
queues a job for one live document with a stored original (409 `no_original` without one, 422 `not_extracted` for text
no extraction checks, 422 `recheck_fields` for a field that describes an upload), carrying the document's identity and
actor and its revision as the expected one. The job extracts the original again, renders it as the live text was
rendered (blocks for an ingested file, Markdown for a synced one) and compares the text with the live revision's
exactly, not by `content_sha256`, which folds whitespace and NFKC forms while the spans are offsets into the text: a
difference fails the job `text_changed` and publishes nothing. Otherwise it publishes the same revision again, under the
source's claim, through the internal route `internal:recheck-hidden`, which the document review lets through:

- **Re-flag.** The revision's chunks are copied with flags from the new spans, as a review's edit copies them, or kept
  when no flag changes.
- **Re-cut.** A synced document whose new spans change its section split (a hidden line that reads as a heading,
  `hidden_text.shape_changed`) is cut again with the passages apart, each chunk's stored vector reused when its embedding
  input is unchanged. An ingested document's chunks follow its blocks, which a hidden passage never opens.
- **Rolling upgrade.** The request waits for the whole fleet (503 `rollout_incomplete`): an older worker would read the
  job as an upload and publish a new revision.

`loom docs recheck-hidden` counts the not-checked documents per namespace (`knowledge.inspect hidden_text`), and with
`--apply` queues the jobs a few at a time from the `knowledge.list hidden_not_checked` listing, keeping its progress in
`~/.loom/recheck-hidden/` for `--resume`. With `--json` its standard output is one JSON object per namespace.

## Coverage

`knowledge.covering` (`server/knowledge/app/covering.py`) answers the sections that
describe a file or a symbol, nearest first, from one read of `loom.document_anchors`.

**Repository first.** `code_readers.readable_repo` resolves the reference (an id, a code
namespace, owner/name, a remote URL) and admits the trunk code namespace as a viewer
read, failing closed. An unknown repository, one the caller cannot read, an entry with no
repository id and an unread registry (noted `repo_registry_unread`) take one path: no
row, `checked` reads `not_checked` for the reason `unknown`, and no anchor, document or
mark is read. The take-up read, which does not need the repository, runs beside the gate
and is dropped.

**Where a path looks.** An anchor row's sort key is `(org, code_namespace, path,
qualified_name, namespace, source_uri, anchor_key)`. A symbol anchor sits at its file and
qualified name, a file anchor at its file and `''`, and a glob at its literal directory
prefix and `'#<class>:<key>'` (`anchor_globs.compile_glob`). `anchor_globs.buckets(path)`
is its inverse: for each directory of the path, `''` first, the subtree, every dot-suffix
of the base name (`a.test.ts` gives `.ts` and `.test.ts`), the base name and the regex
class, and the root's `#all:`. A path lookup reads the anchors on the path and at its
buckets, about 60 point ranges for a ten-deep path; a `#regex:` row is kept only when its
RE2 matches a looked-up file (`arrayExists` in the statement). A symbol lookup resolves
the name on the code index first (`memory_links.symbol_definitions`: one read keeps the
first 200 definitions the name and the file of `path#Name` select, in path order, and says
when it held more, counted before overloads collapse to one definition; the statement
applies `anchor.names_symbol` and `anchor.path_matches` before its `LIMIT`, so the
definitions of a common bare name never fill it) and reads each definition, the names that
enclose it (split on `.` and `::`, at most four), its file's file anchors and its file's
buckets.
It keeps at most 50 definitions in path order, while their points fit one bound parameter
(`ch_params.FIELD_BYTES`, about 20 definitions twelve directories deep), and notes
`symbol_definitions_capped` when a read or a cut leaves one out. A path whose own buckets
pass that bound, such as 45 directories of 20 characters, reads no anchor and is noted
`path_buckets_capped`.
`test_buckets_find_every_glob_that_matches` holds the two functions together over a
corpus of globs and paths.

**Scope in the statement.** The read is bounded by `namespace IN scope`. `namespace`
follows `qualified_name` in the sort key, so it narrows the point ranges; on a path range
it is a filter. Either way the `LIMIT` (2,000, ordered by kind and glob rank,
`anchors_capped`) is never spent on rows the caller cannot read. The hook scope is the
trunk code namespace, the session namespace and the namespaces and collections the caller
took up (`namespace_membership.taken_up_document_namespaces`, at most 500,
`take_up_capped`); the request's `namespaces` widen the read only, each checked by
`readable_namespaces`. A failed take-up read leaves the trunk and the session
(`take_up_unread`). The filters on columns outside the key (`tombstoned_at`,
`resolvable`, `glob_class`) run after `FINAL`, so a tombstoned newest version hides its
older live ones, and an anchor a writer who could not read the repository declared never
covers.

**Take-up of collections.** Beside a token's claim and an acknowledged grant,
`taken_up(..., visited=)` counts the caller's own personal collection, which takes no
grant (`sharing.owns_personal`), and a visit (`loom.namespace_visits`, written by
`namespace.mark_seen`) to a namespace the caller holds no live grant on: the act that
takes up a collection reached through an ancestor's, a group's or the org's grant; the
visits are read a form field's worth of namespaces a statement. A grant someone sent stays
not taken up until a visit after it. Memory reads keep `kinds="memory"` and no visits, so
what a context pack reads does not change. `namespace.list_mine` and `collection.list`
answer `in_sessions` for each collection kind the knowledge fan-out spans, from one
`taken_up` read per page; `collection.list` runs it beside its labels and counts.

**Rows.** Candidates collapse to one per `(namespace, source_uri, section_key)` by
`covering_rank.anchor_order` (symbol, file, glob; the higher glob rank; the most
deliberate channel), before anything is counted. One concurrent round then reads the
page: the live rows (`hit_documents.page_rows`, which leaves out a withheld copy), the
Postgres heads under that authority (`pg_documents.serving`, a head deleted there drops
the row), the marks (`marks_read.marks_for`, then `served`) and the repository's check
state. Each ClickHouse read of the page binds a form field's worth of addresses a
statement, so a page of 2,000 documents (about 140 KB of addresses) takes a few. A
candidate whose document is not read is dropped, so a deleted document's leftover anchors
stay invisible; `total` counts what passed. A row knows its section's key, so its code
state reads the marks and tracking anchors of that key, its empty-bodied ancestors' and
the document level's (`marks_read.section_view_by_key`), never a sibling's on the same
heading path, and the document level reads only its own, not the preamble's. Its mark is
the section's code mark (the document level's code mark, else its source mark; the
demoting one first), and its `location` comes from `mark_notes.location`. For an agent,
once the rows name each document's owner and protection, `document_rules.read_verdicts`
judges every document that is not a repository's, so its notes and edit lines word the
caller's write mode; a person's verdict is `publish`, with no rules read. Rows are
ordered by `covering_rank.row_order`: class, glob rank, marked first, sections before the
document level, title, then the address. Each document
is read once (its owner, its sections' lookup, its sections' marks), so placing a row
costs lookups (and for an empty-bodied heading a walk over its subtree), not a scan of its
document; every row is placed and ordered, and only the rows kept after the cut are built.

**Why the hook leaves a row out.** `covering_rank.not_in_hook`, in this order: the
namespace is outside the hook scope (`not_taken_up`), the row is a document of the
repository looked up whose file the client loads by itself (`host_loaded`, from
`instruction_lines.host_loads` and `current_request_client()`; an unknown client counts a
file either client loads), or its only anchor is a glob with no literal directory
(`glob_without_prefix`). `tests/fixtures/host_loaded_paths.json` holds the paths each
client loads.

## The file hook's documents

`memory.for_file` with `include_documents` ends its answer with the document sections
that cover the file read (`covering.hook_documents`), for the coding plugins' file hook.

**One read, beside the memory reads.** The handler names the repository the request is
about by the rule its code links use (`for_file._request_trunks`: the trunk of an
`extra_namespaces` entry, else that of the first `repo:` tag); a request that names none
reads no documents. The documents leg runs in the `asyncio.gather` of the memory reads,
under a 120 ms deadline (`asyncio.timeout`, `statement_timeout` and `stops_when_cut`, so
ClickHouse stops its statements when the task is cut). Past the deadline, or on any
failure, the answer carries no documents field and `degraded` names
`memory.for_file: documents_dropped`; the memory block stands. The request is priced at
the `documents` shape (200 ms); a request that also read the caller's other namespaces is
priced at `own_namespaces`, which covers the concurrent leg.

**Rows.** `covering_rows(for_hook=True)` answers every row the hook offers, ordered as
`knowledge.covering` orders them, in the hook scope and the client the request names
(`X-Loom-Client`). An unknown or unreadable repository answers nothing, with nothing
else read. The first three rows are printed: each row's line (`hook.line`, naming the
writer when an agent wrote the section), the nearest row's pointer when it shows no text
(the checkout's file for a repository document, else a ready-to-run `knowledge.outline`
call with the section's path), and the note of the marks that apply to the section. The
text shown is the first of those rows whose text holds no section with a demoting mark
(for a heading whose own body is empty, none of the subsections its text holds either,
and the heading's note words their code marks) and whose parse offsets say it can
fit the budget (`covering_rank.fits_before_read`), so stale text is never pushed and a
section that cannot fit is never read. When a row before it is passed over for a demoting
mark, its text is labelled as shown in their place (`hook.substituted`). A repository
document of the requested repository whose note words a code mark carries that mark's
checkout lines (the section's own mark first, else the first demoting one of an
empty-bodied ancestor, the document or a subsection, else the first of those), and the
branch sentence follows the same marks.

**One section, not the document.** `documents.section_slice` reads
`substringUTF8(content, start + 1, end - start)` of the live row (the parse offsets count
code points, as `substringUTF8` does) and the row's `hidden_json`, and under the
Postgres authority slices the head's text. For a heading whose own body is empty the
slice runs to the end of its subtree, the subsections that are its text. The slice must
hash to the row's `section_sha256`; otherwise the document changed between the reads and
the pointer prints instead. Only then are the passages the original hid removed
(`hidden_text.served_slice`): the section's hash covers the stored text, theirs included.
A hidden slide or sheet stays, led by its label (`hidden_text.labelled`). Each span over
the slice must verify by position and hash. A record parsed with the spans blanked puts no
section's edge inside a passage, but during a rolling upgrade the hook trusts a record an
older build parsed from the text with its passages in until the reconcile parses the
document again, and there a heading a passage holds opens a section
([rolling upgrades](rolling-upgrades.md)). Spans that do not verify, a span crossing the
slice's edge among them, print the pointer instead, counted in
`loom.knowledge.hidden_spans_stale`. Until that parse, the passage's heading line names
such a section in the row's line, its pointer and `knowledge.covering`, and the anchors
the older build found in passages place rows: that build serves the passages themselves
while both serve. The hook never asks for hidden text. Marker lines are blanked, blank
runs collapsed and each line indented (`covering_rank.hook_text`).

**Budget.** `covering_rank.fit_documents` keeps the marks of a repository document read,
then the rows, each kind under its header, while the headers and the kept pieces fit
`document_token_budget`; the first piece that does not fit and every piece after it are
left out, and the nearest text is kept whole or not at all. The overflow lines (a
ready-to-run `knowledge.covering` or `knowledge.outline` call), the pointer and the branch
sentence print outside the budget; a kind prints, with its overflow line, only when the
budget keeps at least one of its pieces. `rendered` ends with the part after a blank line
and its token estimate is taken over the whole.

**Marks of the document read.** A read of a repository's Markdown file reads that
document's open marks with a page read of its own (`_document_marks`), run beside the
section text and the anchored symbols, and prints each under
`Marked sections in <path> (Loom):`, with the lines the plugin chooses among once it
compares the checkout's copy (`mark_notes.checkout_lines`).

**Anchored symbols.** The symbol anchors and the cited names of the file anchors on the
path resolve on the code index from the file's own definitions
(`memory_links.file_candidates`, which keeps the line span of every overload): their keys
are found through the path skip index and then read under `FINAL`, so a bare name the
whole repository defines, such as `get`, costs only its rows in that file. Each symbol
carries its lines and blob at the indexed head (`memory_links.indexed_files`) and its
sections with the edit line per write mode (`mark_notes.edit_line`), at most 64 pairs and
eight sections a symbol. Only a reader of the repository gets them.

**Escaping.** Every line the leg hands to the agent passes `escape_invisible` once it is
built and before the budget counts it, so a heading, a title, a note quoting a code name
or the agent writer a row's line names reaches the agent with each character that renders
as nothing written as `⟨U+XXXX⟩` (`server/core/invisible_chars.py`, the rule
`skill_format` checks skill packages by, exported to `tests/fixtures/invisible_chars.json`).
A value quoted into a ready-to-run call (`json_literal`) carries those characters, and the
line and paragraph separators, as JSON `\uXXXX` escapes instead, so the call stays valid
and the line escape finds nothing in it.

**Off repositories.** While a repository's Markdown files are not documents, the answer
carries `repository_documents`: the person's notice (`mark_notes.documents_off_notice`,
worded by whether the caller administers the trunk code namespace, the gate
`code.repo.set_documents` takes) and, apart, the agent's instruction not to turn them on.

**Ledger.** The row records `out_documents_shown`, `out_document_tokens`,
`out_document_marks`, `out_document_sections` (a JSON array of
`namespace|source_uri#section_key`, the URI cut at 160 characters) and the argument
`session_document_tokens`, the plugin's printed total for the session.

## Built from

A page's `derived_from` is a set of edges from the page to the documents it was built
from, each with the revision used. Feature: [built from](../features/living-documents.md#built-from).

**Tables.** `loom.document_links` holds one row per version of an edge, keyed
`(org, namespace, source_uri, kind, edge_id)`: the declaring page, then a UUID per edge.
The target is an address (`target_namespace`, `target_uri`) and `target_key`, the first
8 bytes of `sha256(org \0 namespace \0 source_uri)`; an erased target leaves the key 0
and the address blank, so current edges are always keyed by `edge_id`. A version holds
the revision and `content_sha256` used, the state the links leg last saw (`live`,
`revised`, `deleted`, `gone`), the target's revision now and its writer. The reverse
table `loom.document_link_targets`, sorted by target, is written only by
`document_link_targets_mv`: a reverse read takes candidate keys from it and decides on
`document_links FINAL`, matching the exact address, so a stale reverse row or a key
collision names nothing. `document_links.insert` sends
`ch_writes.mirrored_insert_settings()`, so a retried block still reaches the view.

**Writes.** `link_targets.resolve` checks a write's sources before anything is
embedded, with reads shared by every entry of a bulk call: one permission check per
source namespace; for each source namespace, a withheld-copy read when it names a copy
address and a heads read per form field's worth of its addresses; a parse-record read
(`document_parses.currency`, the first revision of each source's live text) per form
field's worth of the sources found; and the declaring pages' live edges, a form field's
worth of pages a read. Every unusable entry is refused with one text, and an unverified
permission answers 503. Under the page's claim,
`link_effects.plan_links` reads the page's edges, takes its source mark from the
wave's open-marks read (`WaveReads`) and plans
`document_links.plan_derived`'s diff into the wave: new edges, carried ones, a rebuild
at the live revision (its part closes `rebuilt`), an older revision (revised, a part
opened at once), dropped sources (ended, their parts closed `source_dropped`). The edge
versions are rows of the wave's `WavePlan.links`, inserted by `mark_writes.write_wave`
with its marks; `link_effects` never inserts. A write whose text is unchanged still
applies the list. A delete leaves the page's edges live and inert: `knowledge.restore`
observes them again, and any other write over the deleted document is a new document,
which names only the sources it sends, so the others end (`LinkItem.inert_edges`).
`knowledge.move` copies the page's live edges to its new address under
new ids (`link_effects.carry_on_move`, in `anchoring.carry_code_state`'s wave) and ends
the edges a deleted document left live there, so the page names each source once; the
edges at the old address stay, inert, with its tombstone.

**Effects.** A write that gives a document a new revision, deletes it or restores it
observes the pages built from it against the hash each edge recorded (a first write of
an address reads nothing: no edge names it): `link_effects.source_changes` reads the
edges naming the wave's documents once, and `write_effects` composes every effect on a
page into one version, in claim waves of 100 (`for_each_claimed_wave`, `wait_s=0`). It
writes at most `INLINE_DOCS_MAX` pages inline; the rest, and the pages another holder
kept, become reconcile focus items, whose step runs `link_pass.observe_documents`. An
observation of a page that is not live is skipped. A part is raised only on a transition
(`document_links.observe`): a newer revision whose hash differs, a deletion, a target
gone, or a revised source that moved on again; a reindex or a same-revision edit raises
nothing, and a source back to the text used marks its part `returned`. A source part's
key is its `edge_id` and its `row_version` the edge's version read under the claim.

**The links leg.** The `code_doc_anchors_reconcile` pass gives a fifth of its budget to
`link_pass.verify_links`, which pages each org's live edges from the `links` cursor with
`key_range_where` (`slice_end` without `FINAL`, then `page`), observes each live page's
edges against their targets' heads, and writes again an edge whose reverse row is
missing (`document_links.indexed_keys` looks up each edge's whole reverse key). After a
full cycle that wrote nothing it rests `LINKS_REST_S`; a cycle that wrote something runs
again on the next pass. It is the backstop for an older build's writes, a crash between
a publish and its effects, a failed view write and an erasure's scrub.

**Reads.** `marks_read.marks_for` reads the page's edges beside its two rounds
(`links_read.page_served`: `page_links`, then `serve`): one readability read
(`link_targets.readable`: VIEWER reach and not a withheld copy) for every source of the
page and one title read for the readable live ones. A failed links read is noted
`links_unread` and leaves the sources out (`derived_from` is null on `knowledge.get`),
never the code marks. A source the reader cannot read, or one gone, is served by its
state alone, with no address, title or revision, and its note is worded from the served
view (`mark_notes.source_clause`). `use_guidance.document_guidance(built_from=...)` sets
`freshness.source`, the worse of it and a sync state. `knowledge.inspect` serves
`derived_from` and `derived_into`, the readable live pages naming the document: one
reverse read takes the first 101 edges of each document, and a document left short of
101 pages with edges left (a deleted page keeps its edges live) reads twice as many
again, while a read takes at most 10,000 edges.

**Confirm.** `link_confirm.confirm_sources` checks that the caller reads every
`seen_source` before any part is looked up (a grant it could not read answers 503, not
the final 403), then compares each with the source's head read under the page's claim:
the live revision (the last, with `deleted`) closes its part and re-anchors the edge at
that revision; any other is a conflict and nothing of the call is written. A `mark_id`
entry closes the parts that name no source once every part that names one is closed by
the same call. An entry that names more than one of `seen_commit`, `seen_source` and
`mark_id` is refused (`forms_combined`) before any read, as one of them would be
dropped.

**Erasure.** `living_documents.delete` first scrubs every live edge outside the scope
that names a document in it (`steps_living_documents.scrub_link_targets`: a version with
the address blank and the key 0, read through the reverse table), then deletes both
tables' rows the scope declares or names; a user scope also deletes, whole, each edge
the user wrote a version of and each whose newest version still names the user's
document (an ended one, which the scrub leaves), so an older live version naming another
owner never serves again. The scrubbed pages become reconcile focus items, so the links
leg marks them `gone`. The links cursor is reset when it names an erased document, and
the tombstone purge pages both tables.

## Replaces

A `replaces` link is an edge of kind `replaces` in the same tables, from the replacing
document to the replaced one. Feature: [replaces and renames](../features/living-documents.md#replaces-and-renames).

**Declaring.** A link has two declarers: a write's `replaces` field, and the frontmatter
keys `replaces` and `supersedes` (`frontmatter.link_entries`), recorded on each edge as
`declared_by`. `document_links.parse_address` reads an entry: a `source_uri` in the
declaring namespace, `knowledge:<namespace>/<source_uri>`, or, for a repository's own
document, a path relative to it or to the repository's root that never leaves the
repository. `link_targets.resolve` checks the field before anything is embedded: WRITER
on the target's namespace (implied in the declaring one; an unverified answer is a 503),
checked on its own even where a source of the same write names the address, and a target
that is live, already named by a live replaces edge of the declaring document (a link
outlives its target's delete: only the replacer ends it), or deleted in the declaring
namespace and held by no one user (a rename that deleted first), never a withheld copy.
Any other entry is refused with one 422, `replaces_unknown`, whose text is the same for
every cause. The frontmatter half
runs at every parse, inside `link_effects.plan_links` (`link_targets.frontmatter_targets`),
and never refuses: an entry not linked is a `link_warning`, stored on the parse record and
answered by the write. A write whose record stays current writes it again when its
warnings changed (`RevisionPlan.kept`): the writer's grants decide them. The grant on
another namespace is checked only inside a request (`invocation.call_transport()`): a
sync's or a worker's parse keeps a stored edge to it, else warns `unverified`, so a parse
with no caller never gains a writer's reach.

**Planning.** `document_links.plan_replaces` takes the stored edges, the field (None keeps
the edges it declared) and the frontmatter (None, a failed parse, keeps its edges): the
union by address, the field winning a tie of `declared_by`. A dropped edge is ended and a
changed declarer writes a new version. A delete ends every replaces edge the document
declares (`end_all`). A write whose text is unchanged, and `knowledge.update_metadata`
with `replaces`, still apply the field.

**Effects.** Each new edge adds a `CloseReplaced` effect on its target: `write_effects`
closes every open mark of the target, code and source, `replaced`, with the edge's id in
`replaced_edge`, in the name of the replacer's writer, in the claim waves of the source
effects. While a live edge names a document no mark opens on it: `anchoring` plans none
(`MarkPlanInput.replaced`), its own write records its sources but raises no source part
(`link_effects.plan_links`, which reads S2 only when a part would be raised), the follow
leg writes no raise (`anchor_subject.write_edits`) and a source observation skips it.
The links leg ends an edge whose declaring document is no longer live or whose target is
gone (`EndReplaces`), and closes the marks a crash left open on a target.

**Upgrade.** The edges come with `PARSE_VERSION` 5. The reconcile leg re-parses the
documents parsed before, and its `plan_links` call with frontmatter-only items creates
their frontmatter edges; field edges exist only from writes. An older build keeps no
frontmatter edge in step with its text, so a parse over a record of an older version reads
the document's edges even when neither text names a link (`LinkItem.older_record`), and
ends an edge whose key that build's edit dropped.

**Reads.** `links_read.page_links(..., replaced_by=True)` reads, beside a page's own
edges, the live replaces edges naming its documents (S2), only for the marks reads that
serve a replacer (`marks_for(replaced_by=True)`: a get, a search page, a mark's history),
and `links_read.serve` picks each document's replacer: of the live ones
(`page_documents`), one the reader reads first, then the newest edge version. One the
reader cannot read is served as `readable: false` alone. A hit with a replacer ranks
below its peers as a demoting mark does, its note leads with the replaced line
(`mark_notes.replaced_line`) and its guidance gives the reason `document_replaced` with
`next_step: "recheck_source"`. `knowledge.get` answers `replaced_by`, also on
`found: false`, and `replaces`; a list row answers `replaced_by`
(`links_read.replacers`), and a list whose links read fails serves its rows without it
and notes `links_unread`. A mark's history (`knowledge.inspect`) names the document whose
link made each `replaced` close (`CloseOut.replaced_by`): with `include_ended`,
`page_links` also reads the ended replaces edges naming the document, and `serve` maps
each edge id to its declaring document as the reader may know of it. `exclude_replaced`
adds S5 (`document_links.replaced_targets_sql`: a `NOT IN` over the reverse table's range
of the listed namespaces, decided on `document_links FINAL`, binding its own org and
namespaces) to the list and folder statements and to a stale list's document term; a
mirrored copy is never a target, so the mirror leg is unchanged.

## Resting on decisions

A `rests_on` link is an edge of kind `rests_on` in the same tables, from a document to a
decision of the memory plane: its `target_namespace` is the decision's namespace and its
`target_key` the hash of its `decision:<hex>` key (`target_key(org, namespace, key)`),
never a document. Its decision mark is a document-level mark of cause `decision`, one part
per decision keyed by the decision's address (`<namespace>/decision:<hex>`), closed
`confirmed`, `decision_dropped` (the document no longer names it), `decision_returned`
(back as the document last saw it) or `decision_gone` (its key holds no row: erased or
purged). Feature:
[resting on decisions](../features/living-documents.md#resting-on-decisions).

**Readers before writers.** Migration `252_decision_mark_cause.sql` appends the two enum
values, and a build that writes them waits for `fleet_at(ch, DECISION_LINKS_MIGRATION)`
([rolling upgrades](./rolling-upgrades.md), rule 320). Every build at or above it reads
them: `anchoring._links` keeps only the `LINK_KEYS` pairs of a parse record and
`_decision_pairs` reads the `decisions` ones; `LinkWave.load` reads `rests_on` edges, and
the planners of `replaces` and `derived_from` read only their kind, so a revision that
keeps the `decisions` frontmatter key leaves the edges as they are. A revision that
removes the whole key (`anchoring.drops_decisions`: the previous record named decisions,
the new parse names none) ends them and closes the decision parts `decision_dropped`
(`LinkItem.drops_decisions`, `LinkWave.close_decisions`); a delete ends them, and an
identity move carries them to the new identity (`_item_diff`). The links leg observes no
`rests_on` edge against a document head: it only writes one again whose reverse row is
missing (`link_pass._page_effects`). The tombstone purge and the erasure bind the
three-value enums (`document_purge._KIND`, `steps_living_documents._EDGE_KEY`).

**Confirm.** A confirm entry with `seen_decision` (or a `mark_id` of a decision mark) is
planned by `decision_confirm.plan` under the document's claim. It refuses a `section`
other than the document level (422 `section_not_document`), checks VIEWER on each named
decision's namespace (`authz.row_reach`, then `decision_targets.reader_view`; an
unverifiable grant is a 503) and answers a decision the caller cannot read with 403
`cannot_read_change` naming no key. It reads each decision's state now
(`decision_targets.key_states`): a version that is not the decision's ordinal now is 409
`decision_changed` with `version_now`, and nothing of the call is stored. Otherwise each
named part closes `confirmed` and its edge gets a new version at the decision's version
and digest now, its `target_user_id` from `document_links.edge_user`, so a user erasure
deletes the edges to that user's decisions and never another writer's.

**Reads.** `knowledge.list` narrows a stale list by `cause` (one predicate on the open
marks) and lists the documents that rest on one decision with `rests_on`
(`document_links.resting_term`, a prefix read of the reverse table by
`(org, target_namespace, target_key, kind)`). A decision part serves no `change_kind`
and no repository: a decision's change is named only in its reader's scope, so the
caller is served `change_readable: false` and the mark's `cannot_check_note`.

## Invariants

- The engine imports only the code plane and `server.core`; the memory plane imports the
  code plane's engine
  (`tests/unit/test_package_contracts.py::test_the_follow_engine_imports_only_the_code_plane_and_the_core`).
- A subject's cursor names never change: a rolling upgrade's previous build reads and
  writes the same ones.
- A subject writes each move as a version above the row the engine read, so a write
  made since that read is kept.
- A source's claim key is `knowledge-source:{org}:{namespace}:{source_uri}` in every
  build: a rolling upgrade's previous build takes the same key where it takes one.
- Marks are written only under the document's claim, episodes before open marks, and an
  "open" read touches `loom.document_open_marks` alone.
- A re-parse of unchanged text raises no mark: the reconcile can run at any time.
- A mark reaches a reader only through `marks_read.served`, and a note only from the
  served view.
- A page's marks cost at most two dependent read rounds, and one authorization check per
  code namespace.
- A confirm writes nothing until every entry's note, address, commit and repository were
  checked, and nothing at all when one entry conflicts; a close over MCP records `mcp`.
- `documents.directory_entries` cuts addresses in UTF-8 bytes, and `doc_lines.split_lines`
  is the only definition of a line.
- Grep's condition, its candidate lines and RE2 come from one `GrepMatcher`
  (`grep_match.build`), and a call stops only between documents or at a matching line.
- A coverage lookup reads nothing past an unknown or unreadable repository, bounds its
  anchor read by `namespace IN scope` in the statement, and counts a section once, after
  every gate.
- The file hook never shows text that holds a section with a demoting mark, reads one
  section's slice and only when its offsets fit the budget, and escapes every line it
  hands to the agent; a request without `include_documents` gets the answer it got
  before.
- Every edge version and source-mark version is a row of a wave plan written under the
  declaring page's claim; a reverse read decides on `document_links FINAL`, never on the
  reverse table alone.
- No address enters `loom.document_marks`: a source part stores its `edge_id` and revision
  numbers, and a reader is told the address only through the served view.
- An agent's act on a protected document is refused before anything is stored, and the
  verdict that decides is taken inside the source's claim; the rules it reads are never
  cached.

## Source entry points

- `server/knowledge/domain/section_split.py`: `detect_sections`, `hashed_sections`,
  `blank_markers`, `frontmatter_end`.
- `server/knowledge/domain/sections.py`: `keyed`, `SectionLookup`, `resolve_address`.
- `server/knowledge/domain/frontmatter.py`: `read_frontmatter`.
- `server/knowledge/domain/anchor_grammar.py`: `parse_document`, `repository_scope`.
- `server/knowledge/domain/anchor_plan.py`: `to_resolve`, `plan`.
- `server/code/domain/anchor_globs.py`: `compile_glob`, `buckets`.
- `server/knowledge/app/anchoring.py`: `plan_revision`, `resolve_anchors`, `write_plans`.
- `server/knowledge/app/document_effects.py`: `after_publish`, `after_publish_many`,
  `after_delete`.
- `server/knowledge/app/anchor_views.py`: `read`, `outline`.
- `server/knowledge/store/document_parses.py`: `is_current`, `current_semi_join`,
  `page_parses`; `server/knowledge/store/document_anchors.py`.
- `server/code/app/anchor_follow.py`: `follow_to`, `follow`, `retry_unparsed`,
  `recheck_rows`, `catch_up`, `AnchorSubject`.
- `server/code/app/anchor_reads.py`: `RepoReads`, `MirrorLimits`, `Cursor`.
- `server/code/domain/anchor_rows.py`: `FollowRow`, `Move`, `FileRead`.
- `server/memory/app/code_link_recheck.py`: `MEMORY_LINKS`, the memory link recheck.
- `server/knowledge/domain/marks.py`: `raise_parts`, `close_parts`, `episode_id`;
  `server/knowledge/domain/anchor_check.py`: `gate`, `PassDetail`, `check_state`;
  `server/knowledge/app/check_state.py`: `check_states`.
- `server/knowledge/app/mark_writes.py`: `for_each_claimed_wave`, `claimed_wave`;
  `server/knowledge/store/document_marks.py`.
- `server/knowledge/workers/doc_anchors.py`: `run_pass`, `run_reconcile_pass`;
  `server/knowledge/app/anchor_pass.py`: `follow_all`;
  `server/knowledge/app/anchor_subject.py`: `DocumentAnchors`;
  `server/knowledge/app/anchor_baselines.py`; `server/knowledge/app/anchor_reconcile.py`:
  `reconcile`, `focus`; `server/knowledge/app/anchor_lag.py`: `refresh`.
- `server/knowledge/app/marks_confirm.py`: `plan_confirm`, `apply`;
  `server/knowledge/app/client_channel.py`: `resolve`; `server/knowledge/app/mark_refs.py`:
  `settled`; `server/observability/invocation.py`: `call_transport`.
- `server/knowledge/app/marks_read.py`: `marks_for`, `served`, `section_view`,
  `section_view_by_key`, `with_history`;
  `server/knowledge/app/hit_marks.py`: `read`, `apply`, `mark_passages`;
  `server/knowledge/domain/mark_notes.py`: `TEMPLATES`, `hit_note`, `get_line`,
  `once_per_reply`; `server/knowledge/domain/text_owner.py`: `text_owner`.
- `server/knowledge/app/list_living.py`: `select`, `Selection`, `stale_since_page`,
  `read_living`, `Living`; `server/knowledge/app/marks_read.py`: `page_checks`,
  `repo_namespaces`; `server/knowledge/app/inspect_living.py`: `anchor_totals`,
  `repositories`, `trend`; `server/knowledge/app/worklist.py`: `stale_sections`.
- `server/knowledge/domain/document_review.py`: `ROUTES`, `decide`, `covering_prefix`,
  `SCOPE_SETTERS`; `server/knowledge/domain/review_rules.py`: `prefixes_change`;
  `server/knowledge/app/document_rules.py`: `judge`, `judge_all`, `judge_scope_change`,
  `read_verdicts`, `require_person`, `require_review_ready`, `set_namespace_rules`;
  `server/knowledge/app/protection.py`: `protection_fields`.
- `server/core/tombstone_purge.py`: `purge_tombstones`; `server/core/key_range.py`:
  `key_range_where`.
- `server/knowledge/app/source_claims.py`: `claim_source`, `claim_sources`,
  `holding_source`, `heads_under_claim`, `ClaimNested`; `server/core/leases.py`:
  `holding_all`.
- `server/knowledge/app/writes.py`: `prepare_text`, `commit_text`,
  `_store_bulk_under_claim`; `server/knowledge/domain/write_outcome.py`: `Outcome`,
  `live_of`.
- `frontend/src/lib/guardedWrite.ts`: `CREATE_ONLY`, `overRevision`, `conflictOf`,
  `liveConflict`, `changedSinceListed`, `useOpenedRevision`;
  `frontend/src/components/WriteConflictNotice.tsx`.
- `server/knowledge/app/list_directory.py`: `list_directory`, the folder listing and its
  cursor; `server/knowledge/store/documents.py`: `directory_entries`, `list_rows_at`.
- `server/knowledge/domain/list_filters.py`: `DELIMITER_EXCLUSIVE`, the filters that refuse
  `delimiter`; `server/knowledge/domain/doc_lines.py`: `split_lines`, `select_lines`,
  `LineIndex`.
- `server/knowledge/app/grep.py`: `handle_knowledge_grep`, the page and its bounds;
  `server/knowledge/domain/grep_match.py`: `build`, `candidate_lines`, `scan_rows`;
  `server/knowledge/store/document_grep.py`: `grep_keys`, `grep_rows`, `grep_texts`.
- `server/knowledge/app/covering.py`: `covering_rows`, `covering_scope`,
  `handle_knowledge_covering`; `server/knowledge/domain/covering_rank.py`: `anchor_order`,
  `row_order`, `not_in_hook`; `server/knowledge/store/document_anchors.py`:
  `covering_candidates`; `server/identity/app/namespace_membership.py`: `taken_up`,
  `taken_up_document_namespaces`; `server/identity/store/namespace_visits.py`: `visited`;
  `server/memory/domain/instruction_lines.py`: `HOST_LOADED`, `host_loads`.
- `server/knowledge/app/covering.py`: `hook_documents`; `server/knowledge/domain/covering_rank.py`:
  `fit_documents`, `fits_before_read`, `hook_text`; `server/knowledge/domain/mark_notes.py`:
  `hook_row_lines`, `edit_line`, `checkout_lines`, `overflow_line`,
  `documents_off_notice`; `server/knowledge/store/documents.py`: `section_slice`;
  `server/memory/app/for_file.py`: `_documents`, `_request_trunks`;
  `server/core/invisible_chars.py`: `escape_invisible`, `json_literal`.
- `sdk/python/loom/cli_docs.py`, `cli_docs_files.py`: `loom docs ls | cat | grep`, `enable`,
  `CLI_TEXT`, `resolve_document`; `sdk/python/loom/cli_docs_marks.py`:
  `loom docs stale | confirm`, `StaleListingRow`; `sdk/python/loom/_checkout.py`:
  `origin_repo`, `trunk_ref`, `checkout_verdict`, `CheckoutCopies`;
  `sdk/python/loom/cli_docs_covering.py`: `loom docs covering`.
- `server/knowledge/app/drafts.py`: `open_rows_for`, `open_drafts_for`, `reviewed`,
  `waiting_counts`; `server/knowledge/domain/drafts.py`: `clears_of`, `after_draft`,
  `open_draft`; `server/knowledge/store/document_drafts.py`: `open_rows`, `open_counts`;
  `server/knowledge/app/worklist.py`: `document_drafts_waiting`, `with_open_drafts`.
- `sdk/python/loom/cli_docs_review.py`: `loom docs drafts`, `diff`, `publish`, `reject`,
  `protect`, `unprotect`, `review-policy`; `sdk/python/loom/_invisible.py`: `escape`.
- `frontend/src/views/library/DraftReview.tsx`, `DraftList.tsx`;
  `frontend/src/views/admin/DocumentDrafts.tsx`; `frontend/src/lib/lineDiff.ts`;
  `frontend/src/lib/invisibleChars.ts`.
- `integrations/claude-code-plugin/lib/doc-sections.mjs`: `hashedSections`, `sectionFinder`,
  `textSha256`; `integrations/claude-code-plugin/lib/doc-context.mjs`: `checkoutVerdict`,
  `compareCheckout`, `withCheckout`.
- `frontend/src/components/docs/DocsCovering.tsx`: Explore's Docs covering.
- `sdk/python/loom/integrations/_stale_signal.py`: `stale_signal`, the stale signal the
  Python LangChain, LlamaIndex and DSPy retrievers and the Python Google ADK memory
  service copy into their documents' metadata;
  `sdk/typescript/src/integrations/langchain.ts`: `LoomKnowledgeRetriever`.
- `server/operations/applied_fields.py`: `APPLIED_FIELDS`, checked against the registry
  by `scripts/codegen/common.py::applied_fields`; `sdk/python/loom/_not_applied.py` and
  `sdk/typescript/src/not-applied.ts` raise on an answer that did not apply a field.
- `extractor/loom_extractor/hidden.py`: `REASONS`, the thresholds, `Passages`; each format's
  rules in its parser module.
- `server/knowledge/app/document_checks.py`: `run_checks`, `CHECKS`, `after_key`;
  `server/knowledge/domain/check_rules.py`: `CODES`, `encode_cursor`, `page`, `precision`;
  `server/knowledge/domain/md_links.py`: `links`, `target`.
- `server/knowledge/domain/document_links.py`: `observe`, `plan_derived`, `target_key`;
  `server/knowledge/store/document_links.py`; `server/knowledge/app/link_targets.py`:
  `resolve`, `readable`, `heads`; `server/knowledge/app/link_effects.py`: `plan_links`,
  `source_changes`, `write_effects`; `server/knowledge/app/link_pass.py`: `verify_links`,
  `observe_documents`; `server/knowledge/app/links_read.py`: `serve`, `derived_into`;
  `server/knowledge/app/link_confirm.py`: `confirm_sources`.
- `server/knowledge/domain/document_links.py`: `plan_replaces`, `parse_address`, `end_all`;
  `server/knowledge/app/link_targets.py`: `frontmatter_targets`;
  `server/knowledge/app/links_read.py`: `replacers`; `server/knowledge/store/document_links.py`:
  `replaced`, `replaced_targets_sql`.

## Related

- [Memory architecture](memory-architecture.md), [code index architecture](code-index-architecture.md),
  [document extraction](document-extraction.md#hidden-text).
- [Memories linked to code](../concepts/memory.md#memories-linked-to-code).
- [Concurrent edits of knowledge documents](../features/knowledge.md#concurrent-edits), [storage authority](storage-authority.md#knowledge-documents).
