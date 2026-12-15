# Knowledge documents

A knowledge document is text an agent looks things up in: a runbook, a specification, a README. It is stored whole
in `loom.documents`, split into sections and windows in `loom.chunks`, and each chunk is embedded for search. A memory
is one claim under a key that Loom judges against its peers; a document is searched, outlined and cited by passage.
Put the document in knowledge and a short claim pointing at it in memory. A memory value over a couple of kilobytes
belongs here ([writing memories](./memory/writing.md)). A plan or a handoff for work in progress belongs in a session
brief or a task instead ([plans and handoffs](./plans-and-handoffs.md)).

## How do agents search documents beside their code?

Register a document source on the repository's trunk code namespace. Its synced documents
carry the repository's `repo:<id>` tag, so repository-scoped searches can retrieve its
runbooks and specifications. The source-sync worker must be enabled, and the caller must
be allowed to read that namespace. See [document sources](#document-sources) and
[repository scope in unified search](./unified-search.md#loom_search).

A repository's own Markdown files need no source. With
`code.repo.set_documents` the code ingest pass keeps one document for each selected file
in the same namespace, at `repo-doc:<repo id>:<path>`, tagged `source-kind:repo_file` and
`repo:<id>`, with a link to the code host and the date of the commit that last changed
the file. `knowledge.search` reads them when `namespaces` names that namespace, beside
any collection the call names. See
[Markdown files as documents](code-index/repositories.md#markdown-files-as-documents).

This groups the repository's documents for retrieval. The
[memory-to-symbol links](../concepts/memory.md#memories-linked-to-code) track memories
against changing definitions; they do not turn every document into a symbol-linked memory.

## How do agents connect a memory to a source document?

Store the full text with `knowledge.add` and put a short claim with its `source_uri` in
memory. The agent supplies that reference; a document and a memory remain separate records.
Use [unified search](./unified-search.md) to retrieve both, then `knowledge.get` or
`knowledge.outline` to open the cited document. A changed document needs its own update
with `knowledge.upsert`; the memory claim is revised separately through the
[memory write operations](./memory/writing.md).

For a claim your agent writes, `memory.set` accepts `source_resource_id` and
[`memory.provenance`](./memory/history-and-provenance.md#who-wrote-it-actor-and-source-class)
returns that pointer. The writer supplies it; storing it does not verify that the
document supports the claim.

The [knowledge factory walkthrough](../use-cases/knowledge-factory.md#run-a-knowledge-factory-walkthrough)
shows how to compare that pointer with the current runbook revision.

The [read-only Python walkthrough](https://github.com/ClickHouse/loom/blob/main/sdk/python/examples/README.md#fact_document_evidencepy)
retrieves an existing fact and a caller-selected document section, preserving the
returned provenance and passage fields for operator review. It makes no model call
and leaves support unevaluated.

[`loom decisions extract`](./tasks-and-decisions.md#extract-decisions-from-a-document)
is a separate operator command for decisions stated in a document. It checks quotations
against the document text, checks the claims with the configured model, and writes
decisions with a source reference of the form
`knowledge:<namespace>/<source_uri>#<section breadcrumb>`. It calls the model even in a
dry run. Open the cited document with `knowledge.get`, or select a section with
`knowledge.outline`.

[`memory.evidence`](./memory/history-and-provenance.md#evidence-which-turns-a-fact-came-from)
returns source conversation turns and consolidation lineage. Document search returns
passages with their own citations; a passage retrieved beside a memory does not by itself
establish that it supports the memory. The extractor's section reference does not add
document quotation spans to `memory.evidence`.

## What Loom does with a document

1. **Stores the text and, optionally, the original file.** `knowledge.add` takes
   `content` as a string plus a `source_uri`, which is the document's stable identity
   and the thing an agent cites. `original_bytes_b64` (with `original_filename` and
   `blob_content_type`) keeps the uploaded file beside the extracted text: a catalog row
   in `loom.document_blobs` addressed by its SHA-256, with the bytes in that row or in a
   bucket ([where originals are stored](#where-originals-are-stored)), so a person can
   download exactly what they uploaded.
2. **Chunks it on its structure.** The text is split on its headings and windowed
   inside each section (`LOOM_KNOWLEDGE_CHUNK_SIZE` characters, stepping by
   `LOOM_KNOWLEDGE_CHUNK_STRIDE`, so consecutive windows overlap). A document with no
   headings is windowed over its whole text. Headings follow CommonMark's block
   rules: `#` lines and a line over an underline of three or more `=` or `-` (a
   shorter one is text here), plus one-line `<h1>` to `<h6>`; a list item, a
   thematic break and any line inside a fenced code block or an HTML block are
   never headings.
3. **Indexes each chunk with its context.** A chunk's context is the title, the
   `description` and its heading breadcrumb ("Deploy > Rollback > Cloud"), stored
   with the chunk. The vector is computed over the context prepended to the chunk
   text, and the lexical leg scores the context's words with the text's. The stored
   chunk text stays unchanged, so snippets read naturally, while both legs know where
   the passage sits: a "Refunds" section of the "Lantern handbook" matches a query
   naming Lantern, though the section never does.
4. **Serves it through search, outline and whole-document reads**, described below.

A fixed window can cut a procedure in half and embed the second half without its heading. Chunking on headings keeps
a section the unit of retrieval, and the breadcrumb tells a hit where it came from. Chunk sizes are uneven as a result.

### Source link and source date

`knowledge.add`, `knowledge.upsert`, each `knowledge.bulk_add` entry and
`knowledge.ingest` take two optional fields that say where a document came from:

| Field                | Value                                                                                   | Stored as                             |
| -------------------- | --------------------------------------------------------------------------------------- | ------------------------------------- |
| `source_link`        | An https link with a host and no user name, at most 2,048 characters                    | `metadata.source_link`                |
| `source_modified_at` | When the source last changed: ISO 8601 with an offset, from 1970-01-01 up to 2100-01-01 | `metadata.source_modified_at`, in UTC |

Loom stores the link and never fetches it. Both values are kept in the document's
`metadata`, which `knowledge.get` returns, and on each of its chunks. A link that is not
https, a time with no offset or outside the range, or a `metadata` that names either key
with another value than its field is refused (422) and nothing is written.

`knowledge.get` and each `knowledge.list` row answer both, as `source_link` and
`source_modified_at` (ISO 8601 in UTC), `null` for a document without one. A read checks
what is stored again: a link that is not https with a host and no user name, or a text
that is no such time, is answered as `null`, and `metadata` still shows what the document
holds. On `knowledge.list` a link or a date the document has comes with its row
whether `fields` names it or not; a row of a document without one carries its key only
when `fields` is unset or names it.

A write replaces a document's metadata whole, so an upsert that omits a field stores a
document without it: send the link and the date with every upsert of a document that
has them. `knowledge.update_metadata` has no field for either and keeps both, as do its
`reindex=true`, `loom rechunk`, `knowledge.move` and `knowledge.restore`.

A document a [source](#document-sources) syncs carries the same two keys: the item's
link at the store, when the store reports one a reader may open, and the time the item
last changed. They are `source_*` keys, so on a synced document they stay the sync's
(`SOURCE_METADATA_LOCKED`).

[The `dated_at` column](../architecture/clickhouse.md#the-final-write-rule) holds a
document's date: its `source_modified_at`, or its write time when it has none.

## Operations

All operations are in the [knowledge group](../reference/operations.md#knowledge) of
the operations reference.

| Operation                        | Role   | Does                                                                                                                                                                                                                                                                                                |
| -------------------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `knowledge.add`                  | writer | Store one document and its chunks.                                                                                                                                                                                                                                                                  |
| `knowledge.bulk_add`             | writer | Store up to 500 documents in one call, each as `add` does; with `replace`, each replaces its document.                                                                                                                                                                                              |
| `knowledge.upsert`               | writer | Add or replace the document at a `source_uri`; earlier chunks are superseded.                                                                                                                                                                                                                       |
| `knowledge.search`               | viewer | Hybrid passage search (vector, BM25 and exact keys fused).                                                                                                                                                                                                                                          |
| `knowledge.get`                  | viewer | One document's full text and metadata by `source_uri`, or [a range of its lines](#reading-lines).                                                                                                                                                                                                   |
| `knowledge.list`                 | viewer | Documents of one or more namespaces in pages, by write time or by date, filterable by tag, date and URI prefix, or [a folder](#listing-a-folder).                                                                                                                                                   |
| `knowledge.grep`                 | viewer | Every line of the namespaces' documents that holds a literal string or matches an RE2 regex, in path and line order ([below](#grepping-lines)).                                                                                                                                                     |
| `knowledge.outline`              | viewer | A document's table of contents, and optionally one section's assembled text.                                                                                                                                                                                                                        |
| `knowledge.synthesize`           | viewer | Complete a task over whole documents, or calculate over datasets, with the LLM.                                                                                                                                                                                                                     |
| `knowledge.citations.check`      | viewer | Whether each quote is in the document revision it cites ([below](#checking-a-quote)).                                                                                                                                                                                                               |
| `knowledge.update_metadata`      | writer | Edit `title`, `description` or `tags`; `reindex=true` rewrites the chunks' context; `confirm` [clears a stale mark](./living-documents.md#confirming-a-section-still-holds); `check: false` keeps the document out of the [content checks](./living-documents.md#near-duplicates-and-size-budgets). |
| `knowledge.delete`               | writer | Supersede a document and its chunks.                                                                                                                                                                                                                                                                |
| `knowledge.bulk_delete`          | writer | The same for up to 500 `source_uris`.                                                                                                                                                                                                                                                               |
| `knowledge.restore`              | writer | Undo a delete: the document's last version and its chunks are live again.                                                                                                                                                                                                                           |
| `knowledge.reads`                | viewer | How often agents opened each document over the last `days` (1–30).                                                                                                                                                                                                                                  |
| `knowledge.inspect`              | viewer | A report on the namespace's documents ([below](#inspecting-a-namespaces-documents)).                                                                                                                                                                                                                |
| `knowledge.vector_search_status` | viewer | The namespace's vector search method, the state of its index and what an index costs ([document vector search method](document-vector-search.md)).                                                                                                                                                  |
| `knowledge.vector_search_set`    | admin  | Choose `brute_force` or `hnsw` for the namespace's vector leg.                                                                                                                                                                                                                                      |
| `knowledge.dedup_list`           | admin  | Documents (and, optionally, chunks) of the namespace with identical content hashes.                                                                                                                                                                                                                 |
| `knowledge.dedup_resolve`        | admin  | Supersede one side of a duplicate pair.                                                                                                                                                                                                                                                             |
| `knowledge.ingest`               | writer | Extract an uploaded file and publish it as a document revision (a job).                                                                                                                                                                                                                             |
| `knowledge.ingest_status`        | viewer | A job's state, stage, coverage, warnings, failure and published revision.                                                                                                                                                                                                                           |
| `knowledge.ingest_cancel`        | writer | Stop a job before it publishes.                                                                                                                                                                                                                                                                     |
| `knowledge.formats`              | viewer | The formats an ingest reads, the names that select each, and the upload's limits.                                                                                                                                                                                                                   |
| `knowledge.gaps.list`            | admin  | Questions several users asked that nothing answered ([below](#knowledge-gaps)).                                                                                                                                                                                                                     |
| `knowledge.reports.submit`       | writer | Report a memory claim or document as wrong or outdated, or knowledge as missing ([below](#knowledge-reports)).                                                                                                                                                                                      |
| `knowledge.reports.get`          | viewer | One report, for its reporter or an admin.                                                                                                                                                                                                                                                           |
| `knowledge.reports.list`         | viewer | The report queue without anyone's words: every report for an admin, the caller's own for anyone else.                                                                                                                                                                                               |
| `knowledge.reports.update`       | admin  | Take, release, ask for evidence on, resolve, dismiss or reopen a report.                                                                                                                                                                                                                            |
| `knowledge.reports.evidence`     | writer | The reporter adds evidence references to their own report.                                                                                                                                                                                                                                          |

`knowledge.reads` is hidden from MCP: it is not listed, and
`loom_op` refuses it too; it is callable over HTTP and the SDKs. An agent reaches the
knowledge plane through
[`loom_search`](./unified-search.md), whose knowledge section is a `knowledge.search`.
`knowledge.search` is on no curated listing: an agent calls it through `loom_op`, and the
`all`, `readonly` and `assistant` toolsets list it. `knowledge.grep` is on no curated listing:
an agent calls it through `loom_op`, and the `assistant` toolset lists it. A document's
original file is served by `GET /v1/knowledge.download`
(`org`, `namespace`, `source_uri`, optional `inline`), a plain URL rather than a JSON
op so a browser download works; a document with no stored original downloads as
Markdown built from its text, and the `X-Loom-Download-Source` header says `blob` or
`text`.

A person protects a document from agents' changes with `knowledge.update_metadata`
`protected: true`, or every document under an address prefix with `namespace.register`
`protected_prefixes` ([protected documents](./living-documents.md#protected-documents)).

## Document sources

A namespace's admins register the document sources Loom pulls the namespace's documents
from, and a person named as writer or admin on the namespace itself registers sources
from their own connected account. A grant held through a group, or on a collection above
the place, lets a person write there but is not that standing: a connected source runs
only while its owner holds a grant in their own name on the place, so `add` answers
`CONNECTION_UNAVAILABLE` until an admin of the place names them. A source lives
on the namespace its documents live in, so whoever reads the namespace sees where its
documents come from; only its admins and each connected source's owner change that. Any
shared namespace can hold sources: a team's, a shared collection, or a repository's trunk
code namespace, whose sources' documents also carry the repository's `repo:<id>` tag so
the repository's documentation legs read them. Five kinds are served: `gdrive`, a shared
folder of docs, slides, PDFs, `.pptx` decks and `.docx` documents, read with a service
account the folders are shared to read-only, whose credential is the account's JSON key;
`linear`, the documents of a project tracker's projects, read with a read-only API key of
an account that sees the projects; `notion`, a page store's pages and databases, read with
an integration that has read content access and that the pages and databases are shared
with, whose credential is the integration's token; `recording`, the transcripts of a
meeting store's recordings ([recordings](#a-recording-source)); and `slack`, named public
channels of a Slack workspace, read with the bot token of an internal app
([Slack channels](#a-slack-source)). The
`knowledge_source_sync` worker pulls each source's files into the namespace's documents
([syncing](#syncing-a-source)); `list` says whether this deployment runs it (`enabled`,
`LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED`, off by default).
`LOOM_KNOWLEDGE_SOURCE_SELF_SERVICE_ENABLED=false` turns off the two operations that take
a member's source credential: `add` and `rotate` then answer `SELF_SERVICE_OFF` before any
probe or write, the other source operations still answer, `list` says so (`self_service`),
and the dashboard offers neither. Connected accounts are governed separately: while a
provider's OAuth client is set (`LOOM_CONNECT_GDRIVE_CLIENT_ID`,
`LOOM_CONNECT_NOTION_CLIENT_ID`, `LOOM_CONNECT_LINEAR_CLIENT_ID`), a member can still
connect an account, and its callback stores the account's refresh token. Leave a
provider's client id empty to keep its connections off. The design of connected accounts
and access that follows the store's permissions is in [document
sources](../architecture/document-sources.md).

Open **Settings → Connected accounts** to connect your Google Drive, Notion or Linear
account. Choose **Connect**, complete the provider's consent screen, and return to the
dashboard to see its status. An account email appears only when the provider supplies
one. **Reconnect** and **Disconnect** each ask for confirmation: both stop your document
sources that use that connection and retire their imported copies, so add the sources
again after reconnecting. A connection that is stored but cannot be used now shows as Not
usable and offers Disconnect, and Reconnect where the provider is configured, since
connecting again replaces it the same way. Connections belong to your signed-in account
in the current organization, independently of the namespace selected in the dashboard.
The deployment must have that provider's OAuth application configured; consent requires a
personal primary sign-in session.

[`connection.list`](../reference/operations/connection.md#connectionlist) returns a
`connect_url` that opens this page on the named provider. Browser consent returns to the
page without OAuth parameters. API clients receive the JSON callback result unless
their HTTP `Accept` header prefers `text/html` over `application/json`.

`loom connect google`, `loom connect notion` and `loom connect linear` print the
server's dashboard link for your account. They use the session from `loom login`;
`--profile` selects another session and `--server` selects a server. Open the link,
sign in to the dashboard as the intended account owner, and choose Connect or Reconnect.
Consent completes in that browser. `google` selects the `gdrive` source kind. The command
does not wait for consent or report that the account is connected.

On the dashboard, an opened repository on the Repositories page shows its sources under
Sources, and the Library's **Sources** button, in the header's actions and counting them
(its icon alone on a phone), opens the sources of the shared namespace or collection in
view below the header, so a closed list takes no room from the rows. Both show each
source's kind, last sync and counts, to anyone who reads the namespace (or the
repository). The Library's button shows once the list answers; on a place that takes no
new source (a person's own, or an inactive one) its list offers no Add, and it shows only
while the place still holds a source; a reader who cannot add one sees no button on a
place that holds none, nor when the list cannot be read, where a caller who can add a
source sees the error. The table's role is the one each op needs: a shared-credential
source also needs the namespace's admin, and a connected one its owner, or that admin for
check, sync and retire. A caller with it gets the verbs: Add a source, Edit items, Check,
Sync now, Rotate credential and Retire. A writer gets them for the sources they added
from their own connected account, without Rotate credential, and with Manage connection,
which opens their connected account: reconnecting it retires the sources that use it. A
namespace admin can also check, sync and retire those. Add a source takes a name, a kind
and the account: your connected account, where you can use one, a shared credential for
an admin, or, for an admin, a worker subject's connection, which takes the assignment's
fields in place of a kind and content
([a source assigned to a worker subject](#a-source-assigned-to-a-worker-subject)). For
every kind but `recording`, Select content then takes pasted links or
ids: a `gdrive` folder or a `notion` page or database may be given as a link. A
`recording` source takes Zoom meeting ids instead, and a `slack` source its channels'
links or ids, one per line, with the notice to post in them
([a Slack source](#a-slack-source)). With pasted links, Check first shows
what each one resolves to, then checks access. Edit items adds pasted links to a source
or removes its items. The form checks the server's rules for those ids before Check is
offered; Check sends `knowledge.source.add` with `dry_run`, and Add stays off until the
form it would send is the one that passed. A refused check or add shows the server's
error as it came back. A shared credential is typed into a password field, sent with the
request and never shown again; changing the kind or the account clears it, so it only
goes to the store it was typed for.

A worker source's row menu holds up to six items, by the source's kind and the caller.
The server authorizes each call, and a refusal is shown as it came back:

| Worker source                         | Caller                                                              | Items                                                                                                                                   |
| ------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| A source worker's registration        | Its owner with the writer role, or a namespace admin                | Pause or Resume, Sync now unless the registration is `live`, Retire                                                                     |
| A source assigned to a worker subject | The subject that assigned it                                        | Edit assignment with the admin role, Pause with the writer role or Resume with the admin role, Sync now with the writer role, Retire    |
| A source assigned to a worker subject | Any other writer of the namespace                                   | Sync now                                                                                                                                |
| A source assigned to a worker subject | A platform admin                                                    | Retire                                                                                                                                  |
| A source assigned to a worker subject | Every reader, while the source holds a retirement ([turns](#turns)) | Accept the loss…, which the subject that assigned the source or a platform admin can choose; anyone else sees it listed with the reason |

The owner of a source worker's registration, with the writer role, also gets **Edit
selection**, first in the menu, when the list entry carries `worker.source_id`
([changing a source worker's selection](#changing-a-source-workers-selection)). A
namespace admin who is not the owner does not: the server answers that preview `denied`.
**Edit assignment** is first in the menu of the subject that assigned a source
([a source assigned to a worker subject](#a-source-assigned-to-a-worker-subject)), and
the list stops offering it once a review finds that the server knows no preview.

Anyone else gets no menu, except on an assigned source that holds a retirement, where
every reader gets that one item. A place that takes no new source offers Retire alone.
Pause, Resume and a registration's Sync now show only when the list entry carries
`paused`, and a registration's only when the entry carries its `worker` block: a worker
row the server reads as neither kind offers Retire alone. Every reader sees a **Paused**
badge on a paused worker source. Sync now on a paused source stays listed and cannot be
chosen, with its reason: "Paused" for a registration, "Paused by" the subject that
assigned it for an assigned source. A registration's row shows its owner and a namespace
admin how its last turn ended, when it ended and when a refresh was requested; a `live`
registration takes no turn, and its row says nothing of one while none is recorded. Any
other reader sees "Sync state is not shown for worker sources".

Pause, Resume, Sync now and Retire each ask first, then say what the server answered of
the stored copies, from the answer's `copies`: "Stored copies are kept." (after a pause,
with "They are not served while it is paused."), "Its copies are withheld after … and
deleted on … unless it is resumed and verified." with the answer's two times, "Its stored
copies will be removed." or "Nothing is stored for this source." Retire of an assigned
source that held copies says how many are still being removed, or that they are removed,
from the answer's `documents_pending`. An answer without the word says nothing of the
copies after a pause, a resume or a sync request; Retire then keeps the sentence the
source's access gives. The pause of an assigned source shows the two times of its list
entry before the person confirms. Retire offers no choice for a worker source, whose
copies always go: a registration's are read only by its owner, and an assigned source's
by every reader of the namespace.

In the Library, Add a source also chooses the destination. The **Destination** select
lists the place the dialog opened from first, then every collection the person writes or
administers that is not a person's own, in tree order. Under it the dialog says who can
see the pick, read over the grants of that collection and of each collection above it,
as the Library's header says it; a namespace reads no grants and says that whoever reads
it reads what it imports. A pick that takes no new source says so and keeps Check off. A
shared credential and the `recording` kind stay listed and are unavailable where the
person does not administer the pick; a pick that takes the chosen one away switches the
account to My connected account and a `recording` kind to `gdrive`, clears the typed
credential and says so. Where the
pick's own grants were read whole and none names the person as writer or admin, the
Account field says that a connected account needs a grant in their own name. Link
parsing, Check and Add go to the pick. A passed check shows the destination with who can
see it, the account and what was found, then the server's rule under "Of the people who
can see" the destination. Changing the pick asks for a new check. Add reads who can see
the pick once more: with the same people the source is added there; with other people,
or when that read fails or is refused, nothing is added and the dialog says which. A
source added to another place than the one in view is reported with the place's title
and an **Open** action. A repository's card keeps its fixed destination. The dialog
decides no access: the server authorizes every call on the place it names, and a
collection revoked between Check and Add answers as a missing one does.

A person's own Library holds no source, so its header's **Add a source** opens the
dialog with no destination picked. The page reads no source list there; the dialog reads
that place's list once, for whether the deployment adds sources: with self-service
adding off, or on a server that does not serve the op, it says so in place of the form,
and a failed read has **Retry**. Otherwise the Destination shows "Pick a collection" and
Check stays off until one is picked. **New collection**, beside the Destination wherever
the Library opens the dialog, opens the collection create dialog, at the top level
unless another parent is picked; under its Inside field it says who will see the
collection: everyone who can see the parent picked, in the header's words, or at the top
level only the members the person adds. Cancel there makes nothing and keeps the pick
and its check. After Create the new collection is the pick, and a title that already
names a collection picks that one with its own audience. A collection made at the top
level is a private destination: the person alone reads the copies until they share it.
One made inside a shared collection, or a team's collection picked from the list, is a
team destination: everyone the dialog names under the pick reads what a shared
credential imports. While the server still refuses the grants or the source list of a
collection the dialog just made, or names no grant on it, the dialog reads them again a
second later, three times in all; Check stays off until both answer, and a read that
still fails shows as failed with **Retry**. Closing the dialog with no source added says that the collection
it made stays in the Library, with no source; a failed Add keeps the pick and the form.
A source added from a person's own Library is always reported with **Open**.

The dashboard words who reads a source's copies from the server's `access_rule`
([who reads a source's copies](#who-reads-a-sources-copies)) and states no rule of its
own. A source's details show the policy, one line per limit, how a token that is no
person reads where the provider's permissions decide, and whether Loom keeps a copy and
imports later matches, each only when the answer carries it; the verified owner of a
connected source that is served also reads there that their own searches get live results from the
provider. In Add a source, the Account choice says that everyone who can see the place
reads a shared credential's copies, and that a connected account's rule depends on the
provider and the account. Check's answer states the rule, shown under the check's
result, and Add also stays off until that answer carries a policy the dashboard words
(`collection_wide`, `source_permission_checked`, `owner_only`, `current_team_access` or
`unavailable`): with no `access_rule`, `not_stated` or a policy it does not know, the
dialog says the server did not say who can read the copies and asks to check again. A
code the dashboard does not
know never reads as one it knows. A source worker's registration shows how it reads
beside its kind on the source's row: read live, a snapshot, or refreshed on its
interval, and that a copy is stored when the rule says one is kept. Its details word the
policy or the reason nobody reads it, whether a copy is kept, and that only the
selected resources are read.

| Operation                                                                                         | Role   | Does                                                                                                                                                          |
| ------------------------------------------------------------------------------------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`knowledge.source.list`](../reference/operations/knowledge.md#knowledgesourcelist)               | viewer | The namespace's sources, each with its items and last sync request.                                                                                           |
| [`knowledge.source.parse_links`](../reference/operations/knowledge.md#knowledgesourceparse_links) | viewer | Read pasted links as items, each with the kind that reads it or why it is unreadable; no store request, nothing written.                                      |
| [`knowledge.source.inspect`](../reference/operations/knowledge.md#knowledgesourceinspect)         | viewer | One source, its last sync request and the 200 documents the sync worker most recently wrote for it.                                                           |
| [`knowledge.source.add`](../reference/operations/knowledge.md#knowledgesourceadd)                 | writer | Probe the credential or the caller's connection, then store the source; `dry_run` only probes.                                                                |
| [`knowledge.source.update`](../reference/operations/knowledge.md#knowledgesourceupdate)           | writer | Probe the items it adds with the source's credential or its owner's connection, then store the source with its items added and removed and its new `include`. |
| [`knowledge.source.check`](../reference/operations/knowledge.md#knowledgesourcecheck)             | writer | Probe a stored source with its own credential or its owner's connection now; nothing is written.                                                              |
| [`knowledge.source.rotate`](../reference/operations/knowledge.md#knowledgesourcerotate)           | admin  | Probe a new credential, then replace the stored one.                                                                                                          |
| [`knowledge.source.remove`](../reference/operations/knowledge.md#knowledgesourceremove)           | writer | Retire a source (`confirm` equals the name); `delete_documents` records a request to retire its documents.                                                    |
| [`knowledge.source.sync_now`](../reference/operations/knowledge.md#knowledgesourcesync_now)       | writer | Record a request for a sync of this source (`full`: list every document; `accept_absent`: accept a held retirement); answers `starts_after`.                  |
| [`knowledge.source.exclude`](../reference/operations/knowledge.md#knowledgesourceexclude)         | writer | Put documents on the source's exclusion list, or take them off it; a listed document's copy is retired ([below](#excluding-a-document-of-a-source)).          |

A source reads its items, of mixed types, each an object with a `type`: at most 300
(`MAX_ITEMS`) for `gdrive`, and 20 for `linear` and `notion`, whose turns read every
item on every pass with no pass-time bound on the listing. A `gdrive` turn stops at the
pass deadline between walk levels and between items and lists only what changed, but
walks its recursive folders and reads each `file` item's metadata on every pass, one
request each, so a source of many single files costs more per pass than one folder
holding them.

| Kind     | `type`             | Fields                                                                                              | Reads                                                                                                           |
| -------- | ------------------ | --------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `gdrive` | `folder`           | `id`, `recursive` (default `false`)                                                                 | the folder's files; with `recursive`, every subfolder's too, to a depth of 8 and 500 subfolders per source      |
| `gdrive` | `file`             | `id`                                                                                                | one file of a kind `include` names                                                                              |
| `gdrive` | `shared_drive`     | `id`                                                                                                | every file of a shared drive                                                                                    |
| `gdrive` | `filter`           | any of `name_contains`, `kinds` (as `include`), `modified_after` (`YYYY-MM-DD`), `in` (a folder id) | the files that match every field it names; the store matches `name_contains` at the start of a word in the name |
| `notion` | `page`, `database` | `id`, 32 hex digits with or without dashes (stored dashed, lower case)                              | the page and its child pages; the database's pages                                                              |
| `linear` | `project`          | `id` (a project UUID) or `slug_id` (the 12 hex characters a project link ends with)                 | the project's documents                                                                                         |

A recursive walk cut at either bound notes `more subfolders than a walk reads`, and its
full turns then retire only a file the store reports deleted or trashed, or one of a
kind `include` no longer names, never one the listing merely lacks. A filter without
`in` searches the files shared with the service account itself, not the shared drives it
is a member of; to read one of those, name a folder of it in `in` or add the drive as a
`shared_drive` item.

`include` (any of `docs`, `slides`, `pdf`, `pptx`, `docx`; all but `docx` by default) is
the file kinds a `gdrive` source reads, and a filter's `kinds` narrows it. Every id keeps
its store's alphabet, and a filter never takes a query string: each field has its own
pattern, and the server builds the store's query from them with every value quoted, so
a filter cannot widen a listing past what its fields say. An item of the same type and
id as another counts once. `add` takes `items`, `links`, or `config` in the form that
names ids per kind, which it turns into items: `gdrive` `folder_ids` (1 to 20) with
`include`, `linear` `project_ids` (1 to 20), `notion` `page_ids` and `database_ids` (1 to
20 in all). A `recording` source takes only `config`: `provider` `zoom` and `ids` (1 to
20 numeric meeting ids); it has no items. `list` and `inspect` answer `items`, `include`, and `config` in that form while
the items fit in it (only non-recursive folders, at most 20 of anything), else `{}`.

A link is read by its form alone, with no request to any store
(`server/knowledge/domain/source_links.py`):

| Link                                                                                                                                     | Item                                                              |
| ---------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| `https://drive.google.com/drive/folders/<id>`, with or without `u/<n>/` or `mobile/`                                                     | `gdrive` `folder`                                                 |
| `https://drive.google.com/file/d/<id>/…`                                                                                                 | `gdrive` `file`                                                   |
| `https://docs.google.com/document/d/<id>/…`, `…/presentation/d/<id>/…`                                                                   | `gdrive` `file`                                                   |
| `https://www.notion.so/<slug>-<32 hex>`, `https://www.notion.so/<workspace>/<32 hex>`, `https://<workspace>.notion.site/<slug>-<32 hex>` | `notion` `page` (`database` with `?v=`, unless `p=` names a page) |
| `https://linear.app/<workspace>/project/<slug>-<id>`                                                                                     | `linear` `project`                                                |

Each link is at most 2048 characters; a longer one is refused as a request-validation
error. A link of another host, with no id, or to something the sync does not read (a
spreadsheet, a single issue) is `unreadable`, with the reason, and so is an `open?id=`
link, which names a folder or a file alike. `parse_links` answers each link of a list in
order; `add` and `update` refuse a call with any unreadable link, or a link of another
kind than the source's, naming the first 10 and counting the rest (`BAD_LINK`). A
project link carries the project's short id, which `add` and `update` resolve to its
UUID with the credential. A folder link names a folder, read without its subfolders,
even when it is a shared drive's root; a recursive folder that is a drive's root comes
back from the probe as a `shared_drive` item, which reads the same files, when the probe
checks it (one of the 20 given last).

The store's API hosts are fixed in the server, so a registered source cannot point the
server at another host. The credential is sealed at rest under its own purpose
(`loom secrets reseal` covers it), held in memory only for a probe, never returned by
any op and never written to an audit row. `add` records the namespace, name, kind,
items, `include`, config, `mine_decisions` and `dry_run`; `update` the namespace, name,
the items added and removed, the new `include` and `mine_decisions`; `rotate` the
namespace and name; `remove` and `sync_now` their input (namespace, name, `confirm` and
`delete_documents`, or `full`).
`check` is admin-only because its probe spends the source's rate limit.

A probe checks a sample of the items: every item while there are at most 20, otherwise
the 20 given or added last, and answers `checked` and `sampled: true`; `update` probes
the items it adds and, when it changes `include`, the file items the source keeps (the
same sample of them, so a kept file outside it of a kind the new `include` drops is not
refused: the next turn notes it, and the next full listing retires its document). A
probe of a recursive folder counts its own files only and answers `more: true`. A file
item outside the sample that the store refuses is reported by the next sync turn as
`item <n>: http_404` (`<n>` counts from 0, in the order `list` answers `items`), and the
turn goes on with the rest; its document is retired by the next full listing. A shared
drive outside the sample that the account lost is noted the same way, with
`listing: an item listed nothing` ("Incomplete" on the dashboard), and a lost folder
lists nothing. Either fails every full listing (`failed`, naming the item), which keeps
the stamp, retires nothing and leaves the full request waiting, so every pass lists in
full until the item is shared again or removed. A `gdrive` probe exchanges the key for a
read-only token, checks every sampled item together (one call each: a folder, a shared
drive, a file, a filter's `in` folder) and reads the first listing page, 1000 files at
most, of the folders, of each shared drive and of each filter. A `linear` probe reads
the first page (50 documents) of every project together, so a project the key's account
cannot see refuses the probe. A `notion` probe reads each listed page and database in
turn (one in the trash refuses) and counts the listed pages and the first 100 pages of
each of up to three databases (read from each database's first data source), so a probe
of 20 ids stays well inside its bound at the store's pace; `more` says the count leaves
pages out. A `recording` probe exchanges its credential, reads each id and counts the
recordings it lists. Each is bounded as a whole by
`LOOM_KNOWLEDGE_SOURCE_PROBE_TIMEOUT_S` (default 20 s); past it `add`, `update` and
`rotate` answer `SOURCE_UNREACHABLE` and `check` answers `reachable: false`.

Every write of a namespace's sources (`add`, `update`, `rotate`, `remove`, `sync_now`,
and the retirement when the namespace goes: `code.repo.remove`, `namespace.delete`,
`collection.delete` and the erasure step `knowledge_sources.retire`) is serialized by a
lease, so a write's checks still hold when it writes; a probe runs outside it. A write
that finds the lease held past a short wait answers `OVERLOADED` and can be retried; one
whose lease store cannot answer is refused, never run unlocked. `loom secrets reseal`
takes the lease too: it reads each row again under it, leaves one that was erased since
its scan, so it never brings back an erased row, and writes the rest at that row's
version + 1.

A removed source's row stays, inactive and with its credential cleared. With
`delete_documents`, the row also carries the request for the sync worker, even when no
document is counted yet (a sync turn running at that moment may still write one); the
worker clears it once none is left. A worker source's owner, with the writer role, or
the namespace's administrator removes it the same way; it keeps its stored registration,
and its copies are queued for retirement whatever `delete_documents` says, uncounted, as
for any mirrored source. A source assigned to a worker subject is removed only by the
subject that assigned it or a platform admin, and its answer counts the copies still to
retire ([removing an assigned source](#removing-an-assigned-source)). Removing a repository
(`code.repo.remove`) retires the sources registered on its namespace the same way and names them in `sources_deactivated`; the
purge of the repository's code index that follows deletes their sync state (it lives in
`loom.code_index_state`) and the namespace's documents, and leaves the inactive source
rows. An `add` that probed while the repository was being removed answers
`NAMESPACE_INACTIVE`, or, when it lands before the namespace is deleted, is retired with
it.

A source ends with its namespace: `namespace.delete`, `collection.delete` and a
namespace erasure (`knowledge_sources.retire`, its first step) retire its sources the
same way, under the same lease, so no source keeps a credential for a namespace that is
gone. A deleted namespace's source documents stay, as a `remove` without
`delete_documents` leaves them; `knowledge.source.remove` with `delete_documents=true`
still accepts the retired source and retires them. An `add` or `update` while an erasure
that will still run covers the namespace answers `ERASURE_RUNNING` (409, retryable)
until it finishes, since the erasure may have read the sources already. The erasure step
then waits for each source's sync turn still running, so no turn writes back a document
or a mined decision after the later steps erase them.

`namespace.restore` brings the namespace back, not its sources: their credentials were
cleared, and the restored documents keep the retired source's name, so an admin removes
it with `delete_documents=true`, waits for the sync worker to retire its documents
(`add` answers `SOURCE_DELETE_PENDING` until then), and adds it again; its next sync
writes the documents back.

A person's own collection, `personal-` namespace or single sign-on `u-` namespace holds
no source (`PERSONAL_NAMESPACE`): a user erasure erases what the person wrote, and a
source's documents are the sync worker's. A namespace claimed at sign-up is refused the
same way, a person's or an agent's: its directory row's owner is the namespace itself.
The name forms are refused by form alone, so a shared namespace registered under such a
name is refused too, and so is one registered with its own name as `owner_email`.

A user erasure revokes the person's grants, so each connected source they own stops and
its copies are retired, while a shared-credential source keeps syncing, and in a
collection only that person read its documents stay until the collection is erased: by
`collection.delete` from an admin of it, or by a `namespace` erasure, which an admin of
it or an org admin requests.

The sources of a collection left with no reader keep syncing: Loom retires none of them.
The status of any user erasure in the org (`erasure.status`, and the details of an erasure
on the dashboard's Erasures page) names them, as the org stands when it is read
([sources left without a reader](./memory/retention-and-erasure.md#sources-left-without-a-reader)).
An org admin then erases the collection with a `namespace` erasure, or asks a platform
admin to grant it a reader.

A source whose namespace stops being the repository's trunk (a repository retired by
editing the deployment's configuration, or a branch that now outranks the trunk) keeps
syncing into its namespace, and the documents it writes from then on carry no
`repo:<id>` tag. Since that tag comes from the code repository registry, a pass stops
after its retirements (`RegistryUnread`) while the self-service registry has never been
read, for every source, and the next pass tries again.

A source's documents are the live documents of its namespace that carry the tag
`source:<name>` and that the sync worker wrote (actor `worker:knowledge-source-sync`).
No token maps to that actor, so a document a caller tags `source:<name>` is never a
source's: it is not counted, listed or retired, and it never holds a name. The
`source:*` tags of a document the worker wrote belong to the worker: a tag edit
(`knowledge.update_metadata`) or a re-save of the same text (`knowledge.add`, `upsert`,
`bulk_add`) by anyone else, which keeps the worker as the document's author, may change
its other tags but not add or drop a `source:*` one (`SOURCE_TAGS_LOCKED`). The
`source_*` keys of its metadata belong to the worker in the same way: such a re-save
sends them as they are stored and may change the other keys, and one that adds, drops or
changes a `source_*` key is refused (`SOURCE_METADATA_LOCKED`). A caller tags its own
documents freely and sets any metadata on them.

A name is free for `add` only while no document of an earlier source of that name is
live, since a new source of the name would take them over. A removed source whose
documents wait to be retired refuses its name with `SOURCE_DELETE_PENDING` until they
are gone; one whose documents were kept refuses it with `SOURCE_DOCUMENTS_KEPT` until
they are retired (`knowledge.source.remove` with `delete_documents=true`, which takes
the removed source). A removed source with no documents frees its name at once.

`update` takes `add_items` and `remove_items`, each also as links (`add_links`,
`remove_links`), and a new `include`. An added item of the same type and id as a stored
one replaces it, so a folder becomes recursive by adding it again with `recursive`; the
answer's `removed` names each item replaced, as it was held. A shared drive added for a
folder of its id, as a `shared_drive` item or as that folder made recursive at the
drive's root when the probe checks it (one of the 20 given last), replaces the folder. A
folder given beside a drive of its id that the source keeps or is given, to `add` or
`update`, adds nothing. It re-reads the source under the lease and writes the change at
the next version; a source another change moved during its probe answers `OVERLOADED`
(retry), and one removed and added again meanwhile answers `SOURCE_REPLACED`. An
`include` restated as it is changes nothing, and so does an added item the source
already holds as it is: such a call, as a retry sends it, answers the source as stored
with `added: []`. A retried call that removed an item answers `BAD_CONFIG` naming it,
since the first one removed it; a folder link names what the source holds at it (a
recursive folder, a shared drive), so only an item given in `add_items` changes how a
held folder is read, and an item given in the same call wins over a link to the same
thing. Removing every item is refused (`BAD_CONFIG`): `remove` ends a source. A folder
link or `remove_items` folder entry removes the shared drive of its id when the source
holds it as a drive. Every update that changes the source asks for a full listing on the
next sync turn, so an added item's files and a newly included kind's come in then, and a
removed item's documents and a dropped kind's are retired, unless a recursive walk is
cut at its bound (see above). `loom knowledge source list`, `add` and `update` call
these ops on a running server as the token's principal, with repeatable `--link` and
`--item-json` (and `--remove-link`, `--remove-item-json` for `update`); `add` reads the
credential from a file (`--credential-file`). The `worker-*` commands call the source
worker setup ops, and `loom knowledge source live --name <source> --resource <id>` reads
one selected resource of a worker source through the caller's linked account and prints
it, storing nothing. The server answers them only to a call that declares session
protection, which a command does when its output is a terminal
([command line](../architecture/mcp-source-worker-boundary.md#command-line)).

On a source worker profile whose operator allows it, a member of the collection connects
their own account in a browser. `knowledge.source.worker_accounts` marks such a profile
`authorization: person` and gives its `connect_url`; every other profile is `operator`,
where an operator provisions the connection the member enrolls. The browser opens the
authorization server's page and returns with one of four results: `connected` (the
account is linked and serves the person's own reads in the collection), `declined` (the
person refused the consent), `expired` (the attempt is older than ten minutes, was
already used, or was started in another browser or by another person; start again) and
`unavailable` (the person's access or the collection's approval changed meanwhile, or
the worker could not finish; start again). Loom passes the code to the worker and never
holds the token
([a person's own authorization](../architecture/mcp-source-worker-boundary.md#a-persons-own-authorization)).

In the dashboard, the Library's open Sources section shows **Worker accounts** beside
Add a source wherever the server answers the member's accounts; a deployment with no
source worker shows nothing. The `connect_url` of a profile opens that section, on a
collection that has no source yet too. The dialog lists each approved profile by its
worker and profile ids, with its approved modes, whether team reads are approved, and
whether the member's account is connected. **Connect my account**, on a profile a
person authorizes, opens the authorization server's page; "Connecting is not available
here" means the server refused the start. A profile an operator provisions shows the `worker-enroll` command
for the connection the operator gives. The browser returns to the Library of the
collection, whose Sources section says once how the attempt ended: "Your account is
connected.", "You declined; nothing was connected." or "The account could not be
connected." A collection that has no source yet shows the section for that sentence,
also where it offers no **Worker accounts**. An expired attempt stays on the return page,
which says to connect again.
**Disconnect** asks first and then says what became of the credential, as below; after
`pending` the row offers **Try again**.

From a terminal, `loom knowledge source worker-connect --namespace <ns>` prints one line
for each profile a person authorizes: the worker id, the profile digest, `connected` or
`not connected`, and the address to open in a browser. It starts no connection: the
browser that starts one must finish it.

A member disconnects their own account on a profile with
`knowledge.source.worker_disconnect`, or `loom knowledge source worker-disconnect
--namespace <ns> --worker-id <id> --profile-digest <digest>`. Loom stops reading through
the account at once, then asks the worker to delete the stored token, and answers what
became of the credential: `deleted`; `kept`, for a credential an operator wrote, which
the operator removes; `pending`, when the worker has not confirmed the deletion yet, so
run it again; or `none`, when you have no account there. Sources that read through the
account stop. Their stored copies are kept, stop being served at once, and are removed
when the source is retired, so a disconnect deletes no document. Connecting again
creates a new connection
([worker account stores](../architecture/mcp-source-worker-boundary.md#worker-account-stores)).

| Code                     | When                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NAMESPACE_INACTIVE`     | `add`, `update`, `rotate` or `sync_now` names a namespace whose directory row is inactive, a collection the tree no longer holds, or a namespace deleted while the probe ran.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `PERSONAL_NAMESPACE`     | `add`, `update`, `rotate` or `sync_now` names a person's own collection, `personal-` namespace, single sign-on `u-` namespace or a namespace claimed at sign-up, which holds no document source.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `ERASURE_RUNNING`        | `add` or `update` names a namespace an erasure that will still run may cover (409, retryable); retry once the erasure finishes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `BAD_NAME`               | The name is not 2-32 lower-case letters, digits, `-` or `_`, starting with a letter.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `BAD_KIND`               | The kind is not one the server serves, or `update` names a `recording` source, which has no items, and does not name `mine_decisions` alone.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `BAD_CONFIG`             | The config or an item has an unknown key, a malformed folder, file, drive, project, page, database, space or meeting id or filter field, an unknown `include` value or an unknown `provider`; a `notion` config has no id or more than 20; a source has more items than its kind holds (300 for `gdrive`, 20 for `linear` and `notion`); `add` takes `config` with `items` or `links`, or none of them; `update` names no item, link, `include` or `mine_decisions`, names `mine_decisions: true` for a source that is never mined, removes an item the source does not hold, adds and removes the same item, or removes every item; a `file` item is of a kind `include` does not name or of a type the sync does not read, or a `filter`'s `kinds` share none with it; or any other field that does not fit the kind or the source. The message names what to fix. |
| `BAD_LINK`               | `add` or `update` was given a link that names no item, or one of another kind than the source's; the message names the first 10, each quoted to 40 characters, and counts the rest.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `SOURCE_EXISTS`          | The namespace has an active source of that name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `SOURCE_QUOTA`           | The namespace has `LOOM_KNOWLEDGE_SOURCES_MAX_PER_NAMESPACE` active sources (default 8).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `NO_ROOT_SECRET`         | The deployment has no `LOOM_JWT_SECRET`, so a credential cannot be stored.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `CREDENTIAL_REFUSED`     | The credential is empty or not of the kind's form, the store refused it, or (`update`) the stored credential no longer opens: rotate it first; nothing is stored.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `SOURCE_UNREACHABLE`     | A folder, file, shared drive, filter `in` folder, project (by id or short id), page, database, space or meeting is not visible to the account or integration, a page, database, file or folder is in the trash or an id is no folder, the store failed or rate-limited the probe, or the probe timed out; nothing is stored.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `CONNECTION_UNAVAILABLE` | A connected account cannot be used for the source: the person has no usable connection of the source's kind, the provider's OAuth client is not configured, permission-checked sources are off (`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED`), the connection was replaced or disconnected, or the source's owner is not named as writer or admin on the namespace or collection itself (a grant held through a group or through a collection above it does not count). The answer does not say which; nothing is stored.                                                                                                                                                                                                                                                                                                                                               |
| `SOURCE_DELETE_PENDING`  | `add` names a removed source whose documents are still waiting to be retired.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `SOURCE_DOCUMENTS_KEPT`  | `add` names a removed source whose kept documents are still live; retire them first with `knowledge.source.remove` and `delete_documents=true`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `SOURCE_REPLACED`        | `update`, `rotate`, `sync_now` or `push_confirm`'s source was removed and added again during the call (409); act on the current source.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `SOURCE_WORKER_OWNED`    | `check`, `rotate`, `push_configure`, `push_status` or `push_confirm` names a worker-owned source, which these operations do not manage, `update` names one with any change but `paused`, `update` with `paused` or `sync_now` names a worker row that is neither a source worker's registration nor assigned to a worker subject, or `add` or `worker_assign` names a removed one that was not assigned to a worker subject (422); a retry is refused the same way.                                                                                                                                                                                                                                                                                                                                                                                                  |
| `SOURCE_PAUSED`          | `sync_now` names a paused worker source (409); resume it with `update` (`paused: false`), then ask again.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `SOURCE_RETIRING`        | `add` or `worker_assign` names a removed source assigned to a worker subject whose removal is not cleared yet (409); retry later, or use another name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `OVERLOADED`             | Another write of the namespace's sources held the lease past a short wait; or `add` or `update` would store a source a build without items cannot read while such a build may still serve ([rolling upgrades](../architecture/rolling-upgrades.md), rule 49); or an `update` or `rotate` found the source's items, config or credential changed by another write during its probe (503, `retry_after_s`).                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `SOURCE_ADDRESS_TAKEN`   | `knowledge.source.worker.put` names a document whose address holds a live document the source does not own (409); nothing is written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `SOURCE_TAGS_LOCKED`     | A write that keeps the sync worker as a document's author changes its `source:*` tags.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `SOURCE_METADATA_LOCKED` | A re-save that keeps the sync worker, or the code pass that writes a repository's Markdown files, as a document's author adds, drops or changes a `source_*` key of its metadata.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `SOURCE_NOT_FOUND`       | No active source of that name in the namespace (404); for `remove` with `delete_documents=true`, no source of that name was ever registered there.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `CONFIRM_REQUIRED`       | `remove`'s `confirm` is not the source's name.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

A probe's error names the HTTP status (`http_403`), never the store's response text.

### Listing a worker account's resources

Before a worker source is registered, its owner can see what their own account on an
approved profile holds, or search it, and pick the ids the source will read. The listing
imports nothing: Loom asks the source worker for one page of ids and titles and keeps
none of it.

```bash
loom knowledge source worker-resources --namespace handbook \
  --worker-id <worker> --profile-digest <digest> --connection-id <account>
loom knowledge source worker-resources --namespace handbook \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --query "tide tables"
```

Each line is a resource: its id, a tab and its title.

```text
doc:4f2a	Tide tables
doc:91c0	Lamp room rota
```

Standard error says `more: --cursor <cursor>` when another page follows; give that
cursor with the same `--query` to read it. "This list may not be everything." means the
server offers no further page and may have left rows out. An id is what
`worker-preview --resource <id>` takes. The worker, profile and account ids come from
`loom knowledge source worker-accounts`. A server that does not list its resources
answers `unsupported` without a query, and a profile with no search tool answers it with
one. A caller in a declared session sends the same fields to
`knowledge.source.worker_resources`; who may call it and what it keeps are in
[listing and search](../architecture/mcp-source-worker-boundary.md#listing-and-search).

In the dashboard, **Pick from a list** sits under the resource ids wherever a worker
source's selection is entered: when a source is registered
([registering a worker source](#registering-a-worker-source)) and in **Edit selection**
([changing a source worker's selection](#changing-a-source-workers-selection)). Nothing
is read until it is pressed. It then lists the account's resources, one checkbox each,
with the title and the id under it; a resource without a title is named by its id. A
search is sent on Enter, and emptying the box lists again. A tick adds the id to the
selection and an untick removes it: the ticks and the typed lines are one list, and an
id that no row shows stays in it. **Show more** reads the next page. "This list may not
be everything." under the rows means what it means on the command line: the server
offers no further page and may have left resources out, so an id the list does not show
can still be typed. At 240 ids, the most a source reads, an unticked row cannot be
ticked. A server that does not list its resources reads "This server does not list its
resources. Search for them, or type the ids.", and one that cannot be searched "This
server cannot be searched. Clear the box to see its list, or type the ids." Any other
answer than `ok` shows one sentence and no row, with **Try again** after `overloaded` or
`timeout`; a busy worker on a later page keeps the rows already read. A server that does
not serve the operation shows no **Pick from a list**. The ids and titles stay in the
dialog: the dashboard writes them to neither browser store nor the address.

### Registering a worker source

A writer of the collection registers a worker source on their own connected account,
from the dashboard or the command line. Both preview first: the preview checks through
the account that it reads every selected resource, writes nothing, and says who will
read the source and whether Loom keeps a copy. A registration sends that preview's
proof, so nothing is registered that was not previewed.

On the dashboard, the row of a connected account in the **Worker accounts** dialog
offers **Add a source** wherever the Sources section offers it. The account is the
row's, so the dialog asks for:

- a name: 2 to 32 lower-case letters, digits, `-` or `_`, starting with a letter;
- a mode, among those the collection approves on the profile, with **Live** first:
  **Live** reads a resource when someone asks and keeps no copy, **Snapshot** keeps a
  copy of each resource, read once, and **Scheduled refresh** keeps a copy of each
  resource and reads it again on a schedule. A profile with one approved mode shows that
  mode and no choice;
- for a scheduled refresh, **Refresh every**, 5 to 1,440 minutes;
- for a live source on a profile that approves team reads, **Other members can read it
  through their own accounts**;
- the resource ids, one a line or picked from the account's list
  ([listing a worker account's resources](#listing-a-worker-accounts-resources)), 1 to
  240 of them.

**Preview** shows who reads through the source ("Only you, through your own account." or
"Members of the collection, each through their own linked account."), whether Loom
stores a copy of each resource, the server's sentence on what the mode reads and keeps,
how many resources are selected and the time the preview holds until. **Add source**
registers the previewed source, and the Sources list is read again. It stays off for a
preview that does not say who reads the source or whether a copy is kept, or that says
either in a word the dashboard has no sentence for. A change to any field discards the
preview, and so does its expiry or a `stale` answer: "The preview no longer holds:
preview again." `name_taken` reads "A source already has this name: choose another."
`overloaded` is repeated by the person, never by the dialog: it reads "The source worker
is busy: try again." at the preview and "Loom was busy and changed nothing: try again."
at the registration, which keeps the preview. When the registration's answer is lost,
the dialog says the source may have been added and the Sources list is read again, which
shows whether it was. A deployment that keeps no worker copies answers `unavailable` for
the two copying modes. A server that does not serve the preview closes the dialog and
offers **Add a source** no more.

From a terminal, the preview and the registration are two commands that take the same
fields ([command line](../architecture/mcp-source-worker-boundary.md#command-line)):

```bash
loom knowledge source worker-preview --namespace handbook --name wiki \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode live --resource doc:4f2a --resource doc:91c0 --save preview.json
loom knowledge source worker-register --namespace handbook --name wiki \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode live --resource doc:4f2a --resource doc:91c0 --preview-file preview.json
```

### Seeing what a worker account's server supports

Anyone who reads the collection can ask what the server behind their own account
supports before a source is registered: whether it lists its resources, whether the
profile searches it, and whether it reports revisions or changes. Loom asks the source
worker, which asks the server, and stores nothing.

```bash
loom knowledge source worker-capabilities --namespace handbook \
  --worker-id <worker> --profile-digest <digest> --connection-id <account>
```

Each line is a key and its word:

```text
listing: supported
search: unsupported
revisions: unsupported
removal_evidence: unsupported
subscriptions: supported
list_changes: unsupported
complete_enumeration: unknown
document_permissions: unsupported
```

A word is `supported`, `unsupported` or `unknown`. Three keys are never `supported`,
whatever the server: `removal_evidence` and `document_permissions` are always
`unsupported`, since no server proves that a resource is gone or says who may see a
document, and `complete_enumeration` reads `unknown` for a server that lists its
resources, which may still leave some out. A caller in a declared session sends the same
fields to `knowledge.source.worker_capabilities`; the rule for each word is in
[what a server supports](../architecture/mcp-source-worker-boundary.md#what-a-server-supports).

In the dashboard, **What this server supports** opens the same answer in two places: on
a connected account in the **Worker accounts** dialog, which is where to read it before
choosing how a source is read, and in the row menu of a source worker's registration,
for its owner alone. A source assigned to a worker subject has no such item. The panel
lists the eight keys, each with one sentence and one of three words: **Yes** for
`supported`, **No** for `unsupported` and **Not known** for `unknown`, and for any word
the dashboard does not know. It asks each time it opens and keeps no answer. An answer
other than `ok` shows one sentence and no key: "Not available for this account" for
`denied`, "This server's answer could not be read." for `unsupported`, and the worker's
status for the rest, with **Try again** after `overloaded`, `timeout` or a failed
request. A server that does not serve the operation reads "This server does not report
what it supports." The panel only reports: it hides no mode and no control.

### Changing a source worker's selection

The owner of a source worker's registration changes which resources it holds and keeps
the source: its id, its name and the stored copies of the resources that stay. Only the
selection changes. Another worker, profile, account, mode, interval or team access is a
removal and a new registration.

The owner reads the source's id from `loom knowledge source list` (`worker.source_id`,
answered to the owner alone), then previews and registers the new selection with it:

```bash
loom knowledge source worker-preview --namespace handbook --name wiki \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode snapshot --selection-file selection.json --replaces <source id> \
  --save preview.json
loom knowledge source worker-register --namespace handbook --name wiki \
  --worker-id <worker> --profile-digest <digest> --connection-id <account> \
  --mode snapshot --selection-file selection.json --replaces <source id> \
  --preview-file preview.json
```

The preview saves its answer to the new file `--save` names and prints a summary; the
registration prints its answer as JSON on standard output. Each adds one or two sentences
on standard error. The preview checks the new selection through the owner's account,
writes nothing on the server and says what the change does:

```text
Adds 2, removes 1, keeps 3; 1 stored copies will be removed.
Members who linked this source must link it again.
```

The second line is printed for a source shared with the team: a member's link is made
for one selection, so each member links again (`loom knowledge source worker-link`). The
registration prints what becomes of the stored copies: "1 stored copies will be
removed; the rest are kept.", "Stored copies are kept." or "Nothing is stored for this
source." The source's next sync turn removes the copies of the resources taken out and
reads the added ones; a kept resource's copy is not read again. A paused source stays
paused, and its removed copies go on the first turn after it is resumed.

A refused replacement says why. `denied` adds "Only the selection changes: the worker,
profile, connection, mode, interval and team access must be the source's own."; it is
also what a source the caller does not own answers. `stale` means the source changed
since the preview (it was paused, resumed or replaced again), so preview again.
`name_taken` adds "The server that answered does not replace selections yet. Try
again." Both commands declare session protection at a terminal, so the preview's answer
is saved with `--save` and never through a redirect, which does not declare and is
answered `denied`. A caller in a declared session sends the same fields to
`knowledge.source.worker_preview` and `knowledge.source.worker_register`. The operations
and their checks are in
[replacing a selection](../architecture/mcp-source-worker-boundary.md#replacing-a-selection).

On the dashboard, the owner opens **Edit selection** in the source's row menu
([document sources](#document-sources)). The dialog reads the source, says how it reads
and whether Loom keeps a copy, and lists the selected resource ids one a line, in their
stored order. **Pick from a list** under them shows the account's resources with a
checkbox each, and a tick or an untick changes the same list
([listing a worker account's resources](#listing-a-worker-accounts-resources)). Only the
list is edited: the worker, profile, account, mode, interval and
team access go back as the server answered them. **Preview** cannot be used while the
list is empty, repeats an id, holds more than 240 ids or equals the stored selection.
The preview can take a few minutes for a large selection, and **Cancel** stops it. Its
answer is shown before anything is saved:

- "Adds 2, removes 1, keeps 3.";
- how many stored copies will be removed, or "No stored copy is removed.";
- what the source's mode reads and keeps;
- for a source shared with the team, "Members who linked this source must link it again."

**Save** registers the previewed selection with that preview's proof and says what
becomes of the stored copies. A change to the list discards the preview, and so does its
expiry or a `stale` answer: "The source changed, or the preview expired: preview again."
A `denied` answer adds "Only the selection changes here: to change the mode, interval,
connection or team access, retire the source and register it again.", and `name_taken`
reads "This server is being upgraded: try again." The ids stay in the dialog: the
dashboard writes them to neither browser store nor the address.

### A source assigned to a worker subject

An agent that runs beside an account host reads its documents through the host's own
tool channel, which holds the credential. A namespace administrator assigns such a
source to the agent's worker subject with `knowledge.source.worker_assign`
(experimental; `loom knowledge source assign`). A team's shared index is assigned the
same way to a service account that runs the worker
([a team's shared namespace](#a-service-accounts-source-in-a-shared-namespace)). The
assignment names who syncs (`worker_subject`: an agent's subject `sa:<trust>:<agent>`,
or a service account's), the reader that subject
runs, the host's id of the connection (`ref`) and its `generation`, the digest of the
approved reader profile, and what to read: 1 to 1,000 document ids with
`selection: selected`, or one container id with `selection: listed`. Its own fields take
no address, tool name or credential. An item id is the host's opaque id and is shown to
every reader of the namespace, so never put a secret in one. The assignment writes no
document and starts no sync.

```bash
loom knowledge source assign --namespace fleet-scout --name notes \
  --worker-subject sa:fleet:scout --reader pages --ref notes-1 --generation 1 \
  --profile-digest <64 hex digits> --selection selected --item page-1 --item page-2
```

The answer is `{name, source_id, created, changed}`. The same call again writes nothing
and answers `changed: false`, so a host can apply its wanted state as often as it
likes; a changed `generation`, `profile_digest`, `selection`, item list,
`max_documents` (2,000 by default, at most `LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS`) or
`paused` writes one version of the same source.

`--dry-run` previews the assignment and writes nothing
(`knowledge.source.worker_assign_preview`, experimental, with the same input):

```bash
loom knowledge source assign --dry-run --namespace fleet-scout --name notes \
  --worker-subject sa:fleet:scout --reader pages --ref notes-1 --generation 1 \
  --profile-digest <64 hex digits> --selection selected --item page-1 --item page-2
```

```text
Would create source notes.
Read by: every reader of the namespace.
A copy is stored.
Later matches are not included: only the items named are read.
Items named: 2.
Nothing was written.
```

The preview makes every check the assignment makes and answers the same refusal.
Otherwise it answers `created` and `changed` as the assignment would, the `access_rule`
the source would then show, `stores_copy`, `includes_later_matches` and `item_count`.
It holds nothing between the two calls, so the assignment checks again. Against a
server that does not know the operation the command prints "This server cannot preview;
nothing was written." and exits 2.

- An agent's source lives only in that agent's own namespace, and a source of any
  other worker subject only in a shared namespace; every reader of the namespace reads
  its copies (`access_rule` answers `collection_wide`). Any other pairing answers
  `SOURCE_WORKER_NAMESPACE` (422).
- The worker subject does not assign a source to itself
  (`SOURCE_WORKER_SELF_ASSIGNED`, 403), and only the subject that assigned a source
  changes it (`SOURCE_MANAGED_BY_REGISTRANT`, 403).
- Another worker subject, reader or connection is another source: `SOURCE_REPLACED`
  (409) says to remove it and assign the new one. Until the removal is cleared the name
  answers `SOURCE_RETIRING` (409): assign under another name, or retry under the same
  one later ([removing an assigned source](#removing-an-assigned-source)).
- While the agent has lent its namespace to another agent the assignment answers
  `SOURCE_WORKER_NAMESPACE_SHARED` (409), and while the namespace holds an assigned
  source `grants.share_agent` answers `NAMESPACE_HOLDS_ASSIGNED_SOURCE` (409).
- During a rolling upgrade it answers `OVERLOADED` (503, `retry_after_s` 30) until
  every process runs the build that stores it
  ([rolling upgrades](../architecture/rolling-upgrades.md), rule 81).

`knowledge.source.list` and `inspect` show an assigned source to every reader of the
namespace with its items, `worker_subject`, `reader`, `max_documents`, `managed_by` (the
subject that assigned it), its `sync` and its `uri_prefix`
([the start of its copies' addresses](#searching-one-source-and-reading-a-copy-by-its-id)).
The dashboard lists it with "Synced by",
"Managed by" and its status, and offers a writer of the namespace Sync now, the subject
that assigned it Edit assignment, Pause or Resume and Retire, and a platform admin Retire
([a worker source's row menu](#document-sources)). `knowledge.source.sync_now` records a
request, and the worker subject's next turn runs at once. The subject that assigned the
source pauses and resumes it with `knowledge.source.update` (`paused`), and every reader
of the namespace sees `paused` on its list entry:

```bash
loom knowledge source update --namespace fleet-scout --name notes --pause
```

```text
notes: paused. Its copies are withheld after 2030-01-02T00:00:00+00:00 and deleted on 2030-01-09T00:00:00+00:00 unless it is resumed and verified.
```

Nothing verifies a paused source, so its copies stop being served at the first time and
are deleted at the second; a source that holds no copy answers "Nothing is stored for
this source." `--resume` answers "Stored copies are kept."; it needs the admin role on
the namespace, as assigning the source does, where a pause needs writer. A paused source
refuses `sync_now` with `SOURCE_PAUSED` (409), and the command prints the command that
resumes it.

Only the subject that assigned a source changes its assignment, by sending all of it
again from the API, the CLI or the dashboard. On the dashboard that subject, with the
admin role on the namespace, opens **Edit assignment** in the source's row menu. The
dialog reads the assignment as `inspect` answers it to that subject, says who syncs the
source and how its items are read, and edits two things: the document ids, one a line
(for a `listed` source, its one container), and the document limit. An id is sent as
typed, and a list the server would refuse whole is named under the field: no id, more
than 1,000, a repeated id, an id over 2,048 bytes or one that holds a control
character. **Review** sends the assignment to the preview and shows who will read the
copies, whether a copy is stored, whether documents that appear in the container later
are imported, and how many documents are named, added, removed and kept. **Save** sends
the reviewed assignment and nothing else; any edit asks for a new review, and a review
that answers no change, or a source that no longer exists, offers no save. The
assignment makes a source that is not there and takes no condition that it is, so a
source removed between the review and the save is assigned again under a new id, and
the dialog says so. The worker
subject, reader, connection, generation, profile, selection and pause go back as they
were read and are not edited there. Where the dialog cannot read the whole assignment
it changes nothing and names `loom knowledge source assign`. On a server that knows no
preview it says so, offers no save and changes nothing.

The other source operations, and `update` with any other change, refuse the source with
`SOURCE_WORKER_OWNED`. The design is in
[document sources](../architecture/document-sources.md#a-source-a-worker-syncs-for-an-agent).

#### A service account's source in a shared namespace

A team's shared index, such as public documentation, has no agent: an operator runs the
worker under a service account, and every reader of the shared namespace reads the
copies. Assign the source in that namespace to the service account's subject:

```bash
loom knowledge source assign --namespace team-docs --name handbook \
  --worker-subject sa:docs-sync --reader pages --ref docs-1 --generation 1 \
  --profile-digest <64 hex digits> --selection listed --item space-1
```

- The namespace is a shared one: not an agent's own (`SOURCE_WORKER_NAMESPACE`, 422),
  not a person's own (`PERSONAL_NAMESPACE`, 422) and active (`NAMESPACE_INACTIVE`, 422).
- Every reader of the namespace reads every copy. Assign a source there only when all
  of them may read all of its upstream; otherwise keep it a source a person owns.
- Give the service account's token the `writer` role on each namespace it syncs: the
  turn's `put`, `stored` and `commit` name the namespace. A claim offers no source in a
  namespace the token does not write, so no turn of a source assigned there starts: its
  row keeps the `sync.status` and `sync.last_synced_at` of its last turn, both empty
  when it ran none.
- Name a service account. Only a service account calling as itself is answered a turn,
  and `worker_assign` cannot tell what a subject string names, so a source that names a
  person is stored and never synced.
- One claim offers the service account its sources in every namespace of the org that
  its token writes, of 2,000 at most that name it. Run a second worker under another
  subject for more.
- The subject that assigned the source removes it, with `loom knowledge source remove`
  or the dashboard's Retire, and its copies go with it.

#### Turns

The worker subject syncs the source in turns: `knowledge.source.worker.claim`
(experimental) answers the next due source assigned to the caller, with a claim that is
the bearer secret of that turn, and `knowledge.source.worker.commit` (experimental)
records its progress and its outcome. Only the worker subject's own token is answered a
turn; any other caller is answered `status: none`, as a worker with nothing due. A
commit whose turn ran past `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`, or whose source
was changed, paused or removed since the claim, answers `CLAIM_LOST` (409): claim again.
The worker package runs these turns for an agent beside an account host, through the
host's tool channel alone:
[a document worker beside an account host](../guides/document-worker-beside-a-host.md).
It runs them for a service account as a process an operator deploys, over `POST /v1/{op}`:
[a document worker as a service](../guides/document-worker-as-a-service.md).

Inside a turn the worker subject uploads each document with
`knowledge.source.worker.put` (experimental) and reads what Loom holds with
`knowledge.source.worker.stored` (experimental). A document from an assigned source is
an ordinary document of the namespace: every reader finds it with `knowledge.search`
and reads it with `knowledge.get`. It is stored as `source_class` `imported` under the
sync worker's actor, with the tags `source:<name>` and `source-id:<id>`, the host's
document id, revision and link in its metadata, and the worker subject that uploaded it
as `source_worker_subject`. An imported document is never mined into memories. `put`
answers `stored`, `unchanged`, `too_large` (a text over 4,000,000 bytes), `over_cap`
or `over_budget`, and 409 `SOURCE_ADDRESS_TAKEN` when a document the source does not
own is at the document's address.

A `put` of new text under an address a
[required regression suite](regression-suites.md#a-document) covers answers 409
`CHECKS_REQUIRED` and stores nothing. The worker counts the document `failed` and goes
on, and `knowledge.source.list` and `inspect` list it in `sync.checks_held`, with the
copy's address, the suite and the `content_sha256` to record results for, and count it
in `sync.checks_held_total`, as for [a source Loom syncs](#syncing-a-source). The entry
shows what the suite said at the document's last held upload. An administrator of the
namespace records passing results for the hash, and the next listing that names the
document stores it and removes it from the list: the source's next full listing, or at
once after `knowledge.source.sync_now` with `full: true`. A document that leaves the
source leaves the list when the next full listing completes.

A commit's `observations` report documents the host no longer serves: `gone`, `denied`
or `absent`. Loom retires those copies before it records the commit, and the answer's
`retired` counts them. `absent` is accepted only from a full turn whose listing
completed and listed at least one document, so a listing that failed or came back empty
removes nothing. A turn that ends with `access_revoked` retires every copy of the
source. `knowledge.source.list` shows how many copies the last turn retired as
`sync.removed`.

A full turn that would retire more than a share of the source holds the retirement. When
the listing no longer names more than `LOOM_KNOWLEDGE_SOURCE_ABSENT_SHARE_MAX` of the
source's copies (default 0.10, a tenth), Loom applies none of the turn's `absent`
observations: the copies stay and are served as before, and the commit answers the
number it held as `absent_held`. The turn still ends `ok` and renews
`sync.verified_at`, its uploads go on, and its `gone` and `denied` observations are
applied and not counted in the share. A source of fewer than 20 copies is not held, and
the setting at 1 holds nothing.

`knowledge.source.list` and `inspect` show a held retirement in `sync`:

| Field               | Meaning                                                                                                                       |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `sync.absent_held`  | The number of copies the last full listing no longer named and Loom did not retire.                                           |
| `sync.copies`       | The number of copies the source held when that count was taken; 0 when nothing is held.                                       |
| `sync.last_full_at` | When a full listing last completed. A listing that named no document leaves a held count, which is then older than this time. |

Every full turn whose listing completes and names at least one document decides again,
so a listing that recovers clears `sync.absent_held` by itself, and one that comes back
empty leaves it. A full listing that ends in a turn that resumed it also clears the
count without comparing the copies; the next full turn that lists the source from its
start holds again when the listing is still short. When the documents did leave the
source, the subject that assigned it, or a platform admin, accepts the loss:

```bash
loom knowledge source sync-now --namespace team-docs --name handbook --accept-absent
```

`accept_absent` on `knowledge.source.sync_now` asks for a full turn and replaces a
request that waits. The one turn that starts with it retires every copy its listing no
longer names, whatever share of the source they are; the turn after it is held to the
share again. Anyone else who sends it, a namespace administrator included, is answered
`SOURCE_MANAGED_BY_REGISTRANT` (403). `loom knowledge source list` prints its JSON
answer, and one line per held source on standard error:

```text
HELD handbook: 500 of 1000 documents are no longer listed and were not retired. Check the source, then accept the loss: loom knowledge source sync-now --namespace team-docs --name handbook --accept-absent
```

An assigned source's `sync.status` says who acts next:

| `status`          | `reason`                                                                  | Meaning and remedy                                                                                                                                                                                                                                                     |
| ----------------- | ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ok`              |                                                                           | The last turn listed everything. `unconverted_reasons` counts documents left out: `over_cap` (the source is at `max_documents`: raise it where the source was assigned) and `over_budget` (the model gateway refused the embedding call for the namespace's identity). |
| `importing`       |                                                                           | A listing stopped part-way; the next turn goes on at once. Nothing to do.                                                                                                                                                                                              |
| `needs_reconnect` |                                                                           | Reconnect the account where it was connected, then assign the source again or run `sync_now`.                                                                                                                                                                          |
| `blocked`         | `server_off`                                                              | The connection was turned off for this agent: turn it on, then run `sync_now`.                                                                                                                                                                                         |
| `blocked`         | `mapping_changed`                                                         | The connection's tools changed or are no longer allowed: check the connection's tool policy, approve the mapping again, then run `sync_now`.                                                                                                                           |
| `blocked`         | `tool_not_allowed`                                                        | The connection is not allowed for this agent: allow it, then run `sync_now`.                                                                                                                                                                                           |
| `blocked`         | `exclusions_unreadable`                                                   | The source's exclusion list cannot be decoded, so no turn starts: write it again with [`knowledge.source.exclude`](#excluding-a-document-of-a-source).                                                                                                                 |
| `failed`          | `rate_limited`, `upstream_unavailable`, `timeout`, `protocol`, `internal` | Retried by itself, each wait twice the last up to six hours (`sync.next_due_at`); `sync_now` retries at once.                                                                                                                                                          |
| `revoked`         |                                                                           | Access was withdrawn at the provider. `sync_now` starts no turn: assign the source again.                                                                                                                                                                              |

`sync.verified_at` is when the worker subject last read the source without an error, and
`sync.next_due_at` when its next turn is due, empty while the source waits for a person
or is paused. `sync.cut_reason` is `reader_bound` after a listing that stopped part-way,
`rate_limited` after a turn that failed on a rate limit, and empty otherwise
([which bound cut a turn](../architecture/document-sources.md#which-bound-cut-a-turn)).

#### Searching one source and reading a copy by its id

A copy's `source_uri` is `source-doc:<source id>:<sha256 hex of the document id>`: the
source's id, then the SHA-256 of the host's document id, taken over its UTF-8 bytes and
written as 64 lower-case hex digits. `knowledge.source.list` and `inspect` answer the
part before the hash as the source's `uri_prefix`, and `loom knowledge source list`
prints it with the rest of the entry. Every other source answers `""`: its documents
keep their own addresses.

| Example                   | Value                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| The source's `uri_prefix` | `source-doc:11111111-2222-4333-8444-555555555555:`                                                                 |
| The host's document id    | `page-1`                                                                                                           |
| The copy's `source_uri`   | `source-doc:11111111-2222-4333-8444-555555555555:0eb236e50de35c59c03b63629624351af778cc33fbc55a92254e3c29e58e6255` |

A caller that stored a host's document id reads its copy with `knowledge.get` at that
address, with no search and no listing. Passing the prefix as `uri_prefix` filters
`knowledge.search` or `knowledge.list` to the source:

```bash
loom call knowledge.get --namespace fleet-scout \
  source_uri=source-doc:11111111-2222-4333-8444-555555555555:0eb236e50de35c59c03b63629624351af778cc33fbc55a92254e3c29e58e6255
loom call knowledge.search --namespace fleet-scout query="high water" \
  uri_prefix:='["source-doc:11111111-2222-4333-8444-555555555555:"]'
```

The filter is a primary-key range, as every `uri_prefix` is ([searching](#searching)).
The range holds the source's copies and none of another source's: a source assigned
again under the same name takes a new id, so a new prefix. A document a member wrote at
an address of that form is in the range too, and its hit's `synced_from` is `null`.

#### How long an unverified source's copies are served

An assigned source's copies are served for a bounded time after `sync.verified_at`, or
after the source was created when no turn ever ended without an error:
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_MAX_AGE_SECONDS`, seven days (604,800 seconds) at the
default and never under one hour. Past it the retirement worker
(`knowledge_source_retire`) retires the copies the source wrote, and only those: a
document a member of the namespace wrote is never retired, whatever its address or tags.
The source stays in the namespace with its name and status, and `sync.copies_expired_at`
says when its copies went. The dashboard's row says "Copies removed" with how long the
connection went unchecked, until a turn ends after it.

Loom stops serving the copies earlier, and deletes nothing: after
`LOOM_KNOWLEDGE_SOURCE_WORKER_COPY_WITHHOLD_SECONDS`, 36 hours (129,600 seconds) at the
default and never under one hour, or after the bound above when that is the smaller.
From then on a copy answers as a document that does not exist:

- `knowledge.search`, `knowledge.list` and every answer built from the chunks leave it
  out.
- `knowledge.get`, `knowledge.outline` with its read of one section, and
  `GET /v1/knowledge.download` answer "not found".
- A citation check answers `missing` for it, `knowledge.dataset_get` and
  `knowledge.dataset_approve` answer `found: false`, and `knowledge.query` does not read
  it.
- `knowledge.dedup_list`, the documents `knowledge.inspect` names and the documents a
  draft of `namespace.tune` names leave it out. The totals of `knowledge.inspect` and the
  counts of a draft still count it, because it is stored.
- `knowledge.reads` reports the `knowledge.get` calls at its address as it does for an
  address that holds no document.
- `namespace.worklist` lists an open report about it with no address.

The copies are served again when a turn ends without an error, with nothing uploaded or
embedded again. A document a member stored under the source's address prefix is withheld
with them. An erasure still covers a withheld copy.

The source list says what follows from the last verification. For each assigned source,
`knowledge.source.list` and `knowledge.source.inspect` answer in `sync`:

- `copies_withheld_at`: when its copies stop being served unless the worker verifies the
  connection first.
- `copies_delete_at`: when they are deleted unless it does.
- `copies_withheld`: how many of its copies are withheld now, present only between those
  two times, and 0 when the source holds no copy.
- `verified_gap_seconds` and `outside_bound`: the seconds between its last two verified
  turns, and `withhold` or `delete` when that is longer than the bound past which its
  copies are withheld or deleted, so the source loses them between every two turns.

`knowledge.source.list` also answers `copy_counts.withheld_sources`, how many of the
namespace's sources are between the two times. `loom knowledge source list --namespace
<ns>` prints the same answer as JSON. Both times follow the two settings as they are when
the call is made. For up to 30 seconds after a worker verifies a source, the list can
show it as served while a search still leaves its copies out.

In the dashboard, a withheld source's row reads "Copies withheld" where a source that
waits for nobody reads "Synced", and says under it how many copies are withheld, since
when nobody verified the connection, and when they are deleted unless the worker verifies
them. A source that waits for a person keeps its own badge and shows the same line. A
source whose turns arrive less often than a bound says so under its row, below that line.
The Library's **Sources** button carries a warning mark, and its name says how many sources
have withheld copies. The section opens from the address: `/library?namespace=<namespace>&sources=open`.

The bound covers three cases:

- A worker that stopped: nothing ends a turn, so nothing renews `verified_at`.
- A connection that waits for a person (`needs_reconnect`). An upstream that withdraws
  the account's access reaches Loom as `needs_reconnect`, so the bound is how long those
  copies are served.
- A source blocked by a changed mapping (`blocked`, `mapping_changed`): every source of
  that connection expires together when the mapping is not approved within the bound.

An agent that is parked, or a source that is paused, for longer than the bound loses its
copies the same way. A source at its document limit whose turns end without an error
keeps them: `over_cap` and `over_budget` are counts, not errors.

What an expiry costs is one import: the worker subject's next turn lists everything, and
each document is converted and embedded again. Nothing else is lost, and nobody has to
act in Loom. No turn starts while the retirement worker still holds the expiry, which it
clears as it does a removal: once no copy is live and the expiry is older than one sync
turn's bound plus 60 seconds. After that the next turn starts as soon as the worker runs
and the connection works. The retirement worker queues a source's expiry within the
bound plus one sweep of the assigned sources, which reads up to 1,000 of them a pass. It
retires the copies when its queue reaches the source, at most 40 sources a pass, so
sources that expire together lose their copies over several passes,
`LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` apart.

Seven days means that access withdrawn upstream, which the worker never observes as
such, is served for about a week, and that an agent parked over a weekend keeps its
copies. Lowering the setting expires, on the retirement worker's next sweep, every
source not verified within the new value, and each of them is imported again.

Keep the bound above `LOOM_KNOWLEDGE_SOURCE_SYNC_FULL_INTERVAL_SECONDS` (one day at its
default) plus one turn's bound (`LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS`) and one
sweep. A source with `selection: listed` and `changed_since: false` lists its container
whole in one turn per full interval, and only a turn that ends without an error renews
`verified_at`. At a bound equal to that interval or under it, such a source expires
although nothing is wrong, and it holds no copy until its next turn imports everything
again. So a bound of one day suits a deployment whose workers never stop only with the
full interval set under it, and a full interval raised to the bound needs the bound
raised first.

Change the value on the deployment's own counts, which the worker stores with each pass:
`expired_silent` (the worker stopped), `expired_waiting` (a person must act) and
`silent_over_day` (sources inside the bound that nobody verified for a day). A platform
administrator reads the newest pass and the reading over 28 days with
`loom workers status --worker knowledge_source_retire`, on the dashboard's Health page,
or from `GET /v1/admin/workers.status`
([how the scan works](../architecture/document-sources.md#copies-of-a-connection-nobody-verified)).

A namespace's readers see their own sources. `sync.silent` on `knowledge.source.list`
and `knowledge.source.inspect` is true while an assigned source is not paused, its last
turn ended `ok` or `importing`, and nobody verified it for more than a day: its copies
are still served. The list's `copy_counts` holds `silent_sources`, how many of the
namespace's assigned sources are silent, and `expired_sources_week`, how many lost their
copies to the bound within the last seven days.

#### Removing an assigned source

`knowledge.source.remove` (`loom knowledge source remove`) takes an assigned source and
its copies out of the namespace. Only the subject that assigned it, or a token that
wields `platform_admin`
([who wields platform_admin](../architecture/security.md#who-wields-platform_admin)),
removes it; anyone else, the namespace's administrator
included, is answered `SOURCE_MANAGED_BY_REGISTRANT` (403).

```bash
loom knowledge source remove --namespace fleet-scout --name notes --confirm notes
```

`--confirm` is the source's name typed again; without it nothing is sent. The call
stops the source, then retires its copies for up to 20 seconds and answers
`{name, documents_pending}`, where `documents_pending` is the number of copies still
live. What is removed, and when:

- The copies the source wrote, and only those: a document a member of the namespace
  wrote is never retired, whatever its address or tags. `--delete-documents` changes
  nothing here, since an assigned source's copies always go.
- With `documents_pending` 0, no search or read returns a copy from the moment the call
  answers. That is the case for a source of up to about 5,000 copies with no sync in
  flight.
- Otherwise the retirement worker (`knowledge_source_retire`) retires the rest, and none
  is returned after at most one sync turn's bound plus one retirement pass: 600 seconds
  plus 900 seconds at the default settings. A retirement worker that found its queue
  empty sleeps its idle interval before its next pass, so the bound is that interval
  when it is the longer one: `LOOM_KNOWLEDGE_SOURCE_SYNC_IDLE_INTERVAL_SECONDS`, 1800
  seconds at the default settings.
- The name stays taken until the retirement worker (`knowledge_source_retire`) clears
  the removal: no copy is live and the removal is older than one sync turn's bound plus
  60 seconds (660 seconds at the default settings). Until then a source of that name
  answers `SOURCE_RETIRING` (409). After it the name is free, and a source assigned
  under it is a new source that owns none of the old copies.

Each page of retired copies writes one `knowledge.delete` audit row with the source's
id, the count and the reason. When the namespace's sources are retired with the
namespace, an assigned source's copies are queued the same way.

### Excluding a document of a source

A source brings in whole folders, spaces or tables, so deleting one copy does not keep
the document out: the next turn uploads it again. `knowledge.source.exclude`
(experimental, `loom knowledge source exclude`) puts the document on the source's
exclusion list instead. Its copy is retired before the call answers, and no turn of
the source stores it again.

```bash
loom knowledge source exclude --namespace fleet-scout --name notes \
  --id source-doc:11111111-2222-4333-8444-555555555555:0eb236e50de35c59c03b63629624351af778cc33fbc55a92254e3c29e58e6255
```

```json
{
  "name": "notes",
  "excluded": 1,
  "retired": [
    "source-doc:11111111-2222-4333-8444-555555555555:0eb236e50de35c59c03b63629624351af778cc33fbc55a92254e3c29e58e6255"
  ]
}
```

A document is named by the address of the source's copy, its `source_uri` as a search
hit and `knowledge.get` show it, so nobody types an upstream id. `--id` repeats; the op
takes the addresses in `add`, and `remove` for the ones to let back in, 1 to 100 over
both. `excluded` is the size of the list after the call and `retired` the addresses of
the copies this call retired. An address in `add` that is neither a live copy of this
source nor on its list already is refused with 422 (`detail.reason` `not_a_copy`),
which names it, and nothing is written.

- **Which sources.** A source whose copies live in the namespace itself: one assigned to
  a worker subject, and one added with a shared credential. A mirrored source has no
  list (422), and a source worker's registration answers `SOURCE_WORKER_OWNED`.
- **Who.** Whoever may remove the source: for an assigned source the subject that
  assigned it or a token that wields `platform_admin`, anyone else being answered
  `SOURCE_MANAGED_BY_REGISTRANT` (403); for a source added with a shared credential a
  namespace administrator. A caller without the writer role on the namespace is
  refused by the namespace gate (403), whether or not the source exists.
- **What the list holds.** For each document its address, the upstream's id and its
  title, at most 1,000 documents and 256 KiB. A call that would pass either bound is
  refused with 422 (`detail.reason` `list_full`) and changes nothing: remove entries
  first. `knowledge.source.list` shows the size as `excluded`, and
  `knowledge.source.inspect` the entries as `exclusions`; each of its document rows
  carries `document_id`, the upstream's id.
- **An assigned source's turns.** `knowledge.source.worker.put` for a listed document
  stores nothing and answers `unchanged`, so the worker needs no change.
  `knowledge.source.worker.claim` retires any copy of a listed document before it
  answers a turn, which removes one an upload in flight wrote while the document was
  being listed. The claim names the listed documents to the worker, which reads none
  of them: a listed document costs no fetch and takes none of the turn's uploads.
- **A source added with a shared credential.** The copy is retired, and the sync
  worker's turns store no document at a listed address: one is counted among the
  turn's skipped documents and is not fetched.
- **Letting a document back in.** `--remove` (the op's `remove`) takes the document off
  the list and requests a full turn, which stores it again.
- **Audit.** The call writes one `knowledge.source.exclude` audit row with the source
  and the counts, and each page of retired copies one `knowledge.delete` row with the
  reason `excluded`. Neither holds an address, an upstream id or a title.

A list Loom cannot decode is never read as empty. An assigned source with such a list is
claimed by no turn, an upload in a running turn answers `CLAIM_LOST`, and `sync.status`
reads `blocked` with the reason `exclusions_unreadable`. Any call of
`knowledge.source.exclude` writes the list again from what the call names, which clears
the state. Removing the source removes its list, and so does deleting its namespace
or removing the namespace's repository, which retire the source.

### Live reads

`knowledge.source.live` reads one selected resource of a source registered through a
source worker, under the caller's own connection, and answers the text, the source link
and the fetch time, or one closed status. It stores no copy: a live read writes no
document, chunk or memory, so a later search does not find the text. The read does leave
records: one event row with its status and no argument or result, what the worker's
credential backend and the upstream server keep of the read, and the text in the client
that received it
([what a live read leaves](../architecture/mcp-source-worker-boundary.md#what-a-live-read-leaves)).
This is not a guarantee that nothing is retained anywhere: the worker's credential
backend, the upstream server and the client that receives the answer each keep what they
keep.

### Who reads a source's copies

Who reads an imported copy depends on the source, not only on the namespace or
collection it is registered on. Every entry of `knowledge.source.list`,
`knowledge.source.inspect` and every `knowledge.source.add` answer, a dry run's too,
states it in `access_rule`, as codes:

| `reader_policy`             | Who reads the copies                                                                                                                                                                                                                                                               |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `collection_wide`           | Every reader of the namespace or collection reads every copy, whatever the provider permits: a source added with a shared credential, or one assigned to a worker subject.                                                                                                         |
| `source_permission_checked` | At most the readers who meet all three: they read the namespace or collection; the provider's permissions, as the last complete listing read them, admit the person the token reads as (the source's owner, or one of that person's verified emails); and that listing is current. |
| `owner_only`                | At most the source's owner: a connected `notion` source, or a source worker's registration only its owner reads.                                                                                                                                                                   |
| `current_team_access`       | The source's owner, and each member of the collection who links their own account, through that account: a source worker's `live` registration shared with the team.                                                                                                               |
| `unavailable`               | Nobody, for `reason`.                                                                                                                                                                                                                                                              |
| `not_stated`                | The answer does not say. It never means nobody: a worker row this build cannot read as a registration, and a source another build wrote, may be served by that build.                                                                                                              |

- `reason`, on an `unavailable` source: `auth_off` (the deployment requires no sign-in,
  so no reader can be checked) or `mirrored_sources_off`
  (`LOOM_KNOWLEDGE_MIRRORED_SOURCES_ENABLED` is off, which stops every connected and
  crawl source and every live read of a source worker's registration). A source
  worker's registration has two more: `worker_copies_off` (a `snapshot` or
  `selected_refresh` registration while `LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED`
  is off, so no copy is written or served; one written earlier stays stored until the
  source is removed) and `worker_paused` (a paused registration, of which every read
  is refused). A `live` registration shared with the team answers `owner_only` while
  `LOOM_KNOWLEDGE_SOURCE_WORKER_TEAM_READS_ENABLED` is off: that switch refuses every
  member's read and not the owner's.
- `limits`, on a `source_permission_checked` source, name the provider's shares the
  check does not follow: `groups_not_expanded` (a share to a group admits nobody),
  `selected_groups_only` (a share to a group admits its members only when the crawl
  selects that group) and `link_shares_not_read` (a share to anyone with the link admits
  nobody).
- `stores_copy`: whether the source stores copies of what it reads; `null` when the
  policy is `not_stated`. It stays `true` on an `unavailable` connected, crawl or
  shared mirrored source, whose copies are kept and not served. A connected source's
  owner also gets live results from the provider in their own searches. A source
  worker's registration answers `true` only while the sync keeps its copy: an unpaused,
  owner-only `snapshot` or `selected_refresh` registration with
  `LOOM_KNOWLEDGE_SOURCE_WORKER_COPIES_ENABLED` on. It answers `false` for a `live`
  registration, which is read from the provider when asked, and `null` with sign-in
  off and for a `snapshot` or `selected_refresh` registration that is paused or whose
  copies are turned off, which may still hold copies written earlier.
- `later_matches`: whether a later sync pass may bring in documents the items do not
  name now. `false` when every item of a `gdrive` source is one `file`; `true` for a
  folder, shared drive, filter, page, database or project, and for a `recording` source,
  which list a set on each pass. A source assigned to a worker subject answers `true`
  when it lists a container and `false` when it names its documents. `null` when the
  policy is `not_stated`, and for a
  caller who is not shown the items: a reader who is not a connected source's owner gets
  the other four fields. A source worker's registration answers `false` to every
  reader whenever its policy is stated: it reads the resources it selected, in every
  mode, and its mode and interval say how fresh they are.

A sign-in session, and a personal token that reads as its creator, read as that person.
A service account's token, an agent's token and a request on behalf of someone read as
nobody, and get only what the provider shares with anyone.

A server that does not state the rule answers no `access_rule`; read that as
`not_stated`. A caller without the viewer role on the namespace or collection gets the
refusal a collection that does not exist gives, and a refused `add` answers no rule.
`loom knowledge source list` and `loom knowledge source add --dry-run` print the answer
whole, and `loom call knowledge.source.inspect` reads one source.

### Whether a source's permissions are current

A `source_permission_checked` or `owner_only` source admits a reader only while the read
check holds a current listing of the provider's permissions for it: a complete listing no
older than `LOOM_KNOWLEDGE_SOURCE_ACL_STALE_SECONDS`. `knowledge.source.inspect` answers
that state in `permission_evidence`. Who is answered depends on whose account reads the
source:

- A source connected with one person's account: that person, while their standing on it
  holds. The state says whether their account at the provider still lists the items.
- A `source_permission_checked` source no person owns (one added with a shared
  credential, or a crawl): the administrators of its collection. The state says whether
  the collection's copies are current.

| `permission_evidence` | Means                                                                                                                                                                                                                                                                                                            |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `fresh`               | The read check holds a current listing for the source.                                                                                                                                                                                                                                                           |
| `stale`               | It holds none, so the check admits nobody to the copies. One code for any cause: no complete listing inside the bound, a namespace without exactly one live mirror, the owner's connection not confirmed for the request, or a crawl whose approval is not current or whose listing is of an earlier generation. |
| `unknown`             | The state could not be read. Ask again.                                                                                                                                                                                                                                                                          |

Every other case answers `""`: a collection-wide source, a worker source, a connected
source to a caller who is not its owner (an administrator of the collection included),
a token that reads as no person, an owner whose standing lapsed, a source no person
owns to a reader who is not an administrator of the collection or whose grant could not
be verified, a deployment with sign-in off, and a connected or crawl source on a
deployment with permission-checked sources off. `""` is also what a source with no such
state answers, so it confirms nothing. A source that has not finished its first sync
has no listing yet and reads `stale`; a sync that completes its listing makes it
current. `knowledge.source.list` does not answer the state.
`loom call knowledge.source.inspect` prints it, and a source's details in the dashboard
word it in a **Permissions** row.

On a deployment that requires sign-in, an administrator of the collection is also
answered who connected a source, in `owner_subject` of `knowledge.source.list` and
`knowledge.source.inspect`: the person to ask to reconnect it. Nothing else of a
connected source is shown to them.

When a source's copies cannot be read, the cause is answered by its own field, to the
callers entitled to it:

| What is wrong                          | Where it is answered                                                                                                                        | Who sees it                                                                             |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| The account is disconnected            | `connection.list`: the kind's `connected` is `false`                                                                                        | The account's owner                                                                     |
| Sync is turned off                     | `knowledge.source.list`: `enabled` is `false`                                                                                               | Any reader                                                                              |
| The provider lacks a capability        | `access_rule`: `owner_only`, or a code in `limits`                                                                                          | Any reader                                                                              |
| The provider refused                   | `sync.status` of the source; a `collection_wide` source also answers `sync.error`, or `sync.reason` when it is assigned to a worker subject | Whoever is shown the source's details                                                   |
| The permission evidence is not current | `knowledge.source.inspect`: `permission_evidence`                                                                                           | A connected source's owner; the collection's administrators for a source no person owns |

### Syncing a source

Every `LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` (default 900) the worker first
retires the documents of removed sources an admin asked to delete, then gives each
active source a turn: sources an admin asked for with `sync_now` first, then the
rest from where the previous pass stopped. A source whose namespace is inactive is
skipped. Each turn holds a lease of its own, so two copies of the worker never sync one
source at once.

A request does not wait for that pass. `sync_now`, an `update` that asks for a full
sync and a verified [change notification](#change-notifications) leave a marker beside
the request, and the `knowledge_source_requests` worker,
which looks for markers every 60 seconds, starts the source's turn: the same turn, under
the same lease, with the same result in `sync`. It does so for a source shown to every
reader of its namespace whose last turn ended `ok`; any other source's request waits for
the sync worker's pass, as does every request while the worker is stopped or the
namespace has an erasure open. A source asked for again soon after a turn waits until
`LOOM_KNOWLEDGE_SOURCE_SYNC_REQUEST_GAP_SECONDS` (default 120) have passed since that
turn finished, and `sync_now` answers the earliest time the turn starts as
`starts_after` (empty when the request waits for the sync worker's pass). The request
is finished once `sync.requested_at` is empty again. The turns started this way handle
`LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS` documents per sync interval between
them, beside the same number the sync worker's pass handles, and a source they leave
part-way is finished by the sync worker's pass. They mine nothing: a document such a
turn writes is [mined](#mining-decisions) by the sync worker's next pass, which also
updates `sync.pending_extract`.

`loom knowledge source sync-now` records the request from the command line (`--full`
asks for every document, and `--accept-absent` for the full turn that retires what
[a turn held](#turns)) and prints the source, whether the server runs the sync worker,
and when the turn starts:

```bash
loom knowledge source sync-now --namespace docs --name design-docs
```

```text
source: design-docs
sync enabled on the server: yes
starts: after 2026-01-01T00:02:00+00:00
```

For a worker source the command adds what becomes of its stored copies ("Stored copies
are kept."), from the answer's `copies`; with `--accept-absent` it prints "An assigned
source's next full turn retires every copy its listing no longer names; a source
worker's registration keeps its copies." in place of that sentence, unless the server
did not read the field. The sentence names both kinds because the answer does not say
which the source is, and a registration holds no retirement. A source worker's
registration that keeps
copies takes the request from its owner or a namespace administrator: its next turn in
the sync worker's pass reads every selected resource once. `loom knowledge source
update --pause` pauses a registration ("Stored copies are kept and are not served while
it is paused.") and `--resume` resumes it; `loom knowledge source remove` prints "Its
stored copies will be removed." or "Nothing is stored for this source." on standard
error, beside its JSON answer
([pause, resume and refresh on request](../architecture/mcp-source-worker-boundary.md#pause-resume-and-refresh-on-request)).

| `starts`                             | The answer                                                            | What happens                                                                                                                                                         |
| ------------------------------------ | --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `after <time>`                       | `starts_after` holds a time                                           | The request worker starts the turn within a minute of that time. A time that has passed is a turn about to start; a later one is the end of the gap described above. |
| `at the sync worker's next pass`     | `starts_after` is empty, or an older server answers without the field | The sync worker's next pass starts the turn. For a source assigned to a worker subject, that subject's next claim does.                                              |
| `once sync is enabled on the server` | `enabled` is `false`                                                  | The request is recorded, and nothing runs until `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED` is on.                                                                          |

The command exits 0 once the request is recorded. A refusal prints one line, as the
other source commands print theirs, and exits 1. Sync now in the dashboard says the same
after a request: that the sync starts within a minute, the time it starts at, that it
starts at the next scheduled pass (for an assigned source, that its worker starts it at
its next check; for a source worker's registration, that it is read again at its next
turn), or that sync is off on the deployment (for a registration, that nothing runs until
sync and stored worker copies are on). For a worker source it adds the sentence for the
answer's `copies`, and its dialog offers a registration no full listing, which the server
ignores for one. A refresh of a source that was paused after the list was read is refused
with `SOURCE_PAUSED` and reads "Paused: resume it first."

A turn lists the source's files. Its first turn, a turn `sync_now(full=true)` or an
`update` asked for (a later `sync_now` without `full` leaves that request as it is) and
the first turn after `LOOM_KNOWLEDGE_SOURCE_SYNC_FULL_INTERVAL_SECONDS` (default a day)
since the last full listing list every file; the others list only the files changed
after the stored stamp: the newest modification time a complete turn saw, but never
later than a minute before that turn's listing started. A file added to a folder with an
older modification time (moved or copied in) is not changed after the stamp; it arrives
with the next full listing. A listed file whose stored copy has the same revision, and
whose chunks are live, is skipped without a fetch, so a write cut between its document
and its chunks is redone. A metadata edit of a stored copy keeps its revision and its
chunks, so the edit stays until the file changes; a copy whose chunks were written
before chunks recorded their revision is fetched and written again instead. A native
document whose stored text still holds its pictures' bytes is the one exception (see
`docs` below). A changed file is fetched and written with `knowledge.upsert`:

| File                             | Text                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Original                       |
| -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| A document (`docs`)              | Exported by the store as Markdown, which holds each pasted picture as base64 text: a line of pictures becomes `> [image-only: N pictures, rationale not extracted]`, a list item, quote line or heading of pictures keeps the marker in place, and a picture inside a line of text is dropped, its alt text kept; fenced code is left as it is. A stored document whose text still holds its pictures' bytes (written by an earlier conversion) is fetched and converted again at the same revision when a full listing lists it, and mined for decisions again; one whose stored text only shows such a definition (in a code sample, which the conversion keeps) is exported once at its revision, nothing is written, and the source's sync state records it so later listings skip it until its file changes. | none                           |
| A deck (`slides`)                | One `# Slide N: <title>` section per slide, so a chunk is a slide: its shapes' text (groups read through, a table one row per line), then `> Notes: …` from the speaker notes. A run of eight or more bare numbers is dropped. A slide whose text is under 120 characters beside a picture, chart or video ends with `> [image-only: N pictures, rationale not extracted]`.                                                                                                                                                                                                                                                                                                                                                                                                                                       | none                           |
| A PDF, a `.pptx` or `.docx` file | Sent to the [extractor service](../architecture/document-extraction.md) its format is routed to; the artifact's headings become Markdown headings and its code and SQL blocks are fenced, and how much of the file it read goes in the metadata (`extraction_coverage`). With no extractor configured for the format, or one that does not declare it, the file is counted `unconverted` and not written.                                                                                                                                                                                                                                                                                                                                                                                                         | the file's bytes, downloadable |

Each document's address (`source_uri`) is the link the store reports for the file,
without its query, so a `knowledge.synthesize` citation of it reads `<link>#<chunk>`.
Its title is the file's name, its description the first paragraph, its tags
`source-kind:design_doc`, `source:<name>` and, on a repository's trunk code namespace,
the repository's `repo:<id>`, and its metadata the source's kind and name, the file's id
(`ingested_from`), its revision (`source_revision`) and the conversion
(`ingested_format`); a native document also carries a hash of its title and text
(`text_sha256`), which the [mining](#mining-decisions) step keys it by with its
revision, so a copy written again at the same revision with other text is mined again.
Every document a sync writes has the actor `worker:knowledge-source-sync` and the class
`imported`. A live document at the same address that another writer or another source
holds is never overwritten or retired. The source and the address are read again before
each write. A source removed or replaced during its turn stops the turn, which records
nothing. A file whose address another writer holds is counted `skipped`: nothing is
fetched for it when the address is held as the file is listed, and nothing is written
when it was taken during the fetch.

A document is retired only on positive evidence: its file is missing from a complete
full listing and the store, asked about that file, reports it gone, trashed or reached
by none of the source's items (a listing paged while files change can miss one; after a
walk cut at its bound, only gone, trashed or a kind `include` no longer names counts);
its document sits at an address that is no longer its file's; or an admin asked with
`remove(delete_documents=true)`. A listed file the store gives no https link for is not
written (`no_address`) and counts as missing, so its stored document stays while the
lookup still finds the file. A listing the store marks incomplete (`incompleteSearch`)
has its files written, but keeps the stamp, retires nothing and reports
`listing: incomplete search`. A folder the account no longer sees lists empty rather
than refused, so a full turn first checks every folder, shared drive and filter `in`
folder; while one fails, the turn ends `failed`, still writes the files of the folders
it sees, and retires nothing. A fetch error or a rate limit retires nothing. Each
retirement is a `knowledge.delete` with its audit row, actor
`worker:knowledge-source-sync`. Once a removed source has no documents left, its delete
request is cleared.

The stamp moves only when every listed file was handled. A turn cut short (a rate limit,
a failure, the pass bound) is listed again on the next pass, and the files it wrote are
skipped by revision. One pass fetches, writes, retires and mines at most
`LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS` documents (default 40) across all
sources, so a large folder's first sync spans several passes. A source with no request
waiting whose turn ran out of the pass's time before any file, on what the sources
before it left, starts the next pass; the first of those sources moves on instead, so
one slow source never holds the others back.

What fails for every file is the turn's: the token exchange, the listing, a `401` on any
request (`credential_invalid`), a rate limit, and an extractor whose capabilities cannot
be read. Such a turn keeps the stamp, so the next pass lists the same files again.

A source of any kind holds at most `LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS` documents
(default 50,000, at most 200,000), its stored ones plus the new ones a turn writes. At
that bound a turn tries no new file and notes `too_many_documents` with how many it held
back, and goes on updating and retiring the stored ones. Removing an item or raising the
setting brings a source back under it; a `recording` source, which retires nothing,
comes back only by raising the setting or by `knowledge.delete` of some of its
documents. A held file comes in with the next full listing once there is room (the
periodic one, or `sync_now` with `full`). The count is of the new files the turn did not
try, so it includes any that might never be written (a format no extractor reads), and
only a turn that lists them notes it, so a clean status between full listings does not
mean every file is in. The turn reads the stored copies in pages by address, so a source
over the bound (a lowered setting) still compares every file and retires as usual.

Trouble with one file is that file's:

- A file the store refuses on its own (a `403` or `404` on its export, download or deck
  read: an export over the store's limit, downloads turned off), one over
  `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES` (default 64 MiB), one the extractor
  refuses and one the write refuses are counted `unconverted` with their reason, and the
  turn goes on. Such a file is given up on at once, with the same retries as a file
  given up below, so it costs no fetch and none of the pass bound until then.
- Any other failure on one file (a `5xx` or a timeout on it, its extractor call, its
  conversion, its write) makes the file wait: the turn ends `failed` with the stamp
  kept, and the next pass tries the file again. After three passes on the same revision
  the file is counted `unconverted` instead and is given up on: it is tried again when
  it changes, once on a periodic full listing after each completed one (one more failure
  gives it up again), and on a full sync request (`sync_now(full=true)` or
  `loom knowledge sync --full`), which resets the waits once per request.

A `notion` source's turn follows the same rules, with pages for files. Its listing is
each listed page, the pages of each listed database, read through the database's data
sources (on an incremental turn, only the pages edited after the stamp), and each known
child page. Within each server process, the requests of one integration are paced to the
store's average of three a second; two integrations do not wait on each other, and a
rate limit (`429`) ends the turn, which the next pass retries. A page's revision is its
last edit time and its address the page URL the store reports, so a renamed page moves
to its new address and the document at the old one is retired. A page whose stored copy
has the listed revision is skipped only when that copy was read 90 seconds or more after
the revision; one read sooner is read and written again with its new read time, so an
edit made just before or after a read is not lost to an equal stamp or a clock skew, and
the page is skipped once its stored copy was read past the margin. The stamp trails the
listing by 150 seconds, the minute above plus the 90-second margin, so a database page
read within the margin is listed again by the next incremental turn. The rewrite embeds
the page again (the writer embeds every write), so a page read within 90 seconds of its
revision costs one more embedding, once in practice, since the next pass reads it past
the margin. A turn handles the pages that changed (no stored copy, another revision or
another address) before such re-reads, so a pass bound spent on them delays no edit. A
changed page's blocks are read, nested blocks included, at most 300 requests a page, and
turned into Markdown one to one: headings, paragraphs, bulleted and numbered lists,
to-dos (`- [x]`), quotes and callouts as `>` quotes, code fenced with its language,
tables as Markdown tables (the first row as the header row), equations as `$$` blocks,
dividers as `---`, bookmarks, embeds and link previews as links, toggles, columns and
synced blocks with their children inline, and a run of images or videos as
`> [image-only: N pictures, rationale not extracted]` followed by their captions. Left
out and counted by type in the document's metadata (`skipped_blocks`): a child database,
a file, a PDF, a link that is not an https address, a synced copy whose original is not
shared with the integration, and any type the converter does not map. `ingested_format`
is `blocks`, `read_at` is when the page was read, and `text_sha256` is an exact hash of
its title, Markdown and left-out blocks. The [mining](#mining-decisions) step keys a
page by its revision and that hash, so a copy written again with the same text is not
mined again, and one with other text at the same revision is.

A child page is a document of its own. The child pages a read page holds are kept in the
source's sync state, at most 200 per source (more are counted in their parent's
`skipped_blocks`), and each later turn reads every known child once for its revision; a
child found while a turn syncs its parent, and a grandchild found while it syncs the
child, are synced in that turn. A child page inside a column, a toggle, a list item or a
synced block belongs to the page whose blocks held it. For a page under a block that no
page of the source is known to hold, a full turn's lookup reads the block's parents up
to the page that holds it, at most four requests (each paced like the others): that page
is judged like any holder, the workspace counts as gone, and so does a block the store
answers 404 for: such a block is not shared with the integration, and every block under
the listed pages and databases is, so the page is outside the source; and a walk that
cannot tell (another failure, an unexpected parent, the bound) keeps the document. A
page found under a listed page this way is known again. A page whose blocks could not
all be read (a synced copy of an unshared original) keeps the child pages it held
before. A known child is forgotten in three ways only: its page is read and no longer
holds it; a complete full turn's lookup finds it gone, in the trash or out from under
the source (and retires its document); or a complete full turn read it as not found or
trashed and it holds no document. A failed or cut turn forgets no child it could not
read, and a child found while syncing whose read fails (other than not found) leaves the
turn failed, so it is read again next turn. A page with no text (`no_text`) and one past
the request bound or `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES` (`too_large`) are given
up on until they change. A listed page or database the integration no longer sees, or a
database in the trash, fails the turn and retires nothing, while the pages it still sees
are written. A listed page or child page in the trash is left out of the listing, so the
next full turn retires it. A refusal (`403`) is not evidence that a page is gone: a
looked-up page the store refuses keeps its document, and a known child it refuses stays
known and waits like a file's trouble, failing the turn for two passes and counted
`unconverted` (`child_http_403`) from the third, so it no longer holds back the rest of
the source; the pages under it are not taken for moved. A page is retired after a
complete full listing lacks it and a lookup finds it gone, in the trash, or under none
of the listed pages, the listed databases and the pages that listing had; a child moved
out from under them, and its own children, are retired this way. A database query the
store marks incomplete is an incomplete listing (`listing: incomplete result`).

### Change notifications

A `gdrive`, `notion` or `linear` source shown to every reader of its namespace can have
its provider notify Loom of a change, so an edit is searchable after one gap at most and
the turn that reads it, without waiting for the next pass. A source under a hold, which
the bounds below describe, waits for the hold's end instead. A notification is a hint:
it asks for the source's turn, writes no content, and chooses nothing the turn reads.
The pass every sync interval stays behind every source and serves a notification that
was missed ([design](../architecture/source-push.md)).

A source read through a source worker in `selected_refresh` mode refreshes a resource
early when its server says the resource changed: each sync pass asks the source worker
which selected resources the server named, and reads those in that pass instead of at
their interval. It needs no setup and none of the settings below, and the notice is a
hint: it retires no copy and confirms no access
([change notices](../architecture/mcp-source-worker-boundary.md#change-notices)). With
`LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS` at 3,600 or more nothing is asked, since
the source worker watches for an hour at most after each call, and every resource is
read at its interval.

An operator turns notifications on with two switches and a public address:

| Setting                                   | What it does                                                                                                                                                                                 |
| ----------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED=true` | Runs the sync worker and the `knowledge_source_requests` worker, which starts the turn a notification asks for.                                                                              |
| `LOOM_KNOWLEDGE_SOURCE_PUSH_ENABLED=true` | Allows setup, answers the providers' callbacks and renews `gdrive` channels. While it is off a callback is refused and every source keeps polling.                                           |
| `LOOM_PUBLIC_BASE_URL`                    | The deployment's HTTPS origin, with no path. A provider posts to `<origin>/hooks/knowledge/<namespace>/<source id>/<setup>?org=<org>`, so that path must reach the server from the provider. |

A namespace administrator then sets up each source, from its **Push notifications**
menu item in the dashboard or with the three operations:

| Source kind | Setup                                                                                                                                                                                                                                                                                                                                                                   |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `gdrive`    | `knowledge.source.push_configure` creates the channels for the account and up to 19 shared drives it belongs to and answers `active`. There is nothing to choose at the provider.                                                                                                                                                                                       |
| `linear`    | `push_configure` answers `pending` with the notification address (`callback_url`). Create a webhook in Linear with that address, subscribed to Documents and Projects, then call `knowledge.source.push_confirm` with the answer's `generation` and the webhook's `signing_secret`.                                                                                     |
| `notion`    | `push_configure` answers `pending` with the notification address. Add it to the Notion connection, subscribed to the page, database and data source events. `knowledge.source.push_status` with `reveal_challenge: true` shows the verification token Notion sent; verify it in Notion, then call `push_confirm` with the `generation` and the `challenge_fingerprint`. |

[Event types to subscribe to](../architecture/source-push.md#event-types-to-subscribe-to)
lists each event and what the turn it asks for does. Issue and comment events ask for
nothing.

To check that it works, edit a document of the source at the provider.
`knowledge.source.push_status` then answers a `last_delivery_at` within seconds: the
time a verified notification last recorded a sync request for the source. Once the turn
has run, `sync.last_synced_at` of `knowledge.source.inspect` moves and the edit is
searchable. A notification that arrives while a request already waits joins that request
and leaves `last_delivery_at` as it is, so under a run of notifications the time is that
of the first.

| `status` of `push_status`  | Meaning                                                                                 | Remedy                                                                                                        |
| -------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `disabled`                 | The source has no setup: none was made, or a rotation, an update or a removal ended it. | Call `push_configure`.                                                                                        |
| `pending`                  | The provider's side is not confirmed yet.                                               | Finish the kind's steps above. `push_configure` again starts over with a new address.                         |
| `active`                   | Verified notifications ask for the source's turn.                                       | None.                                                                                                         |
| `expired`                  | A `gdrive` channel passed its expiry without a renewal.                                 | Call `push_configure` again, and check in the worker status that `knowledge_source_push` runs.                |
| `obsolete`                 | The source's credential or items changed after the setup.                               | Call `push_configure` again; for `linear` and `notion`, give the provider the new address.                    |
| any, with `enabled: false` | The deployment's switch is off: no callback is answered.                                | An operator sets `LOOM_KNOWLEDGE_SOURCE_PUSH_ENABLED=true`. A setup can still be read and disabled meanwhile. |

Three bounds limit the turns and the documents that notifications cost, however many a
provider sends:

- A source gets one turn per `LOOM_KNOWLEDGE_SOURCE_SYNC_REQUEST_GAP_SECONDS` (default
  120). A notification that arrives while a request waits adds nothing, and one that
  arrives during the turn asks for one more turn. That turn starts after the gap when
  the turn before it wrote or retired a document, and after the hold when it did not.
- A turn a request started that ended `ok` and neither wrote nor retired a document
  holds the source's next such turn for one sync interval
  (`LOOM_KNOWLEDGE_SOURCE_SYNC_INTERVAL_SECONDS`), so notifications about items outside
  the source cost one turn per interval. A turn that writes or retires a document ends
  the hold, and so does a person's request (`sync_now`, `update`,
  `loom knowledge sync --full`), which is never held.
- All the turns requests start handle `LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS`
  documents per sync interval between them, and a source whose last turn did not end
  `ok` gets no turn from a notification: its request waits for the pass.

These bounds limit turns and documents, not callbacks. The callback route has no rate
limit: each notification costs the check of its proof and, once the proof holds, a few
point reads.

A deployment with no public address keeps polling. A job that learns of a change, such
as a hook in the provider's own automation, can call `knowledge.source.sync_now` for the
source instead: it leaves the same marker under the same gap and document bounds. Its
token needs the administrator role on the namespace of a source shared with that
namespace.

### Mining decisions

After every source's turn, the same pass mines for decisions each of the source's
documents whose stored revision is not the one last mined for it, oldest first, with
the extraction `loom decisions extract --apply` runs
([extract decisions from a document](tasks-and-decisions.md#extract-decisions-from-a-document)).
The revision a document was mined at is recorded only once its extraction is done, so a
document written by a turn that failed or was stopped is mined on a later pass, as is
one synced while no extraction ran. The rows go to the source's namespace, each citing
its document in `source_resource_id`, written through `decision.record` as agent
`loom-decisions` with the actor `worker:knowledge-source-sync` and the audit row the
transport would write.

A source added with a shared credential is mined unless its `mine_decisions` is off.
`mine_decisions: false` on `knowledge.source.add` (`--no-mining` on
`loom knowledge source add`, or the **Mine decisions from these documents** switch of
Add a source) registers a source whose documents are written and searched and never
mined: one of reference pages or exported records that state no decision.
`knowledge.source.update` takes `mine_decisions` alone or with an item change
(`--mining` or `--no-mining` on `loom knowledge source update`, or the same switch in
Edit items, which the dashboard offers for every kind but `recording`); the switch alone
runs no probe and asks for no listing.
Turning it off stops the pass before its next document and deletes nothing: the
decisions already mined stay, and a later write of their document no longer revises
them. The source's `sync` then shows no `pending_extract` and no reason for a wait.
Turned on again, the next pass mines each document whose stored revision is not the one
last mined. `list` and `inspect` answer `mine_decisions` for every source. It is `false`
for a mirrored source and for one assigned to a worker subject, which are never mined,
and `knowledge.source.update` refuses `true` for those (`BAD_CONFIG`). On a source of
the `crawl` credential mode it also refuses `false` named alone (`BAD_CONFIG`): the
switch changes nothing there, and an update of such a source registers it again.

Nobody has to confirm a row: an unpinned extracted row is served as it is, and a later
write of the document revises or retires the extractor's own rows. A frozen row (pinned,
attested, edited since it was mined, restored by a person, or with a recorded outcome:
[the frozen rule](../architecture/decision-lineage.md#the-frozen-rule)) is never
rewritten: it is tagged `source-changed` and counted `flagged_pinned`, and
`loom decisions extract` without `--apply` prints the body a maintainer may record
instead.

Each mined decision records the document it was mined from in a lineage edge: the
section, the quotes that ground it and the document's revision
([decision lineage](../architecture/decision-lineage.md)). A mining turn reads the rows it
mined from a document through those edges, and the `decision_cascade` worker writes the
edge of a decision that has none, such as one an older build mined. A frozen decision
that worker finds with its document gone gets a `kept` edge and reads "source gone":
`use_guidance` answers `freshness.source: missing` for it, and `curator.status` and the
worklist's `evidence_changed` kind list it `source_gone`.

The model calls bill the source's namespace (operation `worker.knowledge_source_sync`
in `loom.agent_events`). Before each document the pass reads the namespace's spend: one
whose spend on these calls in the last 24 hours reached
`LOOM_KNOWLEDGE_SOURCE_SYNC_CAP_SHARE` (default 0.25) of its daily cost cap, or the whole
cap, is left for a later pass; a cap that cannot be read counts as reached. An org whose
model calls are switched off, a namespace whose calls the inference gateway refuses or
asks to wait, for an embedding too (left for the time the gateway names), and every org
while the switch cannot be read are left the same way, with no try counted. A deployment
with no usable model mines nothing. A source left for a later pass shows why in
`extract_error`: `over_cap`, `switched_off`, `switch_unread`, `no_model`, `held`,
`held:<code>` or `pass_bound` (the pass had no time or document left for it).

Each decision's writes run whole with their audit row: a pass cancelled mid-write
finishes the write it is in, and shutdown waits for it. Before each write the run checks
that its pass is not stopped and that it still holds the source's lease; when either
ends, it stops there, keeps what it wrote, retires nothing, and the document is mined
again on a later pass.

A document whose extraction fails stays pending for three tries on the same revision,
then is counted `unextracted` and left until the sync writes it again. The reasons:
`not_run` (it could not run on the document, such as one with no chunks for the current
embedding model), `refused` (a read or a write it needed was refused for a reason of the
moment, such as a busy key, or failed) and `failed:<error>`. A write refused for a
reason every run would meet (a blacklisted decision, a pinned peer it contradicts, a
body the op does not take) is not a failure: the document is mined with its other
decisions. A document's model reads stop 30 seconds before the pass's deadline, with
nothing written (`out_of_time`), and it goes first among its source's documents on the
next pass; one that runs out of time with three quarters of a pass's read time or more
is given up on at once (`too_large_for_pass`): the worker does not mine a document that
large, and `loom decisions extract` runs it with no deadline. A document is not started
with less than a minute of read time left. A document retired, or held by another writer
since, is not mined.

A source's `sync` in `list` and `inspect` shows what its last turn did:

| Field                    | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `requested_at`           | A `sync_now` request no turn has finished yet; empty again once a turn finished it.                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `last_synced_at`         | When the last turn ended.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `status`                 | `ok`, `rate_limited` (the next pass retries), `credential_invalid` (the stored key no longer opens or is refused: rotate it) or `failed`; a source assigned to a worker subject has [its own statuses](#a-source-assigned-to-a-worker-subject).                                                                                                                                                                                                                                                                                |
| `documents_seen`         | Files (or a project's documents, pages, or recordings) the turn listed.                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `changed`, `removed`     | Documents it wrote and retired.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `unconverted`, `skipped` | Files it did not write: the store gave no https link, no extractor, refused or too large, a recording with no transcript yet, or given up after three passes on the same revision; another writer's document at the address.                                                                                                                                                                                                                                                                                                   |
| `unconverted_reasons`    | Why, by count: `no_address` (the store gave no https link), `no_extractor`, `too_large`, `http_<status>`, `unreachable`, `no_text`, `child_http_403`, `extraction_failed:<code>`, `extractor_unavailable`, `fetch_failed:<error>`, `write_refused:<code>`, `write_failed:<error>`, `no_transcript` (a recording with no finished transcript), `transcript_off_host`; for a project's documents also `not_found`, `graphql_<type>` and `no_document` or `no_data` (the answer lacked the document, or any data).                |
| `checks_held`            | Files a [required regression suite](regression-suites.md#a-document) holds, the first 20: each `source_uri` with the suite, its revision, what its results say and the `content_sha256` to record results for. A held file is not fetched again until the suite passes that hash or stops covering the address, or the file changes. A token narrowed to a user or session reads no state and no counts. Empty when none is held.                                                                                              |
| `checks_held_total`      | How many files a required suite holds, those past the first 20 included.                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `error`                  | What failed and its HTTP status (`listing: http_500`), never the store's response text; for a turn that did not fail, what it noted: why it is incomplete (`pass bound reached`, `listing: incomplete search`, `listing: an item listed nothing`), an item or file it could not read (`item 2: http_404`), or the new files it held back at the bound (`too_many_documents: 3 new files past 50000`). The dashboard reads a turn that ended `ok` with a note here and no `cut_reason` as "Synced with a note".                 |
| `cut_reason`             | Which bound cut the last turn short: `documents` (the pass's document bound), `time` (the pass's time bound), `rate_limited` (the store's rate limit) or `reader_bound` (a listing its reader ended at a cap); empty when the turn ran to its end, and for a source whose copies are in a mirror. The dashboard reads a turn that ended `ok` with a reason as "Incomplete", and its tip says what stopped the turn and when it goes on ([which bound cut a turn](../architecture/document-sources.md#which-bound-cut-a-turn)). |
| `pending_extract`        | Documents whose stored revision is not yet mined for decisions, as of the last pass.                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `last_extracted_at`      | When the last mining turn ended.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `extracted`              | Documents that turn mined, each with or without a decision.                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `flagged_pinned`         | Decision rows it tagged `source-changed` rather than rewriting them: frozen (pinned, attested, edited, restored) or with a recorded outcome.                                                                                                                                                                                                                                                                                                                                                                                   |
| `unextracted`            | Documents it gave up on: three failed tries, or too large for a pass.                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `extract_error`          | Why an extraction failed in the last mining turn (`not_run`, `refused`, `out_of_time`, `too_large_for_pass`, `failed:<error>`), or why documents wait (`over_cap`, `switched_off`, `switch_unread`, `no_model`, `held`, `held:<code>`, `pass_bound`).                                                                                                                                                                                                                                                                          |

From the command line, `loom knowledge source list --namespace <namespace>` prints the
op's answer as JSON on stdout and, for each source that holds files, these lines on
stderr:

```text
decks: 5 file(s) held by a required regression suite
  drive/refunds.md  51c0a7e2…  suite finance revision 3  missing
  drive/tax.md  a7d3091f…  suite finance revision 3  failed
  and 3 more
record passing results for a hash with: loom call knowledge.suites.submit_results --data @results.json (source_uri, content_sha256); the next sync writes the file
```

Each listed file has its address, its `content_sha256`, the suite and the state of its
results; a token narrowed to a user or session is printed no state. The operator's
`loom knowledge sync` sums `checks_held_total` over the sources its pass synced in its
summary ("4 held by a required suite"), so the two commands count the same files, and
names that command on the next line. Results release a held file,
a retry does not: an administrator of the namespace records passing results for its
`content_sha256` with `knowledge.suites.submit_results` (`source_uri` and the hash:
[recording results](regression-suites.md#record-results-from-a-runner)), and the
source's next sync writes it.

### Source failures and the worker's health

A failed turn belongs to its source: its `status` and `error` here, and, for a source
every reader of its namespace sees, the org's failing sources an org admin reads in
[`ops.incidents`](../operations/monitoring.md#opsincidents)' `sources`. It counts toward
the worker's failure streak only as part of an outage of most orgs:

- A leg of a pass (the sync turns, the mining, the retirement of removed sources) fails
  the pass when most of the orgs it serves had most of their units fail: sources, or
  for the mining the documents it tried. The worker's status row then reads
  `SourcesFailed`, with an error that names the leg, such as
  `sync: failed for most sources in 3 of 4 orgs (most often failed)`.
- The sync turns and the mining serve the orgs with a source the pass syncs and those
  they ran for. An org a leg had nothing to do for, or that the pass bound left for the
  next pass, has not failed.
- The retirement serves only the orgs whose removed sources it retired: nothing a
  tenant does fails a retirement, which deletes Loom's own copies with no credential, so
  one org's failing retirement fails the pass when it fails for most of the orgs it
  retired for, as when that org is the only one retiring.
- So what most orgs' sources rely on counts: the store, a provider most of them use, the
  model, or the deployment's secret, when it no longer opens the stored credentials. So
  does a failure of most of an org's sources, or of the documents it tried, where that
  org is the only one the pass serves: it holds every source the pass syncs, or every
  other org's turns were refused. So does the failing retirement above. Otherwise one
  org's failing sources, however many they are, never degrade the worker or
  `ops.incidents` for the other orgs, and neither does an outage of a provider no more
  than half the orgs use.
- A source another copy holds counts neither way.
- A credential the provider refuses (`credential_invalid`) on a namespace's source is
  its org's to rotate, so the turn is left out. An org whose every turn was refused
  counts only in a leg that ran for it, such as mining the documents it stored before,
  so dormant orgs never hide an outage of the active ones. A refusal every org's
  credentials share, such as a provider refusing every token exchange of a host whose
  clock is off, is not counted either.
- A copied source whose owner disconnected the worker account it reads through fails
  each turn `owner_unavailable` until it is removed. The disconnect is the owner's own
  act, so that turn is left out the same way.
- A folder or shared drive the account no longer sees ends its turn `failed`, as a
  provider's error does, and counts: Loom asking for an item by a wrong id gets the same
  answer. The cost: a lost folder fails every turn of its source until it is shared
  again or the source is removed, so on a deployment where, in most orgs, most sources
  each lost a folder or shared drive, at once or one by one, the sync leg fails every
  pass.
- The mining leg is judged from two documents tried in the pass, or from one source that
  failed whole: its documents unread, its record unwritten, or its mining raised. The
  only document a pass tries failing to mine is that document's. An org with nothing to
  mine has not failed, nor has one whose documents the pass's document bound
  (`LOOM_KNOWLEDGE_SOURCE_SYNC_DOCUMENTS_PER_PASS`, which the retirement and the sync's
  fetches spend first) left waiting. So a model outage is not counted while the pass
  tries documents for no more than half the orgs it serves: while no more than half
  have changed documents, while one org's backlog takes the bound and leaves the others
  waiting, and always when the pass serves at least twice as many orgs as the bound.
- A pass that runs any mirrored turn is private: the worker's streak stays as it was,
  and a pass with a failed leg reads `SYNC_FAILED` in its status row. A pass that runs
  none counts as any other: a mirrored turn starts only in the first quarter of
  `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_PASS_SECONDS` (a third of the time the pass starts
  sources in), so a pass whose earlier steps take that long runs none.

Counted or not, a source whose last sync turn failed shows in its `status`, one every
reader of its namespace sees also in its org's `ops.incidents` `sources` (a mirrored or
a person's connected source never does), and a document that failed to mine shows in
its source's `extract_error`. A removed source whose documents could not be retired shows
in the server's log, and `add` with its name answers `SOURCE_DELETE_PENDING` until its
documents are retired; the next pass tries again.

The sooner retry of a pass with a failed leg (`LOOM_WORKER_PARTIAL_RETRY_S`) follows the
same count: where the sync interval is longer than that setting, a pass that counted no
failure waits the whole interval, so the worker tries a failing source that is not part
of an outage again at its next pass on the interval.

### A recording source

A `recording` source reads transcripts, never audio or video, and nothing in Loom
transcribes. The store's listing does not say whether a recording has a transcript, so
each recording not stored yet costs one check. A recording without a finished transcript is
counted `unconverted` under `no_transcript`, not as an error: until a day after the
meeting it is checked again whenever a listing has it, at none of the pass bound, so
its transcript is written once the store has one; after that it is given up on, like a
refused file, and checked once more on each periodic full listing and on a full sync
request. A transcript whose download link is not on the store's own hosts is given up
on under `transcript_off_host`, and the token is never sent there.

| `provider` | `ids`               | Credential                                                                                                                                                                   | A recording                                                                                                                         |
| ---------- | ------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `zoom`     | numeric meeting ids | A server-to-server app's JSON (`account_id`, `client_id`, `client_secret`), with the read-only meeting and recording scopes only (`meeting:read…`, `cloud_recording:read…`). | One ended instance of a meeting; the `TRANSCRIPT` file (WebVTT) of its cloud recording, downloaded from the store's own hosts only. |

The transcript becomes one `# mm:ss–mm:ss: <first words>` section per five minutes of
the meeting, timed from the recording's start, so a chunk and its citation name the
minute; inside a section each speaker turn is a paragraph `<speaker>: <text>`. Beside
that unchanged text the write stores the transcript's turn map: each turn's speaker, its
start and end in the recording, its UTC time when the recording's start is known, and
its paragraph's char range ([discussion contract](../architecture/discussion-contract.md)).
The document's address is the store's API address of the recording, its title
`Meeting <meeting id> <start time>`, its `ingested_format` `transcript`, its source date
the meeting's start, and its revision the instance's start: a stored transcript is not
fetched again. An incremental listing reaches a day behind the stamp, since the store
finishes a transcript some time after the meeting; the periodic full listing finds a
later one. A full listing (and probe) reads the instances that started in the last 30
days, so the old instances of a long recurring meeting cost no check; documents written
from older instances stay. A meeting the account no longer sees, or may not read, ends
the sync pass `failed` with its status (`meeting <id>: http_404` or `http_403`) and retires
nothing, while the other ids' recordings are written. A probe of such an id fails: `add`
and `rotate` answer `SOURCE_UNREACHABLE` naming it, and `check` answers
`reachable: false` with that summary.

`knowledge.get` answers a transcript's `discussion`: its precision, participants and
recording files, and with `include_turns: true` a page of 200 turns and a
`next_turns_cursor` to read the next. In the Python SDK it is
`agent.knowledge.get(uri, include_turns=True)`; `loom docs cat --turns <address>`
prints each turn's speaker, offset, UTC time and text; the Library's preview lists the
turns above the extracted text.

A credential whose token answer holds any scope that is not `<resource>:read…`, or
names no scope, is refused: `add` and `rotate` answer `CREDENTIAL_REFUSED`, `check`
answers `reachable: false` with that summary, and a turn ends `credential_invalid`, so a
stored credential can never change the store.

A recording its store no longer lists retires nothing: the store deletes recordings
and transcripts on its own retention schedule, so absence is not the writer asking. A recording's document goes with
`remove(delete_documents=true)` or `knowledge.delete`; while the store still lists it, a
full listing writes it again. So a recording source only grows, and at
`LOOM_KNOWLEDGE_SOURCE_MAX_DOCUMENTS` it holds back every new recording until the
setting is raised or some of its documents are deleted.

Speaker names are text of the transcript like any other, under the same rules as every
document: the document is written as the sync worker with `user_id` `-`, so a
namespace's erasure removes it and an erasure scoped to one user does not; a speaker's
words are removed with `knowledge.delete` of the document (and at the store, or the next
full listing writes them again). Decision records mined from a transcript
(by the sync's [mining](#mining-decisions), or `loom decisions extract`) can
name or paraphrase a speaker too; deleting the transcript leaves them, and
`memory.delete` of each decision's row (which retires its record) or the
namespace's erasure removes them.

`loom knowledge sync --org O --namespace NS [--source NAME] [--full]` runs
one such pass over one namespace's sources now, in-process, and leaves a manual
`knowledge_source_sync` row in `loom.worker_status`. `--full` records a full sync
request, as `sync_now(full=true)` does; run again while that request is unfinished, it
goes on with it, so repeated runs work through a large folder rather than starting
over.

### A Slack source

A `slack` source reads named public channels of one workspace through the bot token of
an internal app the operator creates for its own Loom; the [Slack channels
guide](../guides/slack-channels.md) has the app's manifest and every surface's steps.
Adding one needs the namespace's `admin` and a shared credential: the `xoxb-` bot token,
bare or as `{"bot_token": "xoxb-…"}`. Its items are channels, given as links
(`https://<workspace>.slack.com/archives/C…`) or as `{type: channel, id: C…}`, 1 to 50.
A message link is refused: link the channel. Each channel is read from the time it was
added (`read_from`, which the server stamps), and `backfill_days` (0 to 365, 30 by
default, fixed once the source is added) also reads the threads started that many days
before; a thread started earlier is never read, even when people reply to it later.

The token is checked on every probe and every turn. It must hold `channels:history` and
`channels:read`, and may hold `users:read`, `users:read.email` and `reactions:read`; any
other scope, an app installed for a whole Enterprise org, a rotating token and a user
token are refused (`CREDENTIAL_REFUSED`, with the reason and the scope in `detail`), so
a stored token can never read a private channel or a direct message, or write. Without
`users:read` or `users:read.email` the answer says so (`participants: "unavailable"`,
`missing_scope`). A check answers each channel's name and status (`channels`): `ok`,
`archived`, `not_in_channel`, `channel_private`, `channel_external` (shared with another
organisation) or `channel_not_found`. `add`, and an update that adds channels, refuse
every channel that is not `ok` with `SOURCE_UNREACHABLE`, naming each in
`detail.channels` with the app's `bot_name`, so the caller knows whom to invite.

Before a channel is read its members are told. `add` without `dry_run`, and an update
that names channels to add, need `members_notified: true`: the caller's statement that
they posted the notice Loom wrote in each channel. Without it the call checks the
channels, answers `BAD_CONFIG` with `reason` `members_not_notified` and the notice in
`detail.notice`, and writes nothing. A dry run, `add`, `update` and `list` answer the
notice as `notice`. It names the namespace's title and the window, and says whether a
language model reads the messages. The audit row records the statement and the notice's
SHA-256, never its text. When the namespace's title cannot be read the notice is empty,
and a confirmed call answers 503 `BACKEND_UNAVAILABLE` without writing. MCP refuses
`members_notified: true` with `OP_NOT_ON_MCP`, so an agent can check a Slack source and
never confirm for a person.

`add` and `update` of a `slack` source answer 503 `OVERLOADED` (`retry_after_s` 30)
until every live Loom process runs the build that knows the kind. A sync turn checks the
token and each channel: a channel turned private, shared with another organisation or
deleted is stopped and not asked again, and one the app left fails the turn with
`not_in_channel: #<name>`. A `Retry-After` ends the turn `rate_limited`, and the next
turn sends nothing before it passes.

### Syncing a project's documents

A `linear` source's turn follows the rules above, with three differences. Every turn
reads each project's whole document list (ids, titles, stamps and links, 50 to a page,
every page), since a project's list is small; there is no incremental listing, and
`full` only grants given-up documents their retry. A changed document is fetched on its
own (its content is Markdown already, `ingested_format` `markdown`, with no original)
and is bounded by `LOOM_KNOWLEDGE_SOURCE_SYNC_MAX_FILE_BYTES`; its revision is its
`updatedAt` and its address its link without the query. The link carries the title, so
a renamed document is written at its new address and its old one retired.

A document is retired only when the list was read whole, every project on every page,
and the tracker, asked about that document, answers its own not-found error or reports
it trashed, archived or in none of the source's projects; an answer that only lacks the
document, or a lookup that fails, retires nothing. A project the key's account cannot
see, any other failure on a list page, an answer that carries a GraphQL error beside its
data and a page that promises another without a cursor leave the turn `failed` and
retire nothing, while the other projects' documents are still written. The API reports
most failures as GraphQL errors, often with HTTP 200 or 400, so a turn reads the errors'
type as well as the status: a `429` or an error typed `RATELIMITED` is `rate_limited`, a
`401` or an authentication error is `credential_invalid`, and either ends the turn. A
document the tracker no longer finds (`not_found`), one over the size bound and one it
refuses (`graphql_<type>` for a GraphQL error typed `FORBIDDEN`, `INVALID_INPUT`,
`FEATURE_NOT_ACCESSIBLE` or `USER_ERROR`; `http_<status>` for a `4xx` with no type)
are given up on their revision at once; any other GraphQL error, whatever its status, a
`5xx`, a timeout and an answer without the document (`no_document`) make it wait. List
pages are paced half a second apart.

## Searching

![Find a passage in the Library: three passages, each cited by its document, revision and lines](../assets/screenshots/document-search.webp)

`knowledge.search` runs a vector leg and a BM25 leg per namespace, and in hybrid mode
an exact-key leg, and fuses them by reciprocal rank:

| Field               | Default     | Effect                                                                                                                                                                                                                                           |
| ------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `search_mode`       | `hybrid`    | `semantic` (vector only) or `lexical` (BM25 only) pins one leg.                                                                                                                                                                                  |
| `order`             | `relevance` | `recent` returns the documents that hold a word of the query, newest first, one hit per document ([ordering by date](#ordering-by-date)).                                                                                                        |
| `match`             | `any`       | `all` keeps only the chunks whose text or context holds every word of the query ([exact matches](#matching-every-word-or-an-exact-string)).                                                                                                      |
| `contains`          | unset       | Keep only the chunks whose text holds this exact string, in any case ([exact matches](#matching-every-word-or-an-exact-string)).                                                                                                                 |
| `lexical_weight`    | `1.0`       | The BM25 leg's weight in fusion. Lower it when the query's tokens are everywhere (paths, boilerplate).                                                                                                                                           |
| `namespace_scope`   | `all_mine`  | `this` searches only `namespace`; `all_mine` fans out over the caller's namespaces.                                                                                                                                                              |
| `uri_prefix`        | `[]`        | Up to 8 prefixes (`docs/guides/`); a primary-key range on `loom.chunks`, not a post-filter. An assigned source's `uri_prefix` [searches that source alone](#searching-one-source-and-reading-a-copy-by-its-id).                                  |
| `tags`              | `[]`        | Keep chunks carrying any of these tags, exact case.                                                                                                                                                                                              |
| `tags_every`        | `false`     | Require every one of `tags` on the chunk's document instead of any one.                                                                                                                                                                          |
| `since_seconds`     | unset       | Only chunks Loom wrote in the window: the write time, whatever the source's date.                                                                                                                                                                |
| `since`, `until`    | unset       | Only chunks of documents dated inside the range, both bounds inclusive ([filtering by date](#filtering-by-date)).                                                                                                                                |
| `formats`           | `[]`        | Only chunks of documents in these formats: an ingested file's `format` (`sql`, `toml`, `markdown`, ...), or `""` for every other document, a synced one included whatever `knowledge.inspect` names it (`knowledge.get` returns null for those). |
| `block_types`       | `[]`        | Only chunks of these block types (`sql_statement`, `toml_key`, `paragraph`, `mixed`, ...).                                                                                                                                                       |
| `collapse_sections` | `true`      | One hit per (document, section); the survivor reports `siblings_folded`.                                                                                                                                                                         |
| `narrow_spans`      | `false`     | Also return the two-sentence `span` nearest the query, with its offsets and similarity.                                                                                                                                                          |
| `include_turns`     | `false`     | List every cited turn of a meeting or chat hit, up to 20, instead of the first and last ([who said a passage](#who-said-a-passage-of-a-meeting-or-chat)).                                                                                        |
| `top_k`             | `5`         | 1–100.                                                                                                                                                                                                                                           |
| `rerank`            | `""`        | Reranker for the fused head; `""` = the deployment default, `"none"` = off.                                                                                                                                                                      |
| `brute_force`       | `false`     | Rank this request by brute force even where a namespace's vector index is on: slower, highest recall ([how the vector leg was ranked](#how-the-vector-leg-was-ranked)).                                                                          |

Each hit carries `source_uri`, `chunk_idx`, `content`, `section` (the breadcrumb as
text) and `section_path`, `similarity`, `lexical_score`, `score` (the fused rank in
hybrid mode) and, on a fan-out, the `namespace` it came from. A citation names what it
read: `revision` is the document revision the chunk was written as and `format` its
document's format. A chunk of an [ingested file](#ingesting-files) also carries its
`block_type` and its `locator` (its lines, a key path, a PDF's pages or a deck's slides,
a sheet and its rows), so a caller opens the passage in the source.

In hybrid mode each leg ranks three times the page, and at least 20 hits. The vector
leg and the exact-key leg return their hits with their text. The BM25 leg returns keys
and scores: the text of a passage only that leg found is read once fusion has put it
on the page, so a hybrid search reads stored text for the hits it can return and not
for the whole of the BM25 leg's list
([rank, then read rows](../architecture/clickhouse.md#rank-then-read-rows)). The page
and every field of its hits are the same either way.

### Who said a passage of a meeting or chat

A hit of a meeting transcript or a chat carries `discussion`; any other hit carries
`null`. It names the document's kind, title and item time, the precision of its times,
the recording link and the number of recording files, and the turns the chunk covers:
the first and last, or every one up to 20 with `include_turns` (`turns_truncated` says
when there were more). `turn_count` counts them, `speakers` lists each speaker among them
in the order they first speak, and `offset_text` says where the first starts ("12:34
into the recording", "0:05 into recording 2 of 2"). Each turn's `char_start` and
`char_end` count code points of the hit's `content`. With `narrow_spans` a hit lists the
turns of its sentence window. A chunk that records no place in its document (one without
a section) names no turn.

The link a hit carries depends on its document: a meeting hit with no link of its own
takes its recording's, which opens at the recording's start (`offset_text` says where to
go); a chat hit's first cited turn has its message's `permalink`; a Meet export keeps its
Drive file's link. The item time is the meeting's start (a Meet export's last change in
Drive) or the time of the chat's last message, and it is the date the date filters and
`order: "recent"` read.

`knowledge.synthesize`'s `cited_chunks` and `knowledge.citations.check`'s `found`
answers carry the same field (with `include_turns` on both); their ranges count the
document's text. `context.pack` lists it per line in `discussion`, and agent text prints
it in each line's bracket after `date=`:

```text
- [knowledge:team/https://api.zoom.us/v2/meetings/abc/recordings#00:00–05:12 source=knowledge date=2026-11-03 speaker=Ben,Ana at=14:12Z offset=12:34 link=https://zoom.us/rec/share/xyz] Ben: Drop the Redis session cache…
```

`speaker=` names the cited speakers, three at most; `at=` the UTC time the first cited
turn starts; `offset=` where it starts in the recording (`2/0:05` for a turn in the
second file of a meeting stopped and started); `link=` the recording, the chat message
or the document. Each is left out when unknown, and the line's legend explains only the
labels its lines carry. The Library's passage search shows the same speakers and times
under each hit, with the recording's link beside the row.

### How the vector leg was ranked

The vector leg ranks a namespace's chunks by brute force: an exact scan of the
namespace. A namespace whose document vector search method is `hnsw` has a vector
index, and a search reads it when the index is verified and the request is one it can
answer in full. An administrator of the namespace chooses the method with
`knowledge.vector_search_set`, after reading what each costs
([document vector search method](document-vector-search.md)). The index proposes the nearest chunks and Loom reads those chunks from
the namespace's documents before it returns them, so a retired, deleted or moved
document is never served from the index. The answer says what ranked the leg:

| Field                  | Holds                                                                                                                                                                           |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `vector_methods`       | The methods that ranked the vector leg: `brute_force`, `hnsw` or both, when the search read several namespaces. Empty when no vector leg ran (`lexical` mode, `order: recent`). |
| `vector_index_skipped` | Each searched namespace whose method is `hnsw` that this search ranked by brute force, as `{namespace, reason}`.                                                                |

`hnsw` in `vector_methods` says the vector ranking is approximate: a graph search can
miss a near chunk that the scan finds. Send `brute_force: true` for the exact ranking;
a request can only ask for the more exact method.

| `reason`     | The search was ranked by brute force because                                                                   | In `degraded` |
| ------------ | -------------------------------------------------------------------------------------------------------------- | ------------- |
| `building`   | the index is not ready: it is being built, or built again after an erasure or a change of the embedding model  | no            |
| `merging`    | the index is in too many parts for this page size, or holds rows outside a graph; ClickHouse's merges fix both | no            |
| `filtered`   | the request carries a filter, or a source of the namespace is withheld                                         | no            |
| `page_size`  | the request asks for more rows than an index read returns (a vector leg over 125 rows)                         | no            |
| `requested`  | the request sent `brute_force`                                                                                 | no            |
| `unverified` | nothing vouched for the index in the last ten minutes, or its state could not be read                          | yes           |
| `failed`     | a read of the index failed, passed its one-second limit or could not fill the page; the index is left for 30 s | yes           |

A filtered search is always ranked by the scan, which filters before it ranks and is
exact. The filters are `tags`, `since_seconds`, `since`, `until`, `uri_prefix`,
`session_ids`, `source_classes`, `formats`, `block_types`, `match: "all"` and
`contains`: an index would apply
them to the rows its graph returned and give short pages. The vector leg reads more
rows than `top_k`: three times as many with `collapse_sections`, three times that
again in hybrid mode, and at least a reranker's head. A hybrid search with the default
`collapse_sections` therefore passes 125 rows from a `top_k` of 14.

`unverified` and `failed` also add `knowledge: vector_index_fallback (<reason>)` to
the answer's `degraded` list: the answer is whole and exact, and slower than the index
would have made it. The other reasons are how the method works and add no note.
[The search's read of the index](../architecture/clickhouse.md#a-search-through-the-index)
has the statements and the rule for when an index is read.

### Searching named live sources

`live_sources` on `knowledge.search` names up to three connected sources, each as
`{namespace, name}`, to search now beside the stored documents, in the order given:

```bash
loom call knowledge.search query="deploy window" \
  live_sources:='[{"namespace":"team-docs","name":"drive"},{"namespace":"team-docs","name":"wiki"}]'
```

The answer gains a `live` section. Its `results` are the sources' hits (`id`, `title`,
`url`, `provider`, an excerpt in `content` and the `source` the request named), and
Loom stores none of them. Its `sources` hold one outcome per named source, in the
request's order: `searched` with its count of `hits`, `skipped`, `cut_off`,
`unavailable` or `not_found`, with a `reason` where one applies. A source that had
nothing reads `searched` with `hits: 0`, and one that was never reached reads
`cut_off`. A source's namespace must be one the request reads, so name it in
`namespaces` when it is not the addressed one. The filters on stored chunks (`tags`,
the date and time fields, `uri_prefix`, `session_ids`, `source_classes`, `formats`,
`block_types`, `match: "all"`, `contains`) are refused beside `live_sources` (422). Without `live_sources` the
answer has no `live` key. The statuses, their reasons and what a caller may learn about
a source are in [live-source search](../architecture/live-source-search.md#named-sources-on-knowledgesearch).

`loom knowledge source search` sends that request and prints the `live` section. Each
`--source` is `[<namespace>/]<name>`, split at its last `/`; a name alone is a source
of `--namespace`, and every other namespace named is read by the request. It takes at
most three sources, each once:

```bash
loom knowledge source search "deploy window" --namespace team-docs \
  --source drive --source wiki --source ops-docs/runbooks
```

```text
Deploy windows (team-docs/drive) https://drive.example.test/d/1
  Deploys run Tuesday and Thursday after 14:00 UTC.
team-docs/drive: searched, 1 hit
team-docs/wiki: skipped, 0 hits (another person's connected source)
ops-docs/runbooks: not found
```

A hit is one line, its title, its source and its link, with its excerpt under it. Then
each source has one line, in the order given, with its status, the hits the server
counted and the reason in words; `not found` says nothing else. The stored passages of
the same answer are not printed. `--top-k` defaults to 10, the most hits a live search
returns, and `--json` prints the `live` section as the server sent it. The command
exits 0 whatever the outcomes. It exits 1 with "This server does not search live sources
by name." when the answer holds no `live` section, and 1 when the call is refused: a
call that declares no session protection is refused with 409
`SESSION_PROTECTION_REQUIRED` while mirrored sources are on, and the command then says
that a host that enforces session protection sets `LOOM_SESSION_PROTECTION=v1`. A call
at a terminal declares it.

In the dashboard, the Library's **Find a passage** panel lists **Live sources**: the
person's own connected sources that keep no copy, of a kind with a search of its own
(`gdrive`, `notion`, `linear`), in the place shown and the first nine other places the
search reads. Up to three can be picked, and the next **Find** names them in pick order
in its one `knowledge.search` call. Under the passages, **Live sources** shows each hit
with its source, its excerpt and a link to it at its source, then one line per source
in the same words as the command. A live hit opens no document, and the browser keeps
neither the picked sources nor the hits. A search at a record time offers no live
source.

### Matching every word or an exact string

Two fields of `knowledge.search` keep only the chunks that hold what the request names.
Both filter every leg in every `search_mode`, the pass over a
[mirrored source's](#who-reads-a-sources-copies) copies and a search at a record time,
and both only narrow the namespaces the request reads.

- `match: "all"` keeps a chunk when its text or its context (title, description,
  breadcrumb) holds every word of the query. The default, `any`, leaves the lexical leg
  to match on one word. A word is what the lexical leg matches: a run of letters or
  digits of three bytes or more, in any case. A query that holds no word is not
  narrowed. A query of more than 32 words is refused with 422 `TOO_MANY_TOKENS`:
  shorten it, or send `contains`.
- `contains` keeps a chunk when its text holds the string as written, in any case: 1 to
  200 characters. It finds what words split: an error code, a UUID, a hyphenated setting
  name, a quoted log line. It reads the chunk's text and not its context. A string that
  occurs nowhere answers an empty page.

```bash
loom call knowledge.search query="quota error" contains=ERR_QUOTA_EXCEEDED
loom call knowledge.search query="replica lag alert" match=all search_mode=lexical
loom call knowledge.search query="" contains=3f2a9c1e-7b4d-4e8a-9c0f-5d6e7f8a9b0c \
  search_mode=lexical order=recent
```

```python
hits = await agent.knowledge.search("quota error", contains="ERR_QUOTA_EXCEEDED")
hits = await agent.knowledge.search("replica lag alert", match="all")
```

With `contains`, a search [ordered by date](#ordering-by-date) needs no word in its
query: the string says which documents to list. A server that predates the fields names
them in `ignored_args` and answers without the filter
([rolling upgrades](../architecture/rolling-upgrades.md)); the Python client's `search`
and `search_page` raise `LoomError` on such an answer. One that orders by date refuses
such a search whose query holds no word with 422 `ORDER_RECENT_NEEDS_A_WORD`, since it
does not read `contains`.

Each word of `match: "all"` is one term of every leg's statement,
`(hasAnyTokens(content_lc, [word]) OR hasAnyTokens(context_lc, [word]))`. `contains` is
`position(content_lc, lowerUTF8({needle:String})) > 0`: the string is a bound parameter
and ClickHouse lower-cases both sides. When the string holds a whole token, a run of
ASCII letters and digits with a separator before and after it inside the string, the
statement also asks for those tokens with `hasAllTokens(content_lc, [...])`. The
string's first and last run are never among them, because the text may continue them:
`rror-42-ab` is in `error-42-abc`, and only `42` is a whole token of it.

`loom.chunks` builds its two text indexes when rows are inserted, and its merges leave
them out. A part that still has its index is pruned by the tokens of a term. A merged
part has none: there a search with `contains` reads the lower-case text column of every
live chunk in its scope, and one with `match: "all"` both lower-case text columns, so
the cost grows with the scope. Name a source with `uri_prefix` to bound a literal
lookup: the prefix is a primary-key range. `bench/documents_scale.py --leg literal`
measures both part states and holds the lookups on merged parts to a p95 of 1,500 ms
over a namespace of 1,500,000 chunks and 500 ms inside a source of 500,000, one search
at a time.

### Filtering by date

`since` and `until` on `knowledge.search` and `knowledge.list` keep the documents dated
inside the range. Each is an ISO 8601 time with an offset (`2024-03-01T00:00:00Z`,
`2024-03-01T09:00:00+02:00`); a time without one is refused (422). Both bounds are
inclusive, either may be sent alone, and a range that holds no document answers an empty
page. `until` earlier than `since` is refused with 422 `DATE_RANGE_EMPTY`: swap them.

The date compared is the document's
[`dated_at`](../architecture/clickhouse.md#the-final-write-rule): its
[`source_modified_at`](#source-link-and-source-date) when the writer gave one, else the
time Loom wrote the document. A namespace that mixes dated and undated documents is
therefore filtered whole: an undated document is inside the range when it was written
inside it. `since_seconds` on `knowledge.search` reads only the write time, and a search
that sends it with `since` or `until` applies both.

The date compared is not always the `source_modified_at` a read answers. A write that
names `source_modified_at` only inside `metadata` is not checked, and `dated_at` also
reads a time or a day there that has no offset (`2024-03-01T12:00:00`, `2024-03-01`), as
UTC. That document is filtered by that date, while `knowledge.get` and `knowledge.list`
answer its `source_modified_at` as `null`. Send the date in the `source_modified_at`
field, which refuses a time without an offset.

The range and `tags_every` are terms of the statements that select candidates, in every
leg and in the pass over a [mirrored source's](#who-reads-a-sources-copies) copies, so a
filtered search fills its page from the documents inside the filter. They read no
index of their own: a search already reads its namespaces' range of the table's sort key,
and the terms drop rows inside it. On `knowledge.list` the same two bounds filter the
documents listed, mirrored copies included.

```bash
loom call knowledge.search query="deploy window" tags:='["runbook","prod"]' \
  tags_every:=true since=2024-03-01T00:00:00Z
loom call knowledge.list since=2024-03-01T00:00:00Z until=2024-03-31T23:59:59Z
```

The dashboard's Library offers the same filters: a date range on the documents list,
under its **Dates** button, and on **Find a passage** one row with the date range, every
tag, the order by date, every word and an exact text
([the Library's filters](dashboard.md#the-pages)).

### Leaving tagged documents out of a list

`tags_none` on `knowledge.list` leaves out every document carrying any one of the tags
it names, at most 8, each compared as written (`tags` matches in any case). It is a term
of the list's statement and of the pass over a
[mirrored source's](#who-reads-a-sources-copies) copies, so a page fills from the
documents outside it and a cursor continues past the ones left out; sent with `tags`, a
document must pass both. A repository's list of attached documents sends
`["source-kind:repo_file"]` to leave out the documents made from the repository's
[Markdown files](code-index/repositories.md#markdown-files-as-documents). The MCP tool
does not list the field.

```bash
loom call knowledge.list namespace=code-widgets tags_none:='["source-kind:repo_file"]'
```

### Listing by date

`knowledge.list` lists newest first by the time Loom wrote each document
(`order: "ingested"`, the default). After an import every document was written in the
same hour, so that order says nothing about them. `order: "recent"` lists newest first by
the document's date, the `dated_at` that [`since` and `until`](#filtering-by-date)
compare: the source's date, or the write time of a document without one. A namespace
where no document has a source date lists the same in both orders.

```bash
loom call knowledge.list order=recent limit=50
loom call knowledge.list order=recent limit=50 cursor=<next_cursor>
```

`loom call knowledge.list` is the command line's way to it. The Python client takes
`knowledge.list(order="recent")`, the generated clients send the same field, and the
dashboard's Library offers it as the sort **Newest at the source**.

- **Ties.** Documents of one time are listed in descending order of namespace, then of
  `source_uri`, in both orders.
- **One row per address.** A list holds one row for each `(namespace, source_uri)`: the
  table is read at the latest row of each address, and a
  [mirrored source's](#who-reads-a-sources-copies) copy is listed under the address it is
  served at, only where no stored document holds that address. The time, the namespace
  and the address therefore name one row. `next_cursor` is that position at the page's
  last row, and the next page is the same statement with one comparison of the three
  against it, so a page that ends inside a run of equal dates continues inside the run.
- **The cursor names its order.** Send `next_cursor` back with the same `order` and
  namespaces. A cursor made under the other order is refused with 422
  `CURSOR_ORDER_CHANGED`: start again without a cursor to change the order. A cursor
  sent without `order` is read in the default order.
- **Writes between pages.** Each page reads the list as it is then. A document written
  again moves to the front of the `ingested` order, behind the pages already read. In the
  `recent` order it keeps its place while its source date is the same; a document with no
  source date is dated by its write time, so it moves to the front there too. A document
  whose source date is moved earlier after a page served it is served again by a later
  page, and one moved later before its page is read is not served by that walk.
- **Cost.** Both orders are one statement over the namespaces' range of the table's sort
  key, sorted by the order's time, and both select the same columns.

A server that does not know `order` names it in the answer's `ignored_args` and lists by
write time ([rolling upgrades](../architecture/rolling-upgrades.md)).

### Ordering by date

`order: "recent"` on `knowledge.search` answers "the latest documents that mention this
word": the documents with a chunk whose text or context holds at least one word of the
query, newest first, one hit per document. Ranking by relevance and sorting that page by
date returns the newest of the most relevant documents, which is another answer.

```bash
loom call knowledge.search query="deploy window" search_mode=lexical order=recent \
  since=2024-03-01T00:00:00Z
```

The date is the one [`since` and `until`](#filtering-by-date) compare, the document's
`dated_at`, and every filter of a search applies. Documents with the same date come in
descending order of namespace, then of `source_uri`. A document's hit is the first
matching chunk of its live version. A document that holds several live versions, which
it does while a write [replaces it](#limits) or after an add of a build one release
behind, answers with the live version dated latest, which is not always the one written
last. The hits are not scored: `score`, `lexical_score` and `similarity` are 0,
`distance` is 1, and `source` is `knowledge_recent` in place of `knowledge`, so the
retrieval-quality metrics record no similarity for the page. A query that matches no
document answers an empty page. A request that sends
[`contains`](#matching-every-word-or-an-exact-string) needs no word in its query: it
lists the documents with a chunk whose text holds the string. `order` applies to the
stored documents: the `live` section of a request that
names [`live_sources`](#searching-named-live-sources) keeps its sources' order.

A hit's `source_modified_at` is read from its live document after the page is ordered,
so a document rewritten with another date while the search runs can show a date its
place in the page does not match; its `revision` names the version the page ordered.

The order is one statement over the lexical leg's two lower-case text columns, the chunk
keys and `dated_at`: ClickHouse orders the matching chunks, keeps one row per document
version and cuts the page at three times `top_k`. Each live version of a document
takes a row of that page, so where documents hold several live versions an answer can
hold fewer than `top_k` documents while more match: the answer's `next_cursor` reads
them ([paging](#paging-a-search-ordered-by-date)). Every write of a document keeps one
live version of it; an address holds several only while a write replaces it or after an
add of a build one release behind.
The statement reads no vector and not the `content` column, and the search embeds
nothing and reads no BM25 statistics. Like the BM25 leg it reads the two text columns
of every live chunk of the namespaces it searches, so its cost grows with their size.
The page's text, tags and provenance are then read at its exact chunk keys. Under the
Postgres memory authority the head check drops the versions a document's head does not
serve before one hit per document is kept, so a document being rewritten answers with
the version its head serves. A namespace fan-out is one pass over every namespace, and
the pass over a [mirrored source's](#who-reads-a-sources-copies) copies orders the
same way.

Three requests are refused with 422, each message naming what to send:

| Code                         | The request                                                                                                                              | Send instead                                                                          |
| ---------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `ORDER_RECENT_NEEDS_LEXICAL` | `search_mode` is `hybrid` (the default) or `semantic`.                                                                                   | `search_mode: "lexical"`.                                                             |
| `ORDER_RECENT_NO_RERANK`     | `rerank` names a reranker, or `narrow_spans` is true.                                                                                    | Neither field, or `rerank: "none"`; the deployment's default reranker is not applied. |
| `ORDER_RECENT_NEEDS_A_WORD`  | The query holds no word the lexical leg matches (a run of letters or digits of three bytes or more) and the request sends no `contains`. | A query with a word, `contains`, or `knowledge.list` with `since` and `until`.        |

With a vector leg the date cannot be the sort key: ClickHouse pushes the top-k into the
vector scan only when the distance is the one sort key
([query shape](../architecture/clickhouse.md#vector-storage)).

### Paging a search ordered by date

A search with `order: "recent"` answers `next_cursor`. Send it back as `cursor`, with the
same query and filters, to read the next page; `null` means no document follows. Reading
until it is `null` returns every matching document once, newest first. An answer in
relevance order, which is not paged, carries no `next_cursor`.

```bash
loom call knowledge.search query="deploy window" search_mode=lexical order=recent top_k=50
loom call knowledge.search query="deploy window" search_mode=lexical order=recent top_k=50 \
  cursor=<next_cursor of the page before>
```

```python
cursor = None
while True:
    page = await agent.knowledge.search_page(
        "deploy window", search_mode="lexical", top_k=50, cursor=cursor
    )
    for hit in page.hits:
        ...
    cursor = page.next_cursor
    if cursor is None:
        break
```

- **What the cursor is.** URL-safe base64 of the position of the page's last hit and a
  SHA-256 digest of the request's filters. The position is one row of the order
  statement: the document's date, namespace and `source_uri`, and the document version
  of the chunk served. It names no scope and is not signed: the namespaces a page reads
  come from the token on every page, so a position in a namespace the caller cannot read
  bounds a statement that reads none of that namespace's rows. Nothing is stored for a
  cursor, and it does not expire.
- **What must stay the same.** The query's words, `namespace`, `namespace_scope`,
  `namespaces`, `tags`, `tags_every`, `since_seconds`, `since`, `until`, `uri_prefix`,
  `session_ids`, `source_classes`, `formats`, `block_types`, `match` and `contains`.
  `since_seconds` is
  compared as sent, so its window moves with the clock between pages. `top_k` may change
  from page to page.
- **A short page.** A page can hold fewer than `top_k` hits, or none, and still carry a
  `next_cursor`: the head check or a document's other live versions used up its rows.
  Stop on `null`, not on a short page.
- **Writes between pages.** A page holds the documents that sort after the position when
  it is read. A document written or rewritten with a date newer than the position is not
  on a later page; a deleted one is on none; a document rewritten with a date older than
  the position is read again at its new date.
- **Several live versions.** A document answers on one page, at its live version dated
  latest. A later page reads, for its own documents only, their matching live versions
  at or before the position, and leaves out a document that holds one; under the
  Postgres memory authority, one its head serves. The read returns eight versions for
  each document of the page at most. Where the page's documents hold more than that
  between them, a document can answer on a second page; none is left out. Live versions
  of one document that share a date are separate rows of the order, newest version
  first, and a page can end between two of them: the next page reads the older ones,
  so a document whose head serves only an older version of that date still answers.
- **Live sources.** The `live` section is not paged. A request that sends `cursor` and
  [`live_sources`](#searching-named-live-sources) searches the live sources again and
  answers their section whole; leave `live_sources` out of the later pages to search
  them once.
- **Mirrored sources.** The pass over a [mirrored source's](#who-reads-a-sources-copies)
  copies reads in the mirror's own namespace and address order. Where it stops with its
  pool full, the page ends before the copies of that second, so a page can be short. A
  copy older than the last stored document the page read waits for the page that reads
  down to it. When more copies than one pool (three times `top_k`) share one second, the
  page is served anyway so that paging moves on, and a document dated that second can
  be left out; a larger `top_k` avoids it. A copy is placed by its date and the address it
  is served under, not by its mirror row's version: its position holds the largest
  document version, so a page that ends at an address and second leaves every copy of
  that address and second out of the pages after it. A copy and a document Loom stores at
  the same address are one hit while both are on one page, and can answer on two pages
  otherwise.

The order statement of a later page gains one comparison on the four columns it sorts
by first, the ones it keeps one row of, as its first `PREWHERE` condition:

```sql
PREWHERE (dated_at, namespace, source_uri, doc_version)
        < ({c_at:DateTime}, {c_ns:String}, {c_uri:String}, {c_version:UInt64})
    AND <the words of the query, or the string of contains when it holds none>
```

ClickHouse returns no row at or before the position, and reads the two text columns only
of the rows after it: `dated_at` is no key column, so the four compared columns are read
for every live chunk of the namespaces, and a deeper page reads fewer bytes than the
first, not more.

A cursor is refused with 422, never read as a first page:

| Code                        | The request                                                                    | Send instead                                        |
| --------------------------- | ------------------------------------------------------------------------------ | --------------------------------------------------- |
| `CURSOR_INVALID`            | `cursor` is empty, longer than 16,384 characters, or not a cursor Loom issued. | The search again without `cursor`.                  |
| `CURSOR_VERSION_UNKNOWN`    | `cursor` is of a version this server does not read.                            | The search again without `cursor`.                  |
| `CURSOR_FILTERS_CHANGED`    | The query or a filter differs from the request the cursor was made for.        | The filters the cursor was made with, or no cursor. |
| `CURSOR_NEEDS_ORDER_RECENT` | `cursor` is sent without `order: "recent"`.                                    | `order: "recent"`; relevance order is not paged.    |

A server that predates `cursor` names it in `ignored_args` and answers the first page
again: stop reading there ([rolling upgrades](../architecture/rolling-upgrades.md), rule 123). The Python
client's `search_page` raises `LoomError` on such an answer.

**The hit's document.** Every hit also carries three fields of its document, so an agent
cites where the passage came from and a person opens it:

| Field                | Meaning                                                                                                                              |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `title`              | The document's title; `""` when it has none.                                                                                         |
| `source_link`        | The https link to the document at its source ([source link and source date](#source-link-and-source-date)); `null` when it has none. |
| `source_modified_at` | When the document's source last changed, ISO 8601 in UTC; `null` when it has none.                                                   |

They are the values `knowledge.get` answers for the same document: a stored link that is
not https with a host and no user name, or a stored date that is no time, is `null`. They
come from one read of `loom.documents` for the page of hits, at the hits' own addresses in
the caller's org (a point of the table's sort key each, at most `top_k` of them), after
the search has ranked: the statements that rank chunks read no title. A search with no hit
makes no such read, and a hit whose document was deleted between the two reads keeps `""`
and `null`s.

**Imported copies.** A hit of a document the worker of an
[assigned source](#a-source-assigned-to-a-worker-subject) uploaded, or of the private
copy an MCP worker source's turn keeps for its owner
([stored copies](../architecture/mcp-source-worker-boundary.md#stored-copies-and-refresh)),
also carries `synced_from`; every other hit carries `null`:

| Field         | Meaning                                                                 |
| ------------- | ----------------------------------------------------------------------- |
| `name`        | The source's name in the hit's namespace.                               |
| `document_id` | The host's id of the document: the host's own read tool takes it.       |
| `synced_at`   | How old the copy's text is at most (below); `""` when unknown.          |
| `uploaded_by` | The worker subject that uploaded the copy; `""` for an MCP worker copy. |

The copy's title and its link at the host are the hit's own `title` and `source_link`.
For an MCP worker copy, `document_id` is the selected resource's id, `synced_at` is when
a turn last read that resource's text and the copy matched it (an access check reads no
text, so it does not move it), and `uploaded_by` is `""`: the owner's worker account
reads the copy, and no worker subject uploads it.

The copy is a snapshot: `synced_at` bounds how old its text is. For an assigned source it is
the last time the source's connection was verified, so every copy of the source is at most
that old; for an MCP worker copy it is that copy's own last read that matched its text.
`ingested_at` is when this copy was written. To read the document as it is now, open the
hit's `source_link` or pass `document_id` to the host's own read tool. A removed assigned
source's copies keep the time of its last verified turn until they are retired. Only a
document the sync wrote gets the object: a member's own document that carries the same
metadata keys has `null`, and no other writer's re-save changes the keys the sync recorded
(`SOURCE_METADATA_LOCKED`). The object is filled from the page's document read above, at a
hit whose address is a copy's (`source-doc:<source id>:…`, or for an MCP worker copy its
mirror row at `mcp-resource:<digest>#<source id>`), and costs one read of the sources' sync
state per namespace (an MCP worker source's is under the mirror and the source's id), and
none when the page holds no such hit; when that state cannot be read, `synced_at` is `""`
and the response's `degraded` lists `knowledge: synced_at_unread`.

A copy's hit also says whether its source is syncing: `use_guidance.freshness.source`
reads `unchanged`, `not_syncing` or `unknown`, from the same sync state and with no
further read ([the value per kind of document](memory/history-and-provenance.md#using-retrieved-guidance)).
`not_syncing` means the source waits for a person, its last turn failed, or nothing
verified the copy for more than a day; the hit's `next_step` is `recheck_source`. Before
relying on such a copy, open the hit's `source_link` or pass `document_id` to the host's
own read tool. A knowledge item of `context.pack` and a knowledge entry of `memory.stack`
carry the same value, read with the copies' documents and their sources' sync state.

`loom_search` prints a knowledge hit as
`- [<source_uri>] <title> (<source_link>, <date>) <passage>`, the date as the source's
UTC day and each part left out when the hit has none, and under a hit of an imported copy
one more line, `imported from <name>, checked <age>; current document: id <document_id>`
(`last check unknown` when `synced_at` is empty). Its structured hit keeps the fields,
the object and `source_class` `imported`: the text is a copy of what the host holds, to
be read as data. In the Library, a passage is headed by its document's title and shows
the source's date as **Source date**; one whose document has a link has **Source link**
beside the button that opens the document in Loom, in a new tab, and only for a link that
passes the same check again in the browser. A passage of an imported copy also says which
source it is from and when its text was last checked, and ends that line with **source
not syncing** when the hit's `use_guidance.freshness.source` is `not_syncing`.

**Exact keys.** An extracted file's chunks carry the names their blocks define or read
(the tables and columns a SQL statement creates and reads, a TOML key path). In hybrid
mode the query's identifiers are looked up in them, and the chunks that name the most
rank first in a third leg; a hit from it reports `keys_matched`. Chunks that name
equally many are ordered by distance, nearest first, and chunks equal in both by their
address. When more chunks name that many at the end of the leg's list than the ranking
read (twice the list), the nearest of them are taken through the vector read's short
list and the answer names `keys` in `tie_shortlisted_legs`. A term counts as an
identifier when it cannot be a plain word (an underscore, a dot, a `$` or a digit, or a
capital after a lowercase letter: `orders_daily`, `server.port`, `userId`; the acronyms
`ID` and `TTL` are not), or when it is the whole query, and a dash joins the segments of
a dotted path (`pool.max-size`) and nothing else; a plain word in a question (`status`,
`name`) is as often a column of many tables as the word the question means, and the
lexical leg matches it already. Identifiers that share their words (`orders_daily`,
`daily_orders`) read the same to BM25, and the exact-key leg tells them apart. A block
type filter leaves out text a caller extracted (it has none); a TOML table packs with
its keys, so its chunk's type is `mixed`. A chunk records the revision and format it was
written as; one written before they were recorded reads revision 0 and format `""` until
its document is written again.

**Reranking.** `rerank` names a reranker (`builtin:openai[:<model>]`,
`builtin:cohere[:<model>]` or an endpoint in `LOOM_RERANK_ENDPOINTS_JSON`; a URL is
refused), or the deployment sets `LOOM_KNOWLEDGE_SEARCH_RERANK_DEFAULT`, which the op and
`loom_search`'s knowledge section take; `memory.ask`, `context.pack` and `loom_search`'s
repository-docs leg read knowledge without a rerank call. The legs then fetch at least
`LOOM_KNOWLEDGE_SEARCH_RERANK_TOP` hits (30), and the reranker reads each one's context
(title, description, breadcrumb; at most half the excerpt) and text,
`LOOM_KNOWLEDGE_SEARCH_RERANK_EXCERPT_CHARS` characters (800), and orders them before
sections collapse and the page is cut. `reranked_by` on the response names the reranker
that produced the order; it is empty when no reranker ran, it failed (fail-open), it took
longer than `LOOM_KNOWLEDGE_SEARCH_RERANK_TIMEOUT_S` (8 s) or it kept the fused order. A
model call the gateway holds or refuses fails the search instead. An LLM-free read
(`LOOM_READS_LLM_FREE`) reranks only as its request names, never with `builtin:openai`.
A rerank is one more model call per search: `builtin:openai` adds about two seconds, so
it is off unless asked for.

**Fan-out and private-first.** Under `all_mine` the namespaces are the caller's
memory-kind namespaces (`LOOM_MEMORY_SEARCH_FANOUT_KINDS`; code and tracker indexes are
reached by name or their own tools), up to `LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES`
besides the addressed one. The addressed namespace and the private ones are searched
first, whatever the addressed one's visibility; public team namespaces are searched only
when no hit in that first pass reaches a similarity of 0.30.

**Noise sections.** Each section is labelled at ingest, with no model call. A section
that records a decision ("Agreed: drop the cache, its memory cost is too high") is
content wherever it is written. Otherwise a section is noise when it lists unanswered
questions under an open-questions heading (`Open questions`, `Questions for reviewers`;
not `Questions it answers`), when it is a deck's closing "Questions?", or when its
document is meeting notes or a status report. A document is notes by its title: a
meeting or progress word, optionally followed by notes, minutes, update or report, and
a date (`2026-03-04`, `2026/03/04`, `3/4/26`, `March 4`, `4 March`) or a week after it,
as in `Storage sync 2026-03-04` or `Parser team status - week 31`; a date first with the
meeting word ending the title, as in `2026-03-04 Meeting notes`; or a meeting word in
its title and a date, with or without its year (`Aug 13, 2026`), as the top heading of
each meeting. A document with no title is named by its first heading. A title that
names a design document, a plan, a release, a migration or an incident is never notes,
as in `Calendar sync design 2026-01-15` or `Release notes 2026-03-04`, unless it is a
recording's transcript (below). In notes, a section that records no decision is noise,
its bookkeeping (attendees, an agenda, action items) included; a stated plan
(`the plan is to ...`, `we'll enable ...`) is a decision. Notes a meeting tool writes
from a recording, titled with the meeting's date and clock time and a transcript or
notes-by mark, as in `Planner sync - 2026/03/04 10:00 CET - Notes by ...`, keep their
summary and topic sections as content; there the transcript, its clock-time segments,
the template around it (the invite header, next steps, action items, attendees, the
tool's footer) and unanswered open questions are noise, each unless it records a
decision. A notes-by mark names a recording only in a title with a meeting word and none
of the words listed above; otherwise it signs a person's notes, read by the rule above. A
person's dated meeting notes signed with a clock time, as in
`Storage sync 2026-03-04 10:00 - notes by Ana`, read as a recording, so their discussion
stays content. The rules leave a section as content when unsure.

A hit reports `noise`. With `LOOM_KNOWLEDGE_NOISE_FILTER` on (the default), a noise hit
moves below the last hit close to the query (cosine similarity 0.30 or more, or the
embedder's calibrated noise floor where that is higher), among the hits the search
reads: three times `top_k` with `collapse_sections`, `top_k` without, or a reranker's
pool when larger. Every hit ranked above that one, close or not, comes before it, so a
query about the noise itself still finds it when no close hit ranks below it.
`context.pack` and `memory.stack` leave noise out, a noise hit does not end a
private-first search before its public pass, and `knowledge.get` returns the whole
document.

The label is written with the chunks: a document stored before it existed, written
through an earlier build during a rolling upgrade, or retitled by
`knowledge.update_metadata` without `reindex=true`, keeps the chunks' earlier label
(none reads as content) until its chunks are written again. Run the relabel once the
last earlier build is gone; a sync writes only the files that changed.
`loom rechunk --org O --namespace N --apply` rewrites every text document of a
namespace, a synced one included, and every ingested file too, which it turns into a
text document: in a namespace that holds ingested files, rechunk each text document
with `--source-uri`, and relabel an ingested file by a new `knowledge.ingest` of its
original. A reindex and `loom rechunk` rewrite the content they read, over its version:
under the Postgres authority a source written since refuses the rewrite (409, a rechunk
lists it under `failed`) instead of being replaced by the older text.

**Collapse and narrowing.** Collapsing keeps the best window of a long section, leaving room for another section.
`narrow_spans` returns one sentence pair instead of a whole section, for one extra batched embed call.

**The lexical leg.** A chunk is a candidate when a word of the query is one of the
chunk's words: its context and text, lower-cased and split at ASCII whitespace and
punctuation. Digits and non-ASCII bytes stay inside a word, and so do `~` and control
bytes: `head~1` is one word, which the query `head~1` finds and the query `head` does
not. A search ordered by date (`order: "recent"`) matches through the text indexes
instead, whose tokenizer also splits at `~` and at control bytes: there the query
`head` finds that chunk and the query `head~1` does not. A query word is at least
three bytes, and a chunk with no text is no candidate
whatever its context. The candidates are ordered by BM25, then by distance to the
query's vector, then by namespace, source, chunk index and version, so chunks of one
score and one distance return in the same order on every search. Rows stored at one
namespace, source, chunk index and version are one hit. Chunks whose counts
of the query's words and whose length are equal score the same. When more of them
share the score at the end of the page than twice the page holds, the leg returns the
nearest of them as the vector leg's read finds them: the nearest by full vectors when
that read's short list holds every chunk of that score, and the short list's nearest
otherwise; among chunks at one distance there, which ones take the last places is not
fixed ([rank, then read rows](../architecture/clickhouse.md#rank-then-read-rows)).

The leg ranks a namespace from stored term counts once the namespace's postings are
complete. Each chunk's count of every word and its length in words are stored when the
chunk is written, and the ranking reads the counts of the query's words alone: no text
and no vector. A namespace whose postings are still being written is ranked from its
chunks' text, and a chunk scores the same either way. A search over several namespaces
ranks each as its postings allow and merges the pages. A query word longer than 128
bytes is dropped: no count is stored for one. Under a filter, and inside the sources
named by `uri_prefix`, the ranking still reads the namespace's counts of the query's
words and keeps the chunks the filter holds
([postings](../architecture/clickhouse.md#postings)).

The answer says what ranked the leg:

| Field                  | Holds                                                                                                                                                                                                                     |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `lexical_methods`      | What ranked the lexical leg: `postings` (stored term counts), `text` (the chunks' text) or both, when the search read namespaces in both states. Empty when no lexical leg ranked (`semantic` mode, `order: recent`).     |
| `tie_shortlisted_legs` | The legs whose chunks of one score at the end of the page outnumbered the rows the ranking read, so the vector read's short list chose which of them the page holds: `lexical`, `keys` or both. Empty when there is none. |

Both fields are on every answer. `postings` says the ranking read the stored counts of
the query's words alone, and `text` that it read the chunks' text. A leg named in
`tie_shortlisted_legs` returned the short list's nearest chunks of that score, which
are the nearest of all of them only when the short list holds every one. The exact-key
leg's score is the number of the query's keys a chunk holds.

A retention TTL that drops chunks leaves their postings until the postings worker
removes them, and a search skips each one it ranks. A search that reads its
last window of ranked postings before the page is full returns the page short and
lists `knowledge: lexical_page_short` in `degraded`
([rank, then read rows](../architecture/clickhouse.md#rank-then-read-rows)). The note
counts against no provider on `/v1/health`: it is a state of the namespace's postings.

A lexical leg needs corpus statistics; a namespace with none yet (or a failed read)
degrades to the vector leg (and, in hybrid mode, the exact-key leg). `loom
lexical-stats-rebuild --org O --namespace N` rebuilds them. A chunk with an empty
context (one an older build wrote) is scored on its text alone until `loom rechunk`
rewrites its document; run `loom lexical-stats-rebuild` after it, since the superseded
chunks stay in the document frequencies until then. Rechunk such documents before
changing the embedding model in Settings → Models & keys too: the provider rebuild
embeds a chunk's stored context and text, and an older chunk's empty context would drop
the context its vector was written with (and a titled document with no text, which has
nothing else to embed, fails the rebuild until it is rechunked).

**The lexical index of a namespace.** Beside its chunks Loom stores each chunk's
postings, the count of each of its words
([postings](../architecture/clickhouse.md#postings)). A worker writes the postings that
are missing and records whether a namespace's are `complete` or still `filling`; a
namespace it has not looked at yet is `none`. The lexical leg ranks a namespace from
its postings once they are `complete` and from chunk text until then. The scores are
the same either way, so the state changes no result; the cost is not, since a ranking
from text reads the text of every rankable chunk of the namespace. A search at a past
time ranks from chunk text. The state is shown in three places:

- `knowledge.inspect` returns it as
  [`postings`](#inspecting-a-namespaces-documents), with the finding
  `lexical_ranks_from_text` on a namespace above 100,000 rankable chunks that a search
  ranks from chunk text.
- `loom lexical-postings-status --org O` prints one line a namespace, the largest
  first; `--namespace N` prints one.
- The dashboard's document inspection shows one line, such as
  `Lexical index: complete, checked 12m ago` or
  `Lexical index: filling, 41% of 1,200,000 chunks`.

```bash
loom lexical-postings-status --org acme
loom lexical-postings-reset --org acme --namespace handbook
```

`loom lexical-postings-reset --org O --namespace N` asks the worker to delete the
namespace's postings and write them again, for a namespace whose postings stay
`filling` or short of its chunks across checks. The command writes the request and
deletes nothing, and is refused without `--namespace`. The worker marks the namespace
`filling`, deletes its postings a minute or more later and writes them again from the
stored chunks, 20,000 chunks a statement. A reset changes no chunk, vector or document,
and search answers throughout with the same results: searches of the namespace rank
from chunk text until the worker has refilled it and found it complete. Beyond those
searches it costs one read of the text of every chunk of the namespace and one write
of its postings. `loom lexical-stats-rebuild` is another command: it recomputes the
document frequencies the ranking uses and writes no postings.

### Matching the namespace's glossary

Experimental and off by default. A team writes its documents with terms spelled out
("annual recurring revenue") and asks with its own aliases ("ARR"), so a lexical search
for the alias misses the passage that spells out the term. With `glossary: true`, a
query that names a [governed definition](../concepts/identities-and-namespaces.md#governed-definitions-in-search)
by its term or an alias also returns the passages that hold one of the definition's
other names.

```bash
loom call knowledge.search query="how is ARR computed" glossary:=true \
  'glossary_namespaces:=["finance","sales"]'
```

`glossary_namespaces` lists the namespaces whose definitions are compared, at most 8
(`@me` is the caller's personal collection); empty compares the addressed namespace's
alone. Each must be one the caller may read: one it may not refuses the call with 403,
as [`namespaces`](#searching) does, before anything is searched. The query is matched
against each namespace's definitions as `memory.search` matches them for its term leg,
under the term leg's limits for each, while the ordinary search runs. Every name the
query holds must have the same value in each namespace that defines it; the definition
expanded is the first named in the first namespace that names one.

One more lexical pass then searches the definition's other names under the request's
filters and namespaces, but not `match: "all"`: the passages it looks for lack the name
the query used. It skips a name a definition promoted later took from a copy, and a
name too short for the lexical index. It ranks by the names' words and reuses the
query's vector, so it adds no embedder call. Of its hits, those whose text holds a
whole name and that the ordinary hits do not hold (with `collapse_sections`, no hit of
the same section) are added after the ordinary hits, at most a quarter of `top_k` and at
least one. The answer stays within `top_k`: an added passage fills an empty slot, or
takes the place of the lowest-ranked hit that neither the lexical nor the exact-key leg
matched. A hit that matched the query's words or keys is never displaced, so a page
full of such hits gets nothing added. Each added hit carries the name it holds in
`glossary_name`, a field an ordinary hit does not carry, and keeps the pass's lexical
`score`. An added hit carries no `span`. A query is recorded as a
[knowledge gap](#knowledge-gaps) only when the ordinary hits miss it and the glossary
adds nothing.

The answer's `glossary` block says what was done. Each entry of its `definitions` is a
receipt: the `namespace` the definition is shared in, its `memory_key`, the `version` of
its shared copy, the `promotion_event` that wrote it and the `content_sha256` of the
value read. `status` is one of:

| Status      | Meaning                                                                                                                                                                             | Added                                 |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- |
| `expanded`  | The compared namespaces agree on every name the query holds; `definitions` holds each namespace's copy of the definition expanded. The passages found are added, which may be none. | Up to a quarter of `top_k`, within it |
| `no_match`  | The query names no governed definition.                                                                                                                                             | No                                    |
| `ambiguous` | A name the query holds has different values in two compared namespaces; `definitions` holds each alternative.                                                                       | No                                    |
| `capped`    | A compared namespace holds more than `memory_shared_definitions_max` definitions; one left unread may name it differently.                                                          | No                                    |
| `timed_out` | Matching in a compared namespace ran out of its work bound, or was not done `memory_term_leg_wait_ms` after the ordinary search.                                                    | No                                    |
| `failed`    | Reading a compared namespace's definitions, or the pass over the other names, failed.                                                                                               | No                                    |

The answer under `capped`, `timed_out` or `failed` is the ordinary one; the search does
not fail. Nothing is stored: each search reads the definitions and the caller's grants
as they are then, so a definition promoted again, demoted or no longer governed, or a
revoked grant, changes the next search. The field is not in the MCP tool listing, and a
build that does not know it names it in `ignored_args`.

Two requests are refused with 422, each message naming what to send:

| Code                     | The request                  | Send instead                            |
| ------------------------ | ---------------------------- | --------------------------------------- |
| `GLOSSARY_NEEDS_LEXICAL` | `search_mode` is `semantic`. | `search_mode: "hybrid"` or `"lexical"`. |
| `GLOSSARY_ORDER_RECENT`  | `order` is `recent`.         | `order: "relevance"`, or no `glossary`. |

## Reading a document

Search finds a passage; three other reads cover the rest of the work with a long text:

- **`knowledge.outline`** returns the sections recorded at ingest (`path`, `title`,
  `depth`, `chunk_idxs`, `chars`). With `section_path` (a path from that list) it also
  returns `section_content`, the section's chunks in order, and `include_children`
  folds its subsections in. This is the reader's move with a long document: look at
  the outline, pick the section, read that. A document with no headings reports
  `structured=false`. Each entry also names its section's key and address and the
  [code anchors](#code-anchors) it declares.
- **`knowledge.get`** returns the full stored text. `include_superseded=true` reads a
  deleted or replaced version. `content_sha256` is the hash the document's row stores
  for its title and text, the value `knowledge.dedup_list` groups by. An edit to
  spacing or line breaks alone leaves it unchanged, and so does writing the same title
  and text again. Treat it as opaque: send it back as `if_match_sha256` of a
  [review](./memory/history-and-provenance.md#stewardship) of the document, and compare
  it with no other hash. It is null on a row stored without one. With `lines` it returns
  only that range of the text and the text's `line_count`
  ([reading lines](#reading-lines)). It also answers where the text is changed
  (`text_owner`), one line on how to write it (`write_note`) and the document's open
  marks (`stale_sections`): see
  [reading a document with `knowledge.get`](./living-documents.md#reading-a-document-with-knowledgeget).
- **`knowledge.synthesize`** answers a `task` over up to 50 whole documents: every
  live chunk is read in order in windows of `window_chars` that respect section
  boundaries, each window is noted by the LLM, and the notes are folded into one
  answer with `citations`. `max_windows` (default 64) caps the model calls; a corpus
  needing more sets `truncated`. A citation names chunks the passes read
  (`[source#idx]`, `[source#a-b]`, or a list of them separated by `,` or `;`); a
  citation of anything else (a chunk past `max_windows`, an index that does not exist,
  another document) is removed from `answer` and listed in `unsupported_citations`,
  since following it would read something the answer did not come from.
  `cited_chunks` lists each chunk the kept citations name, with the document
  `revision` the chunk was written as and, for an ingested file, its `locator`. A bracket
  holding anything else, or naming a source with a blank, comma or semicolon, is prose
  and stays as written (of nested brackets, the innermost is read). An answer that is
  empty (no letter or digit) as written or once those citations are removed abstains
  with `abstain_reason="empty_answer"`.
  With `datasets` (up to four, `source_uri`, `dataset_id` and an `alias`, as
  `knowledge.query` takes them; `source_uris` is then optional), the model reads the
  task and the datasets' schemas and proposes a `knowledge.query` plan, which the
  server checks and runs over every row; the result is a note the answer cites as
  `[knowledge.query#1]`, and `calculations` returns it with its `receipt`. The model
  never writes SQL, and a plan it proposes cannot name another dataset. It abstains
  rather than guesses: `needs_clarification` when a dataset's schema needs an answer
  (`knowledge.dataset_approve`), `ambiguous` when the model would need to ask which
  column, unit, period or relation is meant (`clarification` holds the question), and
  `invalid_plan` when no plan it proposes holds (it is told why once and tries again).
  It needs a real LLM provider.

`memory.ask` also reads knowledge: it runs one hybrid knowledge search over the same
namespace and appends the passages as a citable block (per request `knowledge=false`
opts out), and routes a summary-shaped question to `knowledge.synthesize` when the
knowledge search concentrates on a few documents. See
[search and ask](./memory/search-and-ask.md).

### Hidden text

A file can hold text its reader never sees: a Word run set hidden, white text on a white
page, an HTML element styled `display:none`, invisible PDF text. An extractor that
declares `hidden_text` (the reference extractor does) checks every DOCX, HTML and PDF
file it extracts and marks such passages by their formatting alone; nothing reads what
they say. Agents never read a marked passage:

- `knowledge.search`, `loom_search` and the context pack leave its chunks out.
- `knowledge.get` serves the text without it, as if the paragraphs around it were
  written next to each other, and says so: `hidden_omitted` counts the passages left out
  and `hidden_note` is the sentence to show. A whole-text write built on that read
  removes them. `lines` and `knowledge.grep` number the lines of that text.
- `knowledge.outline` and `knowledge.synthesize` leave its chunks out and count them in
  `hidden_omitted`; a quote check compares against the text without it, and a list
  preview stops before it.
- `GET /v1/knowledge.download` serves anyone but a person the text without it
  (`X-Loom-Hidden-Omitted: <n>`) and refuses them the original file of a document that
  holds hidden text; a hidden slide or sheet refuses no original.
- The coding plugins' file hook (`memory.for_file`) prints a covering section's text
  without it.

A hidden PowerPoint slide or Excel sheet is not hidden text: it is served, and a hit or a
passage from it is labelled (`hidden: "hidden_slide"`, `"hidden_sheet"`; `loom_search`
prints `[hidden in the original: hidden slide]` under the hit).

A person can read the hidden passages with `include_hidden: true` on `knowledge.get`,
`knowledge.outline`, `knowledge.search`, `knowledge.synthesize` and `knowledge.grep`
(`loom docs cat --include-hidden`, `loom docs grep --include-hidden`; in the Python SDK,
`include_hidden=True` on `get`, `grep` and `search`). `knowledge.get` then lists each one
in `hidden_passages` with its reason, its label, where it sits in the original (`place`)
and its offsets in `content`; a search hit, a grep line and each of the `passages` a
`knowledge.get` at a past time or revision answers say why in `hidden`, and an outline
leads each hidden chunk's text in `section_content` with its label. Only a person's
token over HTTP gets them: an agent's token, and any call over MCP, is refused with 403
`include_hidden_person_only`, since there the text reaches a model. Text a file hides
in a way the extractor cannot judge
(a colour over an image, a style it does not follow) is served as written, and a
document extracted by a service without the capability is not checked:
[`/v1/health`](../operations/monitoring.md) warns about such a route. How the passages
are carried and served is in
[living documents](../architecture/living-documents.md#hidden-text).

A person decides which passages agents read with `knowledge.update_metadata` and
`hidden_visible`: the passage hashes `hidden_passages` lists, `"all_current"` for every
passage the document holds now, or `[]` to show none again. Agents then read the shown
passages, labelled; the others stay out. The choice stays across writes, and applies to a
passage only while the text still holds it. Only a person over HTTP may make it (403
`person_only`, `refused_action: "hidden_visible"`), and `loom call` sends `hidden_visible`
only after asking at a terminal (with no terminal it sends nothing and exits 2); a hash
that is not a passage of the document is refused with 422 `hidden_passage_unknown`. The
dashboard's document page shows a banner over a document that holds hidden text, with the
passages and the buttons that show or hide them.

`knowledge.list` with `holds_hidden_text: true` lists the documents that hold hidden text,
and with `hidden_not_checked: true` the DOCX, HTML and PDF documents no extraction checked.
A row says `holds_hidden_text`, `hidden_checked` (null for text no extraction checks),
`hidden_reviewed_by`, and `hidden_new_since_review` when a passage arrived after the
review; the arrival is audited as `knowledge.hidden_text_new`. `knowledge.inspect` counts
them per namespace in `hidden_text`.

Documents extracted before the extractor checked for hidden text are checked again from
their stored originals with `loom docs recheck-hidden`: without `--apply` it prints how
many are not checked in each namespace, and with it queues one `knowledge.ingest` job with
`recheck_hidden: true` per document. A job publishes the same revision again with the
passages marked, or, when the extracted text differs from the live revision, fails
`text_changed` and changes nothing. A document without a stored original stays not
checked, and one deleted after it was listed is counted as `gone`. A count the server
could not read is said, never printed as zero, and the command then exits 1. With
`--json` it prints one JSON object per namespace, and every other line on standard error.

## Browsing documents like files

Addresses read as paths: `knowledge.list` with `delimiter` lists one folder of a
namespace's documents, `knowledge.get` with `lines` reads a range of one document's lines,
and `knowledge.grep` finds the lines that hold a string or match a regex. `loom docs`
does the same [from a terminal](#from-a-terminal).

### Listing a folder

`knowledge.list` with `delimiter: "/"` and one `uri_prefix` lists that folder:

- `rows` holds the documents directly under the prefix, whose address holds no `/` after
  it. Each is the row a list by time answers for the document, `fields` included.
- `prefixes` holds each next segment as `{namespace, prefix, documents}`: `prefix` is the
  listed prefix plus the next segment of an address, ending in `/`, and `documents`
  counts the documents under it, at any depth, that the request's filters keep. Send a
  `prefix` back as `uri_prefix` to list it.
- Both are in path order: by namespace, then by address, comparing bytes. `limit`
  (default 50, at most 500) counts rows and prefixes together, and `next_cursor`
  continues after the page's last entry; the documents under a prefix are all behind it.

No `uri_prefix` lists the top. A prefix matches the start of an address, not a whole
segment: `docs/adr` lists `docs/adr/` and `docs/adrs/` as prefixes and `docs/adr.md` as a
row. A document whose address is the prefix itself is a row of that listing.

```bash
loom call knowledge.list delimiter=/ 'uri_prefix:=["docs/"]' limit=2
```

With the documents `docs/adr/0001.md`, `docs/adr/0002.md`, `docs/adr/drafts/a.md`,
`docs/adr/drafts/b.md`, `docs/adr0.md` and `docs/other.md` in one namespace:

| Request                             | `prefixes`             | `rows`                                 |
| ----------------------------------- | ---------------------- | -------------------------------------- |
| `uri_prefix: ["docs/adr/"]`         | `docs/adr/drafts/` (2) | `docs/adr/0001.md`, `docs/adr/0002.md` |
| `uri_prefix: ["docs/"]`, `limit: 2` | `docs/adr/` (4)        | `docs/adr0.md`, and a `next_cursor`    |
| the same, with that cursor          |                        | `docs/other.md`                        |

`docs/adr/` sorts before `docs/adr0.md` because `/` is the byte below `0`.

- **Filters.** The tag, date, namespace and `include_superseded` filters combine with
  `delimiter`, and narrow the counts too. A filter that orders the list another way or
  selects documents by their [properties](#frontmatter-properties) does not: `delimiter`
  with `order: "recent"` answers 422 `VALIDATION_FAILED` with
  `reason: "filter_combination"` and `fields: ["delimiter", "order"]`, with
  `property_equals` the same with `fields: ["delimiter", "property_equals"]`, and two or
  more prefixes the same with `fields: ["delimiter", "uri_prefix"]`. An `order` sent as
  its default combines.
- **The cursor** holds for the same prefix and namespaces. The `next_cursor` of a list by
  time sent with `delimiter` answers 422 `CURSOR_ORDER_CHANGED`: start again without a
  cursor.
- **What a folder holds.** The namespaces' own documents. Copies of a source that admits
  each reader separately ([who reads a source's copies](#who-reads-a-sources-copies)) are
  listed only by a list by time, and copies of an assigned source nobody verified within
  the bound are left out of rows and counts, as from every list.
- **Cost.** One statement reads the key columns of the documents under the prefix after
  the cursor, about 90 bytes a document and never their text; the page's rows are then
  read by address, with their chunk counts.

### Reading lines

`knowledge.get` with `lines: {start, end}` answers in `content` lines `start` to `end` of
the text, joined by `\n`, and in `line_count` how many lines the text holds. Lines are
counted from 1 and split at each line feed: a carriage return before a line feed belongs
to the line break, a text that ends with a line break has no empty last line, and an
empty text has none. An `end` past the last line stops there; a `start` past it answers
`content: ""`, still `found: true`.

```bash
loom call knowledge.get source_uri=docs/runbook.md 'lines:={"start": 1, "end": 40}'
```

- A range holds at most 2,000 lines: an `end` before `start`, or a longer range, answers
  422 `reason: "bad_lines"`.
- `revision` and `content_sha256` are the whole document's, so never write a range back
  as the whole text.
- A range reads the document as it is now: with `revision` or `known_as_of` it answers
  422 `PAST_TIME_UNSUPPORTED`. It reads a mirrored copy the caller is admitted to, and a
  deleted version with `include_superseded`.

The Python client takes `knowledge.list(uri_prefix=["docs/"], delimiter="/")` and
`knowledge.get(source_uri, lines=(1, 40))`. Each raises `NotAppliedError` when the server
that answered does not know the field, as a server a release behind answers
([rolling upgrades](../architecture/rolling-upgrades.md)).

### Grepping lines

`knowledge.grep` answers every line of the namespace's documents that holds `pattern`, as
`{namespace, source_uri, line, text}` in path order, then line order. Lines are numbered
as `knowledge.get` `lines` numbers them, so line N of a hit is line N of a range read.

```bash
loom call knowledge.grep pattern='token_ttl' 'uri_prefix:=["docs/"]'
loom call knowledge.grep mode=regex pattern='^## (Auth|Tokens)' ignore_case:=true context:=2
```

- **Modes.** `literal` (the default) matches `pattern` as written, so `.` and `(` are
  plain characters; `mode: "regex"` reads it as RE2, which has no backreferences or
  lookaround. `ignore_case` folds case as RE2 does, in both modes. A pattern holds at most
  500 characters. A regex RE2 refuses, and a literal that holds a line break, answer 422
  `reason: "bad_pattern"` with RE2's message.
- **One line at a time.** A line never holds its line break, and a carriage return before
  a line feed is not part of the line. `^` and `$`, and `\A` and `\z`, are a line's start
  and end.
- **Context.** `context` (0 to 3) adds the lines before and after each match in
  `context_before` and `context_after`. A line is returned once per answer: the lines
  before a match start after the last line the answer already returned, and the lines
  after it stop before the next match. A line longer than 500 characters is cut around
  its match, with `…` on each side that was cut.
- **Scope.** `uri_prefix` (up to 8) keeps the documents whose address starts with one of
  them, and `namespaces` adds more namespaces, each checked as a read. Titles,
  descriptions and tags are not searched, only the text.
- **Pages.** `limit` (default 100, at most 1,000) counts matching lines. An answer with
  `truncated: true` goes on from `next_cursor`, sent as `cursor` with the same `pattern`,
  `mode`, `ignore_case`, `uri_prefix` and `namespaces` (`context` and `limit` may change);
  a cursor of another request answers 422. A call also stops between documents once it
  has read 512 MiB of text, scanned 64 MiB of matching text or run for about 2 seconds,
  so a page can be empty and still truncated. `scanned_documents` counts the documents a
  call examined.
- **What is read.** The namespaces' own live documents, as a folder listing reads them:
  copies of an assigned source nobody verified within the bound are left out, and copies
  of a source that admits each reader separately are searched by
  [`loom_search`](./unified-search.md) only. A document is read as it is now, right after
  the caller's own write.
- **Load.** Each server process runs 4 grep calls at once, 2 of them for one organization.
  Past that a call answers 503 `OVERLOADED` (`reason: "grep_busy"`) or 429 `RATE_LIMITED`
  (`reason: "grep_org_busy"`), each with `retry_after_s`.

The Python client takes `knowledge.grep(pattern, mode="regex", uri_prefix=["docs/"])`, one
page a call; a server a release behind has no such op and answers `NotFound`.

### From a terminal

`loom docs` reads a server's documents as files with the session `loom login` stored, from
any terminal; `loom knowledge` runs on the server host.

```bash
loom docs ls docs/adr/
loom docs cat docs/adr/0001.md --lines 10:40 -n
loom docs grep -i -C 2 'token validation' docs/
```

- `loom docs ls [<prefix>]` prints a folder's entries in path order, one address a line,
  a subfolder ending in `/`; `-l` adds a subfolder's document count and a document's
  write time and title.
- `loom docs cat <address>` prints a document as stored; `--lines A:B` (or `A:` to the
  end, or `A` alone) prints a range, and `-n` prints each line as `path:line:text`.
- `loom docs grep <pattern> [<prefix> ...]` prints each matching line as
  `path:line:text`, `-E` reads the pattern as RE2, `-i` ignores case, and `-C N` prints
  context lines as `path-line-text` with `--` between groups that do not touch. It
  follows the cursors up to `--limit` lines (10,000 by default).
- `--in NS ...` reads more namespaces; a path is then
  `knowledge:<namespace>/<source_uri>`, which `cat` reads back. A path may hold `:`: split
  a line at the first `:<digits>:`.
- On a terminal, a character that is not printable is shown escaped; piped output is the
  text as stored.
- Exit codes are grep's: 0 when something was printed, 1 when nothing was (an empty
  folder, a range past the end, no match), 2 when the command could not run: a refusal of
  the server, a document that does not exist or that you cannot read, or a field or an
  operation the server does not support.

## Code anchors

A document says which code it describes with anchors. Each write records the document's
sections and its anchors, resolved on the code index, and answers what it could not
read or find in `anchor_warnings`. An anchor never refuses a write: the document is
stored whatever its anchors say.

An anchor is written in one of these forms:

| Form        | Example                                   | Names                                                           |
| ----------- | ----------------------------------------- | --------------------------------------------------------------- |
| `#Name`     | `#charge_card`, `#Invoice.total`          | a definition of that name in any file of the repository         |
| `path#Name` | `src/billing.py#charge_card`              | a definition of that name in that file; `Name()` reads the same |
| `path`      | `src/billing.py`                          | a file                                                          |
| glob        | `src/billing/**`, `**/*.test.ts`, `docs/` | the files it matches, as `code.search` reads a glob             |

A leading `./` or `/` and surrounding quotes are removed; a trailing `/` reads as
everything below the directory. A negation (`!`), a backslash, a `..` segment and a
control character are refused.

Anchors are declared in two places. The frontmatter declares anchors of the whole
document, under any of the keys other tools already write, as a YAML list or one
comma-separated string:

```markdown
---
paths: [src/billing.py]
globs: "src/billing/**"
loom-repo: acme/billing
---
```

An inline marker on a line of its own declares anchors of the section it sits in.
Entries are separated by blanks, and an entry with a blank is quoted:

```markdown
## Refunds

<!-- loom:covers src/billing/refund.py#refund "docs/refund policy.md" -->
```

A marker inside fenced code is text. Marker lines are not part of the text search
reads. A `<!-- loom:… -->` line other than `loom:covers` draws a `bad_syntax` warning,
except the markers Loom writes into an instruction file: `<!-- loom:learned -->`, a
setup block's `<!-- loom:start … -->` and `<!-- loom:end -->`, and a memory's
`<!-- loom:<id>.<hash> -->`. A frontmatter is never read as a heading: the section of a
document's first heading starts after it.

| Frontmatter key                                           | Value             | Effect                                                                                |
| --------------------------------------------------------- | ----------------- | ------------------------------------------------------------------------------------- |
| `paths`, `globs`, `applyTo`, `fileMatchPattern`, `covers` | anchors           | Anchors of the whole document.                                                        |
| `loom-repo`                                               | a repository      | The repository the anchors name code in, when nothing before it in the order applies. |
| `loom-auto-anchors`                                       | `true` or `false` | `false` turns off the document's [automatic anchors](#automatic-anchors).             |
| `loom-check`                                              | `true` or `false` | Recorded with the document.                                                           |
| `replaces`, `supersedes`                                  | addresses         | Recorded as the document's links.                                                     |
| any other key                                             | a single value    | A [property](#frontmatter-properties) of the document.                                |

A frontmatter over 8,192 bytes, or one the YAML loader refuses (a YAML alias or
anchor, an explicit tag, a merge key, a key written twice, deep nesting), declares
nothing and draws one `bad_syntax` warning.

### The repository an anchor names code in

The first of these that applies gives the document's repositories:

1. The repository whose trunk code namespace the document's namespace is.
2. Its `repo:<id>` tags, all of them.
3. Its `loom-repo:` value: a repository id, a git remote URL, `host/owner/name`,
   `owner/name` or a code namespace.
4. Its namespace's default repository, which a namespace administrator sets with
   `namespace.register` `document_repo` (a repository they read; `''` clears it).
   `namespace.get` serves it in `document_rules`.

A document source's `repo` setting (`knowledge.source.add` and `update`, shared sources
only) tags each of its documents `repo:<id>`; a changed setting retags the live documents
over the next sync turns, their text untouched.

A document scoped to more than eight repositories keeps the first eight. Anchors are
resolved on the code index of the scope's repositories the writer reads, and taken at
the commit the repository was last fetched at. Before a repository's first index its
anchors wait unresolved (`not_indexed`); the document's next write after that index
resolves them, even one that sends the same text. An anchor that more than one of those
repositories holds tracks nothing (`ambiguous`). A repository the writer cannot read
answers as one Loom does not know: the anchor stays unresolved with reason
`repository_unknown`, and the warning reads the same for both, also when a reader of
the repository wrote the same text before.

### What a write answers

`knowledge.add`, `knowledge.upsert` and each `knowledge.bulk_add` entry answer
`anchor_warnings`, a list of `{code, declared, channel, section, detail, text}`, where
`text` says what is wrong in one sentence. `knowledge.add` and `knowledge.upsert` also
answer a `note` that counts the warnings and quotes the first one:

| `code`                 | When                                                                                                                                   |
| ---------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `bad_syntax`           | An entry, a marker or the frontmatter Loom cannot read; `detail` says why.                                                             |
| `no_repository_scope`  | The document declares anchors and no repository applies.                                                                               |
| `repository_unknown`   | A `repo:` tag, the `loom-repo:` value or the namespace's default repository (`detail` `default`) names no repository the writer reads. |
| `glob_matches_nothing` | A file or glob matches no file at the commit `detail` names.                                                                           |
| `symbol_unresolved`    | A name has no definition (`not_found@<commit>`) or several (`ambiguous@<commit>`).                                                     |
| `limit_exceeded`       | A bound below was reached; `detail` names it.                                                                                          |

In a document of several repositories, `detail` is `repositories` for a file or glob
none of them holds, and `ambiguous_repositories` for an anchor more than one of them
holds: under `glob_matches_nothing` for a file or glob, under `symbol_unresolved` for a
name.

A document keeps at most 500 declared anchors and 8 globs without a literal directory
(such as `**/*.ts`); an entry holds at most 1,024 characters and a glob 200. A write
answers at most 100 warnings. `knowledge.list` counts each document's warnings in
`anchor_warnings`. A count above 0 comes with the row whether `fields` names it or not; a
row with no warnings carries the key only when `fields` is unset or names it.

When recording the sections and anchors fails, the write is still stored and answers no
warnings; its next write records them.

### Automatic anchors

In a document with a repository, each name a section writes as code (`` `refund` ``)
becomes an anchor of that section when it resolves to one definition, preferring the
files the section's or the document's file anchors name: the first 16 of a section's
first 64 names. A name the index does not have yet waits (`pending`) while the index
trails the fetched commit, a qualified name (`Invoice.total`) also while it does not, and
expires after `memory_code_links_pending_days` if it never resolves. A name that resolves
to nothing draws no warning. A section with more than 16 names that resolve draws
`limit_exceeded` with `detail` `automatic:16/<n>`, and a document keeps at most 4,000
anchor rows (`anchor_rows:4000`).

Automatic anchors are on only when every level allows them; explicit anchors hold at
every level:

| Level         | Turned off by                                                                                                |
| ------------- | ------------------------------------------------------------------------------------------------------------ |
| repository    | `code.repo.set_documents` `auto_anchors: false`                                                              |
| excluded path | a `code.repo.set_documents` `auto_anchor_exclude` glob matching the file's path, else the document's address |
| namespace     | `namespace.register` `document_auto_anchors: false`                                                          |
| document      | `knowledge.update_metadata` `auto_anchors: false`, kept through every later write and sync                   |
| frontmatter   | `loom-auto-anchors: false`                                                                                   |
| section       | a `<!-- loom:auto-anchors off -->` line in the section (above the first heading: the whole document)         |

The default exclusions are `CHANGELOG*`, `HISTORY*`, `RELEASE*`, `**/release-notes/**`,
`**/adr/**`, `**/adrs/**` and `**/decisions/**`. Turning a level off removes the automatic
anchors it covers and closes their open parts as `auto_anchors_off`: the repository and
namespace switches and the exclusions within a pass or two of the anchor worker, in the
name of whoever changed them; the document switch, the frontmatter key and a marker at
their write, in the writer's name. A file anchor then stops following the names its
section cites and marks only when its file moves or goes. A marker or an inline anchor
added to a section, or removed from it, takes effect at that write, though the section's
other text stands.

### Anchors in the outline

`knowledge.outline` answers, for each entry of `sections`, the section's `section_key`
(kept across a heading rename, a move and a level change), its `address` (its title,
or its heading path when another heading has the same title), `section_sha256` and its
`anchors`. `document_anchors` holds the anchors of the whole document and of sections
no entry lists, `anchor_warnings` the warnings of the last write, `scope_via` where the
repository scope comes from (`trunk`, `tag`, `frontmatter`, `default` or `none`), and
`repositories` the scope's repositories the caller reads. `anchors_current` is false
while the record is behind the document's text. `automatic` says whether automatic
anchors are on (`allowed`), the first level that turned them off (`off_by`, with the
glob in `excluded_by`) and the sections a marker turns off (`off_sections`, `''` for a
marker above the first heading, which turns off the whole document); it is served only
to a caller who reads every repository of the scope.

Each anchor carries its `declared` text, `channel`, `kind`, `section` and `state`:
`fresh` (found at `anchored_commit`), `missing` (a file or glob that matches nothing,
or a followed symbol whose definition is gone) or `unresolved`, with `reason`
`not_found`, `ambiguous`, `not_indexed`, `no_repository_scope` or `repository_unknown`.
`tracks` is true for a symbol, and for a file whose section cites names it defines;
`coverage_only` says why another anchor only records what the section covers (`glob`,
`file_no_names`, or `auto_off` when automatic anchors are off in its section as the
caller sees them). The repository, path, name, lines and commits go only to a caller
who reads the repository (`code_details`); anyone else is served them empty. A caller
who does not read every repository of the scope is served a file, glob or name warning
with an empty `detail` and its `text` without the commit. Automatic anchors, and the row
a frontmatter file anchor gets in each section that cites names its file defines, go only
to a reader of their repository; the `automatic:` and `anchor_rows:` bounds go only to a
caller who reads every repository of the scope, in the outline and in a `knowledge.list`
count alike.

## Frontmatter properties

Every top-level key of a document's frontmatter that the
[code anchors](#code-anchors) table does not name is a property: a status, an owner, a
date, served as text by key.

```markdown
---
status: accepted
owner: payments
decided: 2026-03-02
---
```

`knowledge.get` answers `properties`, here
`{"status": "accepted", "owner": "payments", "decided": "2026-03-02"}`, and each
`knowledge.list` row answers the same field whatever `fields` names. A string is served
as written, `true` and `false` as those words, a number in decimal digits without an
exponent (`1.5e+3` as `1500`) and a date, or a date and time, in ISO 8601. The
frontmatter is read as YAML 1.1, so an unquoted `12:30` is the number 750, `01234` the
octal number 668 and `no` the value `false`: quote a value to keep its text. A document
holds at most 32 properties, each key at most 64 characters and each value at most 256.
A list, a mapping, a null and a key or value past a bound is not served: `knowledge.add`,
`knowledge.upsert` and each written `knowledge.bulk_add` entry name it in
`properties_skipped`, as `key: why`, and store the document as written.

`property_equals` on `knowledge.list` keeps the documents whose properties equal every
pair it names, at most 4, each value not empty and compared exactly as text. A document
without the key never matches. The filter reads the recorded properties, never
a document's text, so it costs the same for long documents as for short ones; it filters
a [mirrored source's](#who-reads-a-sources-copies) copies too, and a page fills from the
documents that match. It does not combine with `delimiter`, which lists a whole folder.

```bash
loom call knowledge.list namespace=decisions property_equals:='{"status": "accepted", "owner": "payments"}'
```

A list row serves `properties: null`, and the filter does not match the document, while
the document's text has no record: a document written by an older server, until it is
written again, or one whose record failed to write, until its next write. Changing a
document's tags or other metadata keeps its properties and its place in the filter.
`knowledge.get` reads the properties from the text it returns, a deleted document's
included. A deleted document's list row and a copy of a source answer `null`, and so does
a read at a past time answered with passages (`as_recorded: identified`), which returns
no text.

## Checking a quote

`knowledge.citations.check` takes up to 50 citations, each a reference to a document and
the words quoted from it, and answers for each one whether those words are in the
revision it cites. It calls no model and no embedder, stores nothing and returns no
document text. It is called by name: over HTTP, through the SDKs and `loom call`, and
over MCP through `loom_op`. In the dashboard, a document's preview in the Library has
**Check a quote**, which sends one quote for the document shown and shows the sentence
of the extracted text a found quote stands in. Citations of code go to
`code.verify_citations`.

A reference is built from a knowledge hit's own fields: `key` is the hit's `source_uri`,
`version` its `revision` and `namespace` its `namespace`. From a search hit to a check,
and to a second check that needs no quote (Python SDK, stock stack):

```python
from loom import Agent

async with Agent("dev", "local", "docs-bot", base_url="http://localhost:7777") as agent:
    found = await agent.client.knowledge.search({"query": "what does the retention sweep keep"})
    hit = found["results"][0]
    ref = {"namespace": hit["namespace"], "key": hit["source_uri"], "version": hit["revision"]}
    out = await agent.client.knowledge.citations_check(
        {"citations": [{"ref": ref, "quote": "keeps every pinned row"}]}
    )
    answer = out["citations"][0]
    # {"verdict": "found", "reason": "", "recheck": "29:22:6707…", "text_sha256": "c052…"}

    # Later: the token and the text hash stand in for the quote and the revision.
    kept = {"namespace": ref["namespace"], "key": ref["key"], "sha256": answer["text_sha256"]}
    again = await agent.client.knowledge.citations_check(
        {"citations": [{"ref": kept, "recheck": answer["recheck"]}]}
    )
```

The same check from a terminal:

```bash
loom call knowledge.citations.check --namespace local \
  citations:='[{"ref": {"key": "runbooks/retention.md", "version": 3}, "quote": "keeps every pinned row"}]'
```

Each citation is answered at its own position:

| `verdict`               | Meaning                                                                            |
| ----------------------- | ---------------------------------------------------------------------------------- |
| `found`                 | The words are in the cited text. The answer carries `recheck` and `text_sha256`.   |
| `not_in_cited_revision` | The cited text was compared and does not hold the words.                           |
| `unchecked`             | No comparison was made; `reason` says why ([below](#why-a-citation-is-unchecked)). |

A `not_in_cited_revision` answer carries the reason `partial_word` when the quote's
characters are in the cited text and every place they stand starts or ends inside a
longer word: the quote was cut inside a word, and the same quote in whole words may be
found. Its reason is empty when the characters are not there at all.

`verdict_counts` holds the three verdicts as keys, a verdict that no citation got at 0,
and sums to the number of citations. `reason_counts` counts each reason that occurred.
`note` repeats in words what the verdicts do and do not mean.

**The match is exact, on whole words.** Both the quote and the document go through one
compared form, and the quote must then stand in the document, starting and ending on
whole words.

- **What is folded.** Each run of whitespace becomes one space, so line breaks and
  indentation do not matter. Unicode compatibility forms are folded (NFKC): a ligature
  reads as its letters, a full-width or half-width form as the plain character, a
  no-break space as a space. Superscripts and subscripts are the exception and stay as
  written, because folding one changes a number: `10⁶ rows` is not `106 rows`.
- **Whole words at the quote's edges.** Where a quote starts or ends on a letter, a digit
  or an underscore, the character beside it in the document is none of those: "active
  namespaces" is not found in "inactive namespaces", and "supported in" is not found in
  "unsupported in". An edge on punctuation or a symbol needs no word edge. In text of a
  script written without spaces between words (Han ideographs, hiragana, katakana, Thai,
  Lao, Khmer, Myanmar) every character is a word by itself, so a quote may start and end
  anywhere in it. Hangul is matched on whole words, as Korean is written with spaces: a
  noun quoted without the particle joined to it is not found.
- **Everything else matters.** A quote whose case, quote marks or dashes were changed,
  whose Markdown markup was dropped, or whose middle was replaced by an ellipsis reads
  `not_in_cited_revision`.

Copy the quote from the hit's `content`, in whole words. A chunk of a long passage is cut
at a number of characters, so its first or last word can be a piece of a word: a quote
that takes in that piece is not found, with the reason `partial_word`, and the same
quote without it is. The comparison is made on the whole document, so a quote that
crosses two chunks is found. A quote must be at least 12 characters in its compared form
and at most 2,000 as sent.

**Measured misses.** The table counts spans of whole words, 12 to 200 characters long,
sampled from the chunks of made-up files of every format an ingest reads and each looked
up in the document its chunk was cut from, and how many of them the check did not find:

| Format     | Spans sampled | Spans missed |
| ---------- | ------------- | ------------ |
| `markdown` | 96            | 0            |
| `html`     | 96            | 0            |
| `text`     | 996           | 0            |
| `sql`      | 456           | 0            |
| `toml`     | 300           | 0            |
| `csv`      | 1,272         | 0            |
| `pdf`      | 504           | 0            |
| `docx`     | 564           | 0            |
| `pptx`     | 516           | 0            |
| `xlsx`     | 732           | 0            |
| `parquet`  | 732           | 0            |

A Markdown, HTML, text, SQL, TOML or CSV file is counted on both write paths, as text
sent to `knowledge.add` and as an ingested file; a PDF, DOCX, PPTX, XLSX or Parquet file
is counted as an ingested file. From a checkout,
`pytest tests/unit/test_citation_check_fixtures.py -q` asserts these counts, and with
`-s` it prints them by format and write path.

**What a verdict does.** The op stores nothing and changes nothing, and a record that
acts on a verdict says so where it is described: the curator's
[draft step](../architecture/curator.md#the-draft-step) writes a drafted answer only
when each quote it rests on reads `found`, and its
[correction step](../architecture/curator.md#prepared-corrections) submits a plan only
when each quote of the plan does.

**`found` is not support.** It says the words are in the document. A runbook that reads
"Never run the sweep while a backup is in progress" answers `found` for the quote "run
the sweep while a backup is in progress", whatever claim the quote was attached to.
Whether a passage supports a claim is for the reader of both to judge; the verdict tells
them which cited sources still hold the quoted words.

**What a reference names.** With `sha256` set, the reference names the text with that
hash, and the revision number is not consulted. Without it, the reference names the
revision in `version`. A reference with neither is not checked: a revision is never
filled in from the live document. Only the live document is read, so a revision that is
no longer live is not compared.

| Since the reference was taken                                                   | Revision only                                | With `text_sha256` |
| ------------------------------------------------------------------------------- | -------------------------------------------- | ------------------ |
| The text was edited                                                             | `superseded`                                 | `superseded`       |
| `loom rechunk`, `update_metadata` with `reindex=true`, the same text sent again | `superseded`                                 | compared           |
| Title, description or tags edited                                               | compared; `superseded` if the edit reindexed | compared           |
| Deleted                                                                         | `missing`                                    | `missing`          |
| Deleted, then restored                                                          | compared                                     | compared           |
| Deleted, then added again with the same text                                    | `superseded`                                 | compared           |

A rechunk and a reindex give every document they touch a new revision without changing
its text, so they supersede every reference that carries a revision only. Keep
`text_sha256` of a `found` answer and send it as `ref.sha256`: such a reference still
reads `found` afterwards. `text_sha256` covers the document's text alone, in its
compared form; it is not the `content_sha256` the document row stores, which covers the
title too. `recheck` is a value to send back, not a place in any text an op serves: to
show a reviewer the passage, use the hit's `content` and, for an ingested file, its
`locator`.

### Why a citation is unchecked

| `reason`                | What Loom knows                                                                                                                                                                                          | Next step                                                                                                                                                   |
| ----------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `superseded`            | The live text is not known to be the cited text. With a hash, the text changed. With a revision only, the revision moved, which a rechunk or a reindex also does.                                        | Read the document again and cite the live revision. To survive a rechunk, keep `text_sha256` of a `found` answer.                                           |
| `missing`               | Loom stores no live document at that address in the namespace: it was never written, was deleted or erased, or it is a document of a [connected source](#document-sources), which Loom does not compare. | Check the key and the namespace. A connected source's document stays unchecked.                                                                             |
| `unreadable`            | The caller has no viewer access to the namespace the reference names.                                                                                                                                    | Ask for access, or have a reader with access run the check.                                                                                                 |
| `revision_not_recorded` | The reference carries revision 0 and no hash.                                                                                                                                                            | Take the reference from a hit that carries a revision. A live document whose own revision is 0 gets a number when it is written again (`knowledge.upsert`). |
| `quote_too_short`       | The quote is under 12 characters in its compared form; a match would say nothing.                                                                                                                        | Quote a longer passage.                                                                                                                                     |
| `too_large`             | The document's stored text is over 512 KiB, and the check does not read it.                                                                                                                              | None in this op. Show the citation as unchecked.                                                                                                            |
| `over_budget`           | The request already read 2 MiB of text, named 4 namespaces, or filled one namespace's list of keys, which holds 100,000 bytes.                                                                           | Send this citation again in another call. A key that does not fit the list by itself stays unchecked.                                                       |
| `kind_not_checked`      | The reference's `kind` is not `document`.                                                                                                                                                                | None. The citation is counted, so the counts cover every citation sent.                                                                                     |

A request is refused whole only for its own shape or its own namespace: a citation that
carries both `quote` and `recheck`, or neither, is a 422, and a request namespace the
caller cannot read is a 403. A reference may name another namespace than the request's
(`ref.namespace`; `@me` is the caller's personal namespace). Each namespace a request
names is checked as a viewer read by the caller, and a citation into one the caller
cannot read answers `unreadable` with no token and no text hash, whether the document
exists or not. A check leaves one `namespace.restricted_access` audit row for each
[restricted](../architecture/security.md#restricted-namespaces) namespace it reads: the
row of the request's own namespace is the one every request to it leaves, and the check
writes the row of any other namespace its references name.

### Running the check

There is nothing to turn on and no setting. The op is
[experimental](../reference/status.md): no MCP toolset lists it, and `loom_op` calls it
by name. One call reads at most 2 MiB of document text, from at most 4 namespaces, and
skips any document whose stored text is over 512 KiB; a citation past a bound answers
`unchecked` with `too_large` or `over_budget`.

The op has a [rate-limit class](../reference/http-api.md#rate-limits) of its own,
`knowledge.citations.check`: a burst of 10 calls and one call a second for a namespace.
The bucket is the request's namespace's, whatever its references name. The class is
sized by the time a call at its bounds holds the server's interpreter, so send the
citations of one answer in one call, up to 50, not one call a citation.

Both reads of a call see the caller's own acknowledged write, as `knowledge.get` does: a
document written a moment ago is checked at the revision that write returned. For each
namespace it reads, a call runs two statements under the ClickHouse authority, an
identifier read and a text read, and four under the
[Postgres authority](../architecture/storage-authority.md), where each read also reads
the namespace's document heads. The text read is the one `knowledge.get` uses: under the
Postgres authority, when it meets a head whose document row ClickHouse does not hold, it
confirms that with one more read and removes the head, as it does for every caller.
Beyond that, a call leaves only its ledger row and the audit rows above. It leaves no
[read receipt](../architecture/read-receipts.md): its answer carries a verdict and no
part of the document.

Those bounds are on the text Loom compares. ClickHouse reads a cited document together
with the granule that holds its key, up to 64 documents, in each data part that covers
its key, as it does for `knowledge.get`. A call that cites 50 documents scattered over a
large namespace therefore reads many times the text it compares; a call that cites one
document, or neighbours, does not.

Each call's row in `loom.agent_events` carries `out_verdict_counts` and
`out_reason_counts` in `args`, as `name=count` pairs, and a digest of the citations in
place of the quotes. No quote and no document text is stored. The share of
`not_in_cited_revision` and of each reason shows whether the check is useful or noisy
in a deployment:

```sql
SELECT verdict, sum(toUInt64(n)) AS citations
FROM loom.agent_events
ARRAY JOIN
    mapKeys(extractKeyValuePairs(args['out_verdict_counts'], '=', ',')) AS verdict,
    mapValues(extractKeyValuePairs(args['out_verdict_counts'], '=', ',')) AS n
WHERE operation = 'knowledge.citations.check' AND ts > now() - INTERVAL 7 DAY
GROUP BY verdict
ORDER BY citations DESC
```

After `loom rechunk` or a reindex, a citation that was checked before and kept with its
text hash still reads `found`. One kept with a revision only reads `superseded`; check
it again from the live document.

### A proposal that keeps its citations

A proposal written with `citations`
([citing a document on a proposal](memory/writing.md#citing-a-document-on-a-proposal))
is checked once when it is written, and its row keeps a reference in place of each cited
document revision:

```json
{
  "kind": "document",
  "namespace": "handbook",
  "key": "policies/returns.md",
  "version": 3,
  "sha256": "<text_sha256 of the compared text>",
  "doc_sha256": "<content_sha256 of the document row>",
  "recheck": ["<the token of each quote that was found>"],
  "missed": 1
}
```

`namespace` is the resolved name, never `@me`. `sha256` and `doc_sha256` are empty when
no quote of the revision was found, and `missed` counts the quotes that were not. The
reference holds no quoted text and no count of verdicts. `memory.proposals` and an
acceptance through `memory.proposal_decide` send the kept tokens through this check
again, as `recheck` with `ref.sha256`, under the token of the caller who reads the
proposal: every count a reader is served is a fresh check for that reader, held to the
bounds above.

A correction's change plan keeps its citations the same way: when the plan is submitted
each quote is checked under the author's token, and the plan stores a reference to each
cited revision with the tokens of the quotes that were found, never the quoted text. A
citation that cannot be checked refuses the plan. Each reader of the plan gets the
verdicts their own token computes, and for a found quote the passage around it
([corrections](../architecture/corrections.md#change-plans)).

## Inspecting a namespace's documents

`knowledge.inspect` (viewer) reports what a namespace's documents are, which of their
versions ClickHouse reads as live, what was extracted from them, and where their
`knowledge.ingest` jobs stand. It reads what is stored, parses only the texts
`check_texts` sends (a branch's Markdown files, checked against the trunk and answered in
`check_results` alone; see [the document
check](./living-documents.md#a-branchs-markdown-files-check_texts)), never calls an
extractor and writes nothing. It is in the [assistant
toolset](../reference/mcp.md#the-assistant-toolset), and the dashboard's assistant panel
shows it as the card of its "What documents does it hold?" starter. `sample_limit` (0–100,
default 20) bounds the listed documents and every finding's samples.

- **`documents`**: live and deleted (`knowledge.delete`) documents by format (the row's
  `format`, which `knowledge.ingest` sets, else the `ingested_format` a source sync
  records in its metadata (`transcript`, `markdown`, `slides`, or the extractor's `pdf`,
  `pptx` or `docx`), else the stored content type, else the extension of the original
  filename or the `source_uri` path) and by `source_uri` scheme, and the newest ingest. A
  document row holds only its current version, and its `revision` numbers it (1, 2,
  ...): `earlier_revisions` sums the revisions before each current one, and `unnumbered`
  counts rows no write numbered (`revision` 0). An earlier revision's text is known only
  through its retired chunks. `retired_versions` counts those chunk versions: the ones a
  later write or a delete replaced, and every `knowledge.ingest` attempt that inserted
  chunks and never published (failed, cancelled, or beaten by a later write), which no
  revision numbers.
- **`chunks`**: the live chunks per embedding model, how many carry a vector, and
  `searchable`, the ones under the server's model (`embedder_model`) with a vector:
  `knowledge.search` reads no others.
- **`postings`**: the state of the namespace's
  [lexical index](#searching) (`none`, `filling` or `complete`), `chunk_rows` (the
  chunk rows of its postings, one a chunk whose postings are stored, of the versions
  not retired), `rankable_chunks` (the live chunks with text and a vector under the
  server's model), `checked_at` with `filled_by_last_check` and
  `orphans_found_by_last_check` (what the worker's last check wrote, and the versions
  it found with postings and no chunk; null and zero before the first check, and while
  a sweep under way or a reset has replaced the record of the last one), and
  `reset_requested_at` while a requested reset waits for its delete. A namespace with
  no chunk reads `none` with zero counts. A lexical search ranks the namespace from its
  postings when the state is `complete` and `chunk_rows` is not below
  `rankable_chunks`, and from chunk text otherwise; the two counts are the ones the
  search compares. Above 100,000 rankable chunks, a namespace a search ranks from
  chunk text gets the finding `lexical_ranks_from_text` (`system_state`, `info`) in
  `findings`, its count the rankable chunks: each lexical search of the namespace
  reads the text of every one. Its `detail` says which holds: the state is not
  `complete`, or it is and the namespace holds fewer chunk rows than rankable chunks,
  with both counts. It is listed only when it matches. The block is read at each call,
  where a search keeps the state for 30 s and the two counts for as long as its corpus
  statistics (`LOOM_KNOWLEDGE_BM25_CORPUS_TTL_S`), so a search can follow the block by
  that long. The block is null, and the check skipped, when its read failed or the
  server has no embedding model.
- **`listed`**: the newest live documents, each with its version, its `revision`, the
  `ingestion_id` of the `knowledge.ingest` job that published it (empty for a text
  write), its retired versions, its live chunks (searchable, unembedded, under another
  model, distinct versions, characters per chunk) and its decisions. `listed_complete`
  says whether the list holds every live document (under the Postgres authority, also
  that every commit was published and the listed rows were checked). Under the Postgres
  authority the document sections read ClickHouse, which can trail what Postgres
  committed: `skipped` counts the commits whose publication has not finished, and a
  listed document is kept only while `knowledge.get` serves it at that version ([storage
  authority](../architecture/storage-authority.md#knowledge-documents)).
- **`decisions`**: the live decision rows whose `source_resource_id` cites a section of
  a document (`knowledge:<namespace>/<source_uri>#<section>`, as
  `loom decisions extract` writes it), per listed document and for the namespace. A
  citation of `doc#v2#Intro` counts for the document `doc#v2`, never for `doc`. Each
  stage is counted apart: `decided`, and `proposed` (a decision recorded with
  `stage="proposed"`, tagged `decision:proposed`). Within a stage, the rows are counted
  as confirmed (pinned or attested; for a proposal that backs its wording, not a
  choice), unconfirmed, tagged `source-changed`, and with a recorded outcome. Rows the
  extractor wrote into a repository's namespace are not counted. Its `definition` says
  this in plain words, and its `refs` lists the field, citation format, command, op and
  tag the definition means.
- **`findings`**: one per check, in the shape of the [audit's
  findings](./namespaces-and-sharing.md#reading-a-namespaces-health), a clean check at
  `info` with count 0. `documents_without_chunks`, `unembedded_chunks` and
  `chunks_under_other_model` are `system_state`: the server's own state.
  `mixed_live_versions` is a `usage_heuristic`: live chunks of two versions of one
  document. Every write that stores a new version at a `source_uri` retires the earlier
  one, so the state means a write in flight, a write of a build one release behind, or
  an insert whose outcome was not confirmed: a `knowledge.ingest` publish passes through
  it briefly, or until the job's next run when it could not confirm its insert. Search
  serves one of the two versions: the newest among the passages it ranked (the one dated
  latest in a search [ordered by date](#ordering-by-date)) under the ClickHouse
  authority, and the current version under the Postgres authority (a document written
  before its namespace had heads excepted), where the finding counts an older one whose
  retirement is still owed. A search with `known_as_of` serves both under the ClickHouse
  authority. Each finding names the documents `knowledge.ingest` published apart
  (`ingested`, `ingested_samples`). A text document the three `system_state` findings
  count is repaired with `knowledge.update_metadata` and `reindex=true`, a writer's call
  that cuts and embeds the stored text again under the server's model;
  `loom rechunk --source-uri <uri>` does the same on the server host, where the
  deployment's operator runs it. A text document with two live versions is written again
  with `knowledge.add` or `knowledge.upsert`. An ingested document is repaired with
  `knowledge.ingest` of its original (`GET /v1/knowledge.download` serves it), since a
  text write re-cuts its rendered text and clears its format, parser, coverage and
  ingestion. For `mixed_live_versions` on an ingested document, a job of the source
  still processing at its publish stage settles the state on its next run, so it is
  re-ingested only when no ingest of the source is open. Each finding's text says this
  in plain words, and its `refs` lists the exact names it means. After them come the
  [document check](./living-documents.md#the-document-check)'s findings on anchors,
  links, built-from sources, near-duplicate sections and size budgets, each naming its
  documents and sections in `sections`; `finding` with `sample_cursor` pages every place
  of one of them, and `document_budget_bytes` and `section_budget_bytes` set the budgets
  for the call.
- **`ingestions`**: the namespace's `knowledge.ingest` jobs (their rows are kept 30
  days) by state, `stalled` for a processing job no worker has updated within its lease,
  when the oldest open job was queued, and the sources with a job and no live document (a
  first ingest, or one after a delete, queued or failed; not a source deleted after its
  last job ended), listed newest first in `without_document_listed`. `worker_enabled` and
  `extractor_configured` are this server's settings (`LOOM_KNOWLEDGE_INGEST_ENABLED`,
  `LOOM_DOCUMENT_EXTRACTOR_URL` or `LOOM_DOCUMENT_EXTRACTORS_JSON`); the jobs show what
  the deployment did. Under the Postgres authority these counts and the listed jobs read
  ClickHouse's copy of each job, and `skipped` counts the compared jobs whose latest
  state that copy does not hold yet
  ([storage authority](../architecture/storage-authority.md#ingestion-jobs)).
- **`extraction`**: the live documents an extraction published, how many are incomplete,
  and per capability the artifact's `coverage.lost` names (`sql_structure`, `exact_keys`,
  ...), the documents that lost it.
- Each listed document also carries its **`extraction`** (the coverage's `unit`,
  `total`, `extracted`, `failed` and `lost`; null for a text write) and its **`jobs`**:
  how many its `source_uri` has, the `latest`, and the `current` one, the oldest open job
  when one is (the one a worker runs next) else the latest. `open_ingestion_id` names
  that open job, so a caller that did not start the ingest can pass it to
  `knowledge.ingest_status` or `knowledge.ingest_cancel`. A job carries its state, stage,
  attempts, `error_code`, its `failure_class`, and when it was queued, last changed,
  ended and is next due; its error message is not returned. The job rows hold no start
  time. A pending job with a cancel requested reads `cancelled`, the state
  `knowledge.ingest_status` answers, though its row stays pending until a worker takes
  it; its other fields are the row's. `replaced` says no job is open and the source's
  document row was written or deleted after the newest ended: a text write and a delete
  write no job row, so that job no longer says what search serves. A metadata edit
  without `reindex` keeps the row's `ingested_at` and replaces nothing; a reindex
  rewrites the document and counts as a write.
- **`ingest_findings`**: one per check, in the same shape, each sample a `source_uri`
  with its job's id in `ingestion_ids`, and `without_document` counting the sources with
  no live document. A source is judged by its current job, and a `replaced` one by none
  (`ingestions.replaced` counts them):
  - `ingest_backlog` (`system_state`): a job pending or processing whose last attempt
    did not fail, that a store or embedder outage put back (`failure_class` `retrying`),
    or that a worker is running again after any outage. A young backlog is the queue
    working: the worker runs one job per pass.
  - `extractor_unavailable` (`system_state`): no extractor takes the format
    (`format_unavailable`), or the one routed to it is unreachable, slow past its timeout
    or failing, whether the job failed or waits to retry, or answered an artifact that
    breaks the [extractor contract](../reference/extractor-contract.md)
    (`invalid_artifact`).
  - `ingest_missing_access` (`system_state`): the stored original could not be read
    (`original_gone`), or the extractor refused the server's credential (401, 403 or
    407).
  - `ingest_content_rejected` (`contract_violation`): the extractor refused the file, or
    the server refused what it made of it (`incomplete_extraction` without
    `allow_partial`, `no_text`, `too_large`, or `unstorable_text`: under the Postgres
    authority, a source URI or writer's id holding a NUL character or a lone surrogate,
    in a job an older build queued; `knowledge.ingest` refuses such a key with 422
    `VALIDATION_FAILED` before queueing it).
    `resource_limit`: the extractor passed its own memory or output limit, or its
    artifact was over `LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES`. The earlier
    revision, if any, still serves.
  - `ingest_failed_on_server` (`system_state`): the job failed on the server's side,
    neither the file's nor the extractor's fault: a store or embedder outage that used up
    `knowledge_ingest_max_attempts`, runs cut off before they finished (both
    `retries_exhausted`), or a server defect (`internal`).
  - `extraction_incomplete` (`usage_heuristic`): a live document published with less
    than its whole source, a unit failed or a capability lost.

  A revision conflict (a later write of the source landed first, or `expected_revision`
  did not hold) has no finding: it counts in `ingestions.failed`, and the revision that
  landed is what search serves. Each remedy says in plain words what clears it, and
  `refs` lists the exact names it means.
  Coverage counts pages only when an extractor reports `pages` as its unit; no field
  records an OCR fallback.

- **`memory_findings`**: `namespace.audit`'s `oversized_values` and `episodic_blobs`,
  memory rows that may belong in documents, cited by code and count. `mentor.brief`
  reports the same shape for one agent as `documents_as_memories`.
- **`skipped`**: each section that could not be read or was read in part, as
  `section: reason`; an unread section's fields are null or empty, not zero. Under the
  Postgres authority it also says what a section that was read may miss (storage authority:
  [documents](../architecture/storage-authority.md#knowledge-documents),
  [jobs](../architecture/storage-authority.md#ingestion-jobs)).

Documents and their jobs are the namespace's under any read scope, as every `knowledge.*`
read serves them (`knowledge.ingest_status` answers any job of the namespace by id).
Under a token narrowed to one user or session, the decisions count only the rows inside
that scope, and `memory_findings` is skipped, since the audit reads every user's rows.

## Replacing, editing and deleting

| You want to                                                 | Use                                                                                       | What happens                                                                                                                                                         |
| ----------------------------------------------------------- | ----------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Replace a changed document                                  | `knowledge.upsert` (same `source_uri`)                                                    | New chunks are written; the previous version's chunks are marked superseded and kept for history.                                                                    |
| Replace a document only if its revision is the one you read | `knowledge.upsert` with `expected_revision`                                               | Stored only over the revision you read; otherwise `outcome: conflict` and nothing is stored ([below](#concurrent-edits)).                                            |
| Record the documents a page was built from                  | `knowledge.upsert` with `derived_from`                                                    | The page is marked when one of them changes or is deleted ([built from](./living-documents.md#built-from)).                                                          |
| Supersede other documents                                   | `knowledge.upsert` with `replaces`                                                        | Their marks close, and reads name this one in `replaced_by` ([replaces](./living-documents.md#replaces-and-renames)).                                                |
| Load a corpus again                                         | `knowledge.bulk_add` with `replace=true`                                                  | Each changed entry replaces its document; an unchanged one is skipped ([below](#reloading-a-corpus)).                                                                |
| Change the title, tags or blurb                             | `knowledge.update_metadata`                                                               | The document row changes; chunks keep the old context in both legs unless `reindex=true` rewrites it.                                                                |
| Rename a document                                           | `knowledge.upsert` at the new URI with `replaces`, then `knowledge.delete` of the old one | `source_uri` is the identity agents cite, so it is not editable; a get of the old address names the new one ([renames](./living-documents.md#replaces-and-renames)). |
| Remove a document                                           | `knowledge.delete`                                                                        | Chunks and the document row are superseded; searches stop returning them at once.                                                                                    |
| Bring a deleted document back                               | `knowledge.restore`                                                                       | The deleted version and its chunks are live again ([below](#restoring-a-deleted-document)).                                                                          |
| Move documents to another collection                        | `knowledge.move`                                                                          | Each is written in the new place whole and deleted where it was ([below](#moving-documents)).                                                                        |
| Erase a person's or a namespace's data                      | [`erasure.request`](./memory/retention-and-erasure.md)                                    | The erasure saga deletes documents, chunks and stored originals, and cascades to external systems.                                                                   |

`knowledge.add` at a `source_uri` that holds a document replaces it for search under
both storage authorities, as `knowledge.upsert` and each `knowledge.bulk_add` entry do:
the earlier version's chunks are marked superseded and kept for history. While a
document is being replaced, a search returns passages of one version of its
`source_uri`: the older one until the new passages rank, the newer one after, never
both. A lexical search whose ranking ran before the new version's postings were stored
and whose row read ran after the earlier version was retired returns no passage of that
document. Once the write is answered, a search returns the new version
([limits](#limits)). `knowledge.upsert` also reports duplicates without
blocking: `duplicate_of_uri` names a live document under another URI with the same
title and content hash, and `duplicate_chunk_count` counts new chunks whose hash
already lives under another URI. The caller decides whether to keep both.
`knowledge.dedup_list` lists such clusters for a namespace, and `knowledge.dedup_resolve`
supersedes one side (`keep_canonical` supersedes the duplicate, `swap` the canonical);
it requires `confirm_duplicate_uri` equal to `duplicate_uri` so a mis-picked dropdown
cannot supersede the wrong document.

Where a [required regression suite](regression-suites.md#a-document) covers a
document's address, a write of a new title or text is held until the suite has passing
results for it. `knowledge.upsert`, `knowledge.add`, `knowledge.restore`,
`knowledge.move` and a title change with `knowledge.update_metadata` answer 409
`CHECKS_REQUIRED` and store nothing; the refusal's `detail.held` names each held
address with the `content_sha256` results are recorded under. `knowledge.bulk_add`
writes its other entries and lists the held ones, in the same form, in
`skipped_checks_required`. A write of the title and text the document already holds,
a tag or description change and a delete are never held.

A delete is a soft delete: the rows stay, marked superseded, and `include_superseded`
reads them. Under the ClickHouse authority a write that finds, once its own row is
stored, a newer delete's row at the same `source_uri` retires its own chunks: the
address stays deleted and that write's text is not searched. A failure of that check
answers a 503 that says the document is written. A repeated `knowledge.add`,
`knowledge.upsert` or `knowledge.bulk_add` then stores a new version and retires the
first attempt's chunks. Under that authority a delete,
once its own row is stored, reads the address's live chunks again and retires those
older than its row, so a write that read the address before the delete's row and stored
its chunks after the delete's first retirement is not searched either; when that second
look fails the delete answers 503, and repeating it retires them. A delete of a source
with no document row retires only its chunks older than
`LOOM_KNOWLEDGE_ORPHAN_CHUNK_MIN_AGE_SECONDS` (never less than an ingest pass plus five
minutes), since every writer inserts a new source's chunks before its row: a younger
chunk may be a first write's still to commit, and keeps serving. No table TTL removes
them unless an operator configured one (`LOOM_RETENTION_CHUNKS_DAYS`,
`LOOM_RETENTION_DOCUMENTS_DAYS`, both 0 by default; the Postgres authority refuses the
second). The stored original stays until the `document_blob_gc` worker finds no live
document naming it: every `LOOM_DOCUMENT_BLOB_GC_INTERVAL_SECONDS` it removes, one
namespace at a time, the originals of deleted and re-uploaded documents and of documents
a retention TTL removed, so originals age out with their documents. It spares an
original written in the last `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS` (3600): a concurrent
upload of the same bytes may be about to name it. A re-upload that fails after storing
its bytes keeps the document's current download: no write deletes the original a
document names. Under the Postgres authority the sweep keeps an original a committed
write names while its live document row is still owed to ClickHouse, parked included,
and a user's erasure keeps one that another user's such commit names.

With a bucket, the min age must outlast a write from the start of its upload to its row
landing, since the store may date an object from the start of its upload. The settings
refuse a min age below this floor (906 seconds at the defaults). It is a minimum, not a
bound on every path a slow write can take (it does not count the client's reconnects or
its periodic schema check one by one), so keep the min age well above it, as the 3600
default does:

- 300 seconds for the upload: a write whose upload takes longer is refused with 503, and
  its new object, which no row names, is left to the bucket walk;
- the row insert with every retry, a describe of the table and the insert each run twice;
- a minute for reconnects.

```text
floor = 300 + 2 x (1 + LOOM_CH_REPLICA_BOUND_RETRIES)
            x (LOOM_CH_TIMEOUT_READ_S + LOOM_CH_TIMEOUT_WRITE_S + 2 x LOOM_CH_POOL_WAIT_MS / 1000)
        + 60
```

They also refuse an unbounded (0) `LOOM_CH_TIMEOUT_WRITE_S`, `LOOM_CH_TIMEOUT_READ_S` or
`LOOM_CH_POOL_WAIT_MS`, which no floor can outlast.

The floor assumes the walk's catalog read sees every acknowledged row, which holds on
one server and on SharedMergeTree. On a self-managed ReplicatedMergeTree cluster with more
than one replica, a sequential read waits only for inserts written with `insert_quorum`,
which Loom's do not use, so a replica behind a write could call its object unnamed: keep
the min age well above the floor there (the 3600 default leaves about 45 minutes), or send
every Loom process to one replica. `loom doctor` warns about this topology
(`replica_consistency`).

### Concurrent edits

Every write of a document holds its source's claim, a key per `(org, namespace,
source_uri)` that one Loom process holds at a time: `knowledge.add`, `knowledge.upsert`,
`knowledge.bulk_add` (for the entries it writes), `knowledge.update_metadata`,
`knowledge.delete`, `knowledge.bulk_delete`, `knowledge.dedup_resolve`, an ingest's
publish, `knowledge.restore`, `knowledge.move`, a dataset approval and a source's own
rewrites of its copies. A write reads the document again under the claim and stores its
rows over what it read there, so no other write of the address lands between that read
and its insert. A text write chunks, embeds and stores a new original before it takes
the claim, and holds it only for its few statements. Two writes of one address get
consecutive revision numbers under either storage authority, and the later one is live.

A write that waits more than 10 seconds for the claim stores nothing and answers 503
`OVERLOADED` with `reason: "source_busy"` and `retry_after_s: 2`; every document write
op is idempotent, so sending it again is safe. A write whose claim cannot be read
answers 503 `BACKEND_UNAVAILABLE` and stores nothing.

Every answer says what the call did:

| Op                                  | `outcome`                                                                                                                                                                                                                                        | `revision`                                                | `written`              |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------- | ---------------------- |
| `knowledge.add`, `knowledge.upsert` | `published`; with `expected_revision`, `unchanged` or `conflict`                                                                                                                                                                                 | the revision the call wrote, else the live revision       | `true` for `published` |
| `knowledge.delete`                  | `deleted`, or `unchanged` when there was nothing to delete; with `expected_revision`, `conflict`                                                                                                                                                 | `0` after a delete, else the live revision                | `true` for `deleted`   |
| `knowledge.update_metadata`         | `updated` when the title, description, tags, `auto_anchors` or `check` changed, `reindex` rewrote the chunks or `confirm` cleared a mark, else `unchanged`; with `expected_revision`, or a `confirm` over a newer change of the code, `conflict` | the live revision after the call: only `reindex` moves it | `true` for `updated`   |

`knowledge.bulk_add` answers `outcomes`, one per entry in input order, each with the
entry's `source_uri`, `outcome`, `revision` and `written`: `published`, `unchanged` for an
entry `replace` skipped or a guarded entry the document already holds, `conflict` for a
guarded entry whose revision is not live, or `refused` for an entry a required regression
suite holds, whose `refused.code` is `CHECKS_REQUIRED`. Its `written`, `unchanged` (the
entries `replace` skipped) and `skipped_checks_required` lists keep their meaning.

#### Writing over the revision you read

`expected_revision` stores a write only over the revision you read: send the `revision`
`knowledge.get` answered.

| Op                                                                   | `expected_revision: 0`                               | `expected_revision: N`                     |
| -------------------------------------------------------------------- | ---------------------------------------------------- | ------------------------------------------ |
| `knowledge.add`, `knowledge.upsert`, each `knowledge.bulk_add` entry | stores only when no document is live at `source_uri` | stores only when the live revision is `N`  |
| `knowledge.delete`                                                   | deletes nothing: a live document is a conflict       | deletes only when the live revision is `N` |
| `knowledge.update_metadata`                                          | edits nothing: a live document is a conflict         | edits only when the live revision is `N`   |

With nothing live, a guarded delete does what an unguarded one does: it retires leftover
chunks at `source_uri` and answers `deleted` when any went, else `unchanged`.

Without it a write stores over whatever is live. A deleted document keeps its revision,
so `expected_revision: 0` after a delete creates the next one. A live document no write
numbered (one stored before Loom numbered revisions) answers `revision: 0`, and no
`expected_revision` names it: a guarded write that changes it answers `conflict`. Write it
once without the field; a text write numbers it, and the writes after it can name the
revision.

```bash
loom call knowledge.upsert --namespace handbook source_uri=policies/returns.md \
  title=Returns content="Returns are accepted for 60 days." expected_revision:=6
```

When the live revision is another, the write stores nothing and answers 200 with
`outcome: "conflict"`, `conflict: true`, `written: false`, `revision` (the live revision, 0
when none is live) and `current`: the live revision's `revision`, `content_sha256`, `actor`
(who wrote it) and `written_at`. `knowledge.add` and `knowledge.upsert` add `note`, one
sentence for the agent:

```text
Not written: policies/returns.md is at revision 7 (by ci-bot (agent), 2026-12-12 10:04 UTC); you read 6. Read it again (knowledge.get) and redo your edit on it.
```

Read the document again and make the change on what it holds now. A write that finds the
conflict before it embeds spends no embedding call. In `knowledge.bulk_add` a conflicting
entry answers `conflict`, with its `current`, in `outcomes`, and the other entries are
written.

A guarded write whose title, text, description, tags, metadata and original equal the live
document's, character for character, answers `outcome: "unchanged"` with the live revision
and stores and embeds nothing, whatever revision it names: a client whose answer was lost
sends the write again and gets the revision it stored. An edit of whitespace alone is
stored. A `knowledge.update_metadata` with nothing to change and no `reindex` answers
`unchanged` too. Without `expected_revision`, a write that sends the text the document
holds is stored again, so a reindex or a new embedding still runs.

The check runs under the source's claim, on the document read there, so once every replica
runs this build, of any number of text writes that name one revision at most one is
stored, under either storage authority, and no guarded text write or delete replaces a
revision it did not name, whoever wrote that revision. A metadata edit keeps the revision
(only `reindex` moves it), so the guard does not see a title, description or tag edit made
since your read: two guarded `knowledge.update_metadata` calls that name one revision both
pass it, and a guarded text write after such an edit replaces the edited title,
description and tags with its own.

A server a release behind, during a rolling upgrade, answers without `outcome`,
`revision`, `written` or `outcomes`, which every SDK reads as null. It ignores
`expected_revision` and stores the write: it names the field in `ignored_args`, except in
a `knowledge.bulk_add` entry, which it drops in silence. Its text writes take no claim
([rolling upgrades](../architecture/rolling-upgrades.md)), so under the ClickHouse
authority one can land between a guarded write's check and its insert, and the guarded
write can then replace a revision it did not name; under the Postgres authority the
guarded write answers `conflict` instead. The checks above for a write a delete overtook
cover such a write. How the claim is held and the guard checked:
[living documents](../architecture/living-documents.md#concurrent-writes).

The Library sends the guard on every write of one document: an add creates only, and a
replace, an edit of details or a delete names the revision the person opened
([the dashboard](dashboard.md#library-writes-and-the-revision-you-opened)).

The Python and TypeScript SDKs check every answer: a write that sent `expected_revision`
answered without `outcome`, or a `knowledge.bulk_add` whose entry sent it answered without
`outcomes`, raises `OlderReplicaError`, a `NotAppliedError` with code
`GUARD_NOT_APPLIED`, `fields` `["expected_revision"]` and `stored` true. The write was
stored without the check: read the document back and compare it with what you meant to
write, rather than send it again. A write that sent no `expected_revision` raises nothing
([Python](../reference/python-sdk.md#errors),
[TypeScript](../reference/typescript-sdk.md#errors)).

A read-modify-write loop redoes its edit on whatever landed first, and stops when that was
a delete. An upsert replaces the title, description, tags and metadata whole, so the loop
sends the title, description, tags and metadata `knowledge.get` answered. A document at
revision 0 has no number yet, so the loop writes it once without `expected_revision`. A
renamed address answers `found: false` with `replaced_by` naming the new one, so the loop
stops there rather than write the old address back:

```python
from loom import Agent


async def append_line(bot: Agent, source_uri: str, line: str) -> int:
    """Append a line to a live document; return the revision that holds it."""
    while True:
        doc = await bot.knowledge.get(source_uri)
        if doc is None or not doc["found"]:
            raise LookupError(source_uri)
        answer = await bot.knowledge.upsert(
            f"{doc['content']}{line}\n",
            source_uri=source_uri,
            title=doc["title"],
            description=doc.get("description"),
            tags=doc["tags"],
            metadata=doc["metadata"],
            expected_revision=doc["revision"] or None,
        )
        if answer["outcome"] != "conflict":
            return answer["revision"]
```

```ts
import type { LoomClient } from "@clickhouse/loom";

async function appendLine(
  loom: LoomClient,
  scope: { org: string; namespace: string },
  source_uri: string,
  line: string,
) {
  for (;;) {
    const doc = await loom.knowledge.get({ ...scope, source_uri });
    if (!doc.found) throw new Error(`no document at ${source_uri}`);
    const answer = await loom.knowledge.upsert({
      ...scope,
      source_uri,
      content: `${doc.content}${line}\n`,
      title: doc.title ?? "",
      description: doc.description ?? "",
      tags: doc.tags ?? [],
      metadata: doc.metadata ?? {},
      expected_revision: doc.revision || undefined,
    });
    if (answer.outcome !== "conflict") return answer.revision;
  }
}
```

### How long a replaced version is kept

A replaced version's chunks stay in `loom.chunks`, listed as retired in
`loom.chunk_supersessions`. For a document whose row has the class `imported` (a synced
source's copy, a document `loom instance import` brought in, or a write that declared
`source_class: imported`), the `knowledge_retired_purge` worker deletes them. For a
document of any other class they stay until an erasure or an opt-in retention TTL
removes them. The class is the one of the document's latest write.

| The imported document | Its retired versions are deleted                                       |
| --------------------- | ---------------------------------------------------------------------- |
| is live               | `LOOM_KNOWLEDGE_RETIRED_VERSION_PURGE_SECONDS` after each was replaced |
| was deleted           | 90 days after the delete, and no sooner than that setting              |

The setting is 604,800 seconds (seven days) by default. 0 keeps every version, and a
value from 1 to 3,599 is refused. It takes effect without a restart:
`loom settings set knowledge_retired_version_purge_seconds <seconds>`. In a namespace
whose vector search method is `hnsw`, a value under seven days leaves the index rows of
purged versions unflagged until the index is built again, at most seven days later;
searches near rewritten documents then fall back to the scan.

- The live version of a document is never deleted, and neither is any version of a
  document whose row has another class, or of an address that holds no document row.
- A meeting's turn maps go with its revisions: before the chunks, the worker deletes the
  turn map of each revision an imported document no longer serves, every one below its
  live revision and, 90 days after a delete, the deleted revision's too. The live
  revision keeps its map, and so does a deleted document that `knowledge.restore` can
  still bring back.
- `knowledge.restore` brings a deleted document back for 89 days with the version its
  delete retired, so a deleted document keeps every version for 90. A pass leaves the
  versions of a document written in the ten minutes before it began, so a restore that
  lands during a pass keeps the version it made live. A document rewritten more often
  than that keeps its replaced versions until a pass begins ten minutes after a write.
- A purged version is gone from `knowledge.get` with `revision`, from the `revisions`
  of `knowledge.inspect`, and from a read with `known_as_of`: in a namespace that
  holds a document of class `imported`, a time older than the setting lists the
  `retention_window` gap
  ([reading a document at a past time](#reading-a-document-at-a-past-time)). A
  namespace whose imported documents were all written again under another class lists
  no gap once ClickHouse has merged their rows.
- The worker runs hourly and in bounded passes
  ([Deletes and mutations](../architecture/clickhouse.md#deletes-and-mutations)): a
  pass sends at most 16 lists of deletes, each for one namespace. A list of versions
  sends one delete statement to the chunks and one to the retirement rows, and up to
  two to the postings; a list of turn maps sends one to the turn maps and counts
  against the same 16. Before each batch's deletes a pass ends while a mutation of the
  chunks, the retirement rows or the turn maps is unfinished. After a pass that stopped
  at that bound or at its time budget, the next one starts
  `LOOM_KNOWLEDGE_RETIRED_PURGE_BEHIND_INTERVAL_SECONDS` (300) later, so a backlog
  leaves at up to 192 lists an hour. Its pass record on
  `/v1/admin/workers.status` counts the versions it read, purged and kept, and the turn
  maps it deleted (`turn_maps_purged`).

### Reloading a corpus

A script that loads a corpus from another system runs again when a load was cut off or
the source changed. It sends the same batches to `knowledge.bulk_add` with
`replace: true`:

```python
out = await agent.knowledge.bulk_add(entries, replace=True, source_class="imported")
out["written"]  # the entries stored, each with its new doc_id
out["unchanged"]  # the source_uri of each entry skipped
```

For each entry the op does one of two things:

- **Skips it** when the live document at its `source_uri` has the same title,
  description, content, tags and metadata (`source_link` and `source_modified_at`
  included) and the address serves that document's chunks alone. Nothing is embedded or
  written for it, and its `source_uri` is listed in `unchanged`. A batch of only such
  entries writes nothing and answers every address in `unchanged`.
- **Replaces the document** otherwise, as `knowledge.upsert` does: the new version is
  written, then the earlier versions at that address stop being searched, under both
  storage authorities. A change to the title, a tag or the source link alone is a
  replacement. So is an entry whose address still holds an earlier version's live
  chunks beside the current one's, which a cut-off replacement or a write of a build one
  release behind leaves.

Only the addresses a batch names are touched: a document the reload no longer names
stays until `knowledge.delete` or `knowledge.bulk_delete` removes it. The op refuses a
change to the `source:*` tags or `source_*` metadata of a document a source's sync wrote,
as every other write does, and then writes no entry of the batch.

A repeat of a call whose answer was lost is safe: the entries that landed are unchanged
and the rest are written. A 503 that says the document is written means the new version
is stored and a retirement of chunks at its address did not finish; the repeat finishes
it. Loads of one address that run at the same time store one after another under its
claim ([concurrent edits](#concurrent-edits)), and the later one's version is live.

Without `replace` the op adds each entry as `knowledge.add` does and `unchanged` is
empty. While a rollout serves two builds, a server that does not know the field adds
the entries without replacing and names `replace` in `ignored_args`
([rolling upgrades](../architecture/rolling-upgrades.md)).

### Restoring a deleted document

`knowledge.restore` undoes a `knowledge.delete` or `knowledge.bulk_delete`. On the
dashboard, the notice that a Library delete raises carries Undo, which calls it for the
namespace the delete ran in. A delete lists the document's live chunks as retired in
`loom.chunk_supersessions` at the time it stamps on the document row; restore removes
those rows and writes the document row back live, so the deleted revision and its chunks
are live again. `restored: true` comes with `chunks_restored`, the chunks searchable now,
and `original`: `kept` (the stored original downloads again), `gone` (the sweep had
removed it, so the restored document has none) or `none`. Otherwise `reason` says why:

| `reason`            | Meaning                                                                                                            |
| ------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `not_found`         | The namespace holds no document at this `source_uri` (never written, or removed by an erasure or a retention TTL). |
| `live`              | Nothing to restore. `doc_id` and `revision` name the live version, which may be a later write.                     |
| `revision_mismatch` | The deleted document is not at `if_revision`.                                                                      |
| `not_restorable`    | A delete did not retire it (it has no chunks), an erasure reached its original, or one still covers it.            |
| `expired`           | The delete is more than 89 days old.                                                                               |

Restore asks for the signature a delete leaves (chunks of the document's revision,
listed as retired at the row's own `superseded_at`) and reads the erasure ledger
(`loom.erasure_requests`) before and after it writes, so it never brings back what an
erasure reached. The ledger keeps a request 90 days, so a restore reaches deletes of the
last 89. `if_revision` restores only when the deleted document is at that revision
(`knowledge.get` with `include_superseded=true` reads it). Restore takes the source's
claim, as every write of the source does ([concurrent edits](#concurrent-edits)), and
refuses with `PRECONDITION_FAILED` when the document changed between its read and its
write; calling it again is safe. Under the Postgres authority it also answers
503 `BACKEND_UNAVAILABLE`, and calling it again is safe too, while a publication of the
source may still land (the delete's retirement of the chunks, or any earlier write's:
until its delivery lands, a parked one until an operator retries it, and for the insert
bound after the delivery worker finished one it took over), and when a write-back that
committed could not publish and was taken back. A document whose source URI or writer's
id holds text Postgres cannot store (a NUL character, a lone surrogate) is refused there
with 422 `VALIDATION_FAILED` before anything is brought back ([storage
authority](../architecture/storage-authority.md#knowledge-documents)). Datasets
published from the document were deleted with it and stay deleted, and the sweep may
have removed its original or an ingested file's extraction artifact; ingesting the file
again brings both back. A document a source sync retired is retired again by the next
sync if the source no longer lists it. How restore orders its reads and writes against
erasures, other writes and the sweep, and the cases it cannot take back: [failure and
recovery](../architecture/failure-and-recovery.md#knowledge-restore).

A restore removes the delete's retirement rows, so after it the chunks alone no longer
say the document was ever deleted. Each call that answers therefore writes one
`knowledge.restore` audit row itself. For a restore it holds `source_uri`, `revision`, `deleted_at` (when
the delete was stamped) and `restored_version` (the version the restore wrote), and it
is written before the first write of the restore: when the row cannot be written the
call answers 503 `BACKEND_UNAVAILABLE`, nothing is restored, and calling it again is
safe. A call that restores nothing records `restored: false` with its `reason`. A read
at a record time between `deleted_at` and the restore answers the document as deleted.

### Reading a document at a past time

`loom.chunks` keeps the chunks of every ingestion and `loom.chunk_supersessions` when
each was retired, so the passages a namespace served at a record time can be read
again. The retired versions of an imported document are kept for a window
([how long](#how-long-a-replaced-version-is-kept)). Documents have one clock, the
record time: `knowledge.get` and `knowledge.search` take `known_as_of` and no `as_of`.

```bash
curl -s "$LOOM_BASE_URL/v1/knowledge.get" -H "Authorization: Bearer $LOOM_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"source_uri": "doc://runbook", "known_as_of": "2030-01-01T09:00:00Z"}'
```

- **`knowledge.get` with `known_as_of`** answers the document as the namespace held it
  then. `as_recorded` is `exact` when the document has not been written since: the
  answer is today's read. It is `identified` when it has: the full text of an earlier
  ingestion is not stored, so `content` is null and `passages` holds the chunks of the
  ingestion that was live then, in order, each with its `section_path`, `doc_version`
  and `revision`; `title`, `description`, `tags` and `metadata` are today's.
  `doc_version` and `recorded_at` name that ingestion, `since` is `current`, `changed`
  or `deleted`, and `superseded_at` is when it was retired. A document deleted since is
  returned by its address with `since: "deleted"` and without title, description, tags
  or metadata. A document not yet written, or deleted at the time asked, answers
  `found: false`.
- **`knowledge.get` with `revision`** answers the passages of the ingestion that
  recorded that revision, with the same fields. It is not combined with `known_as_of`.
  The block names that ingestion's record time and lists `pending` while it is inside
  the settle window.
- **`knowledge.search` with `known_as_of`** searches the passages live then in the one
  namespace, with today's model, statistics and reranker. Each hit carries
  `doc_version`, `recorded_at`, `since` (`current` or `changed`), `superseded_at` and
  `restored_since`, and its `title` is today's. A document deleted since is not found
  by meaning; read it by its address. The search reads the passages stored under
  today's embedding model. When a document it could return was live then with passages
  under another model, the block lists `cut` and names no document: `knowledge.list`
  gives the addresses, and `knowledge.get` with the same `known_as_of` reads each
  ([another embedding model](memory/past-time-reads.md#documents)).
- **`restored_since`** marks a document that was restored after the time asked by a
  build that recorded no delete time: it may have been deleted then.
- **The block.** `knowledge.get` answers it as `history_coverage` (`coverage` on that op
  says how much of a file's text was extracted) and `knowledge.search` as `coverage`.
  It names `documents` at `identified` with `retained_from`, the oldest stored
  ingestion of the namespace, and what in the answer is today's: the access check, for
  the passages of a `knowledge.get` the title, description and tags, and for a search
  the title, tags, ranking and vectors. The gaps and what each means:
  [past-time reads](memory/past-time-reads.md#documents).
- **What is never returned.** A chunk an erasure stamped, a document an unfinished
  erasure may cover, a mirrored copy (it keeps no history and answers at level `none`),
  and the original file. Access is the caller's access now.

`knowledge.inspect` lists each document's ingestions as `revisions`, newest first and
at most 50: `doc_version`, `revision`, `recorded_at`, `retired_at` (null while live) and
`passages`. With `source_uri` the report is of that one document, live or deleted
(`deleted_at` is then set), and every other section is named in `skipped` as not read.

`loom history document <source_uri> --namespace <ns> --known-as-of <time>` prints the
title, the marks and the passages, `--revision <n>` one revision, and `--revisions`
the list; `loom history search <query> --documents --known-as-of <time>` prints a hit a
line. Each ends with the coverage sentence and exits 3 under `--fail-incomplete` when
the block is missing or has a gap. In the dashboard, the Library's **Dates** button shows
"As recorded at" beside the date range. They open by themselves when either comes into
force, and the button shows filled while one is in force; folded, a time in force keeps
its field and coverage, and a refused range its fields. With a time set, **Find a
passage** and a document's panel read at that time, the panel marks a document
"changed since", "deleted since" or "may have been deleted then", and the write
actions are unavailable. The panel lists the document's **Revisions**; choosing one
opens it.

### Moving documents

In the dashboard, **Move to…** on a document row or selection offers places the
person writes. **Add to collection…** offers only those collections, including **My
files**. Both move the documents: each document lives in one place. Before confirmation,
**Add to collection…** says the documents leave their source, and both actions say who
can read them at the destination. In **All documents** or an everywhere search, a selection
must come from one place; each row uses its own place. Cancelling before confirmation
leaves the documents where they are.

`knowledge.move` moves up to 50 documents a call from `namespace` to `to_namespace` in the
same org: a collection, `@me` (an end user's own collection) or a namespace. The caller
needs writer on both; one it cannot write answers `found: false` and moves nothing, so the
answer never says whether a collection it cannot reach exists. Each document is written in
the new place with its chunks and their vectors (nothing is embedded again), its original
file and its extraction artifact (stored again there: an original belongs to its namespace's
sweep and erasure), its tables, a meeting's or chat's turn map, its title, description,
tags, author and date, as the next revision of its source there. It then takes the sharing of the place it went to. Where it
was, it is deleted as `knowledge.delete` leaves it, so `knowledge.restore` there brings it
back (beside the moved copy).

Each source answers on its own: `moved: true`, or a `reason`:

| `reason`    | Meaning                                                                                                                                                                                                                                                                                                          |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `not_found` | No live document has this source in `namespace` (one already moved answers this on a retry).                                                                                                                                                                                                                     |
| `exists`    | Another document with this source is live in `to_namespace`; nothing is overwritten.                                                                                                                                                                                                                             |
| `synced`    | A [document source](#document-sources) wrote it, and its next sync would write it back.                                                                                                                                                                                                                          |
| `busy`      | Another write of the source or the place holds it or took it since it was read, a publication or an ingest of it is still to land, its original was refused by the object store, its claim was cut off, or its copy did not finish and was taken back; a cut-off can leave it in both places; try again shortly. |
| `erased`    | An erasure that has not finished may reach the document or the place it goes; the document stays where it was.                                                                                                                                                                                                   |

A move takes the source's claim in both namespaces, as a restore does in one. It writes the
new place first and deletes the old one last, so a move cut off between the two leaves the
document in both places, never in neither; moving it again finds its copy there (the same
text, title, description, tags, metadata, author, ingest time and tables) and only deletes
the old one (after writing the copy again if it lacks chunks or tables), while an edit of
either since makes the copy another document, which answers `exists`, as does a copy with
its tables gone that serves more chunks than the source (writing over it would serve less).
A source whose own move fails (its claim held or cut off, a write of it meanwhile, its
original refused by the object store) answers `busy`, and the others still move; a failure
of the call itself is answered once every source has. An erasure registered while a move
runs takes the copy back before the delete and answers `erased`: an `erased` document is
always still where it was. The SDKs retry `knowledge.move` after a lost answer with the same
Idempotency-Key, and the server replays the first answer; a retry without the key, or one
the replay cache cannot answer under the ClickHouse authority, runs the move again, and a
document that moved the first time answers `not_found`. Under the Postgres authority each of
the two writes is its own commit. The ordering and what a cut-off move leaves are in
[failure and recovery](../architecture/failure-and-recovery.md#knowledge-move).

### Documents under legal hold

A namespace admin can keep documents from being deleted or moved while a matter is open
([legal holds](./memory/retention-and-erasure.md#legal-holds)). While a hold covers a
document:

- `knowledge.delete`, `knowledge.bulk_delete`, `knowledge.move` and
  `knowledge.source.exclude` answer 423 `LEGAL_HOLD`. A bulk delete or a move with any
  held document writes nothing, and `detail.held` names every held address of the call,
  so the caller can leave them out and send the rest again.
- `knowledge.add`, `knowledge.upsert`, `knowledge.bulk_add`,
  `knowledge.update_metadata` and `knowledge.ingest` answer 423 when they would drop the
  document's `source:<name>` tag, which the hold covers it by. Keep the tag in the write.
  An ingest job whose publish would drop it fails with `error_code` `legal_hold`. A
  `knowledge.move` whose copy would replace a held deleted document at the same address
  in the destination without that document's `source:<name>` tags answers 423 too, and
  its message names the deleted document and the destination, as `detail.namespace` does.
- A sync leaves a held document that is gone from its source as it is, and a removed
  source's retirement skips held documents.
- An interrupted `knowledge.restore` of a held document stays restored.

When the holds can't be read, these calls answer 503 `HOLDS_UNREADABLE` and change
nothing. A namespace admin's refusal names the holds; anyone else's says a namespace admin
preserves the document.

A move checks again under each document's claims. A hold placed while it runs, or holds
it can't read then, refuses that document alone: the call answers 423 or 503 for it, its
words count what moved, and every other document it moved stays moved, named in
`detail.moved`.

## Collection document counts

The Library's collection tree shows how many live documents each collection holds
directly; documents in child collections count beside those children. Zero means the
collection has no live documents. A dash means the count is unavailable, and an ellipsis
means it is being refreshed. Adding, moving, deleting or restoring documents refreshes
the counts. Counts read the same document metadata as the document list, so a write
awaiting publication can take a moment to appear.

Clients request counts with `include_document_counts=true` on
[`collection.list`](../reference/operations/collection.md#collectionlist).

## Ingesting files

`knowledge.add` takes text the caller extracted. A file Loom should extract goes in two
steps, so the bytes never travel as base64 inside JSON and extraction never holds a
request open:

1. **`POST /v1/knowledge.upload?org=&namespace=&filename=`** with the file as the raw
   body (writer role; `sha256=` and `content_type=` optional). The bytes are stored as an
   original (where originals are stored, below) and the answer is a `201` with the
   scoped `upload_id`, `sha256`, `size`, the `format` its name and `content_type` give
   and `expires_at` (`LOOM_KNOWLEDGE_UPLOAD_TTL_SECONDS`, a day by default). A body over
   `LOOM_KNOWLEDGE_UPLOAD_MAX_BYTES` (64 MiB) is `413`, bytes that do not hash to the
   `sha256` sent are `422 CHECKSUM_MISMATCH`, and a legacy Office name (`.doc`, `.xls`,
   `.ppt`) is `415 UNSUPPORTED_FILE`, before anything is stored. The server does not
   read the bytes to type them: content that is another format than its name is refused
   at ingest (`format_mismatch`).
2. **`knowledge.ingest`** with that `upload_id` and the `source_uri` to publish under
   (title, description, tags, metadata as for `knowledge.add`). Only the caller who
   uploaded the file can ingest it. Options say what a file cannot: `format`,
   `encoding`, `sql_dialect`. `expected_revision` publishes only over that revision
   (0: no live document), and `allow_partial` publishes an extraction that lost part of
   its source instead of failing it. The answer is the job's `ingestion_id`, `pending`.

The `knowledge_ingest` worker then sends the original's bytes to the extractor service
its format is routed to, which returns the extraction artifact the server checks as
untrusted input ([document extraction](../architecture/document-extraction.md)); the
server parses nothing itself. It stores the artifact, cuts structural chunks, embeds
them (an input this namespace already embedded under the same model keeps its stored
vector) and publishes the next **revision** of the source: chunks first, then the
document row, then the earlier version's chunks retired. A document row carries its
`revision`, `format`, `parser` and `coverage`, which `knowledge.get` returns; each
chunk's `chunk_metadata` carries its `locator` (line span, char span, TOML key path, PDF
page or deck slide span, sheet and row span) and block ids, and its `keys` the exact
names it defines or reads. Text writes (`knowledge.add`, `upsert`) number revisions too.
Ingests of one source run one at a time, in the order they were asked, so
`expected_revision` guards an ingest against another, and every write of a source
numbers its revision under the source's claim ([concurrent edits](#concurrent-edits)), so
each revision number is taken once under either storage authority. Under the Postgres
authority a write also commits over the version it read, and one that a write of a
server a release behind overtook during a rolling upgrade is refused with 409
`PRECONDITION_FAILED`
([storage authority](../architecture/storage-authority.md#knowledge-documents)). An
ingest a later write of the source overtook (a text write, a metadata edit or a delete)
fails `revision_conflict`.

`knowledge.ingest_status` follows a job: `pending`, `processing` (with its `stage`:
`parse`, `embed`, `publish`), then `ready`, `partial`, `failed` or `cancelled`, with the
coverage, the parser's warnings, the chunks and revision published, and `retrieval`
(`ready` once the document is searchable). A job's record is kept for 30 days after its
last change, an upload's for 7 days after it expires. A failed job names why in
`error_code`:

| `error_code`            | Means                                                                                                                                   |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `format_unavailable`    | no configured extractor takes the format (none routed, it does not declare it, or it answers `format_unavailable`)                      |
| `unsupported_format`    | an `options.format` Loom does not know, or bytes of no format the extractor reads                                                       |
| `format_mismatch`       | the declared or named format is not what the bytes are                                                                                  |
| `corrupt`               | the file is damaged, or the extractor's parser fails on it                                                                              |
| `timeout`               | the extraction took longer than the extractor allows                                                                                    |
| `resource_limit`        | the extraction passed the extractor's memory or output limit, or the artifact the server's `LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES` |
| `encoding`              | the text is not valid in its encoding; declare it in `options.encoding`                                                                 |
| `invalid_option`        | an unknown encoding or SQL dialect                                                                                                      |
| `incomplete_extraction` | coverage is incomplete and `allow_partial` was off                                                                                      |
| `no_text`               | the file holds no text to index                                                                                                         |
| `too_large`             | the original is over the extractor's `max_bytes`, or it cut more chunks than `LOOM_KNOWLEDGE_INGEST_MAX_CHUNKS`                         |
| `revision_conflict`     | the live revision is not `expected_revision`, or a later write of the source landed after this ingest began to publish                  |
| `checks_required`       | a [required regression suite](regression-suites.md#a-document) holds the text; `error_message` names the hash to record results for     |
| `legal_hold`            | the publish would drop a `source:<name>` tag of a [held document](#documents-under-legal-hold); keep the tag                            |
| `original_gone`         | the upload's bytes are no longer stored                                                                                                 |
| `retries_exhausted`     | the extractor, a provider or a store failed `LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS` times (`retrying` before)                              |
| `invalid_artifact`      | the extractor answered with an artifact that breaks the contract                                                                        |
| `refused`               | the extractor refused the source with a `4xx` that names no contract code                                                               |
| `internal`              | a defect; the log line has it                                                                                                           |

A transient failure (an extractor that cannot be reached, times out, or answers a `5xx`,
`408`, `429` or another status that is neither a result nor a refusal; a provider or a
store outage) puts the job back with a doubling delay (at most an hour); a source the
extractor refuses, or an artifact that breaks the contract, fails at once with its code. A
pass runs one due job, one source's jobs in order and namespaces in turn, and is cancelled
after `LOOM_KNOWLEDGE_INGEST_MAX_PASS_SECONDS` (15 minutes); a job cut off there, or by a
process that stopped, runs again from its start and counts the attempt. A job that fails,
or is cancelled, publishes nothing, so the earlier revision keeps serving.
`knowledge.ingest_cancel` stops a pending job at once and a running one before it
publishes; a job past its publish check finishes. The reference extractor reads Markdown,
HTML, plain text, SQL, TOML, CSV, PDF (as laid out, its tables typed like a sheet's, and a
scanned page read with OCR; an extractor without OCR leaves it partial, so the job needs
`allow_partial`), DOCX, PPTX (a whiteboard photo read with OCR), XLSX (a table of
each sheet, and its rows as passages) and Parquet (a table, a decimal's digits kept; its
dataset holds them as [Datasets](#datasets) says); any unit of a tabular file the
extractor could not read, or a capability it lost, such as a table cut at its budget, a
workbook saved without its formulas' values or a Parquet column of bytes, makes the job
partial, and it needs `allow_partial`: see
[tables](../architecture/document-extraction.md#formats-in-the-reference-extractor);
another format fails `format_unavailable` until an extractor that declares it is
configured. `knowledge.formats` lists every format with the extensions and media types
that select it, `max_upload_bytes` and the extensions the upload refuses, so a client can
say before sending a file whether it will be read. A format's `available` is true when an
extractor a file of it can go to declares it, and false when none does (an ingest fails
`format_unavailable`). It is null while that service cannot be read: a listing waits at
most 5 s for each service's capabilities (cached a minute), and one it could not read is
not asked again for up to a minute, until a capabilities read of it succeeds; an ingest
sent meanwhile waits for the service and retries. `knowledge.update_metadata` with
`reindex=true` refuses an ingested document (its chunks come from the artifact): ingest it
again to re-index it. A chunk's context (the title, description and section breadcrumb
both search legs read) is filled as for `knowledge.add`.

The Python and TypeScript SDKs run the two steps (TypeScript: `loom.knowledge.upload`,
`waitForIngest` and `ingestFile`, in the [TypeScript SDK
reference](../reference/typescript-sdk.md#files)). In Python,
`agent.knowledge.upload(data, filename)` sends the bytes with their `sha256`,
`agent.knowledge.ingest(upload_id, source_uri=...)` starts the job, and
`agent.knowledge.wait_for_ingest(ingestion_id)` polls `knowledge.ingest_status` until the
job ends (a `TimeoutError` after `timeout_s`, 600 by default, with the job still running).
`agent.knowledge.ingest_file(path)` does all three for a local file, named
`file://<absolute path>` unless `source_uri` says otherwise:

```python
status = await agent.knowledge.ingest_file("specs/q3.pdf", tags=["rfc"], allow_partial=True)
print(status["state"], status["revision"], status["coverage"])
```

### Many files from the dashboard

An empty collection the person writes also accepts files and folders in its **Drop files
or folders here** area. Dropping opens the same **Add document** preview for that
collection; the person confirms before any upload starts. A folder keeps its nesting as
[below](#a-folder-from-the-dashboard).

The Library's **Add document** takes several files at once, picked together or dropped
on it, and names the place they go to. Each file is its own upload and ingest, as above,
under its file name as the source; there is no batch op. Before sending, the dialog
leaves out and lists hidden files, files an operating system or an editor leaves
(`Thumbs.db`, `desktop.ini`, `~$` lock files) and files whose name and type match no
format `knowledge.formats` lists. One upload sends at most 200 files and 1 GB, counted
over the files it sends; the rest wait in the dialog, and **Upload the next files** sends
them.

At most three of a batch's jobs are open at a time, each followed to its end: the ingest
worker takes one job per namespace in turn, so a batch that queued everything at once
would hold up every agent writing there. The dialog stays open while files are sent. A
step the server answers with `retryable: true` (a rate limit among them) is sent again
after the wait it asks for, for at most a minute; a file that fails otherwise fails
alone, and **Retry failed** sends the failed ones again. **Stop** sends no more, not
even a file waiting out a rate limit, and asks the open jobs to stop
(`knowledge.ingest_cancel`); one already publishing may still be added. A file whose
text a [required regression suite](regression-suites.md#a-document) holds is listed as
**Held by a suite** with the server's sentence, which names the hash to record results
for, and is counted apart from the failed ones; it is not sent again by **Retry
failed**.

A file whose source is new is ingested with `expected_revision: 0`, so a second job for
it publishes nothing. For files whose source is already there, the person picks: replace
them, each becoming its document's next revision and keeping its title, description and
tags, or skip them (picked first when most of the files to send are already there). The
check reads the place's first 10,000 documents; past them, a file whose source exists is
skipped.

### A folder from the dashboard

A folder picked or dropped on **Add document** keeps its shape: the folder and each folder
inside it become [collections](../architecture/sharing.md), nested as the folders are,
inside the collection shown, and each file goes into its folder's collection as its own
document. Folders are taken once the Library has listed every collection the person can
read, and not while it holds too many to list.

- **Preview.** Before sending, the dialog lists the collections it will make and the ones
  the list says are there already.
- **Refusals.** It refuses folders nested deeper than collections may (at most eight
  collections above any folder's collection, the collection shown and the ones above it
  that the person can read included; a deeper tree past one they cannot read is refused
  when its collection is made), folder names that cannot be collection titles (over 200
  characters, an invisible character, or only spaces), and more than 100 collections its
  preview lists as new in one pick of folders.
- **Made by title, before the files.** A collection is made by its title
  (`collection.create` with `derive_name`), so a folder sent again reuses its collections.
  An upload makes the collections of its folders first, then sends their files: files held
  past one upload's limits, or a **Stop** while the collections are made, make none. A
  folder whose collection cannot be made fails its files with the reason, and the others go
  on.
- **My files and namespaces.** These hold no collections, so the person picks: make each
  dropped folder a top-level collection, its folders inside it (one of the person's own
  with that title is reused; a top-level collection belongs to the org, and only the members
  added read it), or add the files there with their folder paths as their sources.
- **Files already there.** Before the upload, the dialog reads the collections it expects
  the folders to reuse and offers to replace or skip the files found there. Once a
  folder's collection is made, what it holds decides: the person's choice applies to the
  files found in the collection the server answered with, which may not be the one
  expected (at the top level the server reuses only the person's own). A file found in a
  collection the check did not read for it is skipped, since no one was asked about it,
  unless the person picked Replace or Skip, which then applies. Two folders the server
  answers with one collection send a file of a name once.
- **Reading.** At most 2,000 files are read from the folders. Hidden folders are not read
  and are listed (a picked one with how many files it holds), and a browser does not read
  an empty folder. Sibling folders whose names differ only in case or spacing become one
  collection; a file whose path then repeats is skipped and listed.

[Moving documents](#moving-documents) puts one in another collection later.

## Datasets

An ingested CSV, XLSX or Parquet file's tables are also typed **datasets**: each sheet (a
CSV or Parquet file's one table) with a schema and its rows as typed values, published
with the revision that holds them. `knowledge.dataset_get` (viewer) returns the live
revision's datasets of a source (`dataset_id` for one): each with its `columns` (`name`,
the `type` its values are held as, what the extractor `inferred`, and `stored`), its
`schema_state`, the `clarifications` it needs, `row_count`, `rejected_rows` with the first
of them and why, `complete` (false unless the extraction kept every value of the table:
[datasets](../architecture/document-extraction.md#datasets)), the `snapshot_id` serving it
and, with `sample_rows` (up to 50), its first rows: those of the first 20 datasets of the
source, so a workbook of more sheets reads the others by `dataset_id`.

| `schema_state`        | Means                                                               |
| --------------------- | ------------------------------------------------------------------- |
| `inferred`            | every column took the extractor's type and nothing needs an answer  |
| `needs_clarification` | a column or the header needs an answer (below) before it is trusted |
| `approved`            | a writer approved the schema with `knowledge.dataset_approve`       |

| Clarification      | Means                                                                                                                  |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------- |
| `mixed_types`      | the column holds values of more than one type; it is held as text                                                      |
| `generated_name`   | the header cell is empty, so the column is named `column N`                                                            |
| `duplicate_name`   | the header repeats a name, so the column is named `<name> (2)`, `(3)`, ...                                             |
| `header_like_data` | every column name reads as a number or a date: the first row may be data (not when `header_rows` is 0, as for Parquet) |
| `past_capacity`    | every slot of a type is taken, so the columns of it past them are not stored                                           |

A column's type is `string`, `number`, `bool`, `date`, `datetime`, `time` or `duration`
(in seconds). A row with a cell error (`#DIV/0!`) or a value its column's type cannot hold
is rejected and counted, never stored half typed. A dataset holds up to 24 text or time,
32 number or duration, 8 date or date-time and 8 boolean columns. The first 24 number or
duration columns hold a value to nine decimal places (a value with more is rounded there),
the rest a double.

`knowledge.dataset_approve` (writer, audited) approves a dataset's schema. It names the
`snapshot_id` the caller reviewed (`409 PRECONDITION_FAILED` once another serves) and, in
`columns`, the types to change (`{"amount": "number"}`); a retype types the rows again
from the stored extraction under a new snapshot, rejecting the values that do not fit, and
answers `retyped: true`. An approval answers every clarification but `past_capacity`. The
next revision of the source keeps the approval when its columns are the same names in the
same order, and is inferred again otherwise. A text write over the source, or
`knowledge.delete`, stops serving its datasets; `knowledge.update_metadata` keeps them
([datasets](../architecture/document-extraction.md#datasets)). A metadata edit takes
the source's claim, so it waits while an ingest's publish or an approval of the source
holds it, answers 503 `OVERLOADED` (`reason: "source_busy"`) after 10 seconds of that,
and edits the document as it reads it under the claim.

`knowledge.query` (viewer) calculates over datasets with a typed plan, no model involved:
up to four datasets of the namespace (`source_uri`, `dataset_id`, an `alias`), filters
(`where`: `eq`, `ne`, `lt` to `ge`, `in`, `not_in`, `is_null`, `not_null`, `contains`,
`starts_with`), an inner join of each dataset past the first to an earlier one (`joins`),
groups (`group_by`, a date or date-time by `day`, `month` or `year`, in UTC) and
aggregates (`count`, `count_distinct`, `sum`, `avg`, `min`, `max`), or the rows themselves
(`select`, each with its `row_ids`). Every row of the live snapshots is read, never a
sample; a decimal's sum and average keep every digit a dataset holds (an average rounded
to nine places; a dataset's number columns past its first 24 number or duration columns
are doubles), and a sum of no values is null. A plan that needs more rows, time or memory
than one request may use fails with `422` rather than returning part of a total. The
response carries a `receipt` naming each snapshot read (`snapshot_id`, `revision`,
`row_count`, `rejected_rows`), the plan, the statement and its parameters; `complete` is
false, with `incomplete` saying why, when a dataset left rows out. A dataset that needs
clarification answers `422` until it is approved, and one replaced (by an ingest or a
retyping approval) while the query ran answers `409 PRECONDITION_FAILED`: run it again
([queries](../architecture/document-extraction.md#queries)).

## Where originals are stored

An original's catalog row in `loom.document_blobs` says where its bytes are. With
`LOOM_DOCUMENT_OBJECT_STORE=clickhouse` (the default) they are the row's `data`. With `s3`
(which needs boto3, the `aws` extra the Docker image installs) each upload is written as its
own object, `<LOOM_DOCUMENT_S3_PREFIX>/<org>/<namespace>/<sha256>/<write id>`, in
`LOOM_DOCUMENT_S3_BUCKET` of an S3-compatible store (`LOOM_DOCUMENT_S3_ENDPOINT_URL`,
`LOOM_DOCUMENT_S3_REGION`; credentials from the AWS credential chain), with the store's
SHA-256 check, before the row naming it is written. The org and namespace segments of a
key are percent-encoded. A row is read from wherever it says, so originals stored before
a switch keep downloading. A download over 4 MB streams from the bucket; an object
missing from the bucket answers `410 BLOB_GONE` and a bucket that fails answers
`503 BACKEND_UNAVAILABLE`, never an empty file. Each process runs at most 8 bucket
transfers (uploads, and downloads up to 4 MB) and 4 bucket streams at once; one more
waits up to `LOOM_CH_POOL_WAIT_MS` and then answers `503 OVERLOADED`.

`loom knowledge migrate-originals` moves the originals still held in ClickHouse to the
bucket (`--org`, and `--namespace` with it, narrow it; `--dry-run` counts them and their
bytes, and exits 1 when it lists a namespace a run would refuse). It refuses to move
anything unless `LOOM_DOCUMENT_OBJECT_STORE=s3` (a dry run, which only reads ClickHouse,
sizes the move before that); set that on every replica first, so no new original lands in
ClickHouse behind it, and only once every replica runs a build that reads bucket rows. It
walks one namespace at a time in key order, and moves only the originals the namespace
needs now: those a live document names, or an unexpired upload or an open ingestion holds.
The rest are counted as left to the `document_blob_gc` sweep, which deletes each once it
is older than `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`; one that is needed again by then moves
on a later run. For each original it checks the row's bytes against their size and sha256,
writes them to a new object with the store's SHA-256 check, reads the object back and
hashes it, and then writes the catalog row naming the object. That row switches every
document with those bytes at once. Its version is one millisecond after the row it
replaces, not the time it lands, so a write of the same bytes after the walk read the
original outranks it however the rows merge, and a moved original keeps its age for the
sweep. The ClickHouse copy stays until `loom.document_blobs` merges the two rows;
`OPTIMIZE TABLE loom.document_blobs FINAL` drops it at once. From then on a ClickHouse
backup holds no bytes of the moved originals: back the bucket up on its own ([backup and
recovery](../operations/backup-and-recovery.md)).

A move is fenced by the erasure ledger. An erasure covers an original when it is its
namespace's or any user's of the org: a user's erasure finds that user's originals through
their upload records and documents, which any write can add to, so the move does not guess
whose an original is. A namespace is not started while the ledger holds a covering erasure
that is unfinished or finished within the last minute, and an erasure registered later
ends each move it catches after that move's copy (below); run the command again once it
has finished. A failed erasure counts as unfinished: the erasure recovery worker retries
it, and one past its attempts finishes through `loom erasure-re-verify --resume`.

One registered while the object was written ends the move before its row, and the move
deletes its own object, which no row names. While the original is still held in ClickHouse
after that (the erasure has not reached it yet, or a user's erasure kept it for another
writer), it is reported, to move on a later run if it is still there. One registered as
the row lands may have deleted the original first. A namespace's erasure deletes every
original of its namespace, so the move deletes its row and object at once. A user's
erasure deletes every object of an original it takes, so the move waits for it to finish
and deletes its row when its object is gone; when the object is still there and its row
too, the erasure kept the original and the switch stands (unless a later write outranks
it, as below), and when only the row went (a replica without the bucket set deletes rows
only), the move deletes the object. The fence counts on every replica running with
`LOOM_DOCUMENT_OBJECT_STORE=s3`: a replica without the bucket that runs a user's erasure
may keep a moved row it did not see, and no check can tell that from an erasure that kept
the original. One that has not finished after 600 seconds (a failed one is waited for
too), or a check that fails after the switch, is named, and the switched row is left to
it.

The row is written only within the time an upload has to write its object, counted from
the write as an upload's is and well inside `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`, after
which the bucket walk may take an object no row names; a copy that takes longer deletes
its object and is reported. An original nothing needs any more by the time its row lands
(its last document went meanwhile) keeps its switched row, which the sweep deletes once it
is old enough (counted from its last upload, not the move), as any original nothing names.
When the move's last read of the row finds none (the sweep took the original, row and all,
as it landed), the move deletes its object at once; a sweep delete landing after that read
leaves the object to the bucket walk.

An original whose bytes do not hash to their sha256 or fill their size, one an erasure
held back, one whose object key would be too long, or one the bucket refused or was too
slow for is reported and stays where it was. The command exits 1 for those, and for a
switched original it could not confirm. An original uploaded again or deleted while the
command ran keeps what that write left, and the move deletes the object it wrote (or, when
the write landed after the move's last read of the row, leaves it to the bucket walk once
the rows merge). An object a crash leaves is the sweep's, as an upload's is. The command
is idempotent: run it again after a stop or a failure.

The server's credentials need `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` and
`s3:ListBucket` on the bucket and prefix. Without `s3:ListBucket`, S3 answers a read of a
missing object with `403 AccessDenied` instead of `404 NoSuchKey`, so a gone original
answers `503` rather than `410`, and the sweep's walk and every erasure of the bucket fail.

The `document_blob_gc` sweep, with a bucket:

- deletes an unreferenced original's objects with its rows, and the record of who uploaded
  it only once they are gone (when the bucket refuses, the walk drops the record with the
  last object);
- keeps a row naming an object outside the configured bucket, and records it as the
  pass's failure. A pass reads a namespace from its first original, so after a bucket
  change that leaves 20,000 or more such rows first in a namespace, the rest of that
  namespace waits until the rows are fixed;
- walks the bucket, `LOOM_DOCUMENT_BLOB_GC_OBJECT_PAGES` (20) pages of 1,000 keys per
  pass from where the last pass stopped, and deletes an object no row names (one a
  re-upload replaced, once the replaced row is merged away, a write whose row never
  landed, one a failed delete kept) once it is older than
  `LOOM_DOCUMENT_BLOB_MIN_AGE_SECONDS`. One walk takes one pass per 20,000 keys (at the
  hourly default, a day per 480,000 objects).

The bucket and prefix are this deployment's alone: two deployments sharing one prefix
delete each other's originals. Erasure does not wait for the walk: it deletes the scope's
objects before their rows, and a user's erasure keeps another user's write of the same
bytes, which that user's upload record locates
([retention and erasure](./memory/retention-and-erasure.md)).

Switch to `s3` only when every replica runs a build that reads the row's location: an
older build reads the empty `data` column and answers the download `410 BLOB_GONE`. For
the same reason, do not roll back past this build while rows name objects: an older
build's erasure deletes those rows and cannot reach their objects, and its sweep never
walks the bucket. Keep the bucket and prefix fixed while any row names an object under
them; an erasure that finds a row naming an object elsewhere fails rather than leave the
bytes. The bucket needs its own backup, and a versioned bucket keeps erased originals until
a lifecycle rule expires their noncurrent versions ([backup and recovery](../operations/backup-and-recovery.md)).

## Getting files in: the ingest CLI

For a one-off push of a local file, an `s3://` object or an `https://` page,
`dev/loom_ingest.py` uploads the bytes as they are and ingests them
([ingesting files](#ingesting-files)), so the server's extractor parses them and the CLI
parses nothing. A folder registered as a [document source](#document-sources) is pulled
by the server instead.

```bash
make ingest FILE=docs/runbook.md TAGS=ops,runbooks      # wraps dev/loom_ingest.py
python dev/loom_ingest.py --namespace project-x --title "Q3 spec" spec.pdf
python dev/loom_ingest.py --source-uri 'github://acme/spec.md' spec.md
python dev/loom_ingest.py --no-wait --allow-partial scans.pdf   # print the job id and return
python dev/loom_ingest.py s3://acme-docs/runbooks/      # every object under the prefix
python dev/loom_ingest.py https://example.com/page.html --dry-run
```

| Source                                     | Handling                                                                                                             |
| ------------------------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| A local path                               | Uploaded under its file name, which names the format.                                                                |
| `s3://bucket/key` or `s3://bucket/prefix/` | One object, or one ingest per object under the prefix (boto3 credential chain, the `ingest` extra).                  |
| `https://…`                                | Fetched with a 30 s timeout and a 10 MB cap; a path with no extension names the format by the response's media type. |

It reads the token from `--token`, `LOOM_API_KEY`, `~/.loom/config.json` or `~/.loom/token`, the
server from `--base-url` or `LOOM_BASE_URL`, and defaults `--namespace` to the token's first
namespace, `--title` to the file name less its extension and `--source-uri` to `file://<absolute path>`.
Each ingest publishes the source's next revision. The CLI waits for each job (`--timeout`,
600 seconds) and prints its revision, chunks, format and warnings, or its `error_code`
when it failed; `--no-wait` prints the job's id instead. `--format` names a format the file
name does not, `--allow-partial` publishes an extraction that lost part of the file, and
`--dry-run` prints what it would upload. A format no configured extractor serves fails
`format_unavailable`. `loom demo` ingests `AGENTS.md` and asks a question of it, which is
the shortest check that the knowledge plane works on a fresh stack.

## Example

Store a runbook, find a passage and read its section (Python SDK, stock stack):

```python
from loom import Agent

async with Agent("dev", "local", "docs-bot", base_url="http://localhost:7777") as agent:
    await agent.knowledge.add(
        open("runbook.md").read(),
        source_uri="file:///srv/runbook.md",
        title="Ops runbook",
        tags=["ops"],
    )
    hits = await agent.knowledge.search("how do I roll back a deploy", top_k=3)
    for h in hits:
        print(h.source_uri, h.section, round(h.similarity, 3))
    outline = await agent.knowledge.outline("file:///srv/runbook.md")
```

The same search over HTTP:

```bash
curl -s localhost:7777/v1/knowledge.search -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'content-type: application/json' \
  -d '{"org":"dev","namespace":"local","query":"roll back a deploy","namespace_scope":"this","narrow_spans":true}'
```

## Knowledge gaps

A knowledge gap is a question several users keep asking in a namespace that no memory or
document answers. `knowledge.gaps.list` (admin) lists them, most askers first, and the
dashboard's Library shows them to the namespace's admins as **Unanswered questions**.

Needs `LOOM_KNOWLEDGE_GAPS_ENABLED=true` and capture on for the namespace: its
`capture_generation_io` set to true, or `LOOM_LANGFUSE_CAPTURE_IO_LEVEL` set to `query` or
`all` for a namespace that has not chosen
([recording misses](../architecture/knowledge-gaps.md#recording-misses)).

A search counts as a miss when the op the caller invoked found nothing to use: a
`memory.search` that abstained or answered at high retrieval risk, a `knowledge.search`
with no close or exact-key hit, or a `loom_search` whose memory section missed as
`memory.search` does, or had every hit fall below its precision floor, and whose other
sections came back empty. A memory or `loom_search` miss counts only when the search read
the namespace-wide rows, with no filter that narrows it to part of the namespace, from a
token that reads the whole namespace
([knowledge gaps](../architecture/knowledge-gaps.md#recording-misses)). A later page or a
degraded answer is not a miss. The asker is the person the token stands for (its end user,
else the person who created it), never a body field, and each miss is kept 16 days; a pass
groups the last 7. Once a day the `knowledge_gaps` worker groups a namespace's misses by
their normalised text, drops every query fewer than `LOOM_KNOWLEDGE_GAPS_MIN_ASKERS`
askers asked in that form, and merges the alike ones.

With auth on, a `knowledge.search` or `loom_search` over a namespace with an active source
whose access follows the store's permissions records no miss, so gaps there form from
`memory.search`.

```bash
curl -s localhost:7777/v1/knowledge.gaps.list -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'content-type: application/json' -d '{"org":"dev","namespace":"local"}'
```

How misses are recorded and grouped, their erasure and their rolling-upgrade notes are in
[knowledge gaps](../architecture/knowledge-gaps.md).

## Knowledge reports

An agent or client that finds a memory claim or a document wrong or outdated, or finds
knowledge missing, files a report with `knowledge.reports.submit`. A report never edits
its target. The namespace's admins read the queue with `knowledge.reports.list`, open a
report with `knowledge.reports.get`, and take, resolve with the revision that fixed the
target, or dismiss it with `knowledge.reports.update`. A report with no target, about
missing knowledge, is resolved by naming the memory or document that now holds it
(`resolution_kind`, `resolution_key` and, for a memory row, `resolution_agent`), and the
server stores the revision it read there. A reporter lists the reports they
filed with the same `knowledge.reports.list`, which serves anyone below admin their own
reports alone, and adds evidence to their own report with `knowledge.reports.evidence`.

`knowledge.reports.list` with `group_by: ["target"]` answers the revisions the reports
are about in place of the reports: one row for each revision of a memory row or a
document copy, with how many reports, distinct reporters and distinct runs name it and
when it was last reported, the one reported last first. The filters of the list apply,
and `target_version` beside `target_key` keeps the reports about one revision
([reading reports](../architecture/knowledge-reports.md#reading-reports)).

A report with no target can also name the search that found nothing usable, in `search`:
the `X-Request-Id` of the search's response, its op, the verdict the answer carried
(`abstain_code`, `term_leg`, `retrieval_risk`, `degraded`) and up to 20 of the hits it
served. It holds no query. The server stores it as the caller's account and confirms
none of it: `knowledge.reports.get` serves it with `client_reported: true`, and marks a
hit `recorded` when the read record held it under that request id as the report was
filed. The reporter reads every hit they sent; an admin reads the hits the report's
namespace itself holds
([the search a report names](../architecture/knowledge-reports.md#the-search-a-report-names)).

Deleting a report's target deletes no report: the target then reads as gone, the reporter
still reads their own words, and a maintainer's reason is shown to nobody while the target
cannot be read.

A person reports a problem from the dashboard with **Report a problem…**: in a memory's
**More** menu, in a document's preview in the Library, on each hit of the Library's
**Find a passage**, on each memory and
document row of a run's [read list](runs.md#what-a-run-read), and on each definition of a
name that differs on the Review queue's Definitions tab. The dialog asks whether the
item is incorrect or out of date, what is wrong and, optionally, what it should say. It
files the report in the namespace that holds the item, about the revision on screen, and
changes nothing else. It then says whether the report was filed, was already filed and is
taken or waits for evidence, or was not filed because a report in the same words is
closed, and links to the report. It takes the writer role on the namespace that holds the
item ([how the dashboard files a report](../architecture/knowledge-reports.md#dashboard)).

A search on the dashboard's Recall page that abstained or found nothing offers **Report
missing knowledge…**, which files a report with no target that names the search, and an
answered search of the Library's **Find a passage** offers it too.

In the dashboard, the Review queue's [Reports tab](dashboard.md#the-review-queue) opens a
report with the acts its state allows. An admin takes or releases it, asks its reporter
for evidence, dismisses or reopens it, each of the three with a reason, and links a
related report by its id; a link is added to the report's links and merges nothing. The
person who filed a report adds a run's id as evidence while the report is open, taken or
waiting for evidence; on a report that waits for it, that
sends the report back to the admin who took it, or to the queue. An admin resolves a
report from the same dialog: for a report about a memory or a document the dashboard
reads the item and sends the revision readers are served now, and for a report with no
target it takes the memory or document that now holds the knowledge.

```bash
curl -s localhost:7777/v1/knowledge.reports.submit -H "Authorization: Bearer $LOOM_API_KEY" \
  -H 'content-type: application/json' \
  -d '{"org":"dev","namespace":"local","agent":"cli","kind":"outdated","target_kind":"memory","target_key":"pricing/plan","problem":"The plan price changed."}'
```

The reporter, the read checks, the states and their erasure are in
[knowledge reports](../architecture/knowledge-reports.md). A host that investigates
reports, facts or documents records the investigation as a
[correction](../architecture/corrections.md) with `knowledge.corrections.open`.

## Settings

| Setting                                                                                                                                                                            | Effect                                                                                                                                                                                                                                                                                |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOOM_KNOWLEDGE_CHUNK_SIZE`, `…_CHUNK_STRIDE`                                                                                                                                      | How documents are split ([Knowledge → Chunking](../reference/configuration.md#chunking)). `loom rechunk --org O --namespace N --apply` re-chunks existing documents after a change.                                                                                                   |
| `LOOM_MEMORY_SEARCH_FANOUT_KINDS`                                                                                                                                                  | Which namespace kinds an `all_mine` search spans ([MemorySearch](../reference/configuration.md#memorysearch)).                                                                                                                                                                        |
| `LOOM_MEMORY_SEARCH_FANOUT_MAX_NAMESPACES`                                                                                                                                         | How many of the caller's namespaces an `all_mine` search reads besides the addressed one ([MemorySearch](../reference/configuration.md#memorysearch)).                                                                                                                                |
| `LOOM_KNOWLEDGE_NOISE_FILTER`                                                                                                                                                      | Whether [noise sections](#searching) rank below the hits close to the query and stay out of `context.pack` and `memory.stack` ([Knowledge](../reference/configuration.md#knowledge)).                                                                                                 |
| `LOOM_MCP_LOOM_SEARCH_KNOWLEDGE_MIN_SIMILARITY`                                                                                                                                    | The floor for knowledge hits in `loom_search` ([Mcp](../reference/configuration.md#mcp)).                                                                                                                                                                                             |
| `LOOM_MEMORY_ASK_KNOWLEDGE_TOP_K`, `LOOM_MEMORY_ASK_SYNTHESIZE_ROUTE_MAX_DOCS`                                                                                                     | Whether and how `memory.ask` reads knowledge ([MemoryAsk](../reference/configuration.md#memoryask)).                                                                                                                                                                                  |
| `LOOM_KNOWLEDGE_SOURCES_MAX_PER_NAMESPACE`, `LOOM_KNOWLEDGE_SOURCE_PROBE_TIMEOUT_S`                                                                                                | How many document sources one repository namespace may register, and how long a source's probe may take ([Knowledge](../reference/configuration.md#knowledge)).                                                                                                                       |
| `LOOM_KNOWLEDGE_SOURCE_SYNC_ENABLED`, `…_INTERVAL_SECONDS`, `…_IDLE_INTERVAL_SECONDS`, `…_MAX_PASS_SECONDS`, `…_DOCUMENTS_PER_PASS`, `…_FULL_INTERVAL_SECONDS`, `…_MAX_FILE_BYTES` | Whether and how often the sync worker pulls sources, how long it sleeps when there are none, how long one pass may run, how many documents a pass handles, how often a source is listed whole and the largest file it ingests ([Knowledge](../reference/configuration.md#knowledge)). |
| `LOOM_KNOWLEDGE_GAPS_*`                                                                                                                                                            | Knowledge gaps: whether misses are recorded, the asker threshold and the daily grouping ([Knowledge](../reference/configuration.md#knowledge)).                                                                                                                                       |
| `LOOM_RETENTION_CHUNKS_DAYS`, `LOOM_RETENTION_DOCUMENTS_DAYS`                                                                                                                      | Opt-in table TTLs; 0 keeps rows forever ([Retention](../reference/configuration.md#retention)).                                                                                                                                                                                       |
| `LOOM_KNOWLEDGE_RETIRED_VERSION_PURGE_SECONDS`, `LOOM_KNOWLEDGE_RETIRED_PURGE_BEHIND_INTERVAL_SECONDS`                                                                             | How long a replaced version of a document of class `imported` is kept, and how soon the next purge pass follows one that stopped at a bound ([above](#how-long-a-replaced-version-is-kept)).                                                                                          |

## Limits

- **Embedding happens on the write.** `knowledge.add` embeds every chunk before it
  returns, in one batched provider call, so a large document costs one embed call per
  chunk and a slow provider makes the add slow.
- **Search reads only the live embedding model's vectors.** After changing
  `LOOM_EMBEDDING_MODEL`, documents are invisible to vector search until re-embedded
  (`loom rechunk --apply` re-chunks and re-embeds them).
- **A namespace with no chunk has no lexical leg**; its results are vector-only. The
  leg appears at the first search after the first upload. The statistics it ranks with
  (a namespace's chunk count and mean chunk length, and each term's document frequency)
  are cached in each server process for `LOOM_KNOWLEDGE_BM25_CORPUS_TTL_S` seconds, so
  while a namespace is changing each of those numbers can be that old
  ([lexical statistics](../architecture/clickhouse.md#text-indexes-and-lexical-search)).
- **Search time grows with the namespace.** The vector leg scans every live chunk of the
  namespaces a search reads. The lexical leg reads the stored counts of the query's
  words in a namespace whose postings are complete, one row for each chunk that holds
  one of them, so a word most chunks hold costs the most; in any other namespace it
  splits the context and text of every live chunk into words. Neither ranking reads a
  vector or a stored text: both are read at the keys of the page's rows
  ([rank, then read rows](../architecture/clickhouse.md#rank-then-read-rows)).
  A search inside the sources named by `uri_prefix` scans only their chunks in the
  vector leg. In a synthetic run on an 8-core host, one namespace of 300,000 chunks did
  not sustain lexical or hybrid search at one search a second
  ([documents at scale](../benchmarks/results.md#documents-at-scale)). The run names two
  causes beside the size. The lexical statement it measured read the text and the full
  vector of every chunk a query word matched, which the ranking does not read. Under
  load its searches were refused by the session-protection check each one runs, not by
  the vector statement.
- **A write at a `source_uri` replaces the document there.** An `add`, an `upsert` and
  each `bulk_add` entry retire the earlier version's text under both storage
  authorities. `replace: true` on `bulk_add` also skips an entry its live document
  already matches ([reload a corpus](#reloading-a-corpus)). A batch names each
  `source_uri` at most once; one that repeats a source is refused (422) with nothing
  written.
- **Search serves one version of a document.** A write stores the new version's chunks
  before it retires the earlier version's, so both are stored as live for a moment.
  Under the ClickHouse authority a search serves, for each `source_uri`, the newest
  version among the passages it ranked: the older one until the new passages rank, the
  newer one after, never both. A lexical search whose ranking ran before the new
  version's postings were stored and whose row read ran after the earlier version was
  retired returns no passage of that document. A search
  [ordered by date](#ordering-by-date) serves the live version dated latest. Under the
  Postgres authority it serves the document's current version: a version still being retired, a deleted document whose delete is
  not published yet and a write not committed are left out, and a document written
  before its namespace had heads serves every version ClickHouse holds, one hit per
  chunk. `knowledge.search` counts the passages it left out in `stale_dropped` under
  either authority
  ([knowledge search](../architecture/storage-authority.md#knowledge-search)).
- **A line range holds at most 2,000 lines.** Read a longer text in ranges, or whole
  without `lines` ([reading lines](#reading-lines)).
- **A grep call returns at most 1,000 lines.** It reads at most 64 MiB of text a
  statement and 512 MiB a call, starts reading no more documents after about 2 seconds
  and returns a matching line of at most 500 characters; a pattern holds at most 500
  characters and a call takes at most 8 prefixes ([grepping lines](#grepping-lines)).
- **The citation check reads the live document only.** A quote of a revision that is no
  longer live, of a document over 512 KiB or of a connected source's passage answers
  `unchecked`, and `found` does not say the passage supports a claim
  ([checking a quote](#checking-a-quote)).
- **Knowledge is not belief-revised.** Two documents can contradict each other; Loom
  flags identical content, not conflicting content. Claims that must be judged against
  each other belong in memory.

## Related

- [Unified search](./unified-search.md) — `loom_search`, which includes the knowledge
  section.
- [Search and ask](./memory/search-and-ask.md) — how `memory.ask` cites documents.
- [Retention and erasure](./memory/retention-and-erasure.md) — what erasure removes.
- [Stewardship](./memory/history-and-provenance.md#stewardship) — who answers for a
  document, and a person's review of the text `knowledge.get` returned.
- [The dashboard](./dashboard.md#the-library) — the Library page lists the documents of
  one place or of every place the person reads (`knowledge.list` with `namespaces`),
  uploads and downloads them, and finds a passage inside them, cited by revision and
  place.
- [Plans and handoffs with Loom](./plans-and-handoffs.md) — where work in progress
  goes instead of a document.
- [Memory architecture](../architecture/memory-architecture.md) — the chunk and
  document tables from the inside.
