# Discussion contract

A meeting transcript or a chat is text to search like any document, and also a record of
who said what, and when. Loom stores that record beside the document as a **turn map**:
one row per revision of the document, holding each turn's speaker, its offsets into the
recording, its UTC time and its char range in the text. The text stays byte for byte what
the store gave: the map points into it and never rewrites it.

This page describes the contract (`server/knowledge/domain/discussion.py`), where a map
is stored (`loom.discussion_turns`), how writes keep it beside its document, and how a
read serves it. The sources that write maps are in
[document sources](document-sources.md).

## Items and turns

A discussion document has a kind:

| Kind      | Documents                                                  | Test                              |
| --------- | ---------------------------------------------------------- | --------------------------------- |
| `meeting` | a transcript: a Zoom recording's, a recognized Meet export | `ingested_format` is `transcript` |
| `chat`    | a Slack thread or channel-day                              | `source_kind` is `slack`          |

`discussion_kind(metadata)` is the one test of whether a document is a discussion; any
other document has no map and reads no `discussion` field.

A **turn** is one speaker's contiguous speech, or one chat message. It holds:

- `speaker`: the label the text shows, `''` when the store gives none, and
  `speaker_ref`, the index of the one participant whose name is the label's (`-1` for
  none or several: a name never decides between two people);
- `offset_start_ms` and `offset_end_ms`: milliseconds from the start of the turn's own
  recording file, and `recording_file`, which file (from 1). A meeting recorded in one
  file has `recording_file` 1 and `recording_files` 1; a chat and a Meet export have 0;
- `said_at`: the UTC time, a chat message's own time or the recording start plus the
  offset when the start is known;
- `char_start` and `char_end`: the turn's paragraph in the document's text, speaker label
  included, end exclusive;
- `permalink`: a chat message's link in its store.

Per revision the map also holds the item's time, its participants (name, email, store
id), the meeting's topic, the recording start and a passcode-free recording link. The
map is the one home of these fields: the document's metadata carries none of them.

How precisely a turn is placed in time is the map's `time_precision`:

| Precision | Meaning                                | Offsets       | Who writes it                                                        |
| --------- | -------------------------------------- | ------------- | -------------------------------------------------------------------- |
| `turn`    | each turn's own start and end          | start and end | a Zoom transcript (WebVTT cues)                                      |
| `marker`  | the time marker above the turn         | start only    | a recognized Meet export (`### 00:05:00` headings)                   |
| `section` | only the transcript's 5-minute section | none          | a meeting whose turns cannot be placed, and any revision with no map |

Offsets read as people say them (`offset_text`): `12:34 into the recording`,
`12:34 into the meeting` at a Meet export's markers, or `0:05 into recording 2 of 2` for
a meeting recorded in several files, each of which plays from 0:00.

### Char offsets count code points

Every char range counts Unicode code points of the document text, as Python indexes a
string: never UTF-16 units or bytes. A Meet export ends with an emoji and a chat holds
many, so a client that slices with UTF-16 indices drifts after the first one. The
dashboard slices with `codePointSlice` (`frontend/src/lib/discussion.ts`); the Python
SDK and CLI index the string directly.

### Transcript text

A Zoom transcript's text is `transcript_markdown`: sections of five minutes, each a
`# mm:ss–mm:ss: <first words>` heading, then one paragraph per run of one speaker
(`<speaker>: <texts>`, escaped when it would read as Markdown structure).
`layout_transcript` renders that text once and records where each run and cue sits in
it, so the turns of `recording_turn_map` are exactly its paragraphs. A Meet export is
stored as exported; `drive_export_turn_map` finds its paragraphs without rewriting it,
and answers no map for a text it does not recognize, which is then written with a
`section` map.

## Sources and items

A store of meetings or chats is read through the `DiscussionSource` contract:

- `list_items(since)` answers an `ItemMeta` for each item the store lists;
- `fetch(meta)` answers the item as a `DiscussionItem`: its meta, title, text, turn map
  and the document's extra metadata;
- `gone(address)` answers `True` only on positive evidence that the store deleted the
  item, `False` while the store still has it, and `None` when it cannot tell (401, 403,
  429, a 5xx or a timeout): a refusal or an outage is never evidence of a delete.

`ItemMeta` is what a listing and a per-item read say of one item before its text is
fetched:

| Fields                                                             | What they hold                                                                                                            |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| `item_id`, `address`, `item_type`                                  | the store's id, the document's address, and `meeting_transcript`, `slack_thread`, `slack_channel_day` or `other_document` |
| `item_time`, `starts_at`                                           | when the item happened (the document's source date) and a meeting instance's start                                        |
| `title`, `topic`                                                   | the document's title and the meeting's topic as the store names it, `''` for none                                         |
| `participant_emails`, `participant_slack_ids`, `participant_names` | who took part, as the store names them                                                                                    |
| `participants_known`                                               | whether the store has participant data for the item (below)                                                               |
| `meeting_id`, `channel_id`, `thread_ts`, `reactions`               | the store's own keys of the item, and a chat's first message's reactions                                                  |
| `first_line`, `item_rules_only`                                    | a chat's first 200 characters, and true for a channel-day judged by item rules alone; neither is stored                   |

`participants_known` is true when the participant fields hold the store's participant
data. A store sets it false when it has none for the credential: none readable, none
kept, or a refusal other than 401 and 429. A participants read that gets no answer (a
5xx, a timeout) raises instead, so a failed read is never taken for an item without
participants.

Who sets them: the recording source's listing (`listing_meta`) sets the item id, the
address, the title `Meeting <meeting id> <start time>`, the meeting id, and the
instance's start as `item_time` and `starts_at`; a listing names no topic and no
participant, so `participants_known` is false. A recognized Meet export's meta comes
from its own map after the fetch: its topic, its attendees' names (`participants_known`
when it names any) and its last change as `item_time`.

A `DiscussionItem`'s `metadata` holds the store's `source_*` keys and conversion keys
such as `text_sha256`, and never a link, a topic, message text or a participant id. A
recording link, the topic and the participants live in the turn map alone.

## Storage

`loom.discussion_turns` (migration `247_discussion_turns.sql`) is a
`ReplacingMergeTree(version)` ordered by `(org, namespace, source_uri, revision)`: one
row per revision, its turns as parallel arrays in turn order (`turn_speaker`,
`turn_start_ms`, `turn_char_start`, ...). A read names the revision it serves, so a page
of turns always describes the text served beside it. Rows run to tens of kilobytes for an
hour's meeting, so the table keeps granules of 16 rows: a keyed read reads one granule of
each column it takes. `speaker_keys` (below) carries a bloom index. Each row copies its
document row's identity tuple, so an upload carries its uploader's `user_id`.

`knowledge.get` reads the map once the document's row is read, beside its marks, and
with the same read-your-writes consistency as the row: a replica that has a revision's
row but not yet its map would read a revision just written as `section`. Without
`include_turns` it reads the header columns (one row of under 1 KB); with it, the turn
arrays too (about 40 KB for a 600-turn hour). On a replicated store that consistency
costs a second Keeper round trip after the row read's, so the request is priced as the
`discussion` or `turns` shape (`OP_SHAPE_BUDGETS_P99_MS`), not by the op's 30 ms budget.

## Writes

A map is written after its document row, at the revision the row landed as, by the
write that stored the row:

- A source sync writes a meeting item only through `discussion_writes.write_item`, which
  hands the item's text, title, metadata and map to `source_sync.write_document`. The
  item's time (a meeting's start; a Meet export's last change) is the document's source
  date.
- `writes.commit_text` writes the map once the row is in, under the source's claim. A
  commit that answers `PUBLICATION_PENDING`, or a row in whose older versions were not
  retired, has its row in: the map is written from the same row before the error goes
  on.
- A write of a discussion head's own text again (a reindex, `loom rechunk`, an upsert or
  bulk add of the same text) carries the head's map to the new revision
  (`carried_maps`): the text is unchanged, so the turns sit where they did. The map is
  read as the head was, as an own write, so a head written a moment before is not
  carried without its map. A changed text, another kind or a head with no map carries
  nothing.
- `knowledge.move` writes the copy's map at its own key under both claims, and takes it
  back with the copy. An earlier move's whole copy left without its map gets it before
  the source's delete, or the source stays.

A map write that fails never fails the stored document: it is counted `deferred` on
`loom.knowledge.turn_map.writes` and logged, and the document reads `section` until it is
written again. Only a move, which takes its copy back on a failure, raises it.

## Reads

`knowledge.get` answers `discussion` for a meeting or chat document: its kind, title,
topic, item time, recording link and files, precision and participants. With
`include_turns: true` it adds a page of 200 turns and `next_turns_cursor`; the cursor is
bound to the revision, so a cursor sent after the document was written again is refused
(`CURSOR_FILTERS_CHANGED`). The read refuses `include_turns` or `turns_cursor` with
`known_as_of` or `revision` (`PAST_TIME_UNSUPPORTED`: turns are read as the document is
now), with `lines` (turn ranges count the whole text), and `turns_cursor` without
`include_turns`. A stale cursor is refused once the row is read, before the turn map, a
mirrored copy's marks or the replacers are read. A read without `include_turns` reads no
turn array.

A map read that fails fails a read with `include_turns`: an answer without turns would
read as a meeting that has none. A read without it is served without `discussion`, as a
failed marks read is served without marks, and `degraded` names `discussion_unread`.

Participant emails go to the namespace's admins only (`authz.row_reach` with the admin
role); anyone else reads `null`. The Python SDK's `knowledge.get(include_turns=True)`,
`loom docs cat --turns` and the Library's turn list read the same op.

## Hits

Every read that serves a chunk, a passage or a quote's place answers `discussion` on it
for a meeting or chat, `null` for any other document: `knowledge.search` (past-time
search too), `knowledge.synthesize`'s `cited_chunks`, `knowledge.citations.check`'s
`found` answers, `search.query`'s knowledge hits and `context.pack`'s `discussion` list
(`server/knowledge/app/discussion_hits.py`, `attach_discussion`). It holds the
document's fields as `knowledge.get` serves them without participants, and the turns
the cited text covers: the first and last, or every one up to 20 with `include_turns`
(or the sentence window's with `narrow_spans`), `turn_count`, every speaker among them
in the order they first speak (`speakers`) and where the first starts (`offset_text`).
`tests/unit/test_discussion_reach.py` walks the op registry and fails when an op serves
a chunk without the field.

A cited text is placed by where it stands in its document's text:

- A search hit by its chunk's recorded start (`char_start`, kept only with a section
  path; a chunk without one names no turn), and a narrowed hit by its sentence window.
  Its turns' ranges count code points of the hit's `content`, clipped to it.
- A synthesized answer's cited chunk by its chunk's start and end, read from the
  document's chunks. Its ranges count the document's text.
- A found quote by its place in the raw text. The check compares a canonical form
  (`compared_text`), so `discussion.raw_index` maps a place in that form back to whole
  words of the raw text, one index per document whatever the number of quotes; a text
  whose words do not fold to the compared form maps nowhere, and a quote checked in a
  text with a hidden passage left out is not placed: its answer carries the meeting's or
  chat's fields with no turn. Its ranges count the document's text.

The map is read by the revision the cited text was read as, in one keyed read of every
cited revision on the page (at most one granule of each column per revision: about 32
MB uncompressed for 50 hour-long meetings, `test_discussion_turns_read_cost.py`). The
read has the consistency of the search that found the hits: a replica behind a revision
just written serves its hit at `section` precision. `synthesize`, which reads no
document fields, reads the kind, title, link and date from the documents' rows first,
one keyed read with no text; `context.pack` takes them from the rows its passages'
marks are read from (`hit_marks.mark_passages`), so its passages read their documents
once. A map read that fails fails the request, and in a pack the knowledge section,
which the pack leaves out and notes as `knowledge_dropped`: an answer without its
speakers would misstate who said the text. A failed document read in a pack serves its
passages' code and sources as unknown and names no speaker; a failed marks or rules
read keeps the rows, so its passages still name their speakers. A search hit with no
link takes its document's recording link.

Agent text carries the turns as bracket labels after `date=` (the day the first cited
turn was said): ` speaker=` (the cited speakers, three at most), ` at=` (the UTC time the
first cited turn starts), ` offset=` (where it starts in the recording, `N/m:ss` in file
N of several) and ` link=` (the recording, a chat's first cited message, else the
document's link), each left out when unknown. Names pass through `label_part`, so a
name's own comma does not split the list. The legend explains each label in its own part
(`served_label.LEGEND_PARTS`), printed only with a line that carries the label.
`loom_search` prints the same labels after the hit's address, `date=` first, and leaves
out a `link=` that is the source link the line already prints.

## People's names and speaker keys

`normalize_name` is the one normalizer of a person's name: NFKC, case-folded, every run
of whitespace one space, the ends trimmed. Speaker refs and `name:` keys use it.

A **speaker key** names one person in one form: `email:` or `slack_id:` and the value
trimmed and lower-cased, or `name:` and the normalized name; an empty value has no key.
A map's `speaker_keys` are the distinct, sorted keys of its participants (name, email
and, in a chat, the Slack id) and of its turns' labels, so a participant match is one
bloom-served `hasAny(speaker_keys, ...)`.

## Erasure and retention

The table holds speaker names and participant emails, so the erasure census counts it:
a namespace erasure deletes its rows (`discussion_turns.delete`), and a user erasure
deletes every key holding a row of the user, whole (`discussion_turns.delete_by_user`),
both as lightweight deletes. `knowledge_retired_purge` deletes the maps of revisions an
imported document no longer serves, before their chunks: every revision below the one
its document row holds, and that one too when the row is a delete past the restore
window. It judges them on the row its own read found, so a revision written since, or
a deleted one that can still be restored, keeps its map.

## Rolling upgrade

Nothing is gated: a build that predates the table writes and reads no map, and its
documents read `section` until their item changes in the store and a sync writes it
again ([rule 301](rolling-upgrades.md)). A build that predates hit turns names
`include_turns` in `ignored_args` (the SDKs raise `NotAppliedError`) and serves no
`discussion` on hits and no turn labels.
