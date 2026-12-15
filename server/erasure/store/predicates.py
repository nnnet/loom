"""The scope predicates the erasure steps and the residue census share.

A step and the census count of the same table read one predicate here, so the
census can never count rows the step's scope did not reach. The user scope
reaches tables without a user_id column through the subject's memory keys,
tombstoned rows included: the memory step runs first and these must follow it,
not escape it.

A predicate that holds a subquery is for reads only: ClickHouse refuses a mutation
with a subquery on a replicated table. Its step reads the subquery
(`scope_reads`) and mutates by the bound form beside it.
"""

from __future__ import annotations

from collections.abc import Iterable

from server.core.principals import USER
from server.erasure.domain.scopes import ERASED
from server.memory.domain.curator import REPORT_SOURCE_PREFIX
from server.memory.domain.definitions import CURATOR_DRAFT_KIND
from server.memory.domain.trust import HUMAN_PREFIX, PROCESS_PREFIX, fold_principal
from server.tasks.domain.questions import QUESTION_KIND
from server.tasks.domain.reminders import REMINDER_KIND

NS_EQ = "namespace = {ns:String}"
NS_IN = "namespace IN {ns:Array(String)}"


def session_pred(column: str) -> str:
    """One session's rows of a table that keys the session by `column`
    (`scopes.SESSION_TABLES`)."""
    return f"{NS_EQ} AND {column} = {{sid:String}}"


ORG_NS = "org = {org:String} AND namespace = {ns:String}"
# Every row a user wrote in the org, whatever the namespace (the knowledge plane).
ORG_UID = "org = {org:String} AND user_id = {uid:String}"


# A user's memory keys, namespace-qualified. The extractor mints generic keys
# — `user_employer`, `user_city` — so the same key names different users'
# facts in different namespaces; matching on `memory_key` alone would erase
# another tenant's link rows in every namespace that shares the key. Every
# link table carries the namespace, so the pair is the identity.
USER_KEYS_SUBQ = (
    "(SELECT namespace, memory_key FROM loom.memory "
    "WHERE org = {org:String} AND user_id = {uid:String})"
)
USER_PARENT_KEYS = f"(namespace, memory_key) IN {USER_KEYS_SUBQ}"
PARENT_KEYS_IN = "(namespace, memory_key) IN {keys:Array(Tuple(String, String))}"
# loom.memory_chunks names its parent `parent_memory_key`; same pair, same
# reason. A chunk carries its writer's `user_id`, which reaches the chunks no
# parent key names (a conversation's transcript chunks). Users of one namespace
# share extractor keys, so the pair reaches only the chunks stamped with no user
# ('-'): a legacy chunk of the user's memory can carry '-', and the write path
# retires those as the writer's own too (`set_chunks._key_chunks`). Another
# user's chunks of the key stay.
USER_CHUNKS = (
    "(user_id = {uid:String} OR (user_id = '-' AND "
    f"(namespace, parent_memory_key) IN {USER_KEYS_SUBQ}))"
)
CHUNK_KEYS_IN = (
    "(user_id = {uid:String} OR (user_id = '-' AND "
    "(namespace, parent_memory_key) IN {keys:Array(Tuple(String, String))}))"
)
USER_RECORDS_SUBQ = (
    "(SELECT record_id FROM loom.memory_records "
    "WHERE org = {org:String} AND user_id = {uid:String})"
)
USER_RECORD_IDS = f"record_id IN {USER_RECORDS_SUBQ}"
RECORD_IDS_IN = "record_id IN {ids:Array(UUID)}"
# memory_record_conflicts has no record_id: it pairs a prior and an incoming
# record. A conflict belongs to the user when either side
# does. The table has no `record_id` column to filter on.
USER_CONFLICT_RECORD_IDS = (
    f"(prior_record_id IN {USER_RECORDS_SUBQ} OR incoming_record_id IN {USER_RECORDS_SUBQ})"
)
CONFLICT_RECORD_IDS_IN = (
    "(prior_record_id IN {ids:Array(UUID)} OR incoming_record_id IN {ids:Array(UUID)})"
)


# The user scope reaches the derived tables that carry no user_id
# column through a parent-key predicate, as for the graph links. A cached
# answer or a precedent quotes the memories of its window; `window_keys`
# names them. The subject's keys are read from loom.memory with
# tombstoned rows included — memory.tombstone runs first and these steps
# must follow it, not escape it. The match is by key within the org, not by
# (namespace, key): an ask under `all_mine` renders memories from several
# namespaces into one row whose `namespace` is the request's, and deleting a
# cached answer or a precedent that shares a key spelling with the subject's
# costs one provider call, never a row of anyone's memory — the key-only match
# refused for link rows is the safe direction here.
# ---------------------------------------------------------------------------
USER_KEY_LIST = (
    "(SELECT groupUniqArray(memory_key) FROM loom.memory "
    "WHERE org = {org:String} AND user_id = {uid:String})"
)
# A summary built from the user's rows, under any identity: tagged `src:<key>` with a key
# the user wrote in the summary's own namespace (a copy into another namespace keeps the
# tags and is not the user's there), on each version. `hasAny(tags, src)` is there for
# the skip index; the pairs decide. `USER_SUMMARIES` is the read form.
CONSOLIDATED_IN = (
    "has(tags, 'consolidated') AND hasAny(tags, {src:Array(String)}) "
    "AND hasAny(arrayMap(t -> (namespace, t), tags), {pairs:Array(Tuple(String, String))})"
)
_USER_SRC_PAIRS = (
    "(SELECT groupUniqArray((toString(namespace), concat('src:', memory_key))) "
    "FROM loom.memory WHERE org = {org:String} AND user_id = {uid:String})"
)
USER_SUMMARIES = (
    "has(tags, 'consolidated') AND "
    f"hasAny(arrayMap(t -> (toString(namespace), t), tags), {_USER_SRC_PAIRS})"
)
# The summaries built from the user's memories, from the current rows and the history: a
# summary rebuilt without the user keeps under its key what its old text gave it, and
# only the history names it, whether or not `loom.memory` has merged its old version away.
_SUMMARY_COLUMNS = "namespace, agent, user_id, session_id, memory_key, memory_id, tags"
SUMMARY_ROWS_FROM = (
    f"FROM (SELECT {_SUMMARY_COLUMNS} FROM loom.memory FINAL WHERE org = {{org:String}} "
    f"UNION ALL SELECT {_SUMMARY_COLUMNS} FROM loom.memory_versions "
    f"WHERE org = {{org:String}}) WHERE {USER_SUMMARIES}"
)
# A cached answer or a precedent that quoted such a summary quoted the user; the cache
# steps run while the history still names a rebuilt one.
USER_SUMMARY_KEY_LIST = f"(SELECT groupUniqArray(memory_key) {SUMMARY_ROWS_FROM})"
USER_QUOTED_KEY_LIST = f"arrayConcat({USER_KEY_LIST}, {USER_SUMMARY_KEY_LIST})"
# What was derived from a summary is the user's too: chunks and entity vectors by its
# agent, user and key (neither carries the memory's session), row links by (namespace,
# id), key links by (namespace, key) through `PARENT_KEYS_IN`.
_USER_SUMMARY_KEYS_SUBQ = f"(SELECT toString(namespace), memory_key {SUMMARY_ROWS_FROM})"
_USER_SUMMARY_IDENTITIES = (
    f"(SELECT toString(namespace), agent, user_id, memory_key {SUMMARY_ROWS_FROM})"
)
_IDENTITIES = "{rows:Array(Tuple(String, String, String, String))}"
# a legacy '-' chunk at a summary's key is the summary's too, as for the user's own keys
USER_SUMMARY_CHUNKS = (
    "(namespace, agent, user_id, parent_memory_key) IN "
    f"(SELECT toString(namespace), agent, arrayJoin([user_id, '-']), memory_key "
    f"{SUMMARY_ROWS_FROM})"
)
SUMMARY_CHUNKS_IN = f"(namespace, agent, user_id, parent_memory_key) IN {_IDENTITIES}"
USER_SUMMARY_VECTORS = f"(namespace, agent, user_id, memory_key) IN {_USER_SUMMARY_IDENTITIES}"
SUMMARY_VECTORS_IN = f"(namespace, agent, user_id, memory_key) IN {_IDENTITIES}"
USER_SUMMARY_IDS = (
    f"(namespace, memory_id) IN (SELECT toString(namespace), memory_id {SUMMARY_ROWS_FROM})"
)
SUMMARY_IDS_IN = "(namespace, memory_id) IN {ids:Array(Tuple(String, UUID))}"
USER_GRAPH_KEYS = (
    f"((namespace, memory_key) IN {USER_KEYS_SUBQ} "
    f"OR (namespace, memory_key) IN {_USER_SUMMARY_KEYS_SUBQ})"
)
USER_WINDOW_KEYS = f"hasAny(window_keys, {USER_QUOTED_KEY_LIST})"
USER_PRECEDENT_KEYS = f"hasAny(arrayConcat(window_keys, cited_keys), {USER_QUOTED_KEY_LIST})"
WINDOW_KEYS_IN = "hasAny(window_keys, {keys:Array(String)})"
PRECEDENT_KEYS_IN = "hasAny(arrayConcat(window_keys, cited_keys), {keys:Array(String)})"
# A cached code.ask answer names the memory it quoted (`memory_namespace`, `memory_keys`);
# MEMORY_NS_EQ contains NS_EQ, so a namespace list rewrites it to `IN` the same way.
MEMORY_NS_EQ = "memory_namespace = {ns:String}"
# A cached code.ask answer belongs to an erased namespace when it was asked in it (its
# text quotes that repository's code) or when it quoted that namespace's memories.
ANSWER_NS_EQ = f"({NS_EQ} OR {MEMORY_NS_EQ})"
# A copy rule belongs to an erased namespace when it is stored in it or reads from it: a
# rule left behind would name a source that is gone. FROM_NS_EQ contains NS_EQ, so a
# namespace list rewrites it to `IN` the same way.
FROM_NS_EQ = "from_namespace = {ns:String}"
COPY_RULE_NS_EQ = f"({NS_EQ} OR {FROM_NS_EQ})"
# A lineage edge of a mined decision holds document text: its quotes, check flags and
# section (loom.decision_sources).
EDGE_TEXT = "(quotes != '[]' OR check_flags != '[]' OR section != '')"
# An edge belongs to an erased namespace when its decision is there, or when it holds text
# of the namespace's documents. EDGE_NS_EQ contains NS_EQ, so a namespace list rewrites it
# to `IN` the same way.
EDGE_NS_EQ = f"({NS_EQ} OR (doc_namespace = {{ns:String}} AND {EDGE_TEXT}))"
USER_DOCS_SUBQ = (
    "(SELECT namespace, source_uri FROM loom.documents "
    "WHERE org = {org:String} AND user_id = {uid:String})"
)
# An edge holds a user's words when it quotes a document the user wrote. `doc_user_id`
# finds it after the documents step deleted the user's documents; USER_DOCS_SUBQ reads
# every version (no FINAL) while they exist, so a document the user wrote and another
# writer replaced, or an edge written before `doc_user_id` was known, still counts.
USER_DOC_EDGE_MATCH = (
    f"(doc_user_id = {{uid:String}} OR (doc_namespace, source_uri) IN {USER_DOCS_SUBQ})"
)
USER_DOC_EDGES = f"({EDGE_TEXT} AND {USER_DOC_EDGE_MATCH})"
USER_MEMORY_KEYS = f"hasAny(memory_keys, {USER_QUOTED_KEY_LIST})"
MEMORY_KEYS_IN = "hasAny(memory_keys, {keys:Array(String)})"
# A community row names an entity (and a label — the highest-degree member of
# its community, another entity name). The entity belongs to the user when
# every memory linking it in the co-occurrence graph is the user's (or a summary of
# theirs) and at least one is — the exclusive-ownership rule, read from the edge link
# table before the links go. A row whose LABEL is such an entity goes too: the label
# text is the residue, and the communities worker relabels on its next pass from the
# edges that remain.
USER_COMMUNITY_ENTITIES = (
    "(SELECT namespace, entity FROM ("
    "SELECT namespace, entity_a AS entity, memory_key FROM loom.entity_edge_memories FINAL "
    "WHERE org = {org:String} "
    "UNION ALL "
    "SELECT namespace, entity_b AS entity, memory_key FROM loom.entity_edge_memories FINAL "
    "WHERE org = {org:String}) "
    "GROUP BY namespace, entity "
    f"HAVING countIf({USER_GRAPH_KEYS}) > 0 AND countIf(NOT {USER_GRAPH_KEYS}) = 0)"
)
USER_COMMUNITY_ROWS = (
    f"((namespace, entity) IN {USER_COMMUNITY_ENTITIES} "
    f"OR (namespace, label) IN {USER_COMMUNITY_ENTITIES})"
)
# The entities by `cityHash64(namespace, entity)`: a stored name can outgrow a form field.
COMMUNITY_ROWS_IN = (
    "(cityHash64(namespace, entity) IN {entities:Array(UInt64)} "
    "OR cityHash64(namespace, label) IN {entities:Array(UInt64)})"
)


# The user-scope predicate of a table with a user_id column.
UID = "user_id = {uid:String}"
# The namespaces where a search row of the user is still live at its latest version: their
# spelling roll-up (`loom.memory_spelling_freq`, no user axis) may still count it.
# `memory.retire` rebuilds them after the user's search rows are deleted, and owns both such
# a row and these counts, so a census that finds one reruns that step alone.
USER_LIVE_SEARCH_NAMESPACES = (
    "namespace IN (SELECT namespace FROM loom.memory_embeddings FINAL "
    f"WHERE org = {{org:String}} AND {UID} AND tombstoned_at IS NULL)"
)
# A shared row promoted from one of the user's memories: an entry of
# `promoted_from` (`org/namespace/agent/user_id/session_id/memory_key`) whose
# fourth segment is the user.
PROMOTED_FROM_USER = "arrayExists(x -> splitByChar('/', x)[4] = {uid:String}, promoted_from)"
# A shared row promoted from a summary built from the user's memories: an entry of
# `promoted_from` that is the summary's whole source, which names the summary's identity
# and not the user. The read form of the sources a step binds
# (`scope_reads.user_summary_rows`).
PROMOTED_FROM_USER_SUMMARY = (
    "hasAny(promoted_from, (SELECT groupUniqArray(concat({org:String}, '/', "
    "toString(namespace), '/', agent, '/', user_id, '/', session_id, '/', memory_key)) "
    f"{SUMMARY_ROWS_FROM}))"
)
# A shared copy of the user: promoted from one of their memories or from a summary of them.
USER_PROMOTED = f"({PROMOTED_FROM_USER} OR {PROMOTED_FROM_USER_SUMMARY})"
# The search rows of those copies, by the copy's (namespace, key): the read form of what
# `delete_shared_embeddings_by_user` binds.
USER_SHARED_COPY_ROWS = (
    "(scope = 'shared' AND (namespace, memory_key) IN (SELECT namespace, memory_key "
    f"FROM loom.shared FINAL WHERE org = {{org:String}} AND {USER_PROMOTED}))"
)
# A version of a shared copy that a re-verify of a completed erasure counts and deletes
# from the history of shared copies: one stamped before the second the census finished in
# (`verified_at`). The census found no live row in the scope, so a copy stamped from that
# second on was promoted from a row written after the erasure.
SHARED_VERSION_BEFORE = "version < toUInt64(toUnixTimestamp({verified_at:DateTime})) * 1000000000"
# A miss the user asked, as its asker or as the end user it was filed under, under any
# of the user's spellings (`spellings`, the user id among them, lower-cased). `asker` is
# stored lower-cased; `user_id` keeps the case the token gave it, so it is lower-cased
# here in UTF-8, as the spellings are.
MISS_ASKER = (
    "(has({spellings:Array(String)}, asker) OR has({spellings:Array(String)}, lowerUTF8(user_id)))"
)
# A knowledge report the user filed, as its reporter or under their user id, under any of
# the user's spellings, compared as MISS_ASKER compares them.
REPORT_FILED = (
    "(has({spellings:Array(String)}, lowerUTF8(reporter))"
    " OR has({spellings:Array(String)}, lowerUTF8(user_id)))"
)
# A knowledge report the user maintained: took it, wrote a version (`written_by`, the person
# its token stood for, folded as the reporter is: a service account's `actor` names the
# account, not its creator) or gave its reason or the worded resolution of a report with
# no target (`reason_by`); a reference is an address, no one's words. The report stays its
# reporter's.
REPORT_TAKEN = "has({spellings:Array(String)}, lowerUTF8(assignee))"
REPORT_REASON_BY = "has({spellings:Array(String)}, lowerUTF8(reason_by))"
REPORT_WRITER = "has({spellings:Array(String)}, lowerUTF8(written_by))"
REPORT_MAINTAINED = f"({REPORT_TAKEN} OR {REPORT_REASON_BY} OR {REPORT_WRITER})"
REPORT_PERSON = f"({REPORT_FILED} OR {REPORT_MAINTAINED})"
# A correction that rests on the user: one of the persons in `people` (the opener's person
# and a report's filer, folded; the user of a memory row among its inputs, as stored) or
# the row's own user, under any of the user's spellings, compared as MISS_ASKER compares
# them.
CORRECTION_PEOPLE = (
    "(arrayExists(p -> has({spellings:Array(String)}, lowerUTF8(p)), people)"
    " OR has({spellings:Array(String)}, lowerUTF8(user_id)))"
)
# The corrections a step read and deletes whole, each by its namespace and id. A stage
# adds people to the version that stores it, so the names on one version do not say
# whether the correction rests on a user, and a mutation takes no subquery.
CORRECTION_IDS = "(namespace, correction_id) IN {pairs:Array(Tuple(String, String))}"
# A correction the user decided: cancelled, accepted or rejected. `decided_by` holds that
# person folded, as `people` holds the opener's, never an `actor`, which names a service
# account and not the person behind it. The correction stays its opener's.
CORRECTION_DECIDED = "has({spellings:Array(String)}, lowerUTF8(decided_by))"
CORRECTION_PERSON = f"({CORRECTION_PEOPLE} OR {CORRECTION_DECIDED})"


# The kinds of principal that stand for a user, as `label_actors` lists them: a person,
# an end user (`human:user:<id>`) and a service account; a pattern ClickHouse and
# Postgres both read.
PRINCIPAL_KINDS = f"^({HUMAN_PREFIX}({USER})?|{PROCESS_PREFIX})"


def names_user(column: str) -> str:
    """A principal column (`kind:subject`) naming the user under one of their spellings
    (`spellings`, lower-cased)."""
    return (
        "has({spellings:Array(String)},"
        f" lowerUTF8(replaceRegexpOne({column}, '{PRINCIPAL_KINDS}', '')))"
    )


# A document draft the user wrote (as the end user it was filed under or as its actor's
# subject), decided, or authorized (the creator of its author's token), under any of the
# user's spellings.
DRAFT_PERSON = (
    "(has({spellings:Array(String)}, lowerUTF8(user_id))"
    f" OR {names_user('actor')} OR {names_user('decided_by')}"
    " OR has({spellings:Array(String)}, lowerUTF8(token_creator)))"
)
# The columns of a document version that name a person other than its writer, each with
# the column of when it was set: who published the revision from a draft (at its text
# write), who protected the document, and who chose the hidden passages every reader is
# served. The names a user erasure blanks on documents others wrote.
PERSON_COLUMNS = {
    "published_by": "ingested_at",
    "protected_by": "protected_at",
    "hidden_visible_by": "hidden_visible_at",
}
# A document naming the user in one of `PERSON_COLUMNS`, under any of their spellings.
DOCUMENT_PERSON = "(" + " OR ".join(names_user(c) for c in PERSON_COLUMNS) + ")"
# A receipt of a read the user made: as the end user the read ran as, or as the token's
# subject, under any of the user's spellings (`spellings`, as for `MISS_ASKER`). Both
# columns keep the case the token gave them, so both are lower-cased here.
RECEIPT_READER = (
    "(has({spellings:Array(String)}, lowerUTF8(user_id))"
    " OR has({spellings:Array(String)}, lowerUTF8(actor)))"
)
# What a census counts of them: the reads stamped up to the second the erasure was
# recorded in (`mutations.recorded_at`). That second counts: `ts` holds whole seconds, and
# a read answered earlier in it came before the erasure. The saga's step deletes every one
# it finds; a user who is still reading writes more behind it, and those are not the
# erasure's to delete, so a re-verify of the completed erasure runs the step up to that
# second.
RECEIPT_READER_UP_TO = f"({RECEIPT_READER} AND ts <= {{recorded_at:DateTime}})"
# A namespace's receipts that a re-verify of its completed erasure counts and deletes:
# those stamped before the second the census finished in (`verified_at`). That second
# counts as later, as for an orphan row link: keeping one receipt is safer than deleting
# a reused namespace's.
RECEIPT_NS_BEFORE = f"({NS_EQ} AND ts < {{verified_at:DateTime}})"
# A usage label the user posted: its principal (`actor`, stamped case-folded) is one of
# `label_actors(spellings)`. An exact match, so `actor_bloom_idx` serves it.
LABEL_ACTOR = "actor IN {label_actors:Array(String)}"
# An identity decision the user revoked: its revoker, stamped case-folded as `actor` is.
DECISION_REVOKER = "revoked_by IN {label_actors:Array(String)}"
# What a census counts of the identity decisions in a user scope: those the user made or
# revoked, and any whose erased principal kept its words. A user erasure rewrites both
# principals and empties both reasons, so all of them count 0 after it.
DECISION_PERSON = (
    f"({LABEL_ACTOR} OR {DECISION_REVOKER} OR (actor = '{ERASED}' AND reason != '')"
    f" OR (revoked_by = '{ERASED}' AND revoke_reason != ''))"
)
# A code call the user made: its row is filed under the user id the request named, or
# stamped with the principal of the token that made it (`actor`, as a usage label's is).
CODE_CALLER = f"({UID} OR {LABEL_ACTOR})"
# What a census counts of them: the calls stamped up to the second the erasure was
# recorded in, as for `RECEIPT_READER_UP_TO`. The step deletes every one it finds; a user
# who keeps making code calls writes more behind it, and those must not fail the census.
CODE_CALLER_UP_TO = f"({CODE_CALLER} AND ts <= {{recorded_at:DateTime}})"
# A run's live state the user's runs wrote, up to the second the erasure was recorded in,
# as for `CODE_CALLER_UP_TO`: a person who keeps running agents writes more behind it.
RUN_STATE_CALLER_UP_TO = f"({CODE_CALLER} AND updated_at <= {{recorded_at:DateTime}})"
# The rows the user's runs recorded beside their live state (their checks), by when the
# server stored each one, up to the second the erasure was recorded in.
RUN_ROW_CALLER_UP_TO = f"({CODE_CALLER} AND recorded_at <= {{recorded_at:DateTime}})"
# The same for the intents of the user's runs, by when each key was first reported: a row
# written after the step is a new key or a key the step deleted, written again.
RUN_INTENT_CALLER_UP_TO = f"({CODE_CALLER} AND first_seen <= {{recorded_at:DateTime}})"
# The same for a code hook's events, by when the server stored each one: an event's `ts` is
# the hook's clock, and a hook posts events it judged before the erasure after it.
HOOK_CALLER_UP_TO = f"({CODE_CALLER} AND ingested_at <= {{recorded_at:DateTime}})"
# A stewardship row that names the user: as the steward (an account's subject, stored
# lower-cased, as `spellings` are bound) or as the principal that assigned or reviewed
# (`actor`, stamped as a usage label's is). No `user:` arm: an end user is never a steward.
STEWARD_OR_ACTOR = f"(has({{spellings:Array(String)}}, steward) OR {LABEL_ACTOR})"
# A reminder task whose brief names the user: `brief.accounts` lists the accounts that
# should act, stored lower-cased, as `spellings` are bound. The kind is reserved and its
# brief is never edited, so every row version of a reminder holds the one brief it was
# posted with.
REMINDER_ACCOUNTS = (
    f"(kind = '{REMINDER_KIND}' AND hasAny(JSONExtract(brief, 'accounts', 'Array(String)'), "
    "{spellings:Array(String)}))"
)
# A question task that names the user: addressed to one of their principals
# (`q_addressed_to`, computed from the brief, stamped case-folded as `label_actor` stamps
# it) or posted by their token (`from_subject`, under any case). The kind is reserved and
# its brief and poster are never edited (server.tasks.domain.questions), so every row
# version of a question matches alike.
QUESTION_PEOPLE = (
    f"(kind = '{QUESTION_KIND}' AND (has({{label_actors:Array(String)}}, q_addressed_to)"
    " OR has({spellings:Array(String)}, lowerUTF8(from_subject))))"
)
# The tasks a user erasure deletes: the reminders and the questions that name the user.
PERSON_TASKS = f"({REMINDER_ACCOUNTS} OR {QUESTION_PEOPLE})"


def label_actors(spellings: Iterable[str]) -> list[str]:
    """The principals a label the user posted carries: each of the user's spellings, as a
    person (`human:<spelling>`), as an end user (`human:user:<id>`), and as a
    service-account token under that spelling (`process:<spelling>`), such as a trusted
    caller acting for the user (`X-Loom-On-Behalf-Of` replaces only the subject, so the
    bearer's kind stays) or a `loom mint-token --subject <spelling>` token; case-folded as
    `label_actor` stamps them (`fold_principal`). Sorted: a mutation's tag hashes the
    values bound, so a rerun whose spellings came in another order finds its own pending
    mutation."""
    kinds = (HUMAN_PREFIX, f"{HUMAN_PREFIX}{USER}", PROCESS_PREFIX)
    return sorted({fold_principal(f"{kind}{s}") for kind in kinds for s in spellings})


# A projection failure's writer: its payload's identity (a bulk write's, a replay's), or
# the identity of a retired row it owes the record of.
PAYLOAD_UID = (
    "(JSONExtractString(payload, 'user_id') = {uid:String}"
    " OR arrayExists(e -> JSONExtractString(e, 'user_id') = {uid:String},"
    " JSONExtractArrayRaw(payload, 'retired')))"
)

# Candidates any supporter row in the org names.
SUPPORTED_LEARNINGS = (
    "(SELECT candidate_id FROM loom.learnings_supporters WHERE org = {org:String})"
)
# Candidates that still hold their text and lost what they rest on, counted org-wide: a
# bot rule nobody supports, and a curator's draft that answers a missing-knowledge report
# the org no longer holds. The reports are read without FINAL: any held version means
# the report exists.
ORPHAN_LEARNINGS = (
    "proposed_value != '' AND ("
    f"(source_kind = 'assistant_turn' AND candidate_id NOT IN {SUPPORTED_LEARNINGS})"
    f" OR (source_kind = '{CURATOR_DRAFT_KIND}'"
    f" AND startsWith(source_resource_id, '{REPORT_SOURCE_PREFIX}')"
    " AND (namespace, source_resource_id) NOT IN ("
    f"SELECT namespace, concat('{REPORT_SOURCE_PREFIX}', report_id)"
    " FROM loom.knowledge_reports WHERE org = {org:String})))"
)
