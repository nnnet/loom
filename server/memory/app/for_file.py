"""memory.for_file — memories that name one file, rendered for a pre-edit hook."""

from __future__ import annotations

import asyncio
import json
import logging
from collections import defaultdict
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NamedTuple

from server.code.app.common import repo_relative
from server.code.domain.anchor import local_name, names_symbol
from server.code.domain.index.repos import derived_once
from server.core import pg
from server.core.ch import get_client, statement_timeout, stops_when_cut
from server.core.datetimes import naive_utc_now, parse_iso_dt
from server.core.hashing import as_valid_unicode, hash_text
from server.core.repo_base import query_all_sliced
from server.core.request_work import note_document_section
from server.knowledge.app import covering
from server.memory.api.models_for_file import (
    MemoryForFileInput,
    MemoryForFileOutput,
    _MemoryForFileHit,
    _MemoryForFilePrintedRow,
)
from server.memory.app.code_link_reads import guidance_code_states, relocated
from server.memory.app.decision_trust import apply_trust, declared_trust_fields, trust_fields
from server.memory.app.event_ref_reads import guidance_event_flags
from server.memory.app.instruction_hide import drop_stated_rows, present_refs
from server.memory.app.read_receipts import note_selected
from server.memory.app.search import user_contradicted
from server.memory.app.serve_line import current_serve_line, drop_out_of_line, printed_scope_label
from server.memory.app.upstream import row_flags
from server.memory.app.use_guidance import guidance_source_states, procedure_status_for_row
from server.memory.domain import (
    code_change,
    fact_scope,
    fix_record,
    memory_stage,
    served_label,
    session_change,
)
from server.memory.domain.context_layout import author_label
from server.memory.domain.decision_schema import (
    CONSTRAINT_TAG,
    DECISION_TAG,
    FAILURE_TAG,
    PR_SOURCE_TAG,
    SCHEMA_NAME,
    is_decision,
    is_whole_row,
)
from server.memory.domain.fact_scope import ServeLine
from server.memory.domain.files import names_file
from server.memory.domain.memory_types import KEY_IDENTIFIED_TYPES
from server.memory.domain.request_repo import current_request_client
from server.memory.domain.trust import row_verification
from server.memory.domain.use_guidance import guidance_for_row
from server.memory.store import reads as memory_reads
from server.memory.store.sql import FILE_LISTING_VISIBLE, PROCEDURE_GUIDANCE_FIELDS
from server.observability import degradations
from server.observability.budget_shape import note_budget_shape
from server.settings import settings

if TYPE_CHECKING:
    from server.memory.store.code_links import LinkRow

log = logging.getLogger(__name__)

_VALUE_BYTES = 600
# How long the read of the caller's other namespaces may take, here and on ClickHouse; the
# coding plugins give the whole lookup one second.
# not a setting: the bound of an additive read, under the plugins' own
_OWN_ROWS_SECONDS = 0.5
# The taken-up namespaces one request reads and the rows kept of each: six capped lines
# at most on top of the block.
# not a setting: the take-up bound the context pack and the search read by
_TAKEN_UP_NAMESPACES = 3
# not a setting: with the namespace bound, what the block can grow by
_TAKEN_UP_ROWS = 2
# How long the documents part may take here and on ClickHouse: its share of the op's
# 200 ms "documents" budget, read beside the memory reads.
# not a setting: the bound of an additive read, under the op's own budget
_DOCUMENTS_SECONDS = 0.12
# How long the read of what the caller took up may take here, and then the one read of
# those namespaces here and on ClickHouse.
# not a setting: the bound of an additive read, under the plugins' own
_TAKEN_UP_SECONDS = 0.5
_LINE_CHARS = 220
# A fix record's line opens by naming this many of its definitions, in fewer characters
# than this: the cause after it keeps most of the line.
_FIX_PLACES = 2
_FIX_LEAD_CHARS = 90
# The length of a `\uXXXX` escape in the stored JSON: a cut leaves at most five of one.
_ESCAPE_CHARS = 6
# A character outside the Basic Multilingual Plane (an emoji) is two escapes.
_PAIR_ESCAPE_CHARS = 2 * _ESCAPE_CHARS
# Rough prompt-token estimate for English prose and code paths.
CHARS_PER_TOKEN = 4

# A stored file reference `f` names the requested path `p` when it is that path, a tail
# of it (a bare file name, `search/handler.py`), or an absolute path that ends in it:
# the repository's root on the writer's machine is not known. A longer relative path is
# another directory's file (`packages/web/src/index.ts` is not `src/index.ts`), and a
# requested path with no directory is the root's file, so an absolute path never names
# it. A reference with a directory is never matched by its file name alone: every
# `models.py` would bring the rows of every other one.
_FILE_MATCH = (
    "(f = {p:String} OR endsWith({p:String}, concat('/', f)) "
    "OR (startsWith(f, '/') AND position({p:String}, '/') > 0 "
    "AND endsWith(f, concat('/', {p:String}))))"
)

# A decision or constraint prints whole, so it is read up to the block's ceiling at twelve
# stored bytes a character (`whole_bytes`, an escaped surrogate pair each) and the rendered
# line decides whether it fits; every other row up to the 600 bytes its capped line shows.
# The SQL twin of `is_whole_row`, from the same constants.
_WHOLE_ROW = (
    f"(memory_type = '{SCHEMA_NAME}' OR hasAny(tags, ['{DECISION_TAG}', '{CONSTRAINT_TAG}']))"
)
_READ_BYTES = f"if({_WHOLE_ROW}, {{whole_bytes:UInt32}}, {_VALUE_BYTES})"


def _select(scope: str, columns: str = "") -> str:
    """The rows read for a file, of the namespaces `scope` names, on the line
    `fact_scope.in_line_params` binds: a row off it leaves before the LIMIT, so it takes
    no served row's place."""
    return f"""
SELECT
    memory_key, memory_type,
    if({{full_values:UInt8}}, value, substring(value, 1, {_READ_BYTES})) AS value,
    {PROCEDURE_GUIDANCE_FIELDS},
    tags, confidence, pinned, CAST(status AS String) AS status_text, agent, updated_at, actor,
    created_at,
    memory_id, user_id, session_id, version, files, conflict_with,
    source_resource_id, source_trace, source_class, requires_review,
    verified_by, verified_sha256, verified_at, content_sha256, redacted_at,
    if({{include_source_links:UInt8}}, files, []) AS source_files,
    if({{include_source_links:UInt8}}, user_id, '') AS source_user_id,
    if({{include_source_links:UInt8}}, session_id, '') AS source_session_id,
    if({{include_source_links:UInt8}}, toString(content_sha256), '') AS source_sha,
    ({{full_values:UInt8}} = 0 AND value_len > {_READ_BYTES}) AS value_truncated,
    arrayFilter(f -> {_FILE_MATCH}, files) AS matched_files{columns}
FROM loom.memory FINAL
WHERE org = {{org:String}} AND {scope}
  AND ({FILE_LISTING_VISIBLE})
  AND status IN {{statuses:Array(String)}}
  AND (length({{tags:Array(String)}}) = 0 OR hasAny(tags, {{tags:Array(String)}}))
  AND ({{whole_only:UInt8}} = 0 OR {_WHOLE_ROW})
  AND {fact_scope.in_line_sql()}
"""


_SELECT = _select("namespace = {ns:String}")
# The caller's other namespaces in one statement: the rows the caller wrote there, under
# any spelling of their principal; every row only for a call with no principal on a
# deployment with auth off, where `any_actor` says so. Otherwise no spelling reads nothing.
_OWN_SELECT = _select(
    "namespace IN {nss:Array(String)} "
    "AND ({any_actor:UInt8} = 1 OR actor IN {actors:Array(String)})",
    ", CAST(namespace AS String) AS row_namespace",
)
_ORDER_BY = f"""
ORDER BY has(tags, '{CONSTRAINT_TAG}') DESC, pinned DESC, confidence DESC, updated_at DESC
"""
_ORDER = f"{_ORDER_BY}LIMIT {{lim:UInt32}}\n"
_FILES_SQL = f"{_SELECT}  AND arrayExists(f -> {_FILE_MATCH}, files){_ORDER}"
_LINKED_SQL = f"{_SELECT}  AND memory_id IN {{linked:Array(UUID)}}{_ORDER}"
_OWN_FILES_SQL = f"{_OWN_SELECT}  AND arrayExists(f -> {_FILE_MATCH}, files){_ORDER}"
_OWN_LINKED_SQL = f"{_OWN_SELECT}  AND memory_id IN {{linked:Array(UUID)}}{_ORDER}"
# The namespaces the caller took up in one statement, each with the row bound of its own:
# every writer's rows, as a team's are read. A row tagged for a repository is that
# repository's alone, so it is read only for a request that carries its tag; a row with
# no `repo:` tag is read by its path.
_TAKEN_UP_SELECT = _select(
    "namespace IN {nss:Array(String)} "
    "AND (NOT arrayExists(t -> startsWith(t, 'repo:'), tags) "
    "OR hasAny(tags, {repo_tags:Array(String)}))",
    ", CAST(namespace AS String) AS row_namespace",
)
_TAKEN_UP_FILES_SQL = (
    f"{_TAKEN_UP_SELECT}  AND arrayExists(f -> {_FILE_MATCH}, files)"
    f"{_ORDER_BY}LIMIT {{lim:UInt32}} BY namespace\n"
)


def _whole_bytes() -> int:
    """The stored JSON a decision or constraint is read up to: the ceiling's characters,
    each as long as the longest escape of one (a surrogate pair's)."""
    return settings.memory_for_file_whole_tokens * CHARS_PER_TOKEN * _PAIR_ESCAPE_CHARS


def value_text(hit: dict[str, Any]) -> str:
    """The value as text: the stored JSON decoded (a string as written, anything else on one
    line), and a cut string value from its opening quote, its escapes undone up to the cut."""
    raw = str(hit.get("value") or "")
    if not hit.get("value_truncated"):
        try:
            value = json.loads(raw)
        except ValueError:
            return raw  # memory.set always stores JSON; any other text prints as stored
        return as_valid_unicode(
            value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
        )
    if not raw.startswith('"'):
        return raw
    # An escape the cut split (`\u00e9` cut after `\u0`) leaves the text undecodable.
    for end in range(len(raw), max(len(raw) - _ESCAPE_CHARS, 1), -1):
        try:
            text: str = json.loads(raw[:end] + '"')
        except ValueError:
            continue
        # A cut between the two escapes of a surrogate pair leaves half of one.
        text = text[:-1] if text and "\ud800" <= text[-1] <= "\udbff" else text
        # Escaped text decodes to far fewer characters than the line holds: mark the cut.
        return as_valid_unicode(text.rstrip()) + "…"
    return raw


def _one_line(text: str, limit: int) -> str:
    flat = " ".join(str(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1].rstrip() + "…"


def _author(hit: dict[str, Any]) -> str:
    """The display form of the server-stamped actor: the
    subject, without the `human:` / `process:` kind."""
    actor = str(hit.get("actor") or "")
    for prefix in ("human:", "process:"):
        if actor.startswith(prefix):
            return actor[len(prefix) :]
    return actor


def _age(ts: Any, now: datetime) -> str:
    """'3 days ago' — a relative age for a naive-UTC or aware timestamp."""
    if not isinstance(ts, datetime):
        return ""
    ref = now if ts.tzinfo is None else now.replace(tzinfo=UTC)
    secs = max(0, int((ref - ts).total_seconds()))
    for unit, size in (("day", 86400), ("hour", 3600), ("minute", 60)):
        if secs >= size:
            n = secs // size
            return f"{n} {unit}{'' if n == 1 else 's'} ago"
    return "just now"


def _elsewhere(hit: dict[str, Any], home: str) -> bool:
    """Whether the row is of another namespace than the caller's `home`."""
    ns = str(hit.get("namespace") or "")
    return bool(home and ns and ns != home)


def _is_team(hit: dict[str, Any], home: str) -> bool:
    """Whether the row is a team's: of a namespace the request named beside `home` or of
    one the caller took up, not of another of the caller's own (`own`, set by
    `_own_rows`)."""
    return _elsewhere(hit, home) and not hit.get("own")


def _is_decision(hit: dict[str, Any]) -> bool:
    return is_decision(str(hit.get("memory_type") or ""), hit.get("tags") or [])


def _is_whole(hit: dict[str, Any]) -> bool:
    """A decision or a constraint: printed whole, outside the token budget."""
    return is_whole_row(str(hit.get("memory_type") or ""), hit.get("tags") or [])


def _fix_places(hit: dict[str, Any], names: Collection[str]) -> list[tuple[str, str]]:
    """The first `_FIX_PLACES` definitions, in the file's order, that one of `names` names
    and a link of the row is at (`code_change.LOCATED`): each once, by its name in the
    file, alone and with the lines the index has it at. A link without lines is last."""
    at = sorted(
        (
            (
                int(a.get("start_line") or 0),
                int(a.get("end_line") or 0),
                local_name(str(a["qualified_name"]), str(a.get("path") or "")),
            )
            for a in hit.get("links") or []
            if a.get("state") in code_change.LOCATED
            and a.get("qualified_name")
            and any(names_symbol(n, a["qualified_name"], str(a.get("path") or "")) for n in names)
        ),
        key=lambda place: (place[0] <= 0, place),
    )
    places: dict[str, str] = {}
    for start, end, name in at:
        places.setdefault(name, f"{name} (lines {start}-{end})" if 0 < start <= end else name)
    return list(places.items())[:_FIX_PLACES]


def _fix_lead(hit: dict[str, Any], text: str) -> str:
    """What opens a fix record's capped line when the cut falls before the end of what its
    "Fixed in" clause says was changed, so that its cause does not read as a defect the
    file still has: `fixed earlier in` the clause's definitions the row's links are at
    (trunk has then shown the change, `code_links.change_shown`); that a fix is recorded,
    with its commit, and not seen when no link is at one; and only that a fix is recorded
    when the links cannot tell, because the clause was not read to its end or a link may
    be older than the change (`fix_record.respelled`). '' for any other row."""
    tags = hit.get("tags") or []
    if not fix_record.is_fix_record(hit) or fix_record.opens_fixed(text):
        return ""
    through = fix_record.through_clause(text)
    cut = bool(hit.get("value_truncated"))
    if not through and not cut:
        return ""  # a row someone tagged by hand: its text states no fix
    # The clause is all in the text read: no cut, or what follows the clause is there.
    read = bool(through) and (not cut or len(through) < len(text))
    if read and _one_line(text, _LINE_CHARS).startswith(" ".join(through.split())):
        return ""  # the line itself says where the fix was
    before = "; before the fix: "
    commit = session_change.commit_of(tags)[:12]
    recorded = f"fix recorded in commit {commit}" if commit else "fix recorded"
    if not read or fix_record.respelled(tags, through):
        return recorded + before
    places = _fix_places(hit, fix_record.waiting_names(tags, through))
    if not places:
        return f"{recorded}, not seen in the file as indexed{before}"
    plain = [name for name, _ in places]
    for named in ([lined for _, lined in places], plain):
        lead = f"fixed earlier in {' and '.join(named)}{before}"
        if len(lead) < _FIX_LEAD_CHARS:
            return lead
    said = f"fixed earlier in {' and '.join(plain)}"
    return _one_line(said, _FIX_LEAD_CHARS - len(before) - 1) + before


class _Stage(NamedTuple):
    """A row's stage (`memory_stage.row_stage`), its stage's label (`served_label.label`)
    and the one parenthetical its line prints (`printed`), each "" for none: read once per
    row (`_stage_of`), where the row is first laid out, and handed to what prints its line
    and its legend. The out-of-date label, when the row carries an event, else the day a
    user contradicted it, else its scope label is the one printed; the stage's label still
    says what the row is (the `[decision]` marker, a team line's head), since an
    out-of-date, contradicted or scoped rule or decision is still one."""

    stage: str
    label: str
    printed: str


def _stage_of(hit: dict[str, Any]) -> _Stage:
    """The row's `_Stage`. A served row holds its `verification`, which stands for its
    attestation columns."""
    stage = memory_stage.row_stage(hit)
    said_by = memory_stage.said_by_of(hit.get("tags") or ())
    unverified = _unverified_pr(hit)
    return _Stage(
        stage,
        served_label.label(stage, said_by, unverified_pr=unverified),
        served_label.line_label(
            stage,
            said_by,
            _event(hit),
            contradicted_on=str(hit.get("contradicted_by_user") or ""),
            upstream=hit.get("upstream_change"),
            scope=printed_scope_label(hit),
            unverified_pr=unverified,
        ),
    )


def _unverified_pr(hit: Mapping[str, Any]) -> bool:
    """A row read back from a merged PR description whose author the forge does not show
    as trusted: `external`, with the PR source tag. `_select` reads both columns."""
    return hit.get("source_class") == "external" and PR_SOURCE_TAG in (hit.get("tags") or ())


def _event(hit: Mapping[str, Any]) -> Mapping[str, Any]:
    """The row's event as its served hit dumps it (`EventFlag`), or {} when the row is not
    out of date."""
    return hit.get("event") or {}


def _names_writer(hit: dict[str, Any], home: str, st: _Stage) -> bool:
    """Whether the row's line names a writer the legend's clause is about: a row whose
    event names its writer (one the caller did not write, on a server with sign-in), or a
    labelled team row, whose head names its writer."""
    return bool(_event(hit).get("writer")) or (_is_team(hit, home) and bool(st.printed))


def _body(hit: dict[str, Any], st: _Stage, *, decision: bool, whole: bool = True) -> str:
    """The row's label and its served text (`served_label.text` of the decoded value) on
    one line, the text capped unless the row prints whole (`whole` lets a decision or
    constraint do so), a fix record's capped line behind its lead (`_fix_lead`); a
    decision's source follows it whole, so the citation still resolves through
    knowledge.get. The label is added after the cut, so no cut takes it."""
    mtype = str(hit.get("memory_type") or "")
    value = served_label.text(value_text(hit), st.stage, mtype, json_text=False)
    if whole and _is_whole(hit):
        text = " ".join(value.split())
    else:
        text = _one_line(_fix_lead(hit, value) + value, _LINE_CHARS)
    # Only a line break would break the one-line-per-row layout; spaces stay as cited.
    source = " ".join(str(hit.get("source_resource_id") or "").splitlines())
    if decision and source:
        text += f" — source: {source}"
    return served_label.lead(st.printed) + text


def _shown_state(hit: dict[str, Any]) -> str:
    """The code state the row's line shows: '' for a fresh link (`code_change.shown`)."""
    return code_change.shown(str(hit.get("code_state") or ""))


def _status_notes(hit: dict[str, Any], *, decision: bool) -> str:
    """`(pinned)` for a pinned row, `(source changed)` for a decision with a readable
    changed source, `(outcome: failed)` for a decision whose recorded outcome failed,
    and, for a row whose code state is not `fresh`, that state with the commit its link
    was anchored at and the day the row was first written (`first_written` of
    `code_change.lead`; a pin, a lock or a write of the text moves `updated_at`, never
    that day), then a note when its linked code changed or went, or is now at another
    name or path. A fresh link asks nothing of the reader and prints no state.
    An extracted decision nobody pinned is the normal case and carries no pin mark."""
    tags = hit.get("tags") or []
    out = " (pinned)" if hit.get("pinned") else ""
    freshness = (hit.get("use_guidance") or {}).get("freshness", {})
    if decision and freshness.get("source") == "changed":
        out += " (source changed)"
    if decision and FAILURE_TAG in tags:
        out += " (outcome: failed)"
    state, commit = str(hit.get("code_state") or ""), str(hit.get("code_changed_since") or "")
    first = hit.get("created_at")
    day = first.isoformat() if isinstance(first, datetime) else ""
    out += code_change.lead(_shown_state(hit), str(hit.get("code_rev") or ""), first_written=day)
    return out + code_change.note(state, commit, hit.get("code_moved") or [])


def _marker(hit: dict[str, Any], *, show_decision: bool) -> str:
    """` [constraint, decision]`: the row's kinds. `decision` is added only when
    `show_decision`; a team line leaves it out because its head says `Decision`."""
    kinds = [t for t in (hit.get("tags") or []) if t in (CONSTRAINT_TAG, "gotcha")]
    if show_decision:
        kinds.append("decision")
    return f" [{', '.join(kinds)}]" if kinds else ""


def _team_line(hit: dict[str, Any], now: datetime, st: _Stage, *, decision: bool) -> str:
    """`- Team rule (by alice, 3 days ago) [constraint]: … [id: key]`
    — who wrote it and when, so a wrong rule is attributable and removable;
    a newer rule that contradicts an older one says which it supersedes.
    A row that a row of the block's other section supersedes (`_tied`) names that row
    and its author, `superseded by rules/new, by bob`.
    A decision row is headed `Decision (…)`, and an undecided row `Team memory (…)`: it is
    neither a rule nor a decision, and its label says so. A row of a namespace the caller took up
    (`taken_up`) names that namespace first, `(namespace "team-pay", by alice, …)`, and
    its value is cut at the line length, a decision or constraint included: the
    request did not name the namespace, and the line's id and namespace read the row."""
    named = bool(hit.get("taken_up"))
    ns = _one_line(str(hit.get("namespace") or ""), _NAMED_KEY_CHARS)
    parts = [
        f'namespace "{ns}"' if named else "",
        f"by {_author(hit)}" if _author(hit) else "",
        _age(hit.get("updated_at"), now),
    ]
    who = ", ".join(p for p in parts if p)
    if hit.get("supersedes_key"):
        author = hit.get("supersedes") or "another member"
        sup = f"supersedes {hit.get('supersedes_kind')} by {author}"
        who = f"{who}; {sup}" if who else sup
    if newer := hit.get("superseded_there"):
        sup = f"superseded by {_key_named(newer)}"
        sup += f", by {_author(newer)}" if _author(newer) else ""
        who = f"{who}; {sup}" if who else sup
    if st.label:
        kind = "Team memory"
    else:
        kind = "Decision" if decision else "Team rule"
    head = f"{kind} ({who})" if who else kind
    marks = _marker(hit, show_decision=False) + _status_notes(hit, decision=decision)
    body = _body(hit, st, decision=decision, whole=not named)
    return f"- {head}{marks}: {body} [id: {hit['memory_key']}]"


def _removal_footer(hits: list[dict[str, Any]], home: str) -> str:
    """One line, only when team rows are present: how to remove a wrong one. Its call
    names the namespace the request named beside `home`; a taken-up row is removed in the
    namespace its own line names, so the call says that for those."""
    team = [h for h in hits if _is_team(h, home)]
    if not team:
        return ""
    extra = [str(h.get("namespace") or "") for h in team if not h.get("taken_up")]
    if len(extra) == len(team):
        where = f'"{extra[0]}"'
    elif extra:
        where = f'<the namespace its line names, else "{extra[0]}">'
    else:
        where = "<the namespace its line names>"
    # A newer rule supersedes a rule or a tagged decision; decision.record corrects a typed
    # decision, and only a maintainer may call it here.
    typed = [h.get("memory_type") == SCHEMA_NAME for h in team]
    all_typed, any_typed = all(typed), any(typed)
    steps = []
    if not all_typed:
        steps.append("write a corrected rule for the file and tell its author")
    if any_typed:
        steps.append("ask a maintainer to record the corrected decision with decision.record")
    if all_typed:
        what = "decision"
    else:
        what = "rule or decision" if any(_is_decision(h) for h in team) else "rule"
    return (
        f"- A team {what} wrong or outdated? memory.delete(namespace={where}, memory_key=<id>) "
        f"removes it if you wrote it or are a maintainer; otherwise {'; or '.join(steps)}."
    )


def _header(path: str, n: int) -> str:
    """The block's first line, for the `n` rows it prints or counts on a closing line."""
    return f"Loom: {n} memor{'y' if n == 1 else 'ies'} anchored to {path} — read before editing:"


def _more_line(path: str, rest: int) -> str:
    return f'- … {rest} more; memory.for_file(path="{path}") lists them.'


# The left-out line names this many keys, each cut at _NAMED_KEY_CHARS, so the line stays
# short however many rows are left out and however long their keys are.
_NAMED_KEYS = 5
_NAMED_KEY_CHARS = 120


def _whole_left_out_line(left: list[dict[str, Any]], home: str) -> str:
    """Names the decisions and constraints left out at the ceiling, so each is one read
    away: the first few keys, then how many more."""
    keys = []
    for h in left[:_NAMED_KEYS]:
        key = _one_line(str(h["memory_key"]), _NAMED_KEY_CHARS)
        ns = _one_line(str(h.get("namespace") or ""), _NAMED_KEY_CHARS)
        keys.append(f'{key} (namespace "{ns}")' if _is_team(h, home) else key)
    rest = len(left) - len(keys)
    named = ", ".join(keys) + (f" and {rest} more" if rest else "")
    what = "decision or constraint" if len(left) == 1 else "decisions or constraints"
    return (
        f"- … {len(left)} more {what} left out to keep this block short; "
        f"memory.get on the key reads each, or loom_search: {named}."
    )


def _row_line(
    h: dict[str, Any], now: datetime, home: str, st: _Stage, *, whole: bool = True
) -> str:
    decision = _is_decision(h)
    if _is_team(h, home):
        return _team_line(h, now, st, decision=decision)
    # A labelled row prints no `[decision]` marker: its label says what it is.
    marks = _marker(h, show_decision=decision and not st.label)
    marks += _status_notes(h, decision=decision)
    # A row of the caller's that a taken-up line supersedes (`_tied`) names that row.
    if newer := h.get("superseded_there"):
        marks += f" (superseded by {_key_named(newer)})"
    # An out-of-date row the caller did not write names its writer: it is theirs to fix.
    by = author_label([writer]) if (writer := _event(h).get("writer")) else ""
    return f"- {_own_name(h, home)}{marks}{by}: {_body(h, st, decision=decision, whole=whole)}"


def _key_named(hit: dict[str, Any]) -> str:
    """A row's key as a line names it beside its own: on one line, cut like a namespace."""
    return _one_line(str(hit["memory_key"]), _NAMED_KEY_CHARS)


def _own_name(hit: dict[str, Any], home: str) -> str:
    """What a row of the caller's is called: its key, and for a row of another of the
    caller's namespaces where it is, since a key alone reads `home`."""
    key = str(hit["memory_key"])
    if not _elsewhere(hit, home):
        return key
    return f'{key} (namespace "{_one_line(str(hit["namespace"]), _NAMED_KEY_CHARS)}")'


def listing_line(hit: dict[str, Any]) -> str:
    """A row as the block prints it, its value cut at the line length even for a decision
    or constraint: for a listing over several files that keeps its own budget."""
    home = str(hit.get("namespace") or "")
    return _row_line(hit, naive_utc_now(), home, _stage_of(hit), whole=False)


class _RowMark(NamedTuple):
    """What a printed row adds to the lines after the block's header."""

    state: str  # the code state its line shows (`_shown_state`)
    label: str  # the label its line prints (`_Stage.printed`), "" for none
    names_writer: bool  # its line names its writer (`_names_writer`)


@dataclass(frozen=True)
class _Opening:
    """The lines after a block's header, for the rows printed: what was compared for the
    code states they show (`code_change.compared`), and the legend of the labels they
    carry (`served_label.legend`), with the writer clause once a labelled row names its
    writer."""

    states: frozenset[str] = frozenset()
    labels: frozenset[str] = frozenset()
    writer_shown: bool = False

    @staticmethod
    def of(marks: Collection[_RowMark]) -> _Opening:
        opening = _Opening()
        for mark in marks:
            opening = opening.with_row(mark)
        return opening

    def with_row(self, mark: _RowMark) -> _Opening:
        """The opening once the row of `mark` prints too."""
        return _Opening(
            self.states | {mark.state},
            (self.labels | {mark.label}) if mark.label else self.labels,
            self.writer_shown or (bool(mark.label) and mark.names_writer),
        )

    def lines(self) -> list[str]:
        legend = served_label.legend(self.labels, writer_shown=self.writer_shown)
        return [line for line in (code_change.compared(self.states), legend) if line]

    def chars(self) -> int:
        """The characters the lines take, each with its newline."""
        return sum(len(line) + 1 for line in self.lines())

    def growth(self, mark: _RowMark) -> int:
        """What the lines grow by when the row of `mark` prints: nothing once a row before
        it has paid for the same words."""
        return self.with_row(mark).chars() - self.chars()


def _row_id(hit: dict[str, Any]) -> tuple[str, str]:
    """What tells a row apart in a block: its namespace and memory_id. A restored
    namespace keeps the ids, so an id alone can name another namespace's copy."""
    return str(hit.get("namespace") or ""), str(hit.get("memory_id"))


def _older_ids(hit: dict[str, Any]) -> list[tuple[str, str]]:
    """`_row_id` of each older row `hit` supersedes: the rows of its own namespace."""
    ns = str(hit.get("namespace") or "")
    return [(ns, str(old)) for old in hit.get("supersedes_ids") or []]


def _tied(hits: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`hits`, where a newer row and an older row it supersedes are in the block's two
    sections (one on a taken-up line, the other among the other rows): the older carries
    the newer as `superseded_there`, the first such row. The older row's line names the
    newer, so the older row never reads as current, whatever `token_budget` leaves out.
    A pair within a section keeps the older row under the newer, and carries nothing."""
    by_id = {_row_id(h): h for h in hits}
    newer: dict[tuple[str, str], dict[str, Any]] = {}
    for new in hits:
        for old_id in _older_ids(new):
            old = by_id.get(old_id)
            if old is not None and bool(old.get("taken_up")) != bool(new.get("taken_up")):
                newer.setdefault(old_id, new)
    return [h | {"superseded_there": newer[i]} if (i := _row_id(h)) in newer else h for h in hits]


def _ceiling_hides(
    hits: list[dict[str, Any]], rows: list[str], marks: list[_RowMark], whole_chars: int
) -> bool:
    """Whether a decision or constraint left out at the ceiling supersedes older rows, with
    every other row kept: then the block has a "… more" line for those. Each one is
    charged as `render_block` charges it: its line and what the lines after the header
    grow by after the rows printed above it (`_Opening`)."""
    used = 0
    opening = _Opening()  # of the rows printed so far
    for h, row, mark in zip(hits, rows, marks, strict=True):
        if _is_whole(h):
            cost = len(row) + 1 + opening.growth(mark)
            if h.get("value_truncated") or used + cost > whole_chars:
                if h.get("supersedes_ids"):
                    return True
                continue
            used += cost
        opening = opening.with_row(mark)
    return False


def _block_text(
    path: str,
    lines: list[str],
    taken: list[str],
    left_out: int,
    whole_left: list[dict[str, Any]],
    opening: _Opening,
    footer: str,
    home: str,
) -> str:
    """The block of the rows printed (`lines`, then `taken`: the rows of the taken-up
    namespaces): its header, what was compared when a row shows a code state and the
    legend when a row carries a label (`opening`), the rows and the closing lines. The
    header counts the rows printed and those a closing line counts. A row of the caller's
    from elsewhere that is left out is on no such line, so it is not counted, and a block
    that would count no row is ''."""
    counted = len(lines) + len(taken) + left_out + len(whole_left)
    if not counted:
        return ""
    head = [_header(path, counted), *opening.lines()]
    more = [_more_line(path, left_out)] if left_out else []
    named = [_whole_left_out_line(whole_left, home)] if whole_left else []
    return "\n".join([*head, *lines, *taken, *more, *named, *([footer] if footer else [])])


def render_block(
    path: str,
    hits: list[dict[str, Any]],
    token_budget: int,
    *,
    home: str = "",
    now: datetime | None = None,
    shown: list[dict[str, Any]] | None = None,
) -> tuple[str, int, bool]:
    """Prompt-ready block. Returns (text, tokens, truncated); `shown`, when given, gets
    each hit whose row the block prints, with that row as its `line`.

    Decision and constraint rows print whole, in their place in the order, up to
    `memory_for_file_whole_tokens` between them; one that would pass it is left out and
    named on a closing line. The other rows are cut at `token_budget`. A row left out with
    the newer row that supersedes it is counted on the "… more" line. The header and the
    removal footer always print, and the "… more" line whenever a row is counted on it, so
    a budget smaller than those can be exceeded. `home` is the caller's namespace; a row
    of a namespace the request named beside it is a team row (rule or decision), rendered
    with its author and age, and the block ends with how to remove one. The rows the
    caller wrote in other namespaces of their own (`own`, the last of `hits`) each print
    on one capped line that names its namespace, in the room the rows before them left
    under `token_budget`: none of them costs a row before it its line, and one left out
    is on no "… more" line, whose call would not list it. The header counts the rows
    printed and those a closing line counts, so never a row the block leads to nowhere;
    when that is no row (only rows from elsewhere, none of which fits) the text is ''.
    When a printed row shows a code state (`_shown_state`: any but `fresh`), what was
    compared (`code_change.compared`) follows the header, and when a printed row carries a
    label, the label legend (`served_label.legend`) follows that; the row that first needs
    either, or needs more of it, pays for it from its own budget or ceiling.
    The rows of the namespaces the caller took up (`taken_up`) are laid out apart: the
    other rows keep every line, and every closing line, they have without them. Each
    prints on one capped line after the others' and before the closing lines, outside
    `token_budget` and never left out, so it is counted on the header and on no closing
    line; the removal footer is chosen over the team rows of both kinds. A row that a
    row of the other kind supersedes names it (`_tied`)."""
    if not hits:
        return "", 0, False
    now, printed = now or naive_utc_now(), [] if shown is None else shown
    hits = _tied(hits)
    others = [h for h in hits if not h.get("taken_up")]
    lines, left_out, whole_left, opening = _laid_out(path, others, token_budget, home, now, printed)
    taken = []
    for h in hits:
        if h.get("taken_up"):
            st = _stage_of(h)
            taken.append(_team_line(h, now, st, decision=_is_decision(h)))
            printed.append(h | {"line": taken[-1]})
            # Outside the budget and the sentence on what was compared, but its label is
            # explained as any other's; its head names its writer.
            opening = opening.with_row(_RowMark("", st.printed, True))
    footer = _removal_footer(hits, home)
    text = _block_text(path, lines, taken, left_out, whole_left, opening, footer, home)
    # Truncated when a row is left out: one from elsewhere is counted on no line of the text.
    return text, (len(text) + CHARS_PER_TOKEN - 1) // CHARS_PER_TOKEN, len(lines) < len(others)


def _laid_out(
    path: str,
    hits: list[dict[str, Any]],
    token_budget: int,
    home: str,
    now: datetime,
    printed: list[dict[str, Any]],
) -> tuple[list[str], int, list[dict[str, Any]], _Opening]:
    """(lines, left out, whole left, opening): the rows of `hits` that `render_block`
    prints, each added to `printed` with its line; how many its "… more" line counts; the
    decisions and constraints left out at the ceiling; and the lines after the header the
    printed rows need. The removal footer whose room is kept is the one these rows alone
    have."""
    budget_chars = token_budget * CHARS_PER_TOKEN
    whole_chars = settings.memory_for_file_whole_tokens * CHARS_PER_TOKEN
    # `first` rows are before the caller's rows from elsewhere: what is reserved and
    # charged for them is what it is without the rows after them.
    first = sum(not h.get("own") for h in hits)
    lines: list[str] = []  # the rows printed
    footer = _removal_footer(hits, home)
    # Each line after the header adds its length and the newline before it.
    used = len(_header(path, first)) + (len(footer) + 1 if footer else 0)
    stages = [_stage_of(h) for h in hits]
    rows = [_row_line(h, now, home, stages[i], whole=i < first) for i, h in enumerate(hits)]
    budgeted = [i >= first or not _is_whole(h) for i, h in enumerate(hits)]
    marks = [
        _RowMark(_shown_state(h), st.printed, _names_writer(h, home, st))
        for h, st in zip(hits, stages, strict=True)
    ]
    # No "… more" line can appear when every budgeted row fits, with the lines they need
    # after the header, and no decision or constraint left out at the ceiling takes older
    # rows with it, so then nothing is reserved for one.
    ours = list(zip(marks, rows, budgeted, strict=True))[:first]
    all_budgeted = _Opening.of([m for m, _, b in ours if b]).chars() + sum(
        len(r) + 1 for _, r, b in ours if b
    )
    fits = used + all_budgeted <= budget_chars and not _ceiling_hides(
        hits[:first], rows[:first], marks[:first], whole_chars
    )
    left_out = whole_used = 0
    whole_left: list[dict[str, Any]] = []
    hidden: set[tuple[str, str]] = set()  # `_row_id` of rows whose superseder was left out
    opening = _Opening()  # of the rows printed
    for i, (h, row) in enumerate(zip(hits, rows, strict=True)):
        # What the lines after the header grow by when this row prints.
        cost = len(row) + 1 + opening.growth(marks[i])
        if budgeted[i]:
            # Keep room for a "… more" line counting every row that may still be left out;
            # a row from elsewhere is counted on none, and keeps room for the line there is.
            most = max(left_out + first - i - 1, left_out)
            tail = 0 if (fits if i < first else not left_out) else len(_more_line(path, most)) + 1
            keep = used + cost + tail <= budget_chars
        else:
            # A value cut at the read is far longer than the ceiling: it cannot print whole.
            keep = not h.get("value_truncated") and whole_used + cost <= whole_chars
        if _row_id(h) in hidden:
            # An older row goes with its superseder, counted on the "… more" line and never
            # named as one to read.
            left_out += i < first
            hidden.update(_older_ids(h))
            continue
        if not keep:
            if budgeted[i]:
                left_out += i < first
            else:
                whole_left.append(h)
            # Without the newer row above it, the row it supersedes would read as current.
            hidden.update(_older_ids(h))
            continue
        lines.append(row)
        printed.append(h | {"line": row})  # `shown` when given: the rows the block prints
        opening = opening.with_row(marks[i])
        if budgeted[i]:
            used += cost
        else:
            whole_used += cost
    return lines, left_out, whole_left, opening


def _stamp(r: dict[str, Any]) -> float:
    ts = r.get("updated_at")
    return ts.timestamp() if isinstance(ts, datetime) else 0.0


def _newer_key(r: dict[str, Any]) -> tuple[float, str]:
    return _stamp(r), str(r.get("memory_id"))


def _supersede_order(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Contradicting rows (rules or decisions), reusing the conflict machinery: two rows
    of one namespace cross-linked by `conflict_with` are an older row and a newer one that
    contradicts it. The newer is placed above every older row it supersedes, newest first
    along a chain, and carries `supersedes_key` / `supersedes` / `supersedes_kind` (the first
    older row's key, author and kind) and `supersedes_ids` (the memory_id of every older row
    it is linked to: another writer may hold a row under the same key). No new state: both
    stay live until the older's author or a maintainer removes it, or a verdict retires it. Two
    key-identified rows (decisions, definitions) never pair: such a row's key is its identity,
    so one cross-linked to another is a second row, not a newer version. A row's peer is
    looked up in its own namespace: a restored namespace keeps the ids, so `rows` can hold
    the same pair once a namespace."""
    by_id = {(r.get("namespace"), str(r.get("memory_id"))): r for r in rows if r.get("memory_id")}
    newer_of: dict[int, list[dict[str, Any]]] = {}
    for r in rows:
        # The conflict check links rows of one type only, so a key-identified row's peers
        # are of its type too.
        if r.get("memory_type") in KEY_IDENTIFIED_TYPES:
            continue
        for cid in r.get("conflict_with") or []:
            peer = by_id.get((r.get("namespace"), str(cid)))
            if peer is None or peer is r:
                continue
            # The id breaks a tie in time, so a pair links in one direction only.
            if _newer_key(r) > _newer_key(peer):
                new, old = r, peer
            else:
                new, old = peer, r
            ids = new.setdefault("supersedes_ids", [])
            if str(old.get("memory_id")) in ids:
                continue  # the pair again, seen from its other row
            ids.append(str(old.get("memory_id")))
            newer_of.setdefault(id(old), []).append(new)
            if not new.get("supersedes_key"):
                new["supersedes_key"] = str(old.get("memory_key") or "")
                new["supersedes"] = _author(old)
                new["supersedes_kind"] = "decision" if _is_decision(old) else "rule"
    if not newer_of:
        return rows
    placed: set[int] = set()
    out: list[dict[str, Any]] = []

    def place(r: dict[str, Any]) -> None:
        # The rows newer than `r` go first, theirs before them, so a chain reads newest first.
        if id(r) in placed:
            return
        placed.add(id(r))
        for new in newer_of.get(id(r), []):
            place(new)
        out.append(r)

    for r in rows:
        place(r)
    return out


async def _rows_for(
    input: MemoryForFileInput,
    namespace: str,
    path: str,
    tags: list[str],
    linked: asyncio.Task[dict[str, list[LinkRow]] | None],
    *,
    line: ServeLine,
    whole_only: bool = False,
    full_values: bool = False,
    include_source_links: bool = False,
) -> list[dict[str, Any]]:
    """One namespace's rows on `line` naming the file or linked to code still in it
    (`linked`: memory_id -> its links here, read alongside the files match; None when that
    read failed), each stamped with its namespace, those links (`links`), their worst
    state and the commit that put it there.
    `whole_only` keeps decisions and constraints only (the rows printed whole)."""
    statuses = ["active", "conflicted"] if input.include_conflicted else ["active"]
    params = {
        "org": input.org,
        "ns": namespace,
        "p": path,
        "tags": tags,
        "statuses": statuses,
        "lim": int(input.top_k),
        "whole_bytes": _whole_bytes(),
        "whole_only": int(whole_only),
        "full_values": int(full_values),
        "include_source_links": int(include_source_links),
        **fact_scope.in_line_params(line),
    }
    ch = get_client()
    found, read = await asyncio.gather(ch.query_all(_FILES_SQL, params), linked)
    links_of = read or {}
    if include_source_links:
        # A restored copy can retain an ID without owning the original link.
        links_of = {
            mid: owned
            for mid, links in links_of.items()
            if (owned := [link for link in links if link["namespace"] == namespace])
        }
    ids = sorted(m for m, links in links_of.items() if {a["state"] for a in links} != {"missing"})
    # a hot file's links are bound a slice at a time; the best of the files match and
    # of each slice's own top `lim` are the namespace's
    if ids:
        found = found + await query_all_sliced(ch, _LINKED_SQL, params | {"linked": ids}, "linked")
    unique = {
        (
            str(r["memory_id"]),
            r["memory_key"],
            r["agent"],
            r["source_user_id"],
            r["source_session_id"],
        )
        if include_source_links
        else str(r["memory_id"]): r
        for r in found
    }
    out = []
    for r in sorted(unique.values(), key=_order_key):
        links = links_of.get(str(r.get("memory_id")), [])
        source_links = []
        if include_source_links:
            links = [
                link
                for link in links
                if link["memory_key"] == r["memory_key"]
                and link["agent"] == r["agent"]
                and link["user_id"] == r["source_user_id"]
                and link["session_id"] == r["source_session_id"]
            ]
            if links:
                source_links = _links_for_served_row(input.org, namespace, r, links)
            if not (source_links or r["matched_files"]):
                continue
        out.append(
            {
                **r,
                "namespace": namespace,
                "code_state": code_change.worst([a["state"] for a in links]),
                "code_changed_since": code_change.worst_commit(links),
                "code_rev": code_change.anchored_commit(links),
                "links": links,
                "source_links": source_links,
            }
        )
        if len(out) == int(input.top_k):
            break
    return out


def _links_for_served_row(
    org: str, namespace: str, row: dict[str, Any], links: list[LinkRow]
) -> list[LinkRow]:
    """Recheck the owned links against the memory snapshot selected by the listing."""
    from server.memory.app.code_link_reads import inputs_now

    stamp = inputs_now(
        org,
        {
            "namespace": namespace,
            "tags": row["tags"],
            "sha": row["source_sha"],
            "files": row["source_files"],
            "user_id": row["source_user_id"],
        },
    )
    return [link for link in links if link["inputs_hash"] == stamp]


def _request_trunks(input: MemoryForFileInput) -> list[str]:
    """The trunk code namespaces of the repository the request is about: those of its
    `extra_namespaces`, else that of its first `repo:` tag (a checkout's own; the tags
    after it are its other remotes). [] when it names none: a path alone is in every
    repository."""
    from server.code.app.memory_links import namespace_for_tags, trunk_namespace

    trunks = [t for ns in input.extra_namespaces if (t := trunk_namespace(input.org, ns))]
    scope_tag = [t for t in input.tags if t.startswith("repo:")][:1]
    return trunks or [t for t in [namespace_for_tags(input.org, scope_tag)] if t]


async def _documents(input: MemoryForFileInput, path: str) -> covering.HookDocuments | None:
    """The documents part of the answer (`include_documents`), read beside the memory
    reads within `_DOCUMENTS_SECONDS`; None when not asked, when the request names no
    repository, and when the read failed or ran out of time (noted). Additive: the memory
    block stands without it."""
    if not input.include_documents:
        return None
    try:
        trunks = _request_trunks(input)
        if not trunks:
            return None
        async with asyncio.timeout(_DOCUMENTS_SECONDS):
            with statement_timeout(_DOCUMENTS_SECONDS), stops_when_cut():
                return await covering.hook_documents(
                    org=input.org,
                    session_namespace=input.namespace,
                    repo=trunks[0],
                    path=path,
                    token_budget=input.document_token_budget,
                    client_host=current_request_client(),
                )
    except TimeoutError as e:
        degradations.partial("memory.for_file", "documents_dropped", e)
    except Exception as e:  # noqa: BLE001 — additive; the memory block stands
        degradations.partial("memory.for_file", "documents_dropped", e)
        log.warning("memory.for_file: documents skipped: %r", e)
    return None


async def _linked(
    input: MemoryForFileInput, path: str, nss: list[str]
) -> dict[str, list[LinkRow]] | None:
    """memory_id -> the links of the `nss` memories to code in `path`, read from the
    trunk links of the repository the call is about (`_request_trunks`). None named: no
    links. None when the read failed."""
    from server.memory.app.code_link_reads import current_links, readable_namespaces
    from server.memory.store import code_links

    try:
        trunks = _request_trunks(input)
        if not trunks:
            return {}
        links = await code_links.for_paths(
            input.org, trunks, [path], namespaces=nss, states=list(code_change.STATE_RANK)
        )
        links = await current_links(input.org, links)
        seen = await readable_namespaces(input.org, {a["code_namespace"] for a in links})
    except Exception as e:  # noqa: BLE001 — the links are additive; the files match stands
        degradations.partial("memory.for_file", "code_links_dropped", e)
        log.debug("memory.for_file: code links skipped: %s", e)
        return None
    out: dict[str, list[LinkRow]] = defaultdict(list)
    for a in links:
        if a["code_namespace"] in seen:
            out[a["memory_id"]].append(a)
    return out


async def _readable_extras(input: MemoryForFileInput) -> list[str]:
    """The extra namespaces the caller may read, deduplicated,
    the request's own namespace dropped; an unreadable one is skipped, never
    an error (the gate is `row_in_scope`, the same check the transport makes)."""
    from server.auth.authz import row_in_scope
    from server.operations.base import Role

    out: list[str] = []
    for raw in input.extra_namespaces or []:
        ns = str(raw or "").strip()
        if not ns or ns == input.namespace or ns in out:
            continue
        if await row_in_scope(input.org, ns, Role.VIEWER):
            out.append(ns)
    return out


def _order_key(r: dict[str, Any]) -> tuple[Any, ...]:
    """The SQL's ORDER BY, applied across namespaces: constraint, pinned,
    confidence, then newest."""
    conf = r.get("confidence")
    return (
        CONSTRAINT_TAG not in (r.get("tags") or []),
        not r.get("pinned"),
        -(float(conf) if conf is not None else 1.0),
        -_stamp(r),
    )


async def _merged_rows(
    input: MemoryForFileInput,
    path: str,
    *,
    line: ServeLine,
    whole_only: bool = False,
    full_values: bool = False,
    include_source_links: bool = False,
) -> tuple[list[dict[str, Any]], bool, int]:
    """(rows, links skipped, dropped): the rows on `line` of the caller's namespace, plus
    each readable extra namespace (tag filter on the caller's only), merged in
    constraint-first order, deduplicated by (namespace, memory_key), cut at top_k; whether
    the code-links read failed, so a row reached only by a link is missing; and how many
    of the selected rows the head filter dropped (`current_file_rows`). An extra
    namespace's failed read is dropped; the caller's own raises."""
    extras = await _readable_extras(input)
    linked = asyncio.ensure_future(_linked(input, path, [input.namespace, *extras]))
    try:
        tags = list(input.tags or [])
        own = await _rows_for(
            input,
            input.namespace,
            path,
            tags,
            linked,
            line=line,
            whole_only=whole_only,
            full_values=full_values,
            include_source_links=include_source_links,
        )
        skipped = linked.result() is None  # read by the own read above
        if not extras:
            current, dropped = await current_file_rows(input.org, own)
            return _supersede_order(current), skipped, dropped
        got = await asyncio.gather(
            *(
                _rows_for(
                    input,
                    ns,
                    path,
                    [],
                    linked,
                    line=line,
                    whole_only=whole_only,
                    full_values=full_values,
                    include_source_links=include_source_links,
                )
                for ns in extras
            ),
            return_exceptions=True,
        )
    finally:
        linked.cancel()  # a no-op once read; the own read's error leaves it running
    rows = list(own)
    for ns, res in zip(extras, got, strict=True):
        if isinstance(res, BaseException):
            degradations.partial("memory.for_file", "other_namespaces_dropped", res)
            log.debug("memory.for_file: extra namespace %s skipped: %s", ns, res)
            continue
        rows.extend(res)
    seen: set[tuple[str, str]] = set()
    merged: list[dict[str, Any]] = []
    for r in sorted(rows, key=_order_key):
        k = (str(r["namespace"]), str(r["memory_key"]))
        if k not in seen:
            seen.add(k)
            merged.append(r)
    current, dropped = await current_file_rows(input.org, merged[: int(input.top_k)])
    return _supersede_order(current), skipped, dropped


async def _own_rows(
    input: MemoryForFileInput, path: str, line: ServeLine
) -> tuple[list[dict[str, Any]], int] | None:
    """(rows, dropped): the rows for the file that the caller wrote in other namespaces of
    their own, marked `own`, in the block's order, and how many of the selected rows the
    head filter dropped (`current_file_rows`). Where the deployment's default scope is
    `all_mine` (`memory_search_default_namespace_scope`), they are the namespaces a search
    with no named scope reads (`server.auth.fanout`: its kinds, its cap), so a lesson
    prompt recall serves is also served for the file it is about. Only for a request that
    names its repository: those namespaces hold the rows of every repository the caller
    works in, and a path alone is in each of them, so the rows are asked for by the
    request's `repo:` tags.
    Only the caller's own writes: another person's row in a shared namespace is a team's,
    and a team's rows are read from the namespaces the request names. None when no such
    namespace is read; no rows and no drop also when the read fails or takes longer than
    `_OWN_ROWS_SECONDS`: it only adds to the request's own."""
    tags = [t for t in input.tags or [] if t.startswith("repo:")]
    if not tags or settings.memory_search_default_namespace_scope != "all_mine":
        return None
    try:
        return await asyncio.wait_for(_read_own(input, path, tags, line), _OWN_ROWS_SECONDS)
    except TimeoutError as e:
        degradations.partial("memory.for_file", "other_namespaces_dropped", e)
        log.debug("memory.for_file: the caller's other namespaces ran past their bound")
    except Exception as e:  # noqa: BLE001 — additive; the request's own namespaces stand
        degradations.partial("memory.for_file", "other_namespaces_dropped", e)
        log.warning("memory.for_file: the caller's other namespaces skipped: %r", e)
    return [], 0


async def _read_own(
    input: MemoryForFileInput, path: str, tags: list[str], line: ServeLine
) -> tuple[list[dict[str, Any]], int] | None:
    """One statement over the caller's other namespaces for the rows on `line` that name
    the file, beside the read of their links to code in it, then one for the rows those
    links reach, whatever the number of namespaces: the rows past the head filter, and how
    many it dropped. None with no such namespace, or with a token that names no
    principal."""
    from server.auth.fanout import namespaces_to_search
    from server.memory.app.provenance import writer_actor
    from server.memory.app.search.trace import reader_actors

    named = {input.namespace, *_extra_names(input)}
    read = (await namespaces_to_search(input.org, input.namespace, "all_mine")).read
    mine = [ns for ns in read if ns not in named]
    # A token's rows are its principal's, with auth on or off. A call with no principal
    # reads every row only where auth is off, as the single user, and nothing otherwise.
    actors = await reader_actors(input.org, writer_actor())
    any_actor = not actors and not settings.auth_actually_required()
    if not mine or not (any_actor or actors):
        return None
    params = {
        "org": input.org,
        "nss": mine,
        "actors": actors,
        "any_actor": int(any_actor),
        "p": path,
        "tags": tags,
        "statuses": ["active", "conflicted"] if input.include_conflicted else ["active"],
        "lim": int(input.top_k),
        "whole_bytes": _whole_bytes(),
        "whole_only": 0,
        "full_values": 0,
        "include_source_links": 0,
        **fact_scope.in_line_params(line),
    }
    ch = get_client()
    # The memory and link statements end on ClickHouse at the bound the wait for them has.
    # The namespaces and the principal are resolved above, outside the scope: their loads
    # are shared with other requests.
    with statement_timeout(_OWN_ROWS_SECONDS):
        found, links = await asyncio.gather(
            ch.query_all(_OWN_FILES_SQL, params), _linked(input, path, mine)
        )
        links_of = links or {}
        ids = sorted(m for m, held in links_of.items() if {a["state"] for a in held} != {"missing"})
        # a hot file's links are bound a slice at a time
        found = found + await query_all_sliced(
            ch, _OWN_LINKED_SQL, params | {"linked": ids}, "linked"
        )
    rows = []
    # One row a key in a namespace, the best first, as the request's own rows are told
    # apart; a copy restored into another namespace keeps its id, and a row's links are
    # its namespace's.
    best: dict[tuple[str, str], dict[str, Any]] = {}
    for r in sorted(found, key=_order_key):
        best.setdefault((str(r["row_namespace"]), str(r["memory_key"])), r)
    for r in best.values():
        ns = str(r["row_namespace"])
        held = [a for a in links_of.get(str(r["memory_id"]), []) if a.get("namespace", ns) == ns]
        rows.append(
            r
            | {
                "namespace": ns,
                "own": True,
                "code_state": code_change.worst([a["state"] for a in held]),
                "code_changed_since": code_change.worst_commit(held),
                "code_rev": code_change.anchored_commit(held),
                "links": held,
            }
        )
    # Postgres owns what is current: among the rows read, a redacted head never reaches guidance.
    return await current_file_rows(input.org, _supersede_order(sorted(rows, key=_order_key)))


def _extra_names(input: MemoryForFileInput) -> list[str]:
    """The request's `extra_namespaces` as their names are read."""
    return [str(ns or "").strip() for ns in input.extra_namespaces]


async def _taken_up_names(input: MemoryForFileInput) -> tuple[list[str], list[str]]:
    """(read, skipped): the memory namespaces the caller took up that `include_taken_up`
    reads, the first `_TAKEN_UP_NAMESPACES` in the take-up order, and the ones past them.
    Take-up is resolved here, for each request, by the definition the context pack and
    the search read by (`taken_up_memory_namespaces`): the request names none of them.
    The namespaces the request reads by name are left out. None without the flag, and
    none for a request narrowed to one user or session, with no take-up read made; none
    when that read fails or takes longer than `_TAKEN_UP_SECONDS`, which only adds to
    the request's own."""
    from server.identity.app.namespace_membership import taken_up_memory_namespaces
    from server.identity.app.request_scope import request_narrowed

    if not input.include_taken_up or request_narrowed():
        return [], []
    try:
        taken = await asyncio.wait_for(
            taken_up_memory_namespaces(input.org, input.namespace), _TAKEN_UP_SECONDS
        )
    except TimeoutError as e:
        degradations.partial("memory.for_file", "taken_up_unread", e)
        log.debug("memory.for_file: the take-up read ran past its bound")
        return [], []
    except Exception as e:  # noqa: BLE001 — additive; the request's own namespaces stand
        degradations.partial("memory.for_file", "taken_up_unread", e)
        log.warning("memory.for_file: the take-up read failed: %r", e)
        return [], []
    named = {input.namespace, *_extra_names(input)}
    others = [ns for ns in taken if ns not in named]
    return others[:_TAKEN_UP_NAMESPACES], others[_TAKEN_UP_NAMESPACES:]


async def _taken_up_rows(
    input: MemoryForFileInput, path: str, line: ServeLine
) -> tuple[list[dict[str, Any]], int, list[str]]:
    """(rows, dropped, skipped): the rows for the file of the taken-up namespaces the
    request reads (`_taken_up_names`), marked `taken_up`, namespace by namespace in the
    take-up order, how many of them the head filter dropped, and the taken-up namespaces
    left unread. No rows and no drop when the read fails or takes longer than
    `_TAKEN_UP_SECONDS`: it only adds to the request's own, and the answer's `degraded`
    says the taken-up rows are missing."""
    namespaces, skipped = await _taken_up_names(input)
    if not namespaces:
        return [], 0, skipped
    try:
        rows, dropped = await asyncio.wait_for(
            _read_taken_up(input, path, namespaces, line), _TAKEN_UP_SECONDS
        )
        return rows, dropped, skipped
    except TimeoutError as e:
        degradations.partial("memory.for_file", "taken_up_dropped", e)
        log.debug("memory.for_file: the taken-up namespaces ran past their bound")
    except Exception as e:  # noqa: BLE001 — additive; the request's own namespaces stand
        degradations.partial("memory.for_file", "taken_up_dropped", e)
        log.warning("memory.for_file: the taken-up namespaces skipped: %r", e)
    return [], 0, skipped


async def _read_taken_up(
    input: MemoryForFileInput, path: str, namespaces: list[str], line: ServeLine
) -> tuple[list[dict[str, Any]], int]:
    """One statement over `namespaces` for the accepted rows on `line` whose `files` name
    the file, `top_k` of each at most: the first `_TAKEN_UP_ROWS` of each namespace after
    `_supersede_order`, past the head filter, and how many it dropped. A row is read by
    its `files` alone: its links to code are not, so it carries no code state. The
    request's `repo:` tags say which repository's rows are read; its other tags filter
    the caller's namespace only."""
    params = {
        "org": input.org,
        "nss": namespaces,
        "repo_tags": [t for t in input.tags or [] if t.startswith("repo:")],
        "p": path,
        "tags": [],
        "statuses": ["active", "conflicted"] if input.include_conflicted else ["active"],
        "lim": int(input.top_k),
        "whole_bytes": _whole_bytes(),
        "whole_only": 0,
        "full_values": 0,
        "include_source_links": 0,
        **fact_scope.in_line_params(line),
    }
    # The statement ends on ClickHouse at the bound the wait for it has.
    with statement_timeout(_TAKEN_UP_SECONDS):
        found = await get_client().query_all(_TAKEN_UP_FILES_SQL, params)
    # One row a key in a namespace, the best first, as the request's own rows are told
    # apart: the statement answers them in the block's order.
    best: dict[tuple[str, str], dict[str, Any]] = {}
    for r in found:
        best.setdefault((str(r["row_namespace"]), str(r["memory_key"])), r)
    of: dict[str, list[dict[str, Any]]] = {ns: [] for ns in namespaces}
    for (ns, _key), r in best.items():
        of[ns].append(r | {"namespace": ns, "taken_up": True, "code_state": "", "links": []})
    kept = [r for ns in namespaces for r in _supersede_order(of[ns])[:_TAKEN_UP_ROWS]]
    # Postgres owns what is current: a row its head no longer serves is dropped, not refilled.
    return await current_file_rows(input.org, kept)


def _not_answered(team: list[dict[str, Any]], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The taken-up rows `team` without those `rows` holds: a row the caller wrote in a
    taken-up namespace is answered once, as their own row. A newer row and the older row
    it supersedes can then be one of `rows` and one of these, and neither read saw both:
    the pairs are made again over the rows the answer carries, so a hit names only a row
    that is in it."""
    answered = {_row_id(r) for r in rows}
    left = [r for r in team if _row_id(r) not in answered]
    _supersede_order([*rows, *left])  # marks the pairs split between the two; the order stays
    return left


def _hit(r: dict[str, Any], input: MemoryForFileInput) -> _MemoryForFileHit:
    return _MemoryForFileHit(
        memory_key=str(r["memory_key"]),
        memory_type=str(r.get("memory_type") or "semantic"),
        value=str(r.get("value") or ""),
        value_truncated=bool(r.get("value_truncated")),
        tags=[str(t) for t in (r.get("tags") or [])],
        confidence=float(conf) if (conf := r.get("confidence")) is not None else 1.0,
        pinned=bool(r.get("pinned")),
        status=str(r.get("status_text") or "active"),
        agent=str(r.get("agent") or ""),
        updated_at=r.get("updated_at"),
        namespace=str(r.get("namespace") or input.namespace),
        actor=str(r.get("actor") or ""),
        supersedes_key=str(r.get("supersedes_key") or ""),
        supersedes=str(r.get("supersedes") or ""),
        supersedes_kind=r.get("supersedes_kind") or "",
        matched_files=[str(f) for f in (r.get("matched_files") or [])],
        source_resource_id=str(r.get("source_resource_id") or ""),
        verification=row_verification(r),
        code_state=r.get("code_state", ""),
        use_guidance=r["use_guidance"],
        code_moved=relocated(r.get("links", [])),
        event=r.get("event"),
    )


async def current_file_rows(
    org: str, rows: list[dict[str, Any]]
) -> tuple[list[dict[str, Any]], int]:
    """(kept, dropped): Postgres owns visibility and metadata when enabled, so a row its
    head no longer serves at the revision read is dropped and counted. Every row and 0
    with ClickHouse as the only authority."""
    if not rows or not pg.enabled():
        return rows, 0
    keys = [
        (org, r["namespace"], r["agent"], r["user_id"], r["session_id"], r["memory_key"])
        for r in rows
    ]
    heads = await memory_reads.guidance_heads(keys)
    now = naive_utc_now()
    kept = []
    for row, key in zip(rows, keys, strict=True):
        head = heads.get(key)
        if (
            head
            and int(head.get("version") or 0) == int(row["version"])
            and str(head.get("memory_id")) == str(row["memory_id"])
            and hash_text(head.get("content_sha256")) == hash_text(row.get("content_sha256"))
            and head.get("status") in ("active", "conflicted")
            and head.get("sensitivity") != "high"
            and head.get("tombstoned_at") is None
            and head.get("redacted_at") is None
            and all(
                head.get(column) is None
                or ((end := parse_iso_dt(head[column])) is not None and end > now)
                for column in ("expires_at", "valid_to")
            )
        ):
            kept.append(row | head | {"status_text": head["status"]})
    return kept, len(rows) - len(kept)


async def guided_file_rows(
    org: str,
    rows: list[dict[str, Any]],
    *,
    local_code_changes: set[str] | None = None,
    unchecked: frozenset[str] = frozenset(),
) -> None:
    """Project guidance from visible memory revisions, independently of their path links,
    and set each out-of-date row's `event` (`guidance_event_flags`) and the newest
    change of each row a memory it rests on changed (`upstream_change`,
    `upstream.row_flags`). A row in `unchecked` was served from trunk's state, so no
    code state vouches for it."""
    code_states, source_states, flags, upstream = await asyncio.gather(
        guidance_code_states(org, rows),
        guidance_source_states(org, rows),
        guidance_event_flags(org, [_with_status(row) for row in rows]),
        row_flags(org, rows, op="memory.for_file"),
    )
    for row, state, source_state, flag, (upstream_state, changed) in zip(
        rows, code_states, source_states, flags, upstream, strict=True
    ):
        if (
            local_code_changes
            and str(row["memory_id"]) in local_code_changes
            and state not in code_change.DEMOTED
        ):
            state = "changed"
        if unchecked and str(row["memory_id"]) in unchecked and state not in code_change.DEMOTED:
            state = "unknown"
        row["event"] = flag
        row["upstream_change"] = changed
        row["use_guidance"] = guidance_for_row(
            row,
            code_state=state,
            source_state=source_state,
            procedure_status=procedure_status_for_row(row),
            stage=memory_stage.row_stage(row),
            event_state="closed" if flag else "not_applicable",
            upstream_state=upstream_state,
        )


def _with_status(row: dict[str, Any]) -> dict[str, Any]:
    """The row with the `status` a served-row check reads (`event_refs.marks`): a row read
    from ClickHouse holds it as `status_text` only."""
    return row if "status" in row else row | {"status": row.get("status_text", "")}


async def listing_rows(
    input: MemoryForFileInput, *, whole_only: bool = False, include_source_links: bool = False
) -> tuple[list[dict[str, Any]], bool]:
    """(rows, links skipped) for a reader that lists several files' rows itself: each row the
    hit memory.for_file serves with its `memory_id` and `supersedes_ids` (the older rows it
    is placed above), and whether the code-links read failed (a row reached only by a link
    is then missing). No undecided row is listed, nor a row kept for one session, branch
    or person. Values are complete so the reader can apply its own output budget.
    `whole_only` keeps decisions and constraints (typed `decision`, or tagged `decision`
    or `constraint`). `include_source_links` carries private checked link metadata for
    callers that match the listing to retained source windows."""
    path = repo_relative(input.path)
    rows, skipped, _dropped = await _merged_rows(
        input,
        path,
        # The listing serves several sessions alike: the line that names none.
        line=ServeLine(),
        whole_only=whole_only,
        full_values=True,
        include_source_links=include_source_links,
    )
    # A review brief or a lesson is standing guidance, and its header has no place for a
    # label legend: an undecided row is left out.
    rows = [r for r in rows if memory_stage.row_stage(r) != "undecided"]
    await guided_file_rows(input.org, rows)
    return [
        _with_ids(_hit(r, input), r)
        | {"code_symbols": _located_names(r.get("links", []))}
        | ({"source_links": r.get("source_links", [])} if include_source_links else {})
        for r in rows
    ], skipped


def _located_names(links: list[LinkRow]) -> list[str]:
    """The qualified name of each link, '' for one that is cut by the caps, a file link,
    or code that was not found: what a reader matches against the symbols it serves."""
    return [
        a["qualified_name"] if a.get("complete") and a["state"] in code_change.LOCATED else ""
        for a in links
    ]


def _with_ids(hit: _MemoryForFileHit, row: dict[str, Any]) -> dict[str, Any]:
    """The hit with the row fields a reader needs that are not on the wire: `memory_id` and
    `supersedes_ids` (to leave a superseded row out with its superseder),
    `code_changed_since` (the commit that put its worst link in a changed, unresolved or
    missing state), `code_rev` (the commit that link was anchored at), `created_at`
    (when the row was first written), `links` (its links to code in the file, which
    the line of a fix record names) and `contradicted_by_user` (the day a user said the
    row is wrong, `user_contradicted.mark_rows`)."""
    return hit.model_dump() | {
        "memory_id": str(row.get("memory_id") or ""),
        "supersedes_ids": row.get("supersedes_ids") or [],
        "code_changed_since": row.get("code_changed_since", ""),
        "code_rev": row.get("code_rev", ""),
        "created_at": row.get("created_at"),
        "links": row.get("links") or [],
        "contradicted_by_user": str(row.get("contradicted_by_user") or ""),
        "upstream_change": row.get("upstream_change"),
    }


def _as_printed(row: dict[str, Any]) -> dict[str, Any]:
    """The row as the block prints it: `unlinked` when it shows no link to code in the
    file and its text names a file by its path (`files.names_file`), so the read
    has no comparison to show for what it says of that code. A rule that names the file
    only in `files` prints as it is."""
    if row.get("code_state") or not names_file(value_text(row)):
        return row
    return row | {"code_state": code_change.UNLINKED}


async def handle_memory_for_file(input: MemoryForFileInput) -> MemoryForFileOutput:
    # The contradicted-memory map loads beside the row reads (`user_contradicted`).
    contradicted = user_contradicted.launch_contradicted(input)
    path = repo_relative(input.path)
    # Each read leaves out the rows kept for another session, branch or person than the
    # request's in its statement.
    line = await current_serve_line(input.org, input.namespace)
    if input.include_documents:
        note_budget_shape("documents")  # "own_namespaces", noted after the reads, wins
    # each extra namespace, each link and each trunk is asked for its entry and its gate
    with derived_once():
        # The rows the caller wrote in their other namespaces are read beside the request's
        # own and take the places `top_k` leaves after them: a wider read never costs a row
        # the narrower one served. The rows of the taken-up namespaces are read beside both
        # and follow them, on top of `top_k`. The documents part is read beside them all.
        merged, others, (team, team_dropped, unread), docs = await asyncio.gather(
            _merged_rows(input, path, line=line),
            _own_rows(input, path, line),
            _taken_up_rows(input, path, line),
            _documents(input, path),
        )
    rows, _skipped, stale_dropped = merged
    if others is not None:
        note_budget_shape("own_namespaces")
        own, own_dropped = others
        rows = rows + own[: max(int(input.top_k) - len(rows), 0)]
        stale_dropped += own_dropped
    # A row the caller wrote in a taken-up namespace is answered once, as their own row.
    rows, stale_dropped = rows + _not_answered(team, rows), stale_dropped + team_dropped
    # The belt: the statements above left out the rows off the line.
    drop_out_of_line(rows, line, op="memory.for_file", surface="for_file")
    # Nor a row the request's repository already carries in an instruction file its
    # client loads: the agent has that line in its context.
    refs = await present_refs(input.org, op="memory.for_file")
    rows, stated = drop_stated_rows(rows, refs)
    # A decision's trust fields read nothing the guidance sets, so they are read beside it.
    _, trust = await asyncio.gather(
        guided_file_rows(input.org, rows),
        trust_fields(input.org, rows, want=declared_trust_fields(_MemoryForFileHit)),
    )
    # The rows the answer carries, past the head filter (`current_file_rows`): a row it
    # dropped has no receipt. Each row carries its namespace.
    note_selected(input.namespace, rows)
    await user_contradicted.mark_rows(input, rows, contradicted)

    hits: list[_MemoryForFileHit] = []
    to_render: list[dict[str, Any]] = []
    for r in rows:
        hit = _hit(r, input)
        hits.append(hit)
        row = _with_ids(hit, r) | {"own": bool(r.get("own"))}
        # A taken-up row is read by its `files` alone, so it is never marked `unlinked`.
        to_render.append(row | {"taken_up": True} if r.get("taken_up") else _as_printed(row))
        apply_trust(hit, trust.get(str(r["memory_id"])))

    shown: list[dict[str, Any]] = []
    rendered, tokens, truncated = render_block(
        path, to_render, input.token_budget, home=input.namespace, shown=shown
    )
    docs = docs or covering.HookDocuments()
    if docs.rendered:
        rendered = f"{rendered}\n\n{docs.rendered}" if rendered else docs.rendered
        tokens = (len(rendered) + CHARS_PER_TOKEN - 1) // CHARS_PER_TOKEN
    for section in docs.sections:
        note_document_section(*section)
    return MemoryForFileOutput(
        path=path,
        total=len(hits),
        hits=hits,
        rendered=rendered,
        tokens_estimate=tokens,
        truncated=truncated,
        printed=[
            _MemoryForFilePrintedRow(
                namespace=str(h["namespace"]),
                memory_key=str(h["memory_key"]),
                line=h["line"],
                binding=_is_whole(h) or _is_team(h, input.namespace),
            )
            for h in shown
        ],
        stale_dropped=stale_dropped,
        in_instruction_file_dropped=stated,
        namespaces_skipped=unread,
        documents=docs.rows,
        documents_header=docs.header,
        documents_rendered=docs.rendered,
        documents_more=docs.more,
        documents_tokens_estimate=docs.tokens,
        document_marks=docs.marks,
        document_marks_header=docs.marks_header,
        document_marks_more=docs.marks_more,
        anchored_symbols=docs.anchored,
        anchored_more=docs.anchored_more,
        repository_documents=docs.repository_documents,
    )
