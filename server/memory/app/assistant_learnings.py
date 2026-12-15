"""File the rules an assistant states about itself as learnings queue candidates.

The extractor marks such a rule `about="agent"` when assistant-turn learnings
are on. It is never written as a memory: an end user can talk a bot into
saying anything, and an agent-level memory would reach every user of the bot.
It waits in `loom.learnings_queue` for an admin's `learnings.review`. The
candidate row holds the rule; each session that states it adds a row to
`loom.learnings_supporters` with that user's own quotes, so a user's words
live only on that user's rows.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from server.core import pg
from server.core.datetimes import naive_utc_now
from server.memory.app import blacklist_guard
from server.memory.app.drops import record_drop
from server.memory.app.pipeline_state import WorkflowState
from server.memory.app.provenance import writer_actor
from server.memory.domain import assistant_rules
from server.memory.domain.extracted_facts import judge_verdict, judged_confidence
from server.memory.domain.sensitivity import reads_high
from server.memory.store import learnings as learnings_repo
from server.memory.store import pg_learnings

log = logging.getLogger(__name__)

# The version of a candidate's filing row. A review writes `next_version()`, always
# newer, so a late duplicate filing never reverts a decision.
_FILED_VERSION = 1


async def file_assistant_rules(state: WorkflowState, facts: list[dict[str, Any]]) -> int:
    """File each rule as a pending candidate for (org, namespace, agent) and record
    this session as its supporter. Returns how many rules wrote a row (a new
    candidate or supporter; a session restating a rule it already backs writes
    none); a rule whose queue write fails is reported in `state.errors` and written
    nowhere."""
    filed = 0
    for fact in facts:
        key = str(fact.get("key") or "").strip()
        try:
            if await _file_one(state, key, fact):
                filed += 1
        except Exception as e:  # noqa: BLE001 — a queue write must not fail the user's extraction
            log.warning("learnings queue write failed for %r: %s", key, e)
            state.errors.append(f"learnings_queue_failed:{key}")
    return filed


async def _file_one(state: WorkflowState, key: str, fact: dict[str, Any]) -> bool:
    value = str(fact.get("value") or "").strip()
    agent = state.rule_agent
    if not key or not value or not agent:
        return False
    # A rule that reads as high is never filed: promoted, it would reach
    # every user of the bot.
    if reads_high(value):
        record_drop(state.org, state.namespace, "learnings.file", "sensitive", item=key)
        return False
    # Only what the assistant said is its rule: a fact citing no assistant turn
    # would show a user's words to the reviewer as the bot's.
    cited = assistant_rules.cited_assistant_turns(fact, state.messages)
    if not cited:
        record_drop(state.org, state.namespace, "learnings.file", "no_assistant_turn", item=key)
        return False
    # The user turn before a cited assistant turn may be one of the session's
    # earlier turns, so the quotes are read over both.
    context = [*state.last_messages, *state.messages]
    context_cited = [i + len(state.last_messages) for i in cited]
    # Refuse (blacklist), as memory.bulk_set does for every other extracted fact.
    if await _blacklisted(state, key, value, "rule not filed"):
        return False
    cid = assistant_rules.candidate_id(state.org, state.namespace, agent, key, value)
    if pg.enabled():
        return await _file_postgres(state, key, value, cid, fact, context, context_cited)
    row = await learnings_repo.find_candidate(state.org, state.namespace, cid)
    if row is not None and row["status"] != "pending":
        # Decided: support no longer changes anything.
        record_drop(state.org, state.namespace, "learnings.file", "decided", item=key)
        return False
    # A promoted rule comes back restated in new words; do not file it again.
    if row is None and await learnings_repo.rule_promoted(state.org, state.namespace, agent, key):
        record_drop(state.org, state.namespace, "learnings.file", "already_promoted", item=key)
        return False
    new_supporter = not await learnings_repo.supporter_exists(
        state.org, state.namespace, cid, state.user_id, state.session_id
    )
    if new_supporter:
        asked, said = await _quotes(state, key, fact, context, context_cited)
        await learnings_repo.insert_supporter(
            {
                "org": state.org,
                "namespace": state.namespace,
                "agent": agent,
                "candidate_id": cid,
                "user_id": state.user_id,
                "session_id": state.session_id,
                # The request's token, or in a replay the enqueuer stamped on it.
                "actor": writer_actor(),
                "confidence": judged_confidence(judge_verdict(fact)),
                "asked": asked,
                "said": said,
                "created_at": naive_utc_now(),
            }
        )
    wrote = row is None or new_supporter
    if wrote:
        # Rewritten at version 1 so an erasure racing this filing cannot orphan the
        # supporter; any review's newer version outranks it.
        await learnings_repo.insert_row(_candidate(state, key, value, cid, row))
    return wrote


def _candidate(
    state: WorkflowState, key: str, value: str, cid: str, row: dict[str, Any] | None
) -> dict[str, Any]:
    """The rule's candidate row at the filing's version, over `row`, the one found."""
    return {
        "candidate_id": cid,
        "org": state.org,
        "namespace": state.namespace,
        "agent": state.rule_agent,
        "memory_key": key,
        "memory_type": "semantic",
        # A restatement after the first filing never changes the text the
        # reviewer reads and promotes. Two racing first filings may leave
        # either wording; they differ only in case or a trailing period.
        "proposed_value": row["proposed_value"] if row else json.dumps(value),
        "supporter_count": 0,
        # Not judged here: learnings.list and promotion read the supporters' mean.
        "confidence_avg": 0.0,
        "supporters": [],
        "rationale": "",
        "source_kind": assistant_rules.SOURCE_KIND,
        "seeded_from_thread_id": None,
        "seeded_from_msg_id": None,
        "status": "pending",
        # The first proposal time keeps every version in one partition
        # (toYYYYMM(proposed_at)); two first filings across a month boundary
        # land in two, which FINAL still collapses.
        "proposed_at": row["proposed_at"] if row else naive_utc_now(),
        "version": _FILED_VERSION,
    }


async def _file_postgres(
    state: WorkflowState,
    key: str,
    value: str,
    cid: str,
    fact: dict[str, Any],
    context: list[dict[str, Any]],
    cited: list[int],
) -> bool:
    """`_file_one` under the Postgres authority. A name Postgres cannot store drops the
    rule, and a quote it cannot store is stored blank. The candidate, the promoted rule
    and the session's supporter row are read as a ClickHouse-only filing reads them, and
    the quotes are checked only for a new supporter. Then one transaction under the org's
    definition lock reads the candidate again and writes it, the supporter row and the
    candidate's support counters, tried again after a wait for the lock (an erasure's
    batch) or the candidate's row (another filing of it)."""
    agent = state.rule_agent
    actor = writer_actor()  # the request's token, or in a replay the enqueuer stamped on it
    if pg.unstorable(
        (state.org, state.namespace, key, agent, state.user_id, state.session_id, actor)
    ):
        record_drop(state.org, state.namespace, "learnings.file", "unstorable", item=key)
        return False
    found = await learnings_repo.find_candidate(state.org, state.namespace, cid)
    if found is not None and found["status"] != "pending":
        record_drop(state.org, state.namespace, "learnings.file", "decided", item=key)
        return False
    # Read before the transaction: its fallback for a document with no head reads
    # ClickHouse, which no transaction holding the lock waits on.
    if found is None and await learnings_repo.rule_promoted(state.org, state.namespace, agent, key):
        record_drop(state.org, state.namespace, "learnings.file", "already_promoted", item=key)
        return False
    backed = await learnings_repo.supporter_exists(
        state.org, state.namespace, cid, state.user_id, state.session_id
    )
    if found is not None and backed:
        return False  # a session restating a rule it already backs writes nothing
    asked, said = ("", "") if backed else await _quotes(state, key, fact, context, cited)
    supporter = {
        "org": state.org,
        "namespace": state.namespace,
        "agent": agent,
        "candidate_id": cid,
        "user_id": state.user_id,
        "session_id": state.session_id,
        "actor": actor,
        "confidence": judged_confidence(judge_verdict(fact)),
        "asked": "" if pg.unstorable(asked) else asked,
        "said": "" if pg.unstorable(said) else said,
        "created_at": naive_utc_now(),
    }

    async def attempt() -> str:
        async with pg_learnings.locked(state.org) as conn:
            row = await pg_learnings.find_candidate(state.org, state.namespace, cid, conn=conn)
            if row is not None and row["status"] != "pending":
                return "decided"
            candidate = _candidate(state, key, value, cid, row)
            new = await pg_learnings.file_rule(conn, candidate, supporter, found=row is not None)
            return "filed" if row is None or new else ""

    outcome = await pg.retry_lock_waits(
        "an assistant rule's filing", attempt, busy=(pg_learnings.LearningsBusy,)
    )
    if outcome == "decided":
        record_drop(state.org, state.namespace, "learnings.file", outcome, item=key)
    return outcome == "filed"


async def _quotes(
    state: WorkflowState,
    key: str,
    fact: dict[str, Any],
    context: list[dict[str, Any]],
    cited: list[int],
) -> tuple[str, str]:
    """A supporter's quotes, bounded. A quote that matches a blacklist pattern is left
    blank, as one that reads as high is. Checked whole: the cut and the folded spacing
    could split a pattern or change its spacing."""
    asked, said = assistant_rules.cited_texts(fact, context, cited)
    if asked and await _blacklisted(state, key, asked, "quote stored blank"):
        asked = ""
    if said and await _blacklisted(state, key, said, "quote stored blank"):
        said = ""
    return assistant_rules.bounded_quotes(asked, said)


async def _blacklisted(state: WorkflowState, key: str, text: str, outcome: str) -> bool:
    """Whether `text` matches a blacklist pattern for the request's org and
    namespace. A match counts its pattern's hit and is logged with `outcome`, what
    the caller does with the text, as memory.bulk_set counts the entries it drops."""
    hit = await blacklist_guard.find_match(org=state.org, namespace=state.namespace, value=text)
    if hit is None:
        return False
    await blacklist_guard.note_hit(hit.pattern_id)
    log.warning(
        "learnings queue: %s text, %s key=%r pattern=%s scope=%s",
        "blacklisted" if hit.pattern_id else "unchecked (over the request's budget)",
        outcome,
        key,
        hit.pattern_id,
        hit.scope,
    )
    return True
