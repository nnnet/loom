"""Which ops the dashboard leaves out, and why.

Every op is served over HTTP, is in both generated SDKs and is reachable over
MCP unless `toolsets._MCP_HIDDEN_OPS` keeps it for people and operators. The
dashboard is the people's surface: an op reaches it when a quoted `"/v1/<op>"`
call site sits in `frontend/src` (the `dashboard` reach kind,
`server.operations.reach`). An op a person needs (to administer, review,
inspect, configure, or to delete with a confirmation) has a control there; an op
only an agent or a client program calls, or one the dashboard serves through
another op, is named in `NOT_IN_DASHBOARD` with the reason. The census's
`--check` (`tests/unit/test_op_reach_census.py`, through `dashboard_violations`)
fails on an op with neither, and on an entry for an op the dashboard calls or
that no longer exists.
"""

from __future__ import annotations

AGENT_STEP = (
    "an agent's own step inside its task; a person reaches it through the agent, "
    "and the dashboard shows what the step left behind"
)
CODE_QUESTION = (
    "a question a coding agent asks about the change it is making; the Code page answers a "
    "person's browsing questions (code.search, code.symbol, code.callers, code.map) and "
    "manages repositories"
)
TRACKER_QUESTION = (
    "a question an agent asks of the tracker record while it works; the Trackers page "
    "answers a person's questions (tracker.answer, tracker.item) and manages the sources"
)
CLIENT_CALL = (
    "called by a client program (a plugin hook, a bot, a CI job, an import or sync script), "
    "not by a person"
)
NEEDS_CHECKOUT = "needs a working tree and the repository's git history"


def _named_once(*groups: dict[str, str]) -> dict[str, str]:
    """The groups as one table; an op named in two is a mistake, refused here."""
    table: dict[str, str] = {}
    for group in groups:
        for name, reason in group.items():
            if name in table:
                raise ValueError(f"{name} is named twice in NOT_IN_DASHBOARD")
            table[name] = reason
    return table


NOT_IN_DASHBOARD: dict[str, str] = _named_once(
    # ---- code questions
    dict.fromkeys(
        (
            "code.ask",
            "code.backport_gap",
            "code.backport_gaps",
            "code.bisect_candidates",
            "code.blame_range",
            "code.branch.diff",
            "code.conventions",
            "code.coverage_claim",
            "code.edit_context",
            "code.enclosing",
            "code.examples",
            "code.files",
            "code.first_build",
            "code.grep",
            "code.history",
            "code.impact",
            "code.outline",
            "code.path_guards",
            "code.pr_check",
            "code.read",
            "code.rename_plan",
            "code.review_brief",
            "code.setting_facts",
            "code.symbol_history",
            "code.test_gate",
            "code.test_home",
            "code.tests_for",
            "code.trace",
            "code.verify",
            "code.verify_citations",
            "code.why",
        ),
        CODE_QUESTION,
    ),
    # ---- tracker questions
    dict.fromkeys(
        (
            "tracker.component",
            "tracker.duplicate_check",
            "tracker.flaky",
            "tracker.links",
            "tracker.release",
            "tracker.similar",
            "tracker.test_signal",
        ),
        TRACKER_QUESTION,
    ),
    # ---- an agent's working steps
    dict.fromkeys(
        (
            "context.fetch",
            "context.offload",
            "context.pack",
            "conversation.append",
            "conversation.compact",
            "conversation.import",
            "decision.chain",
            "decision.outcome",
            "decision.precedents",
            "decision.record",
            "help.get",
            "help.search",
            "knowledge.corrections.checkpoint",
            "knowledge.corrections.close",
            "knowledge.corrections.open",
            # the Library searches its documents with knowledge.search
            "knowledge.grep",
            "knowledge.query",
            # an agent files a draft case; the suite's page lists it under Draft cases
            "knowledge.suites.add_draft",
            "knowledge.synthesize",
            "memory.aggregate",
            "memory.ask",
            "memory.assign_category",
            "memory.brief",
            "memory.demonstrate",
            "memory.digests",
            "memory.extraction_retry_mine",
            "memory.extraction_status_mine",
            "memory.for_file",
            "memory.outcome_run",
            "memory.outline",
            "memory.record.write",
            "memory.set_from_messages",
            "memory.stack",
            "memory.timeline",
            # the agent asks the user and answers an offer; `loom memory user-corrections
            # undecline` reopens one, and the Health page lists and dismisses corrections
            "memory.user_corrections.accept",
            "memory.user_corrections.decline",
            "memory.user_corrections.undecline",
            "memory_schema.propose",
            "mentor.guide",
            "namespace.search_categories",
            "namespace.validate",
            "procedure.add",
            "procedure.evolve",
            "procedure.fork",
            "procedure.locate",
            "procedure.match",
            "procedure.record_run",
            "procedure.revise",
            "profile.append",
            "profile.render",
            "profile.replace",
            "profile.structured",
            # an agent asks a person and waits for the answer
            "question.ask",
            "run.begin",
            "run.complete",
            "run.intent",
            "run.progress",
            "session.brief_save",
            "task.heartbeat",
            "task.progress",
            "task.pull",
            "task.updates",
            "working_memory.append",
            "working_memory.delete",
            "working_memory.get",
            "working_memory.render",
            "working_memory.replace",
            "working_memory.set",
        ),
        AGENT_STEP,
    ),
    # ---- client programs
    dict.fromkeys(
        (
            "code.calibrate",
            # the code hook checks which files changed since the indexed commit
            "code.changed_paths",
            "code.coverage.unwatch",
            "code.coverage.watch",
            "code.hook_events",
            "code.outcome",
            "code.scip_ingest",
            "code.scip_status",
            # a person undoes their own `loom ingest-transcript` run from the CLI
            "conversation.undo_import",
            "cost.record_turns",
            "knowledge.bulk_add",
            # an evaluation job records how a suite's cases went
            "knowledge.suites.submit_results",
            "memory.append_batch",
            "memory.bulk_set",
            "memory.export_evidence",
            "memory.import_evidence",
            "memory.keys",
            # an SDK reads raw turns; an agent searches them through loom_search
            "memory.recall",
            "observe.crystallize",
            "observe.record",
            "ops.capabilities",
            # polled by clients; the dashboard shows deployment health on its own pages
            "ops.incidents",
            # an orchestrator answers its workers' questions; a person answers through
            # an SDK or `loom call`
            "question.answer",
            # an orchestrator, the SDK and `loom call` poll the fleet of runs
            "run.active",
            "run.retract_credit",
        ),
        CLIENT_CALL,
    ),
    # ---- an org's default retention
    dict.fromkeys(
        ("org.retention", "org.set_retention"),
        "an org admin sets the org's default retention from the API or an SDK; the "
        "Namespaces page shows each namespace's own retention, and the value the org "
        "default gives is in namespace.get's effective retention",
    ),
    dict.fromkeys(
        ("org.sso.delete", "org.sso.get", "org.sso.set"),
        "an org admin sets up the org's own sign-in connection once, from the API or an SDK, "
        "with values from their identity provider's console",
    ),
    dict.fromkeys(
        ("org.domain.add", "org.domain.list", "org.domain.remove", "org.domain.verify"),
        "an org admin verifies the org's mail domain once, from the API or an SDK, and "
        "publishes the TXT record it answers in their DNS provider's console",
    ),
    dict.fromkeys(
        ("org.issuers.delete", "org.issuers.get", "org.issuers.set"),
        "an org admin registers the org's own end-user token issuer once, from the API or an "
        "SDK, with the issuer and key URL of the service that signs its users' tokens",
    ),
    # ---- a chat client's own feature
    dict.fromkeys(
        (
            "conversation.list_saved_messages",
            "conversation.save_message",
            "conversation.saved_status",
            "conversation.search_saved_messages",
            "conversation.unsave_message",
        ),
        "a chat client calls it for the message its user picks, and the user finds saved "
        "messages there",
    ),
    # ---- a repository's instruction files, read from a checkout
    dict.fromkeys(("memory.instructions_plan", "memory.instructions_sync"), NEEDS_CHECKOUT),
    # ---- the dashboard does this through another op
    {
        "grants.share_agent": (
            "an agent shares its own namespace and the handler refuses any other caller; "
            "a person shares a namespace from the Sharing page with grants.create"
        ),
        "grants.unshare_agent": (
            "an agent withdraws its own share and the handler refuses any other caller; "
            "a person revokes a grant from the Sharing page with grants.revoke"
        ),
        "memory.import": (
            "run by the program that exports from another memory system; the dashboard imports "
            "files with memory.import_curated"
        ),
        "memory.cross_promote": (
            "the memory drawer's Copy to… (memory.copy_to) makes the same copy with its lineage "
            "link; this by-id form needs admin on both namespaces"
        ),
        "memory.delete_version": (
            "the Memories page deletes the rows ticked on it with memory.apply, which "
            "tombstones each row at the version its preview showed"
        ),
        "memory.search_trace": "Recall Lab explains each ranking with memory.search explain=true",
        "memory.touch": (
            "an agent's keep-alive on memories it relies on; the memory drawer changes an "
            "expiry with memory.set, which audits the change"
        ),
        "memory.update": (
            "the memory drawer saves an edit with memory.set and brings an earlier version "
            "back with memory.update_by_id, by the id it holds"
        ),
        "namespace.list": (
            "the namespace picker lists namespace.list_mine and finds others with namespace.browse"
        ),
        "namespace.summary": (
            "an agent's one-call orientation on a namespace; the Assistant page's overview reads "
            "namespace.inventory"
        ),
        "procedure.list": (
            "memory.list under the procedure_ key prefix; the Memories page lists the same rows"
        ),
        "search.query": (
            "each page searches its own plane: Memories memory.search, the Library "
            "knowledge.search, Conversations conversation.search"
        ),
        "assistant.ask": (
            "the assistant for agents and scripts, one whole answer; the Assistant page's "
            "chat will stream from /v1/assistant/chat/completions instead"
        ),
        "insights.catalog": (
            "the assistant agent's tool, read before it writes SQL; no dashboard page calls "
            "it until the Assistant page's chat"
        ),
        "insights.query": (
            "the assistant agent's SQL tool; no dashboard page calls it until the Assistant "
            "page's chat"
        ),
        "knowledge.source.live": (
            "Requires a protected live result view; the dashboard reads stored copies"
        ),
        "knowledge.source.worker.claim": (
            "a worker subject's protocol with the server: no person opens a turn; the "
            "Sources page shows each assigned source's sync state"
        ),
        "knowledge.source.worker.commit": (
            "a worker subject's protocol with the server: no person ends a turn; the "
            "Sources page shows each assigned source's sync state"
        ),
        "knowledge.source.worker.put": (
            "a worker subject's protocol with the server: no person uploads a source's "
            "document; the Library shows the copies as documents of the namespace"
        ),
        "knowledge.source.worker.stored": (
            "a worker subject's protocol with the server: it answers ids and hashes for "
            "the worker to compare; the Library shows the copies as documents"
        ),
        "knowledge.source.worker_approve": (
            "Experimental source worker setup; the dashboard has no worker approval view yet"
        ),
        "knowledge.source.worker_enroll": (
            "Experimental source worker setup; the dashboard has no account enrollment view yet"
        ),
        "knowledge.source.worker_link": (
            "Experimental source worker setup; the dashboard has no team source view yet"
        ),
        "knowledge.source.worker_profiles": (
            "Experimental source worker setup; the dashboard has no worker approval view yet"
        ),
        "knowledge.source.worker_unlink": (
            "Experimental source worker setup; the dashboard has no team source view yet"
        ),
    },
)
