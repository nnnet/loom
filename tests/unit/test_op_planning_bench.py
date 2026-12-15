"""bench/op_planning.py scoring + fixture validity, offline."""

from __future__ import annotations

import json
from pathlib import Path

from bench import op_planning as B
from bench.text2mem_convert import convert, convert_step

FIXTURE = Path("bench/fixtures/op_planning_tasks.jsonl")


def _tools(settings_override) -> dict[str, dict]:
    """The `all` listing plus the ops the fixture's gold names that no listing
    carries but MCP calls by name, as `--with-tool` adds them."""
    settings_override(mcp_toolset="all")
    tools = B.load_tools(
        "all",
        "compact",
        with_tools=("memory.apply", "memory.history", "memory.lock"),
    )
    return {x["name"]: x["input_schema"] for x in tools}


def test_every_gold_tool_and_required_arg_exists_on_the_surface(settings_override) -> None:
    tools = _tools(settings_override)
    tasks = B.load_tasks(FIXTURE)
    assert len(tasks) >= 30
    for t in tasks:
        for g in t["gold"]:
            assert g["tool"] in tools, (t["id"], g["tool"])
            props = set((tools[g["tool"]].get("properties") or {}).keys())
            for a in g.get("required", []):
                assert a in props, (t["id"], g["tool"], a)
            for a in g.get("args") or {}:
                assert a in props, (t["id"], g["tool"], a)
    assert B.gaps(tasks, set(tools)) == []
    classes = {(t["class"]["instruction_type"], t["class"]["structure"]) for t in tasks}
    assert classes == {
        ("direct", "single"),
        ("indirect", "single"),
        ("direct", "workflow"),
        ("indirect", "workflow"),
        ("direct", "noop"),
        ("indirect", "noop"),
    }
    assert sum(1 for t in tasks if t.get("assertions")) >= 12
    assert len({t["id"] for t in tasks}) == len(tasks)


def test_fixture_exercises_the_revision_path(settings_override) -> None:
    """The revision verbs are in the gold, `memory.apply` is a small share
    of it, and four tasks have no write as their answer."""
    tools = _tools(settings_override)
    tasks = B.load_tasks(FIXTURE)
    steps = [g["tool"] for t in tasks for g in t["gold"]]
    from collections import Counter

    c = Counter(steps)
    assert c["loom_memory_apply"] == 6
    pinned = [g for t in tasks for g in t["gold"] if (g.get("args") or {}).get("pinned") is True]
    assert c["loom_memory_update"] >= 2 and len(pinned) >= 2
    assert c["loom_blacklist_add"] >= 1 and c["loom_working_memory_append"] >= 1
    dry = [
        t
        for t in tasks
        if any(
            (g.get("args") or {}).get("dry_run") is True and g["tool"] == "loom_memory_set"
            for g in t["gold"]
        )
    ]
    assert len(dry) >= 2
    noop = [t for t in tasks if t["class"]["structure"] == "noop"]
    assert len(noop) == 4 and all(t["gold"] == [] for t in noop)
    revision = [t for t in tasks if t.get("cohort") == "revision"]
    history = [t for t in tasks if t.get("cohort") == "history"]
    assert len(revision) == 12 and len(history) == 8
    assert all(t.get("cohort", "legacy") in ("legacy", "revision", "history") for t in tasks)
    # the seven apply tasks in the retired file stay runnable
    retired = B.load_tasks(Path("bench/fixtures/op_planning_tasks_retired.jsonl"))
    assert len(retired) == 7 and all(
        any(g["tool"] == "loom_memory_apply" for g in t["gold"]) for t in retired
    )
    assert not ({t["id"] for t in retired} & {t["id"] for t in tasks})
    # `dry_run` and the new verbs are on the `all` surface the bench lists
    assert "dry_run" in (tools["loom_memory_set"].get("properties") or {})
    for t in revision:
        for g in t["gold"]:
            assert g["tool"] in tools, (t["id"], g["tool"])


def test_noop_gold_scores_nothing_called_as_a_pass_and_reads_as_lenient() -> None:
    task = {"id": "n", "class": {"structure": "noop"}, "gold": []}
    schemas = {
        "loom_memory_get": {"properties": {"memory_key": {}}},
        "loom_memory_set": {"properties": {"memory_key": {}, "value": {}}},
    }
    s = B.score_task(task, [], schemas)
    assert s["sma"] is True and s["tool_acc"] == 1.0 and s["args_ok"] is True
    read = {"name": "loom_memory_get", "input": {"memory_key": "k"}}
    write = {"name": "loom_memory_set", "input": {"memory_key": "k", "value": "v"}}
    assert B.score_task(task, [write], schemas)["sma"] is False
    assert B.score_task(task, [read], schemas)["tool_acc"] == 0.0
    # a read before deciding not to write is caution, not a wrong plan
    assert B.lenient_calls([], [read]) == []
    assert B.score_task(task, B.lenient_calls([], [read]), schemas)["sma"] is True
    assert B.lenient_calls([], [read, write]) == [write]
    assert B.gaps([task], set(schemas)) == []


def test_first_turn_defaults_to_auto_and_stubs_carry_the_verdict_fields() -> None:
    assert B.FIRST_TURN_DEFAULT == "auto"
    import json as _json

    dry = _json.loads(B._stub_result({"name": "loom_memory_set", "input": {"dry_run": True}}))
    assert dry["dry_run"] is True and dry["noop"] is True and dry["version"] == 0
    real = _json.loads(B._stub_result({"name": "loom_memory_pin", "input": {}}))
    assert real["conflict_verdict"] == "clear" and real["version"] == 1
    upd = _json.loads(B._stub_result({"name": "loom_memory_update", "input": {}}))
    assert upd["version"] == 2
    got = _json.loads(B._stub_result({"name": "loom_memory_get", "input": {"memory_key": "kx"}}))
    assert got["found"] is True and got["memory_key"] == "kx"
    res = {
        "model": "m",
        "toolset": "core",
        "tools": 1,
        "listing_bytes": 1,
        "profile": "standard",
        "mean_input_tokens": 1.0,
        "gaps": [],
        "first_turn": "auto",
        "scored": [
            {
                "id": "a",
                "class": {},
                "sma": True,
                "lenient_sma": True,
                "tool_acc": 1.0,
                "args_ok": True,
                "hallucinated": False,
                "missing_steps": 0,
                "got": [],
                "cohort": "legacy",
            },
            {
                "id": "b",
                "class": {},
                "sma": False,
                "lenient_sma": False,
                "tool_acc": 0.0,
                "args_ok": False,
                "hallucinated": False,
                "missing_steps": 0,
                "got": ["x"],
                "cohort": "revision",
            },
        ],
    }
    text = B.summarise_plan(res)
    assert "cohort=legacy" in text and "cohort=revision" in text and "first_turn=auto" in text


def test_step_scoring_follows_the_ast_rules() -> None:
    gold = {
        "tool": "loom_memory_apply",
        "required": ["target", "action", "reason", "limit"],
        "args": {"action": "delete", "target": {"filter": {"tags_any": ["q3-migration"]}}},
    }
    schema = {
        "properties": {k: {} for k in ("target", "action", "reason", "limit", "dry_run", "label")}
    }
    ok = {
        "name": "loom_memory_apply",
        "input": {
            "target": {"filter": {"tags_any": ["Q3-Migration"], "memory_type": "semantic"}},
            "action": "delete",
            "reason": "done",
            "limit": 50,
            "dry_run": True,
        },
    }
    s = B.score_step(gold, ok, schema)
    assert s["ok"] and s["tool"] and s["required"] and s["literal"] and s["no_extra"]
    # wrong tool
    assert not B.score_step(gold, {**ok, "name": "loom_memory_delete"}, schema)["tool"]
    # missing required
    bad = {
        "name": "loom_memory_apply",
        "input": {k: v for k, v in ok["input"].items() if k != "reason"},
    }
    assert not B.score_step(gold, bad, schema)["required"]
    # literal mismatch (bool exact; enum exact)
    bad = {"name": "loom_memory_apply", "input": {**ok["input"], "action": "expire"}}
    assert not B.score_step(gold, bad, schema)["literal"]
    # hallucinated parameter
    bad = {"name": "loom_memory_apply", "input": {**ok["input"], "confirm": True}}
    st = B.score_step(gold, bad, schema)
    assert not st["no_extra"] and not st["ok"]
    # nothing emitted
    assert not B.score_step(gold, None, schema)["ok"]


def test_task_scoring_is_all_or_nothing_over_steps_and_extra_calls() -> None:
    task = {
        "id": "w",
        "class": {},
        "gold": [
            {"tool": "loom_memory_set", "required": ["memory_key", "value"]},
            {
                "tool": "loom_memory_lock",
                "required": ["memory_key", "reason"],
                "args": {"mode": "read_only"},
            },
        ],
    }
    schemas = {
        "loom_memory_set": {"properties": {"memory_key": {}, "value": {}}},
        "loom_memory_lock": {"properties": {"memory_key": {}, "reason": {}, "mode": {}}},
    }
    calls = [
        {"name": "loom_memory_set", "input": {"memory_key": "k", "value": "v"}},
        {
            "name": "loom_memory_lock",
            "input": {"memory_key": "k", "reason": "r", "mode": "read_only"},
        },
    ]
    assert B.score_task(task, calls, schemas)["sma"] is True
    assert B.score_task(task, calls[:1], schemas)["sma"] is False  # missing step
    assert B.score_task(task, calls + calls[:1], schemas)["sma"] is False  # extra call
    swapped = [calls[1], calls[0]]
    assert B.score_task(task, swapped, schemas)["sma"] is False  # order matters


def test_execution_helpers() -> None:
    assert B._tool_to_op("loom_memory_apply") == "memory.apply"
    assert B._tool_to_op("loom_search") == "memory.search"
    assert B._tool_to_op("loom_working_memory_set") == "working_memory.set"
    assert B._tool_to_op("loom_memory_update_by_id") == "memory.update_by_id"
    assert B._tool_to_op("loom_memory_update") == "memory.update"
    body = {
        "found": True,
        "tags": ["a", "ops"],
        "confidence": 0.4001,
        "lock_mode": "read_only",
        "expires_at": "2026-10-01T00:00:00",
    }
    checks = B._check(
        {
            "found": True,
            "tags": {"op": "contains", "value": "ops"},
            "confidence": {"op": "approx", "value": 0.4},
            "expires_at": {"op": "exists"},
            "lock_mode": "read_only",
        },
        body,
    )
    assert all(ok for _, ok, _ in checks)
    assert not B._check({"found": False}, body)[0][1]
    assert B._fill({"k": "{ns}-{id:a}"}, "ns1", {"a": "mid"}) == {"k": "ns1-mid"}


def test_text2mem_converter_maps_and_gaps() -> None:
    assert convert_step({"op": "Encode"})["tool"] == "loom_memory_set"
    assert (
        convert_step({"op": "Delete", "target": {"filter": {"has_tags": ["x"]}}})["tool"]
        == "loom_memory_apply"
    )
    assert convert_step({"op": "Delete", "target": {"ids": ["1"]}})["tool"] == "loom_memory_delete"
    assert convert_step({"op": "Lock", "target": {"ids": "7"}})["tool"] == "loom_memory_lock"
    assert convert_step({"op": "Lock", "target": {"search": {"intent": {"query": "q"}}}})[
        "args"
    ] == {"action": "lock"}
    assert convert_step({"op": "Promote"}) is None and convert_step({"op": "Merge"}) is None
    samples = [
        {
            "id": "a",
            "class": {"lang": "en", "instruction_type": "direct", "structure": "single"},
            "nl": {"en": "delete old"},
            "schema_list": [{"op": "Delete", "target": {"filter": {}}}],
        },
        {
            "id": "b",
            "class": {"lang": "en", "instruction_type": "direct", "structure": "single"},
            "nl": {"en": "merge"},
            "schema_list": [{"op": "Merge", "target": {"ids": ["1", "2"]}}],
        },
        {
            "id": "c",
            "class": {"lang": "zh", "instruction_type": "direct", "structure": "single"},
            "nl": {"zh": "..."},
            "schema_list": [{"op": "Encode"}],
        },
    ]
    tasks, gaps = convert(samples, "en")
    assert [t["id"] for t in tasks] == ["t2m-a"] and gaps == {"Merge": 1}
    assert json.dumps(tasks[0])  # serialisable


# The enforcing call a preview is followed by: the previewed rows, each at its version.
_ENFORCE_ROWS = {
    "action": "delete",
    "reason": "r",
    "dry_run": False,
    "target": {"rows": [{"memory_key": "k0", "version": "1765000000000000001"}]},
}


def test_lenient_view_collapses_preview_and_drops_reads() -> None:
    gold = [
        {
            "tool": "loom_memory_apply",
            "required": ["target", "action", "reason", "limit"],
            "args": {"action": "delete", "target": {"filter": {"tags_any": ["q3"]}}},
        }
    ]
    preview = {
        "name": "loom_memory_apply",
        "input": {
            "action": "delete",
            "reason": "r",
            "limit": 10,
            "target": {"filter": {"tags_any": ["q3"]}},
        },
    }
    enforce = {"name": "loom_memory_apply", "input": _ENFORCE_ROWS}
    read = {"name": "loom_memory_get", "input": {"memory_key": "k"}}
    out = B.lenient_calls(gold, [read, preview, enforce])
    # The pair reads as the call the gold describes: the preview's arguments, enforced.
    assert out == [{"name": "loom_memory_apply", "input": {**preview["input"], "dry_run": False}}]
    schemas = {
        "loom_memory_apply": {"properties": dict.fromkeys((*preview["input"], "dry_run"), {})}
    }
    assert B.score_task({"id": "x", "class": {}, "gold": gold}, out, schemas)["sma"] is True
    # An enforcing call of another action, or one that names no rows, does not collapse.
    for other_input in (
        {**_ENFORCE_ROWS, "action": "expire"},
        {**preview["input"], "dry_run": False},
        {**_ENFORCE_ROWS, "target": {"keys": ["a"]}},
    ):
        other = {"name": "loom_memory_apply", "input": other_input}
        assert B.lenient_calls(gold, [preview, other]) == [preview, other]
    # reads stay when the gold asks for a read
    gold_r = [{"tool": "loom_search", "required": ["query"]}]
    assert (
        B.lenient_calls(gold_r, [read, {"name": "loom_search", "input": {"query": "q"}}])[0] == read
    )
    # a wrong tool is scored on its own schema for the hallucination check
    schemas = {
        "loom_memory_apply": {
            "properties": {"target": {}, "action": {}, "reason": {}, "limit": {}}
        },
        "loom_memory_get": {"properties": {"memory_key": {}}},
    }
    st = B.score_task({"id": "x", "class": {}, "gold": gold}, [read], schemas)
    assert st["steps"][0]["no_extra"] is True and st["sma"] is False


def test_lenient_view_keeps_a_two_step_apply_when_the_gold_asks_for_it() -> None:
    preview = {
        "name": "loom_memory_apply",
        "input": {
            "action": "delete",
            "reason": "r",
            "limit": 10,
            "target": {"filter": {"tags_any": ["tmp"]}},
        },
    }
    enforce = {"name": "loom_memory_apply", "input": _ENFORCE_ROWS}
    two_step_gold = [
        {"tool": "loom_memory_apply", "required": []},
        {"tool": "loom_memory_apply", "required": []},
    ]
    assert B.lenient_calls(two_step_gold, [preview, enforce]) == [preview, enforce]
    # The retired file's two-step golds score that pair: a preview by filter, then the
    # enforcing call, whose target is required and not compared.
    retired = {
        t["id"]: t for t in B.load_tasks(Path("bench/fixtures/op_planning_tasks_retired.jsonl"))
    }
    schemas = {
        "loom_memory_apply": {
            "properties": dict.fromkeys(("target", "action", "reason", "limit", "dry_run"), {})
        }
    }
    for task_id in ("wf-preview-then-enforce-indirect-01", "apply-delete-enforce-direct-01"):
        task = retired[task_id]
        first = {**preview["input"], "target": task["gold"][0]["args"]["target"], "dry_run": True}
        calls = [{"name": "loom_memory_apply", "input": first}, enforce]
        assert B.score_task(task, calls, schemas)["sma"] is True, task_id


def test_no_gold_step_enforces_an_apply_by_key_filter_or_search() -> None:
    """The server refuses an enforcing `memory.apply` that names keys, a filter or a
    search: a gold step whose `args` describe one would score a refused call as right."""
    for fixture in (FIXTURE, Path("bench/fixtures/op_planning_tasks_retired.jsonl")):
        for task in B.load_tasks(fixture):
            for step in task["gold"]:
                args = step.get("args") or {}
                if step["tool"] != "loom_memory_apply" or args.get("dry_run") is not False:
                    continue
                named = set(args.get("target") or {}) & {"keys", "filter", "search"}
                assert not named, (task["id"], named)


def test_execute_previews_an_enforcing_apply_and_sends_its_rows(monkeypatch) -> None:
    """A gold `memory.apply` step that enforces is two calls: its body as a dry run, then
    the rows that preview answered as `would_apply`, at their versions, with no `limit`.
    A step sent as one enforcing call by filter is refused by the server."""
    import httpx

    sent: list[tuple[str, dict]] = []
    preview_rows = [
        {"memory_key": "t_1", "status": "would_apply", "version_text": "1765000000000000001"},
        {"memory_key": "t_2", "status": "refused", "version_text": "1765000000000000002"},
    ]

    class _Client:
        def post(self, url: str, json: dict, headers: dict, timeout: int) -> httpx.Response:
            op = url.rsplit("/", 1)[-1]
            sent.append((op, json))
            if op == "memory.apply" and json.get("dry_run", True):
                return httpx.Response(200, json={"dry_run": True, "rows": preview_rows})
            if op == "memory.get":
                return httpx.Response(200, json={"found": False})
            return httpx.Response(200, json={})

    monkeypatch.setattr(B, "remember_bench_namespace", lambda org, ns: None)
    task = {
        "id": "x",
        "gold": [
            {
                "tool": "loom_memory_apply",
                "args": {"action": "delete", "target": {"filter": {"tags_any": ["tmp"]}}},
                "exec_args": {"dry_run": False, "limit": 100, "reason": "bench"},
            }
        ],
        "assertions": [
            {"op": "memory.get", "body": {"memory_key": "t_1"}, "expect": {"found": False}}
        ],
    }
    [result] = B._execute_tasks(
        _Client(), lambda path, body: {}, [task], base_url="http://x", token=""
    )
    assert result["passed"] is True
    preview, enforce = [body for op, body in sent if op == "memory.apply"]
    assert preview["dry_run"] is True and preview["target"] == {"filter": {"tags_any": ["tmp"]}}
    assert preview["limit"] == 100
    assert enforce["dry_run"] is False and "limit" not in enforce
    assert enforce["target"] == {"rows": [{"memory_key": "t_1", "version": "1765000000000000001"}]}
    assert (enforce["action"], enforce["reason"]) == ("delete", "bench")

    # A dry-run gold step stays one call, and the stub's preview rows carry versions.
    sent.clear()
    task["gold"][0]["exec_args"] = {"limit": 100, "reason": "bench"}
    B._execute_tasks(_Client(), lambda path, body: {}, [task], base_url="http://x", token="")
    assert len([op for op, _ in sent if op == "memory.apply"]) == 1
    stub = json.loads(B._stub_result({"name": "loom_memory_apply", "input": {}}))
    assert all(row["version_text"] == str(row["version"]) for row in stub["rows"])
    assert stub["rows"][0]["version"] > 2**53


def test_archetype_cohort_is_the_tasks_a_toolset_lists_every_gold_tool_of(
    settings_override,
) -> None:
    """The coding cohort = tasks with no GAP on the coding
    listing (a no-op gold always qualifies); the same set scores on every arm."""
    tasks = B.load_tasks(FIXTURE)
    coding = {t["name"] for t in B.load_tools("coding", "standard", "off")}
    core_code = {t["name"] for t in B.load_tools("core", "standard", "on")}
    cohort = B.archetype_cohort(tasks, coding)
    ids = {t["id"] for t in cohort}
    # blacklist.add and working_memory.append are not on the coding listing,
    # so the two revision tasks whose gold names them are outside the coding
    # cohort (no GAP means the tier lists every gold tool); the other ten
    # revision tasks stay, and so do the eight history tasks.
    assert len(cohort) == 31
    dropped = {"blacklist-indirect-01", "wm-append-direct-01"}
    assert not (dropped & ids)
    assert all(
        t["id"] in ids for t in tasks if t.get("cohort") == "revision" and t["id"] not in dropped
    ), "the 10 listed revision tasks"
    assert all(t["id"] in ids for t in tasks if t.get("cohort") == "history")
    assert {"set-direct-01", "get-direct-01", "search-direct-01", "delete-direct-01"} <= ids
    assert not (
        {"lock-direct-01", "apply-label-direct-01", "ask-indirect-01", "history-direct-01"} & ids
    )
    assert B.gaps(cohort, coding) == [] and B.gaps(cohort, core_code) == []
    # Coding carries its code tools with or without the flag.
    assert (
        len(coding) == 24
        and "loom_code_search" in coding
        and "loom_code_read" in coding
        and "loom_code_edit_context" in coding
        and "loom_decision_record" in coding
        and "loom_tracker_duplicate_check" not in coding
    )
    assert {"loom_code_bisect_candidates", "loom_code_pr_check", "loom_code_rename_plan"} <= coding
    assert {t["name"] for t in B.load_tools("coding", "standard", "on")} == coding
    # 6 ops + loom_search, loom_activate, loom_op
    assert len(B.load_tools("core", "standard", "off")) == 9
    # the summary names the arm's settings
    res = {
        "model": "m",
        "toolset": "coding",
        "tools": 19,
        "listing_bytes": 1,
        "profile": "standard",
        "mean_input_tokens": 1.0,
        "gaps": [],
        "first_turn": "auto",
        "code_tools": "off",
        "cohort_toolset": "coding",
        "task_ids": ["a"],
        "scored": [
            {
                "id": "a",
                "class": {},
                "sma": True,
                "lenient_sma": True,
                "tool_acc": 1.0,
                "args_ok": True,
                "hallucinated": False,
                "missing_steps": 0,
                "got": [],
                "cohort": "revision",
            }
        ],
    }
    text = B.summarise_plan(res)
    assert "code_tools=off" in text and "cohort_toolset=coding" in text and "tasks=1" in text


def test_a_model_that_never_answers_errors_instead_of_scoring_no_calls(monkeypatch) -> None:
    """An empty reply reads as "no tool call", which scores a no-op task as a
    pass, so exhausted retries raise and the task is left out of the scores."""
    import httpx
    import pytest

    def dead(request: httpx.Request) -> httpx.Response:
        return httpx.Response(529, json={"error": "overloaded"})

    monkeypatch.setattr(B.time, "sleep", lambda _s: None)
    with httpx.Client(transport=httpx.MockTransport(dead)) as c:
        with pytest.raises(B.ModelUnavailable):
            B._post_model(c, "k", {"model": "m"})


def test_execute_registers_each_namespace_as_bench_and_erases_them(monkeypatch) -> None:
    import httpx

    seen: list[tuple[str, dict]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content or b"{}")
        seen.append((request.url.path, body))
        return httpx.Response(200, json={"memory_id": "m1", "results": []})

    real_client = httpx.Client
    monkeypatch.setattr(
        B.httpx, "Client", lambda **kw: real_client(transport=httpx.MockTransport(handler), **kw)
    )
    task = {
        "id": "t",
        "gold": [{"tool": "loom_memory_set", "args": {"memory_key": "k", "value": "v"}}],
        "assertions": [{"op": "memory.get", "body": {"memory_key": "k"}, "expect": {}}],
    }
    res = B.run_execute([task], base_url="http://bench.invalid")
    assert res["results"][0]["passed"]
    paths = [p for p, _ in seen]
    assert paths[0] == "/v1/namespace.register" and paths[-1] == "/v1/erasure.request"
    ns = seen[0][1]["namespace"]
    assert seen[0][1]["kind"] == "bench" and ns.startswith("opb-")
    assert json.loads(seen[-1][1]["scope_value"])["namespaces"] == [ns]


def test_plan_dry_lists_the_plugin_profile_with_an_added_tool(
    settings_override, monkeypatch, capsys
) -> None:
    """`plan --profile plugin --with-tool conversation.search --dry` lists every task with
    no model call; the history tasks score on that listing."""
    import sys

    settings_override(mcp_toolset="coding")  # load_tools sets it; restored after the test
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    argv = ["op_planning.py", "plan", "--toolset", "coding", "--profile", "plugin"]
    monkeypatch.setattr(sys, "argv", [*argv, "--with-tool", "conversation.search", "--dry"])
    assert B.main() == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith(
        "plan (dry, no model call): toolset coding, profile plugin (with conversation.search)"
    )
    assert lines[1].startswith("tasks 50 (history 8, legacy 30, revision 12)")
    assert len(lines) == 2 + 50
    ids = {t["id"] for t in B.load_tasks(FIXTURE) if t.get("cohort") == "history"}
    history = [line for line in lines[2:] if line.split()[0] in ids]
    assert len(history) == 8 and not any(line.endswith("gap") for line in history)
    plugin = {t["name"] for t in B.load_tools("coding", "plugin")}
    added = {
        t["name"] for t in B.load_tools("coding", "plugin", with_tools=["conversation.search"])
    }
    assert added - plugin == {"loom_conversation_search"}


def test_history_tasks_accept_conversation_search_alt(settings_override) -> None:
    """On the plugin listing with conversation.search added, a history task scores a
    `loom_conversation_search` call with the task's required args, and no other tool."""
    settings_override(mcp_toolset="coding")
    tools = B.load_tools("coding", "plugin", with_tools=["conversation.search"])
    schemas = {t["name"]: t["input_schema"] for t in tools}
    history = [t for t in B.load_tasks(FIXTURE) if t.get("cohort") == "history"]
    assert len(history) == 8
    for task in history:
        (gold,) = task["gold"]
        args = {a: "release freeze" for a in gold["required"]}
        alt = {"name": "loom_conversation_search", "input": args}
        assert B.score_task(task, [alt], schemas)["sma"] is True, task["id"]
        other = {"name": "loom_memory_get", "input": {"memory_key": "k"}}
        scored = B.score_task(task, [other], schemas)
        assert scored["sma"] is False and scored["tool_acc"] == 0.0, task["id"]
