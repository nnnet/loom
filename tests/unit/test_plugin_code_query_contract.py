"""The hook contract uses requests and replies served by the existing wire models, and the
plugin's primer bundle and skill name the fields the code ops take and serve."""

import asyncio
import json
import re
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from server.code.api.models_read import (
    BundleBlock,
    BundleFile,
    CodeReadInput,
    CodeReadOutput,
    CountBlock,
)
from server.code.api.models_rename import CodeRenamePlanInput, CodeRenamePlanOutput
from server.code.api.models_search import QUERY_MAX_CHARS, CodeSearchInput, CodeSearchOutput
from server.code.api.models_symbol import (
    CodeCallersInput,
    CodeCallersOutput,
    CodeImpactInput,
    CodeImpactOutput,
    CodeSymbolInput,
    CodeSymbolOutput,
)
from server.code.app.index.ingest_chunks import chunks_and_facets
from server.code.app.index.ingest_parse import _PARSERS, parse_file
from server.code.app.search import priors, rerank, shape
from server.code.app.search.definitions import _traces
from server.code.app.search.state import CodeSearchResult
from server.code.app.symbol import neighbours
from server.code.domain import bundle, deadline
from server.code.domain.extract import lang_detect, treesitter
from server.code.domain.extract.chunker import chunk_file
from server.code.domain.index import verdicts
from server.code.domain.units import CHARS_PER_TOKEN, CodeUnit
from server.settings import Settings

_PLUGIN = Path(__file__).resolve().parents[2] / "integrations/claude-code-plugin"
_FIXTURES = _PLUGIN / "tests/fixtures"
_PY = b'''\
import os
from helpers import retry

LIMITS = {"attempts": 3, "backoff_seconds": 2, "deadline_seconds": 30, "jitter": True}


def upload(bucket, key):
    """Send one object."""
    return retry(lambda: os.stat(key), LIMITS)


class Uploader:
    """Sends objects to one bucket."""

    def send(self, key):
        return upload(self.bucket, key)
'''
_CONFTEST = b'''\
import pytest

from app.db import connect


@pytest.fixture
def temp_database(tmp_path):
    """A database in a temporary directory, closed after the test."""
    database = connect(tmp_path / "uploads.db")
    database.execute("CREATE TABLE uploads (bucket TEXT, key TEXT, attempts INTEGER)")
    yield database
    database.close()
'''
_WORKFLOW = b"""\
from praktika import Workflow

from ci.jobs import integration_tests, style_check, unit_tests

workflow = Workflow.Config(
    name="PullRequest",
    event=Workflow.Event.PULL_REQUEST,
    jobs=[style_check, unit_tests, integration_tests],
    enable_cache=True,
    enable_report=True,
)
"""
_EX = b"""\
defmodule S3Uploader do
  def upload(bucket, key) do
    with_retries(3, fn -> Client.put_object(bucket, key) end)
  end
end
"""
# A file of each language whose preamble alone the hook leaves out, by language: the
# lane's grammar module and the source, a class constant above the class's one method.
_LANE_SOURCES = {
    "csharp": (
        "tree_sitter_c_sharp",
        b"""\
using System;

namespace Upload;

public class S3Uploader
{
    public const int Attempts = 3;

    public void Put(string key)
    {
        Console.WriteLine(key);
    }
}
""",
    ),
    "php": (
        "tree_sitter_php",
        b"""\
<?php

namespace Upload;

class S3Uploader
{
    private const ATTEMPTS = 3;

    public function put(string $key): void
    {
        echo $key;
    }
}
""",
    ),
    "kotlin": (
        "tree_sitter_kotlin",
        b"""\
package upload

import java.io.File

class S3Uploader {
    private val attempts = 3

    fun put(key: String) {
        println(key)
    }
}
""",
    ),
    "swift": (
        "tree_sitter_swift",
        b"""\
import Foundation

class S3Uploader {
    let attempts = 3

    func put(key: String) {
        print(key)
    }
}
""",
    ),
    "scala": (
        "tree_sitter_scala",
        b"""\
package upload

import scala.util.Try

class S3Uploader {
    val Attempts = 3

    def put(key: String): Unit = {
        println(key)
    }
}
""",
    ),
}


def _intent() -> dict:
    return json.loads((_FIXTURES / "search-intent.json").read_text())


def _language(path: str) -> str:
    return treesitter.lang_for_path(path) or lang_detect.detect_by_extension(path)


def test_prompt_pack_reads_a_query_as_the_search_ranking_does():
    """The hook drops the tests and the documents a query did not ask for; it must read
    the query as the ranking that lifted them does."""
    wire = _intent()
    assert set(wire["test_words"]) == priors._TEST_INTENT_TOKENS
    assert set(wire["doc_words"]) == priors._DOC_INTENT_TOKENS
    assert (
        wire["long_query_lexemes"] == Settings.model_fields["code_search_query_max_tokens"].default
    )
    assert wire["intent_head_lexemes"] == priors._INTENT_HEAD_LEXEMES
    for case in wire["intent"]:
        assert priors.asks_for_tests(case["query"]) == case["tests"], case["query"]
        assert priors.asks_for_docs(case["query"]) == case["docs"], case["query"]


def test_prompt_pack_reads_a_bug_report_as_the_search_does():
    """The hook asks for the listwise pick, and holds the answer to its confidence, only
    for a query the search runs the pick for."""
    wire = _intent()
    assert wire["issue_min_words"] == shape._ISSUE_MIN_WORDS
    assert tuple(wire["issue_word_prefixes"]) == shape._ISSUE_TOKEN_PREFIXES
    for case in wire["issue"]:
        read = shape.classify_query_shape(case["query"]) == "issue"
        assert read == case["issue"], case["query"]


def test_prompt_pack_sends_a_deadline_the_search_takes():
    """The hook sends `deadline_ms` with the search it asks the pick for, held to the
    bounds the search has: a refused request is a prompt with no pointers."""
    wire = _intent()
    assert wire["deadline_min_ms"] == deadline.MIN_MS
    assert wire["deadline_max_ms"] == deadline.MAX_MS
    for sent in (wire["deadline_min_ms"], wire["deadline_max_ms"]):
        request = CodeSearchInput(query="upload fails", deadline_ms=sent)
        budget = deadline.start(request.deadline_ms)
        assert budget is not None and budget.ms == sent
    with pytest.raises(ValidationError):
        CodeSearchInput(query="upload fails", deadline_ms=wire["deadline_max_ms"] + 1)
    # What the floor keeps the hook from sending: no deadline at all, and a refusal.
    assert deadline.start(CodeSearchInput(query="upload fails", deadline_ms=0).deadline_ms) is None
    with pytest.raises(ValidationError):
        CodeSearchInput(query="upload fails", deadline_ms=-1)


def test_prompt_pack_prints_a_cause_sentence_no_longer_than_the_search_serves():
    """The hook drops a cause sentence over the length the search serves one at. The
    fixture holds the figure to the search here, and the plugin's tests hold the hook to
    the fixture."""
    assert _intent()["cause_max_chars"] == rerank._CAUSE_MAX_CHARS


def test_prompt_pack_texts_name_what_the_search_starts_a_pick_with():
    """The hook's header, its notes and the integration page say how much of the deadline
    the search needs left to start a pick, which is how low the pick's bound can be set.
    The fixture holds the figure to the search here, and the plugin's tests hold the texts
    to the fixture."""
    floor = _intent()["pick_start_floor_ms"]
    units = [CodeUnit(unit_id="u", path="a.py", start_line=1, end_line=1)]
    started = []

    async def pick(picker, query, ranked):
        started.append(query)
        return ranked, 1, "high"

    def cut_with(left_ms: int) -> list[str]:
        budget = deadline.Budget(ms=left_ms)
        with (
            patch.object(rerank, "_pick_units", pick),
            patch.object(deadline.Budget, "left_ms", lambda self: left_ms),
        ):
            plan = ("builtin:pick", 1, 0, object())
            asyncio.run(rerank._rerank_stage(plan, "q", units, {}, CodeSearchResult(budget=budget)))
        return budget.cut

    assert cut_with(floor - 1) == ["rerank skipped"] and started == []
    assert cut_with(floor) == [] and started == ["q"]


def test_prompt_pack_sends_a_traceback_as_the_frame_lookup_reads_it():
    """The hook searches with one line cut at 2,000 characters. The frame lookup reads a
    frame from the start of a line and the innermost one last, so it reads none from that
    query: the hook sends the request with its lines as `report`, to the same bound."""
    case = _intent()["report"]
    request = CodeSearchInput(query=case["query"], report=case["prompt"])
    assert _traces(request.query)[0] == []
    frames = [frame["function"] for frame in _traces(request.report)[0][0]]
    assert frames == case["frames"]
    assert case["max_chars"] == QUERY_MAX_CHARS


def test_prompt_pack_reads_by_kind_only_source_the_index_parses_to_symbols():
    wire = _intent()
    by_kind = [*wire["definition_source_paths"], *wire["lane_source_paths"]]
    for path in by_kind:
        assert _language(path) in _PARSERS, path
    # An extension the server reads as one of those languages is in one of the two lists
    # too, or the fixture names it as a file whose every unit counts.
    languages = {_language(path) for path in by_kind}
    named = [path.lower() for path in (*by_kind, *wire["other_paths"])]
    for ext in sorted({*treesitter._CPP_EXTS, *lang_detect.LANG_BY_EXTENSION}):
        if _language(f"a{ext}") in languages:
            assert any(path.endswith(ext) for path in named), ext


def test_prompt_pack_knows_every_chunk_kind_of_a_parsed_file():
    pytest.importorskip("tree_sitter_python")
    wire = _intent()
    parsed = parse_file("src/io/upload.py", _PY)
    assert parsed is not None
    kinds = {chunk.kind for chunk in chunk_file(parsed)}
    assert {"function", "class_skeleton", "file_header", "other"} <= kinds
    assert kinds <= {*wire["definition_kinds"], "file_header", "other"}
    # A language with no parser has no definition to return: every chunk is `other`.
    text = parse_file("lib/s3_uploader.ex", _EX)
    assert text is not None
    assert {chunk.kind for chunk in chunk_file(text)} == {"other"}


def test_prompt_pack_leaves_out_only_the_preamble_of_a_lane_file():
    """In a C#, PHP, Kotlin, Swift or Scala file the hook leaves out the `file_header` and
    counts every other unit. The language's lane writes the leading imports as that header,
    a `function` per method and no `class_skeleton`: a class's head and its constant are an
    `other` unit, where the chunker of Python or Java source writes them into a
    `class_skeleton`. A file no lane read is line windows, all `other`, with no header
    (`test_prompt_pack_knows_every_chunk_kind_of_a_parsed_file`)."""
    wire = _intent()
    for path in wire["lane_source_paths"]:
        grammar, source = _LANE_SOURCES[_language(path)]
        pytest.importorskip(grammar)
        parsed = parse_file(path, source)
        assert parsed is not None, path
        chunks = chunks_and_facets(parsed, path, source, 6000)[0]
        assert {chunk.kind for chunk in chunks} == {"file_header", "function", "other"}, path
        constant = [chunk.kind for chunk in chunks if "attempts = 3" in chunk.content.lower()]
        assert constant == ["other"], path


def test_prompt_pack_counts_the_kind_that_holds_fixtures_and_ci_definitions():
    """A query that asks for tests is answered with a pytest fixture or a CI definition
    written as assignments: neither is a function chunk, and neither path is one the
    hook reads as a test, so the hook counts their kind when the query asks for tests."""
    pytest.importorskip("tree_sitter_python")
    wire = _intent()
    for path, source, needle in (
        ("conftest.py", _CONFTEST, b"def temp_database"),
        ("ci/workflows/pull_request.py", _WORKFLOW, b"workflow = "),
    ):
        parsed = parse_file(path, source)
        assert parsed is not None
        line = source[: source.index(needle)].count(b"\n") + 1
        kinds = {
            chunk.kind for chunk in chunk_file(parsed) if chunk.start_line <= line <= chunk.end_line
        }
        assert kinds and kinds <= set(wire["test_intent_kinds"]), path
        assert not priors._noise_path(path), path


def test_prompt_pack_calls_source_what_the_index_calls_source():
    """The hook sends no pointer into a file a fix is not made in. The path rule is the
    hook's own; where the index has a notion of source the two agree: a path the hook
    keeps as source is source to the index and not one its ranking demotes as a test or
    as prose, a file with one of the index's document suffixes is a document to the
    hook, and so is a file the ranking reads as a change log by its name."""
    wire = _intent()
    for path in wire["source_paths"]:
        assert verdicts.classify_path(path) == verdicts.PATH_CLASS_SRC, path
        assert not priors._noise_path(path), path
        assert not priors.is_prose_path(path), path
    for suffix in neighbours._DOC_SUFFIXES:
        assert any(path.endswith(suffix) for path in wire["document_paths"]), suffix
    for path in wire["change_log_paths"]:
        assert priors.is_prose_path(path), path


def test_prompt_pack_typed_fixtures_match_the_server_wire_contract():
    wire = json.loads((_FIXTURES / "code-query-wire.json").read_text())
    models = {
        "code.symbol": (CodeSymbolInput, CodeSymbolOutput),
        "code.callers": (CodeCallersInput, CodeCallersOutput),
        "code.impact": (CodeImpactInput, CodeImpactOutput),
    }
    for op, (request, response) in models.items():
        assert wire["requests"][op].keys() <= request.model_fields.keys()
        parsed = request.model_validate(wire["requests"][op])
        assert parsed.name == "Parser.parse_record"
        assert wire["responses"][op].keys() <= response.model_fields.keys()
        response.model_validate(wire["responses"][op])
        assert wire["empty_responses"][op].keys() <= response.model_fields.keys()
        response.model_validate(wire["empty_responses"][op])
    CodeSearchOutput.model_validate(wire["responses"]["code.search"])

    body_request = CodeSymbolInput.model_validate(wire["symbol_body"]["request"])
    assert body_request.include_body
    assert body_request.token_budget == 600
    CodeSymbolOutput.model_validate(wire["symbol_body"]["response"])


# The rename line the plugin's skill carries, word for word (its line breaks aside).
_RENAME_LINE = (
    "Apply a rename plan by running its `patch_command`, which pipes the whole plan from the "
    "loom CLI to git apply; do not retype `diff` (a typed patch loses CRLF line endings and "
    "drifts over long diffs) unless the CLI is missing. A `mentions_count` above 0 means "
    "comments or strings still name the symbol."
)


def _js_number(source: str, name: str) -> int:
    """The value of `export const <name> = <digits>;`, which may group them with `_`."""
    found = re.search(rf"export const {name} = (\d[\d_]*);", source)
    assert found, f"no {name}"
    return int(found.group(1))


def test_the_skill_applies_a_rename_plan_by_the_fields_the_plan_serves():
    reference = (_PLUGIN / "skills/loom-code/reference.md").read_text()
    assert _RENAME_LINE in " ".join(reference.split())
    skill = (_PLUGIN / "skills/loom-code/SKILL.md").read_text()
    assert "`loom_code_rename_plan` (`name`, `new_name`)" in skill
    assert "`patch_command`" in skill
    assert {"patch_command", "mentions_count", "diff"} <= CodeRenamePlanOutput.model_fields.keys()
    assert {"name", "new_name", "changed_paths"} <= CodeRenamePlanInput.model_fields.keys()


def test_the_primer_bundle_sends_what_code_read_takes_and_reads_what_it_serves():
    """The session-start hook asks code.read for a count, then a bundle, of the whole
    repository within a budget the request schema takes, at most what the primer's
    text can hold at 4 characters a token. tests/session-start.test.mjs asserts that it
    sends the fixture's requests and reads its replies, an outlined file among them."""
    lib = (_PLUGIN / "lib/session-start.mjs").read_text()
    least, most = _js_number(lib, "PRIMER_BUNDLE_MIN"), _js_number(lib, "PRIMER_BUNDLE_MAX")
    assert least == bundle.MIN_BUDGET < most <= bundle.HTTP_MAX
    assert most * max(CHARS_PER_TOKEN.values()) == _js_number(lib, "PRIMER_TEXT_MAX")
    wire = json.loads((_FIXTURES / "code-query-wire.json").read_text())["primer_bundle"]
    count, read = wire["count"], wire["bundle"]
    for leg in (count, read):
        assert leg["request"].keys() <= CodeReadInput.model_fields.keys()
        assert leg["response"].keys() <= CodeReadOutput.model_fields.keys()
        for budget in (least, most):
            CodeReadInput.model_validate({**leg["request"], "token_budget": budget})
    asked = CodeReadInput.model_validate(count["request"])
    assert asked.count_only and asked.prefix == ""
    assert count["request"] == {**read["request"], "count_only": True}
    assert not CodeReadInput.model_validate(read["request"]).count_only
    counts = count["response"]["counts"]
    assert counts.keys() <= CountBlock.model_fields.keys()
    assert CodeReadOutput.model_validate(count["response"]).counts is not None
    served = read["response"]["bundle"]
    assert served.keys() <= BundleBlock.model_fields.keys()
    assert all(f.keys() <= BundleFile.model_fields.keys() for f in served["files"])
    block = CodeReadOutput.model_validate(read["response"]).bundle
    assert block is not None and {f.mode for f in block.files} == {"full", "outline"}
