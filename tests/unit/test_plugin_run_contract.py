"""The coding plugins' run ledger requests are ones the run wire models take.

`integrations/claude-code-plugin/tests/fixtures/run-ledger-wire.json` holds the bodies
the plugin builds from fixed inputs; its node tests hold the plugin to those bodies, and
this file holds the server to them."""

import json
import re
from functools import cache
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from server.code.domain.index.remote import repo_id_of, repo_tag
from server.memory.api.models_session_brief import SessionBriefSaveInput
from server.tasks.api.models_run import RunBeginInput, RunCompleteInput, RunProgressInput

_PLUGIN = Path(__file__).resolve().parents[2] / "integrations/claude-code-plugin"

_MODELS: dict[str, type[BaseModel]] = {
    "run.begin": RunBeginInput,
    "run.progress": RunProgressInput,
    "run.complete": RunCompleteInput,
    "session.brief_save": SessionBriefSaveInput,
}


@cache
def _wire() -> dict[str, Any]:
    return json.loads((_PLUGIN / "tests/fixtures/run-ledger-wire.json").read_text())


def _model(key: str) -> type[BaseModel]:
    # `run.progress.stop` is a `run.progress` body; `run.begin` and `session.brief_save`
    # are their own ops.
    return _MODELS[key.rsplit(".", 1)[0] if key.count(".") > 1 else key]


def _off_progress_keys() -> set[str]:
    """The keys the plugin's send gate lets out in an off session's run.progress."""
    gate = (_PLUGIN / "lib/off-record-gate.mjs").read_text()
    found = re.search(r"OFF_PROGRESS_KEYS = new Set\(\[([^\]]*)\]\)", gate)
    assert found, "lib/off-record-gate.mjs declares OFF_PROGRESS_KEYS"
    return set(re.findall(r'"([a-z_]+)"', found.group(1)))


@pytest.mark.parametrize("key", sorted(_wire()["requests"]))
def test_a_plugin_body_is_a_valid_request(key: str) -> None:
    body = _wire()["requests"][key]
    model = _model(key)
    # A field the server renames fails here, not in a user's session, where the server
    # would name it in ignored_args and drop it.
    assert body.keys() <= model.model_fields.keys()
    model.model_validate(body)


def test_off_bodies_carry_only_the_mark() -> None:
    off = _off_progress_keys()
    # The run it names, its turn and its wait: no text, no checkout.
    assert off <= {"org", "namespace", "session_id", "run_id", "turn_open", "waiting", "signal_seq"}
    assert off <= RunProgressInput.model_fields.keys()
    assert _wire()["requests"]["run.progress.off"].keys() <= off
    begin = RunBeginInput.model_validate(_wire()["requests"]["run.begin.off"])
    assert begin.presence == "off"
    assert begin.metadata["off_record"] is True
    assert not (begin.branch or begin.head_sha or begin.base_commit or begin.user_request)


def test_the_plugin_begins_a_run_with_its_presence_off() -> None:
    # The plugin names its choice on every begin: a begin that names none keeps the
    # stored one, so a retried begin would keep whatever an earlier one chose.
    for key in ("run.begin", "run.begin.off"):
        assert _wire()["requests"][key]["presence"] == "off"


def test_the_close_sends_again_the_checks_each_report_sent() -> None:
    # The same ids, so the server's one row a check id keeps the replay from adding any.
    progress = RunProgressInput.model_validate(_wire()["requests"]["run.progress.checks"])
    complete = RunCompleteInput.model_validate(_wire()["requests"]["run.complete"])
    assert progress.checks and complete.checks == progress.checks
    assert {check.source for check in progress.checks} == {"hook"}
    assert len({check.check_id for check in progress.checks}) == len(progress.checks)


def test_the_plugin_and_server_agree_on_the_repository_id() -> None:
    repo = _wire()["repo"]
    assert repo_id_of(repo["canonical"]) == repo["repo_id"]
    assert repo_tag(repo["remote"]).removeprefix("repo:") == repo["repo_id"]
    assert _wire()["requests"]["run.begin"]["repo"] == repo["canonical"]


def test_the_close_sends_again_the_commits_a_report_sent() -> None:
    # A sha the run holds is not stored again, so the close's range adds none.
    commit = RunProgressInput.model_validate(_wire()["requests"]["run.progress.commit"])
    complete = RunCompleteInput.model_validate(_wire()["requests"]["run.complete"])
    assert commit.commits and complete.commits == commit.commits
    # The report names the branch and HEAD the commit left the checkout at.
    assert (commit.branch, commit.head_sha) == (commit.commits[0].branch, commit.commits[0].sha)


def test_a_pull_request_report_names_its_branch() -> None:
    # The run's marker on the pull request takes the run's branch as the call leaves it.
    pr = RunProgressInput.model_validate(_wire()["requests"]["run.progress.pr"])
    assert pr.pr_number and pr.branch and not pr.commits


def test_a_brief_save_names_the_session_run() -> None:
    begin = _wire()["requests"]["run.begin"]
    brief = SessionBriefSaveInput.model_validate(_wire()["requests"]["session.brief_save"])
    assert (brief.run_id, brief.session_id) == (begin["run_id"], begin["session_id"])
