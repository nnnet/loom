"""The Ruby SDK's operation table, per-op methods and error classes are generated from
the registry and the server's error codes; this fails when a checked-in file is stale."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest

from scripts.codegen import sdk_rb_gen
from server.operations.registry import ALL_OPERATIONS


@pytest.mark.parametrize(
    "target,build", sdk_rb_gen.TARGETS, ids=lambda t: getattr(t, "display", "")
)
def test_generated_ruby_file_is_current(
    target: sdk_rb_gen.GeneratedFile, build: Callable[[], str]
) -> None:
    assert target.is_current(build()), f"{target.display} is stale: run {sdk_rb_gen.COMMAND}"


def test_check_mode_reports_a_stale_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target, build = sdk_rb_gen.TARGETS[0]
    stale = replace(target, path=tmp_path / "ops.rb")
    stale.path.write_text("# an older table\n", encoding="utf-8")
    assert stale.sync(build(), check=True) == 1
    assert "is stale: run python scripts/codegen/sdk_rb_gen.py" in capsys.readouterr().err


def test_generated_table_covers_every_operation() -> None:
    text = (sdk_rb_gen.OUT_DIR / "ops.rb").read_text(encoding="utf-8")
    for op in ALL_OPERATIONS:
        group, method = sdk_rb_gen.split_op(op.name)
        assert f'"{op.name}" => OpSpec.new("{op.name}", "{group}", "{method}",' in text, op.name
    assert text.count(" => OpSpec.new(") == len(ALL_OPERATIONS)


def test_the_ruby_count_is_the_table_it_counts() -> None:
    """The table and its count are generated from one registry in one pass, and the count is
    the table's own size, so a merge that keeps both sides' entries cannot leave a count that
    disagrees with the table. The rows are checked against the registry and the count against
    the table, so neither can be hand-merged apart from the other."""
    text = (sdk_rb_gen.OUT_DIR / "ops.rb").read_text(encoding="utf-8")
    rows = text.count("=> OpSpec.new(")
    assert rows == len(ALL_OPERATIONS)
    assert "OP_COUNT = OPS.size" in text


def test_a_method_comment_says_only_what_the_registry_declares() -> None:
    # Fails when a comment labels an op with a trait the registry does not declare: an
    # admin read is not read-only by the registry's flag, and it is not a write either.
    lines = {line.strip() for line in sdk_rb_gen.build_ops().splitlines()}
    labels = [line for line in lines if line.startswith("# `")]
    for op in ALL_OPERATIONS:
        traits = [op.required_role.name.lower()]
        if op.read_only:
            traits.append("read-only")
        if op.idempotent and not op.read_only:
            traits.append("Idempotency-Key")
        if op.maturity != "stable":
            traits.append(op.maturity)
        assert f"# `{op.name}` ({', '.join(traits)})." in lines, op.name
        # Only the op's own label: a summary may use the word in a sentence.
        for label in labels:
            if label.startswith(f"# `{op.name}` ("):
                listed = label.split("` (", 1)[1].removesuffix(").").split(", ")
                assert "writes" not in listed, label


def test_session_content_table_matches_every_registered_operation() -> None:
    # Fails when the table lacks a session-content op: the client would send that op on
    # its own after the store reads protected.
    text = (sdk_rb_gen.OUT_DIR / "ops.rb").read_text(encoding="utf-8")
    rows = text.split("SESSION_CONTENT_OPS = [\n", 1)[1].split("      ].freeze", 1)[0]
    names = [line.strip().rstrip(",").strip('"') for line in rows.splitlines()]
    assert names == sorted(op.name for op in ALL_OPERATIONS if op.session_content)
    assert "memory.set" in names and "memory.get" not in names


def test_ruby_method_names_follow_the_python_sdk_and_skip_object_methods() -> None:
    assert sdk_rb_gen.split_op("tracker.source.add") == ("tracker", "source_add")
    assert sdk_rb_gen.split_op("memory.import") == ("memory", "import")
    assert sdk_rb_gen.split_op("memory.inspect") == ("memory", "inspect_")


def test_an_error_class_never_hides_a_constant_the_gem_relies_on() -> None:
    names = {name for _code, name, *_ in sdk_rb_gen.error_codes()}
    assert not names & sdk_rb_gen.RESERVED_CONSTANTS


def test_every_documented_error_code_has_a_class() -> None:
    from scripts.codegen.docs_reference import render_errors

    documented = {line[6:-1] for line in render_errors().splitlines() if line.startswith("#### `")}
    classes = {code for code, *_ in sdk_rb_gen.error_codes()}
    assert documented == classes
    assert ("PINNED_CONFLICT", "PinnedConflict") in {
        (c, n) for c, n, *_ in sdk_rb_gen.error_codes()
    }
