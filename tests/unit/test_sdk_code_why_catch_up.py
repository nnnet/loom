"""`CodeClient.why` sends the range, the end line defaulting to the start, and the
repository, commit and namespace only when given: the server defaults them."""

from __future__ import annotations

from typing import Any

import pytest
from loom.code import CodeClient


class _Transport:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def post(self, op_path: str, payload: dict[str, Any], *a: Any, **k: Any) -> Any:
        self.calls.append((op_path, payload))
        return {"verdict": "unknown"}


class _Agent:
    def __init__(self) -> None:
        self.transport = _Transport()


@pytest.mark.asyncio
async def test_why_sends_the_range_and_only_the_fields_given() -> None:
    agent = _Agent()
    code = CodeClient(agent)  # type: ignore[arg-type]
    await code.why("src/a.py", 10)
    await code.why(
        "src/a.py", 10, 14, repo="acme/api", at_commit="abc1234", limit_prs=5, namespace="code-x"
    )
    (op, bare), (_, full) = agent.transport.calls
    assert op == "/v1/code.why"
    assert bare == {"path": "src/a.py", "start_line": 10, "end_line": 10, "limit_prs": 3}
    assert full == {
        "path": "src/a.py",
        "start_line": 10,
        "end_line": 14,
        "limit_prs": 5,
        "repo": "acme/api",
        "at_commit": "abc1234",
        "namespace": "code-x",
    }
