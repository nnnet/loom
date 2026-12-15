"""The dashboard's words for a decision by where it came from
(frontend/src/lib/decisionWords.ts) cover each origin the server serves, no more and no
fewer, each with its badge and what Confirm means there; a chat decision's words name
Slack and never a thread, since `chat` covers Slack threads and channel-days alike. The
server's own origin words (`review_copy.ORIGIN_WORDS`, for refusals) cover the discussion
origins exactly."""

from __future__ import annotations

import re
from pathlib import Path
from typing import get_args

from server.memory.api.models_trust import Origin
from server.memory.domain.lineage import ORIGINS
from server.memory.domain.review_copy import ORIGIN_WORDS
from server.memory.domain.review_state import DISCUSSION_ORIGINS

WORDS = "frontend/src/lib/decisionWords.ts"
# An entry of ORIGIN_WORDS: its key at two spaces, then its object, on one line or wrapped.
_ENTRY = re.compile(r"^  ([a-z]+): \{(.*?)\},?$", re.MULTILINE | re.DOTALL)
_FIELD = re.compile(r'(\w+): (?:"([^"]*)"|([A-Z_]+))')


def _entries() -> dict[str, dict[str, str]]:
    text = (Path(__file__).resolve().parents[2] / WORDS).read_text()
    consts = dict(re.findall(r'^const ([A-Z_]+) = "([^"]*)";$', text, re.MULTILINE))
    start = text.index("export const ORIGIN_WORDS")
    block = text[start : text.index("\n};", start) + 1]
    out: dict[str, dict[str, str]] = {}
    for key, body in _ENTRY.findall(block):
        out[key] = {name: lit or consts[const] for name, lit, const in _FIELD.findall(body)}
    return out


def test_every_origin_has_its_badge_and_confirm_words() -> None:
    entries = _entries()
    assert set(entries) == set(ORIGINS) == set(get_args(Origin))
    for origin, words in entries.items():
        assert words.get("badge"), origin
        assert words.get("confirmTip", "").startswith("Confirm "), origin


def test_a_discussions_confirm_says_it_is_no_agreement() -> None:
    entries = _entries()
    for origin in DISCUSSION_ORIGINS:
        assert "It doesn't mean you agree." in entries[origin]["confirmTip"]
    for origin in set(ORIGINS) - set(DISCUSSION_ORIGINS):
        assert entries[origin]["confirmTip"] == "Confirm this decision is right, as written."


def test_chat_words_name_slack_and_never_a_thread() -> None:
    chat = _entries()["chat"]
    assert all("thread" not in text.lower() for text in chat.values())
    assert "Slack" in chat["badge"] and "Slack" in chat["confirmTip"]
    for words in ORIGIN_WORDS["chat"]:
        assert "thread" not in words and "Slack" in words


def test_the_servers_origin_words_cover_the_discussion_origins() -> None:
    assert set(ORIGIN_WORDS) == set(DISCUSSION_ORIGINS)
