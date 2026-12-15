"""knowledge.citations.check: the matcher, the wire models, and the handler's order,
bounds and gate, against a recording stand-in for ClickHouse."""

from __future__ import annotations

import random
import re
import sys
import unicodedata
from collections import Counter
from datetime import datetime
from typing import Any

import pydantic
import pytest

from server.auth import authz
from server.core import request_work
from server.core.ch import sequential_reads_active
from server.core.errors import ValidationError
from server.core.hashing import canonical_document_text, sha256_text
from server.core.ratelimit import DEFAULT_LIMITS, op_class_for
from server.knowledge.api.models_citations import (
    MAX_CITATIONS,
    MAX_QUOTE_CHARS,
    MIN_QUOTE_CHARS,
    Citation,
    CitationAnswer,
    CitationRef,
    KnowledgeCitationsCheckInput,
)
from server.knowledge.api.models_query import MAX_LIST_BYTES
from server.knowledge.app import citations as app
from server.knowledge.domain import citations as matcher
from server.knowledge.domain.citations import compared_text, holds, locate_each, text_sha256
from server.observability.budget_shape import current_budget_shape, note_budget_shape
from server.operations import toolsets
from server.operations.base import Role
from server.operations.dashboard import NOT_IN_DASHBOARD
from server.operations.registry import OPERATIONS_BY_NAME
from server.settings.catalog import OP_SHAPE_BUDGETS_P99_MS
from server.transport import mcp_op
from server.transport.lean_results import lean_result
from tests.unit.ch_fake import RecordingCH

OP = "knowledge.citations.check"
ORG, NS = "acme", "kb"
TEXT = "Retention:\n  the sweep keeps every pinned row. It drops   nothing else.\n"
QUOTE = "keeps every  pinned row. It drops"
CANONICAL = "Retention: the sweep keeps every pinned row. It drops nothing else."
TOKEN = "21:32:5b6da1045be1a9abbf9f37ca0b562b3f4de28c0ac84425e2b3594761a77b77a0"
TEXT_SHA = "f0ad4fab6cf3d768dff7fab86471b845b051f3673886a5f6fe8a7af7571daeb5"
HEADS_SQL = "content.size AS text_bytes"
TEXT_SQL = "SELECT org, namespace, source_uri, doc_id"


# ---- the matcher ------------------------------------------------------------------


def _token(canonical: str, needle: str) -> str:
    """The token of the first place `needle` stands in `canonical`; '' when it does not."""
    return locate_each(canonical, [needle])[0][0]


def test_golden_vector() -> None:
    """A stored token and text hash stay valid only while the compared form and the
    token format stay as they are. A change to either fails here, so it is a decision.
    A later version of Unicode does not move them: the normal form of a character that
    is assigned stays as it is."""
    canonical = compared_text(TEXT)
    assert canonical == CANONICAL
    assert _token(canonical, compared_text(QUOTE)) == TOKEN
    assert text_sha256(canonical) == TEXT_SHA
    assert holds(canonical, TOKEN)


def test_quote_matches_across_whitespace_and_compatibility_forms() -> None:
    doc = compared_text("The ﬁle limit is ５０ MB.\r\n\tIt is ﬁxed\nper tenant.")
    for quote in (
        "The file limit is 50 MB.",  # a ligature, a no-break space, full-width digits
        "limit is 50 MB. It is fixed per tenant.",  # across the line break and the tab
        "  It   is fixed\n\nper tenant.  ",  # whitespace in the quote itself
    ):
        assert _token(doc, compared_text(quote)), quote


@pytest.mark.parametrize(
    ("source", "retyped"),
    [
        ("she said “keep every pinned row” twice", 'she said "keep every pinned row" twice'),
        ("rows 10–20 are kept — always", "rows 10-20 are kept - always"),
        ("the sweep keeps every pinned row", "The sweep keeps every pinned row"),
        ("the sweep keeps, as before, every row", "the sweep keeps as before every row"),
        ("the sweep **keeps** every pinned row", "the sweep keeps every pinned row"),
        ("see [the runbook](runbook.md) for the sweep", "see the runbook for the sweep"),
        ("the re­ten­tion sweep keeps rows", "the retention sweep keeps rows"),
        ("the reten​tion sweep keeps rows", "the retention sweep keeps rows"),
        ("the reten-\ntion sweep keeps rows", "the retention sweep keeps rows"),
        ("the sweep keeps every pinned row", "THE SWEEP KEEPS EVERY PINNED ROW"),
        ("the sweep keeps every pinned row and drops the rest", "the sweep keeps ... the rest"),
    ],
    ids=[
        "straight-for-curly-quotes",
        "hyphen-for-dash",
        "first-letter-case",
        "inner-punctuation",
        "markdown-emphasis",
        "markdown-link",
        "soft-hyphen",
        "zero-width",
        "hyphenated-line-break",
        "whole-quote-case",
        "mid-quote-ellipsis",
    ],
)
def test_retyped_quote_is_not_found(source: str, retyped: str) -> None:
    """The match is exact: a quote a model retyped is not the document's words."""
    doc = compared_text(f"Intro. {source} Outro.")
    assert _token(doc, compared_text(source))
    assert _token(doc, compared_text(retyped)) == ""


def test_quote_cut_short_of_its_trailing_punctuation_is_found() -> None:
    """Dropping the end of a quote leaves words the document holds."""
    doc = compared_text("Intro. The sweep keeps every pinned row. Outro.")
    assert _token(doc, "The sweep keeps every pinned row.")
    assert _token(doc, "The sweep keeps every pinned row")


def test_token_of_other_text_does_not_hold() -> None:
    other = CANONICAL.replace("pinned", "locked")
    assert len(other) == len(CANONICAL)
    assert not holds(other, TOKEN)


def test_token_past_the_end_does_not_hold() -> None:
    start, length, sha = TOKEN.split(":")
    assert not holds(CANONICAL, f"{len(CANONICAL) - 5}:{length}:{sha}")
    assert not holds(CANONICAL, f"{len(CANONICAL) + 100}:{length}:{sha}")


def test_first_occurrence_is_named() -> None:
    twice = compared_text("always check twice. then: always check twice. done")
    assert _token(twice, "always check twice").startswith("0:18:")


def test_offsets_count_code_points() -> None:
    """A token's start and length count code points of the canonical text, not UTF-16
    units or bytes, whatever the script."""
    astral = compared_text("Deploy \U0001f680 only after the canary passes.")
    assert _token(astral, "only after the canary").startswith("9:21:")
    cjk = compared_text("保留策略：清理任务保留所有已固定的行，其余全部删除。")
    token = _token(cjk, "清理任务保留所有已固定的行")
    assert token.startswith("5:13:") and holds(cjk, token)
    # NFKC composes a base letter and its combining mark into one code point.
    combining = compared_text("Le café ferme à dix-huit heures.")
    token = _token(combining, compared_text("ferme à dix-huit heures"))
    assert token.startswith("8:23:") and holds(combining, token)


def test_quote_cut_inside_combining_sequence_is_the_known_miss() -> None:
    """A quote that ends on the base letter of a combining sequence, as a chunk edge can
    cut it, is not found: the document composes the letter with its mark."""
    doc = compared_text("The café closes at eighteen hours on weekdays.")
    assert "café" in doc
    assert _token(doc, compared_text("The cafe") + " closes at") == ""
    assert _token(doc, compared_text("The café closes at"))


def test_text_with_lone_surrogate_never_raises() -> None:
    bad = compared_text("alpha beta \ud800 gamma delta epsilon")
    assert text_sha256(bad) == ""
    assert not holds(bad, f"0:{len(bad)}:{'0' * 64}")
    assert _token(bad, "gamma delta epsilon").startswith("13:19:")


def test_extraction_quirks_are_pinned() -> None:
    """What an extractor can leave in a document's text, and whether a quote typed
    without it is found: a ligature is (NFKC unfolds it); a soft hyphen, a zero-width
    character and a hyphenated line break are not."""
    doc = compared_text(
        "The ﬁnal report is conﬁdential. Reten­tion is thirty days. "
        "Dele​tion is permanent. Each back-\nup is encrypted."
    )
    assert _token(doc, "The final report is confidential.")
    assert _token(doc, "Retention is thirty days.") == ""
    assert _token(doc, "Deletion is permanent.") == ""
    assert _token(doc, "Each backup is encrypted.") == ""
    assert _token(doc, "Each back- up is encrypted.")


@pytest.mark.parametrize(
    ("text", "quote"),
    [
        ("Inactive namespaces are swept nightly.", "active namespaces are swept nightly"),
        ("It is unsupported in this release.", "supported in this release"),
        ("Namespaces are swept nightly.", "Namespaces are swept night"),
        ("Rows 2110 to 2190 are kept.", "110 to 2190 are kept"),
        ("The max_len bound is fixed.", "len bound is fixed"),
        ("The bound max_len is fixed.", "The bound max"),
    ],
    ids=["prefix", "negation", "suffix", "digits", "underscore-before", "underscore-after"],
)
def test_quote_inside_a_longer_word_is_not_found(text: str, quote: str) -> None:
    """A quote that starts or ends on a letter, a digit or an underscore stands on whole
    words: the same characters inside a longer word are other words."""
    doc = compared_text(text)
    start = doc.find(quote)
    assert start >= 0
    # No token, and the characters are there: what the answer calls `partial_word`.
    assert locate_each(doc, [quote, "words the text does not hold"]) == [("", True), ("", False)]
    assert not holds(doc, f"{start}:{len(quote)}:{sha256_text(quote)}")
    # The same quote where the text holds it as words of its own.
    whole = compared_text(f"{text} Then: {quote}.")
    token = _token(whole, quote)
    assert token.startswith(f"{len(doc) + 7}:") and holds(whole, token)


def test_quote_edge_on_punctuation_needs_no_word_edge() -> None:
    """The rule is about the quote's own first and last character: where that is
    punctuation, what stands beside it is not looked at."""
    doc = compared_text('He said"keep every pinned row"twice.')
    assert _token(doc, '"keep every pinned row"').startswith("7:")
    assert _token(doc, "keep every pinned row").startswith("8:")


def test_script_without_spaces_matches_inside_a_sentence() -> None:
    """Chinese, Japanese (kanji, hiragana and katakana), Thai, Lao, Khmer and Myanmar
    write no spaces between words, so each of their characters is a word: a quote starts
    and ends anywhere."""
    chinese = compared_text("保留策略：清理任务保留所有已固定的行，其余全部删除。")
    token = _token(chinese, compared_text("任务保留所有已固定的行，其余全部"))
    assert token.startswith("7:") and holds(chinese, token)
    # A katakana word runs on from the one before it, with no space between them.
    japanese = compared_text("データベースサーバーを再起動してから確認する")
    token = _token(japanese, "サーバーを再起動してから確認する")
    assert token.startswith("6:") and holds(japanese, token)
    # Half-width katakana is folded to katakana before the edges are looked at.
    assert _token(japanese, compared_text("ｻｰﾊﾞｰを再起動してから確認する")) == token
    thai = compared_text("งานล้างข้อมูลเก็บทุกแถวที่ปักหมุดไว้และลบส่วนที่เหลือ")
    assert _token(thai, "เก็บทุกแถวที่ปักหมุดไว้")
    # A letter of a spaced script beside one of them is still held to its own word.
    mixed = compared_text("清理任务keeps每一行pinned的数据")
    assert _token(mixed, "任务keeps每一行pinned的")
    assert _token(mixed, "eeps每一行pinned的数据") == ""
    assert _token(mixed, "清理任务keeps每一行pinn") == ""


def test_half_width_katakana_in_the_document_is_folded_too() -> None:
    """A document written in half-width katakana is compared in its folded form, as a
    quote is: a quote in either width is found at one place, counted in folded characters
    (a half-width letter and its voicing mark fold to one)."""
    half = compared_text("ﾃﾞｰﾀﾍﾞｰｽｻｰﾊﾞｰを再起動してから確認する")
    assert half == compared_text("データベースサーバーを再起動してから確認する")
    token = _token(half, "サーバーを再起動してから確認する")
    assert token.startswith("6:16:") and holds(half, token)
    assert _token(half, compared_text("ｻｰﾊﾞｰを再起動してから確認する")) == token
    # Each character is still a word, so a quote starts inside the run of katakana.
    assert _token(half, compared_text("ﾍﾞｰｽｻｰﾊﾞｰを再起動")).startswith("3:11:")


def test_hangul_is_matched_on_whole_words() -> None:
    """Korean writes spaces between words and joins a particle to its noun, so a Hangul
    syllable is a word character: a noun quoted without its particle is cut inside a
    word, and the same noun with the particle is found."""
    korean = compared_text("데이터베이스 서버를 다시 시작한 뒤 확인합니다")
    assert locate_each(korean, ["데이터베이스 서버"]) == [("", True)]
    assert _token(korean, "데이터베이스 서버를").startswith("0:10:")


def test_superscripts_and_subscripts_are_not_folded() -> None:
    """NFKC reads a superscript as its plain character, which changes a number: `10⁶`
    would be `106`. They stay as written, and the rest of the folding stays."""
    doc = compared_text("The ﬁle holds 10⁶ rows of H₂O data, at most ５０ MB™.")
    assert doc == "The file holds 10⁶ rows of H₂O data, at most 50 MB™."
    assert canonical_document_text("holds 10⁶ rows of H₂O") == "holds 106 rows of H2O"
    assert _token(doc, compared_text("The file holds 10⁶ rows of H₂O data"))
    folded = canonical_document_text(doc)
    for retyped in ("file holds 106 rows", "rows of H2O data", "at most 50 MBTM."):
        # Folding every compatibility form would hold these words.
        assert retyped in folded
        assert _token(doc, retyped) == "", retyped
    # The form is stable: text already in it does not change.
    assert compared_text(doc) == doc


def test_kept_characters_are_all_in_the_planes_that_are_scanned() -> None:
    """The class of kept characters is built from planes 0 and 1. Whatever Unicode
    version the interpreter carries, no other plane holds one, and each is a starter,
    so normalising the text around one is normalising the text."""
    tags = ("<super>", "<sub>")
    everywhere = [
        chr(point)
        for point in range(sys.maxunicode + 1)
        if unicodedata.decomposition(chr(point)).startswith(tags)
    ]
    kept = matcher._kept()
    assert len(everywhere) > 200 and all(kept.fullmatch(char) for char in everywhere)
    assert all(unicodedata.combining(char) == 0 for char in everywhere)
    scanned = "".join(chr(point) for point in range(0x20000) if not 0xD800 <= point < 0xE000)
    assert len(kept.findall(scanned)) == len(everywhere)


def _reference(text: str, needle: str) -> int:
    """The first whole-word place of `needle`, by testing every place in turn."""
    word = re.compile(matcher._WORD).fullmatch
    for start in range(len(text) - len(needle) + 1):
        end = start + len(needle)
        if text[start:end] != needle:
            continue
        if start > 0 and word(text[start - 1]) and word(text[start]):
            continue
        if end < len(text) and word(text[end - 1]) and word(text[end]):
            continue
        return start
    return -1


@pytest.mark.parametrize("places_by_find", [matcher._PLACES_BY_FIND, 0])
def test_both_searches_answer_as_the_place_by_place_reference(
    monkeypatch: pytest.MonkeyPatch, places_by_find: int
) -> None:
    """The search that tests places one by one and the search of the marked text name
    the same place. Short needles over a small alphabet make places dense, with word
    characters, an underscore, punctuation, a space, a digit and an ideograph."""
    monkeypatch.setattr(matcher, "_PLACES_BY_FIND", places_by_find)
    rng = random.Random(7)
    found = 0
    for _ in range(4000):
        text = "".join(rng.choice("ab_ .漢1") for _ in range(rng.randint(0, 40)))
        needle = "".join(rng.choice("ab_ .漢1") for _ in range(rng.randint(1, 4)))
        token = _token(text, needle)
        want = _reference(text, needle)
        assert (int(token.split(":")[0]) if token else -1) == want, (text, needle)
        assert not token or holds(text, token)
        found += want >= 0
    assert found > 500


def test_many_places_inside_words_end_in_the_marked_search() -> None:
    """A quote that stands inside longer words in more places than are tested one by
    one is still answered exactly: not found where no place is whole, and found at the
    one whole place, which is past all of them."""
    cell = "ab.ab.ab.ab.a"
    table = "ab." * (matcher._PLACES_BY_FIND * 4)
    assert table.count("ab.ab") > matcher._PLACES_BY_FIND
    assert locate_each(table, [cell]) == [("", True)]
    whole = (f"{len(table) + 1}:13:{sha256_text(cell)}", True)
    inside = "b.ab.ab.ab.ab.a"
    assert locate_each(table + " " + cell, [cell, inside, cell]) == [whole, ("", True), whole]


# ---- the wire models --------------------------------------------------------------


def _input(*citations: dict[str, Any]) -> KnowledgeCitationsCheckInput:
    return KnowledgeCitationsCheckInput.model_validate(
        {"org": ORG, "namespace": NS, "citations": list(citations)}
    )


def _cite(key: str = "doc", quote: str = QUOTE, **ref: Any) -> dict[str, Any]:
    return {"ref": {"key": key, "version": 1, **ref}, "quote": quote}


def test_negative_start_is_refused() -> None:
    sha = TOKEN.rsplit(":", 1)[1]
    for token in (f"-3:32:{sha}", f"21:-32:{sha}", f"21:32:{sha}\n", f"21:32:{sha.upper()}"):
        with pytest.raises(pydantic.ValidationError) as e:
            _input({"ref": {"key": "doc", "version": 1}, "recheck": token})
        assert e.value.errors()[0]["loc"] == ("citations", 0, "recheck")
    # The longest token the pattern admits bounds one token's work.
    longest = f"{'9' * 8}:{'9' * 5}:{'a' * 64}"
    assert _input({"ref": {"key": "doc", "version": 1}, "recheck": longest})


def test_lone_surrogate_in_quote_or_key_is_refused() -> None:
    """A lone surrogate has no UTF-8 form, so no hash can be taken of it: it is refused
    at its field, as a 422, before the handler runs."""
    for citation, loc in (
        (_cite(quote="keeps every \ud800 pinned row"), ("citations", 0, "quote")),
        (_cite(key="doc\ud800"), ("citations", 0, "ref", "key")),
        (_cite(namespace="ns\ud800"), ("citations", 0, "ref", "namespace")),
    ):
        with pytest.raises(pydantic.ValidationError) as e:
            _input(citation)
        assert e.value.errors()[0]["loc"] == loc


async def test_both_or_neither_mode_is_refused_by_the_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A citation carries the quote or the token of an earlier answer, exactly one. The
    wire model takes the other two shapes, so a caller the namespace gate refuses is
    told nothing of them; the handler refuses them, naming the citation, before any
    gate of its own and any statement."""
    ch = RecordingCH().install(monkeypatch)
    gate = _refuse(monkeypatch)
    for citation in (
        {"ref": {"key": "doc", "version": 1}, "quote": QUOTE, "recheck": TOKEN},
        {"ref": {"key": "doc", "version": 1}},
        {"ref": {"key": "doc", "version": 1}, "quote": "", "recheck": ""},
    ):
        with pytest.raises(ValidationError) as e:
            await app.handle_knowledge_citations_check(_input(_cite(), citation))
        assert e.value.status_code == 422
        assert str(e.value) == "citations[1]: send `quote` or `recheck`, exactly one of them"
    assert ch.calls == [] and gate == []


def test_hit_field_names_get_a_correction() -> None:
    for ref in ({"source_uri": "doc", "revision": 3}, {"key": "doc", "revision": 3}):
        with pytest.raises(pydantic.ValidationError) as e:
            _input({"ref": ref, "quote": QUOTE})
        error = e.value.errors()[0]
        assert error["loc"] == ("citations", 0, "ref")
        assert "`key`" in error["msg"] and "`version`" in error["msg"]


def test_the_descriptions_carry_the_bounds_the_handler_holds() -> None:
    """The wire text is built from the constants the handler reads, and each field's
    description fits the one line a generated SDK keeps of it."""
    quote = Citation.model_fields["quote"].description or ""
    assert f"at least {MIN_QUOTE_CHARS} characters" in quote and "whole words" in quote
    for model in (CitationRef, Citation, CitationAnswer):
        for name, field in model.model_fields.items():
            assert len(field.description or "") <= 160, name
    reasons = CitationAnswer.model_fields["reason"].description or ""
    assert reasons.count(". ") == 0 and reasons.count("`") == 18


def test_the_wire_bounds() -> None:
    assert _input(*[_cite()] * MAX_CITATIONS)
    for body in (
        [],
        [_cite()] * (MAX_CITATIONS + 1),
        [_cite(quote="q" * (MAX_QUOTE_CHARS + 1))],
        [_cite(key="")],
        [_cite(key="k" * (MAX_LIST_BYTES + 1))],
        [_cite(sha256="abc")],
        [_cite(version=-1)],
        [_cite(kind="k" * 33)],
    ):
        with pytest.raises(pydantic.ValidationError):
            _input(*body)


# ---- the handler ------------------------------------------------------------------


class Documents:
    """loom.documents as the check's two reads see it. `heads` is what the identifier
    read answers and `texts` what the text read answers, so a test can make them differ
    as a write between the two reads does. A source in `lagging` is answered from there
    by a statement run without sequential consistency, as a replica behind the last
    write answers; `None` there is a replica that holds no row of the source."""

    def __init__(self) -> None:
        self.heads: dict[tuple[str, str], dict[str, Any]] = {}
        self.texts: dict[tuple[str, str], dict[str, Any]] = {}
        self.lagging: dict[tuple[str, str], tuple[dict[str, Any], dict[str, Any]] | None] = {}
        # For each statement, whether it ran with sequential consistency.
        self.sequential: list[bool] = []

    def put(
        self,
        key: str,
        text: str = TEXT,
        *,
        namespace: str = NS,
        revision: int = 1,
        text_bytes: int | None = None,
        deleted: bool = False,
    ) -> None:
        self.heads[(namespace, key)] = {
            "source_uri": key,
            "version": revision * 10,
            "revision": revision,
            "text_bytes": len(text.encode()) if text_bytes is None else text_bytes,
            "deleted": int(deleted),
        }
        self.put_text(key, text, namespace=namespace, revision=revision)
        if deleted:
            self.texts[(namespace, key)]["superseded_at"] = datetime(2026, 1, 2)

    def put_text(self, key: str, text: str, *, namespace: str = NS, revision: int = 1) -> None:
        self.texts[(namespace, key)] = {
            "org": ORG,
            "namespace": namespace,
            "source_uri": key,
            "doc_id": "00000000-0000-0000-0000-000000000001",
            "content": text,
            "version": revision * 10,
            "revision": revision,
            "ingested_at": datetime(2026, 1, 1),
        }

    def lag(self, key: str, *, namespace: str = NS) -> None:
        """What the replica behind the next `put` or `drop` of the source shows: the
        source as it is now."""
        address = (namespace, key)
        held = address in self.heads
        self.lagging[address] = (self.heads[address], self.texts[address]) if held else None

    def drop(self, key: str, *, namespace: str = NS) -> None:
        del self.heads[(namespace, key)], self.texts[(namespace, key)]

    def _answer(self, text: bool) -> Any:
        def rows(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            assert params["org"] == ORG
            sequential = sequential_reads_active()
            self.sequential.append(sequential)
            found = []
            for uri in params["uris"]:
                address = (params["ns"], uri)
                if not sequential and address in self.lagging:
                    behind = self.lagging[address]
                    row = None if behind is None else behind[1] if text else behind[0]
                else:
                    row = (self.texts if text else self.heads).get(address)
                if row is not None:
                    found.append(row)
            return found

        return rows

    def install(self, monkeypatch: pytest.MonkeyPatch) -> RecordingCH:
        ch = RecordingCH()
        ch.on(HEADS_SQL, self._answer(False)).on(TEXT_SQL, self._answer(True))
        return ch.install(monkeypatch)


@pytest.fixture
def docs() -> Documents:
    return Documents()


async def _check(*citations: dict[str, Any]) -> list[dict[str, Any]]:
    out = await app.handle_knowledge_citations_check(_input(*citations))
    assert len(out.citations) == len(citations)
    assert set(out.verdict_counts) == {"found", "not_in_cited_revision", "unchecked"}
    assert sum(out.verdict_counts.values()) == len(citations)
    # Every `unchecked` answer says why, and the counts are of the reasons given.
    assert all(c.reason for c in out.citations if c.verdict == "unchecked")
    assert not any(c.reason for c in out.citations if c.verdict == "found")
    assert out.reason_counts == Counter(c.reason for c in out.citations if c.reason)
    assert out.note == app.NOTE
    return [c.model_dump(exclude_defaults=True) for c in out.citations]


FOUND = {"verdict": "found", "recheck": TOKEN, "text_sha256": TEXT_SHA}
NOT_FOUND = {"verdict": "not_in_cited_revision"}
# Not found, and the quote's characters are in the text inside longer words.
PARTIAL_WORD = {"verdict": "not_in_cited_revision", "reason": "partial_word"}


def _unchecked(reason: str) -> dict[str, str]:
    return {"verdict": "unchecked", "reason": reason}


def _refuse(monkeypatch: pytest.MonkeyPatch, *refused: str, unverified: bool = False) -> list[Any]:
    """Gate every namespace but `refused`; returns the gate's calls."""
    calls: list[Any] = []

    async def check(auth: Any, required_role: Role, *, org: str, namespace: str, **_: Any) -> None:
        calls.append((required_role, org, namespace))
        if namespace in refused:
            error = PermissionError(f"cannot read {org}/{namespace}")
            if unverified:
                error.unverified = True  # type: ignore[attr-defined]
            raise error

    monkeypatch.setattr(authz, "check_authorized", check)
    return calls


async def test_one_true_and_one_altered_citation(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc")
    docs.install(monkeypatch)
    answers = await _check(_cite(), _cite(quote="keeps every locked row. It drops"))
    assert answers == [FOUND, NOT_FOUND]


async def test_a_quote_cut_inside_a_word_says_so(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A quote whose characters are in the cited text, at places that all start or end
    inside a word, is not found and carries `partial_word`: a caller that quoted a
    chunk cut inside a word can tell it from words the text does not hold. A token
    sent back never carries it: it names one place, not the quote's characters."""
    docs.put("doc")
    docs.install(monkeypatch)
    cut = "eeps every pinned row. It drops"
    cut_token = {"ref": {"key": "doc", "version": 1}, "recheck": f"22:31:{sha256_text(cut)}"}
    out = await app.handle_knowledge_citations_check(
        _input(
            _cite(quote=cut),
            _cite(quote="keeps every pinned row. It dro"),
            _cite(quote="keeps every locked row. It drops"),
            cut_token,
            _cite(),
        )
    )
    answers = [c.model_dump(exclude_defaults=True) for c in out.citations]
    assert answers == [PARTIAL_WORD, PARTIAL_WORD, NOT_FOUND, NOT_FOUND, FOUND]
    assert out.verdict_counts == {"found": 1, "not_in_cited_revision": 4, "unchecked": 0}
    assert out.reason_counts == {"partial_word": 2}


async def test_a_found_answer_checks_again_without_the_quote(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc")
    docs.install(monkeypatch)
    again = {"ref": {"key": "doc", "sha256": TEXT_SHA}, "recheck": TOKEN}
    other = {"ref": {"key": "doc", "version": 1}, "recheck": TOKEN.replace("21:", "20:")}
    assert await _check(again, other) == [FOUND, NOT_FOUND]


async def test_the_document_hash_is_not_a_wire_field(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the `content_sha256` of the compared row, which a caller inside the
    server keeps beside a reference, is served by the op, or is set on an answer that
    is not `found`."""
    docs.put("doc")
    docs.texts[(NS, "doc")]["content_sha256"] = "d" * 64
    docs.install(monkeypatch)
    out = await app.check_citations(
        ORG, NS, _input(_cite(), _cite(quote="keeps every locked row. It drops")).citations
    )
    found, altered = out.citations
    assert (found.verdict, found._doc_sha256) == ("found", "d" * 64)
    assert (altered.verdict, altered._doc_sha256) == ("not_in_cited_revision", "")
    assert found.model_dump() == FOUND | {"reason": "", "discussion": None}
    assert "d" * 64 not in out.model_dump_json()
    assert set(CitationAnswer.model_json_schema()["properties"]) == {
        "verdict",
        "reason",
        "recheck",
        "text_sha256",
        "discussion",
    }
    # A body cannot set it: the answer model reads no private attribute from input.
    assert CitationAnswer.model_validate({"verdict": "found", "_doc_sha256": "x"})._doc_sha256 == ""


async def test_a_kept_reference_is_checked_again_for_the_reader(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when the references `cite` answers cannot be checked again by
    `recheck_pointers`, when either call checks more than once, or when the second
    answers for a document its caller cannot read."""
    docs.put("doc")
    docs.texts[(NS, "doc")]["content_sha256"] = "d" * 64
    ch = docs.install(monkeypatch)
    asked = _input(_cite(), _cite(quote="keeps every locked row. It drops"), _cite(key="gone"))
    references = await app.cite(ORG, NS, asked.citations)
    assert references == [
        {
            "kind": "document",
            "namespace": NS,
            "key": "doc",
            "version": 1,
            "sha256": TEXT_SHA,
            "doc_sha256": "d" * 64,
            "recheck": [TOKEN],
            "missed": 1,
        },
        {
            "kind": "document",
            "namespace": NS,
            "key": "gone",
            "version": 1,
            "sha256": "",
            "doc_sha256": "",
            "recheck": [],
            "missed": 1,
        },
    ]
    assert len(ch.statements(HEADS_SQL)) == len(ch.statements(TEXT_SQL)) == 1

    [again] = await app.recheck_pointers(ORG, "elsewhere", references)
    assert again.model_dump(exclude_defaults=True) == FOUND
    assert len(ch.statements(HEADS_SQL)) == len(ch.statements(TEXT_SQL)) == 2
    # No token, no check.
    assert await app.recheck_pointers(ORG, NS, references[1:]) == []
    assert len(ch.statements(HEADS_SQL)) == 2
    # Under a reader the gate refuses, the same reference answers as an absent one.
    _refuse(monkeypatch, NS)
    [refused] = await app.recheck_pointers(ORG, NS, references)
    assert refused.model_dump(exclude_defaults=True) == _unchecked("unreadable")


async def test_input_only_reasons_issue_no_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    """What the input alone decides is answered before any read and any gate."""
    ch = RecordingCH().install(monkeypatch)
    gate = _refuse(monkeypatch)
    short_token = f"0:11:{'a' * 64}"
    answers = await _check(
        _cite(kind="memory"),
        _cite(quote="  too   short "),
        {"ref": {"key": "doc", "version": 1}, "recheck": short_token},
        _cite(version=0),
        _cite(namespace="acl-0123456789abcdef01234567"),
        _cite(namespace="crs-0123456789abcdef01234567"),
    )
    assert answers == [
        _unchecked("kind_not_checked"),
        _unchecked("quote_too_short"),
        _unchecked("quote_too_short"),
        _unchecked("revision_not_recorded"),
        _unchecked("missing"),
        _unchecked("missing"),
    ]
    assert ch.calls == [] and gate == []


async def test_other_kind_is_counted_as_unchecked(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc")
    docs.install(monkeypatch)
    out = await app.handle_knowledge_citations_check(
        _input(_cite(), _cite(kind="memory"), _cite(kind="code"), _cite(kind="conversation"))
    )
    assert out.verdict_counts == {"found": 1, "not_in_cited_revision": 0, "unchecked": 3}
    assert out.reason_counts == {"kind_not_checked": 3}


async def test_reference_without_revision_or_hash(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A revision is never filled in from the live document: revision 0 with no hash is
    not compared, and a hash alone is."""
    docs.put("doc")
    ch = docs.install(monkeypatch)
    answers = await _check(_cite(version=0), _cite(version=0, sha256=TEXT_SHA))
    assert answers == [_unchecked("revision_not_recorded"), FOUND]
    assert len(ch.calls) == 2


async def test_missing_document(docs: Documents, monkeypatch: pytest.MonkeyPatch) -> None:
    ch = docs.install(monkeypatch)
    assert await _check(_cite("absent")) == [_unchecked("missing")]
    assert len(ch.statements(HEADS_SQL)) == 1 and not ch.statements(TEXT_SQL)


async def test_superseded_reference_reads_no_text(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A reference by revision whose revision is not the live one is answered from the
    identifier read: the text is not fetched."""
    docs.put("doc", revision=4)
    ch = docs.install(monkeypatch)
    again = {"ref": {"key": "doc", "version": 3}, "recheck": TOKEN}
    assert await _check(_cite(version=3), again) == [_unchecked("superseded")] * 2
    assert len(ch.statements(HEADS_SQL)) == 1 and not ch.statements(TEXT_SQL)
    assert "content," not in ch.statements(HEADS_SQL)[0].sql


async def test_hash_decides_before_the_revision(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With a text hash the revision number is not consulted: the same text at a later
    revision is compared, and other text at the cited revision is not."""
    docs.put("same", revision=7)
    docs.put("edited", "Retention: the sweep keeps every pinned row. It drops the rest.")
    docs.install(monkeypatch)
    answers = await _check(
        _cite("same", version=1, sha256=TEXT_SHA),
        _cite("same", version=1),
        _cite("edited", version=1, sha256=TEXT_SHA),
    )
    assert answers == [FOUND, _unchecked("superseded"), _unchecked("superseded")]


async def test_unreadable_citation_returns_no_token_and_no_hash(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A namespace the caller cannot read answers `unreadable` whatever key is named,
    with no statement issued for it, and the request is not refused."""
    docs.put("doc")
    docs.put("doc", namespace="secret")
    ch = docs.install(monkeypatch)
    _refuse(monkeypatch, "secret")
    out = await app.handle_knowledge_citations_check(
        _input(_cite(namespace="secret"), _cite("absent", namespace="secret"), _cite())
    )
    assert [c.model_dump() for c in out.citations[:2]] == [
        {
            "verdict": "unchecked",
            "reason": "unreadable",
            "recheck": "",
            "text_sha256": "",
            "discussion": None,
        }
    ] * 2
    assert out.citations[2].verdict == "found"
    assert all(s.params["ns"] != "secret" for s in ch.calls)


async def test_unverified_refusal_is_unreadable_and_marks_the_request(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc", namespace="other")
    ch = docs.install(monkeypatch)
    _refuse(monkeypatch, "other", unverified=True)
    marked: list[bool] = []
    monkeypatch.setattr(authz, "note_answered_unverified", lambda: marked.append(True))
    assert await _check(_cite(namespace="other")) == [_unchecked("unreadable")]
    assert marked == [True] and ch.calls == []


async def test_in_process_call_gates_every_namespace(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`check_citations` called with no transport in front gates each namespace the
    references name once, the request's own included, as a viewer read."""
    for ns in (NS, "team", "archive"):
        docs.put("doc", namespace=ns)
    docs.install(monkeypatch)
    gate = _refuse(monkeypatch, "archive")
    citations = [
        Citation.model_validate(c)
        for c in (_cite(), _cite(namespace="team"), _cite(namespace="archive"), _cite())
    ]
    out = await app.check_citations(ORG, NS, citations)
    assert [c.verdict for c in out.citations] == ["found", "found", "unchecked", "found"]
    assert out.citations[2].reason == "unreadable"
    assert gate == [
        (Role.VIEWER, ORG, NS),
        (Role.VIEWER, ORG, "team"),
        (Role.VIEWER, ORG, "archive"),
    ]


async def test_personal_alias_without_an_end_user_is_unreadable(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    ch = docs.install(monkeypatch)
    assert await _check(_cite(namespace="@me")) == [_unchecked("unreadable")]
    assert ch.calls == []


@pytest.mark.parametrize("authority", ["clickhouse", "postgres"])
async def test_which_reads_are_sequential_under_each_authority(
    docs: Documents, monkeypatch: pytest.MonkeyPatch, authority: str
) -> None:
    """Under the ClickHouse authority the identifier read and the text read run with
    sequential consistency, as `knowledge.get` reads, so a check sent right after a
    write is answered for that write on any replica. Under the Postgres authority, with
    a head for every document, neither does. The scope ends with each read."""
    docs.put("doc")
    docs.put("doc", namespace="team")
    ch = docs.install(monkeypatch)
    if authority == "postgres":
        _postgres(monkeypatch, _heads_of(docs))
    assert await _check(_cite(), _cite(namespace="team")) == [FOUND, FOUND]
    assert len(ch.statements(HEADS_SQL)) == 2 and len(ch.statements(TEXT_SQL)) == 2
    assert docs.sequential == [authority == "clickhouse"] * 4
    assert not sequential_reads_active()


async def test_statement_bound_per_namespace(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the ClickHouse authority a readable namespace costs one identifier read,
    and one text read when a document is compared: at most 8 for a request."""
    namespaces = [NS, "a", "b", "c"]
    for ns in namespaces:
        for key in ("one", "two", "three"):
            docs.put(key, namespace=ns)
    ch = docs.install(monkeypatch)
    citations = [
        _cite(key, namespace=ns) for key in ("one", "two", "three", "absent") for ns in namespaces
    ]
    answers = await _check(*citations)
    assert answers == [FOUND] * 12 + [_unchecked("missing")] * 4
    assert len(ch.statements(HEADS_SQL)) == 4 and len(ch.statements(TEXT_SQL)) == 4
    assert len(ch.calls) == 2 * app.MAX_NAMESPACES
    for statement in ch.statements(HEADS_SQL):
        assert "FINAL" in statement.sql and statement.params["n"] == 4
    # A namespace with nothing to compare costs the identifier read alone.
    ch.calls.clear()
    assert await _check(_cite("absent", namespace="a")) == [_unchecked("missing")]
    assert len(ch.calls) == 1


def _heads_of(docs: Documents, *, owed: bool = False) -> dict[tuple[str, str], Any]:
    """A head for every document `docs` holds, at its ClickHouse version."""
    from server.knowledge.store import pg_documents

    return {address: pg_documents.Head(row, owed=owed) for address, row in docs.texts.items()}


def _postgres(
    monkeypatch: pytest.MonkeyPatch, heads: dict[tuple[str, str], Any]
) -> list[tuple[str, str]]:
    """The Postgres authority, holding `heads` by `(namespace, key)`. Returns the reads
    and head deletes it was sent, in order."""
    from server.core import pg
    from server.knowledge.store import pg_documents

    calls: list[tuple[str, str]] = []

    async def head_revisions(
        org: str, namespace: str, held: dict[str, int]
    ) -> dict[str, pg_documents.HeadRevision]:
        calls.append(("head_revisions", namespace))
        found = {}
        for uri, version in held.items():
            if (namespace, uri) in heads:
                row = heads[(namespace, uri)].row
                size = len(row["content"].encode()) if row["version"] > version else 0
                deleted = row.get("superseded_at") is not None
                found[uri] = pg_documents.HeadRevision(
                    row["version"], row["revision"], deleted, size
                )
        return found

    async def read_heads(
        org: str, namespace: str, uris: list[str], *, columns: tuple[str, ...]
    ) -> dict[str, pg_documents.Head]:
        calls.append(("heads", namespace))
        return {uri: heads[(namespace, uri)] for uri in uris if (namespace, uri) in heads}

    async def drop_unbacked(org: str, namespace: str, uri: str, version: int) -> None:
        calls.append((f"drop {uri}@{version}", namespace))

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "head_revisions", head_revisions)
    monkeypatch.setattr(pg_documents, "heads", read_heads)
    monkeypatch.setattr(pg_documents, "drop_unbacked", drop_unbacked)
    return calls


async def test_statement_bound_per_namespace_under_the_postgres_authority(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Under the Postgres authority each of the two reads also reads the heads: a
    readable namespace costs two ClickHouse and two Postgres statements, none of them
    sequential. A published head ClickHouse does not show costs the text read one more
    ClickHouse read with sequential consistency, and the delete of that head when that
    read does not find it either: what `get_many_by_uris` does for every reader. A
    source with no head costs each read one more sequential ClickHouse read."""
    from server.knowledge.store import pg_documents

    namespaces = [NS, "a", "b", "c"]
    for ns in namespaces:
        for key in ("one", "two"):
            docs.put(key, namespace=ns)
    ch = docs.install(monkeypatch)
    heads = _heads_of(docs)
    postgres = _postgres(monkeypatch, heads)
    citations = [_cite(key, namespace=ns) for key in ("one", "two") for ns in namespaces]
    assert await _check(*citations) == [FOUND] * 8
    assert len(ch.statements(HEADS_SQL)) == 4 and len(ch.statements(TEXT_SQL)) == 4
    assert docs.sequential == [False] * 8
    assert sorted(postgres) == sorted(
        (read, ns) for read in ("head_revisions", "heads") for ns in namespaces
    )

    # A published head at a version ClickHouse does not hold.
    ch.calls.clear()
    postgres.clear()
    docs.sequential.clear()
    heads[(NS, "one")] = pg_documents.Head({**docs.texts[(NS, "one")], "version": 999}, owed=False)
    assert await _check(_cite("one"), _cite("two")) == [FOUND] * 2
    assert len(ch.statements(HEADS_SQL)) == 1 and len(ch.statements(TEXT_SQL)) == 2
    assert ch.statements(TEXT_SQL)[1].params["uris"] == ["one"]
    assert postgres == [("head_revisions", NS), ("heads", NS), ("drop one@999", NS)]
    assert docs.sequential == [False, False, True]

    # No document has a head, as before the authority mover copies them: the worst case.
    ch.calls.clear()
    postgres.clear()
    docs.sequential.clear()
    heads.clear()
    assert await _check(*citations) == [FOUND] * 8
    assert len(ch.calls) == 16 and docs.sequential.count(True) == 8
    assert len(postgres) == 8


@pytest.mark.parametrize("case", ["no_row", "erasure", "pre_authority", "unstorable_key"])
async def test_under_postgres_a_source_with_no_head_is_confirmed_sequentially(
    docs: Documents, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    """Postgres holds no head of a source with no row left (a commit taken back by
    `drop_version`, a head `drop_unbacked` deleted), of an erased one, of one written
    before the namespace had heads, or of a key it cannot store. A replica behind may
    still show such a source live, so a live answer read without sequential consistency
    is read again with it: a source since taken back or erased is missing, never
    found."""
    from server.core import pg

    key = "doc\x00" if case == "unstorable_key" else "doc"
    docs.put(key)
    taken = case in ("no_row", "erasure")
    if taken:
        docs.lag(key)
        if case == "erasure":
            docs.put(key, deleted=True)
        else:
            docs.drop(key)
    ch = docs.install(monkeypatch)
    sent: list[tuple[Any, ...]] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        sent.append(args)
        return []

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg, "fetch", fetch)
    answers = await _check(_cite(key))
    if taken:
        assert answers == [_unchecked("missing")]
        assert docs.sequential == [False, True]
        assert ch.statements(HEADS_SQL)[1].params["uris"] == [key]
        assert ch.statements(TEXT_SQL) == []
    else:
        assert answers == [FOUND]
        assert docs.sequential == [False, True, False, True]
    if case == "unstorable_key":
        assert sent == []
    assert not sequential_reads_active()


async def test_under_postgres_a_head_backed_check_reads_without_sequential_consistency(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every write that made a document live committed its head, and the head answers
    for it: a commit no replica has yet is answered by version, with no sequential
    read."""
    from server.knowledge.store import pg_documents

    docs.put("doc")
    ch = docs.install(monkeypatch)
    newer = {**docs.texts[(NS, "doc")], "version": 20, "revision": 2}
    _postgres(monkeypatch, {(NS, "doc"): pg_documents.Head(newer, owed=True)})
    assert await _check(_cite(version=2)) == [FOUND]
    assert len(ch.statements(HEADS_SQL)) == 1 and len(ch.statements(TEXT_SQL)) == 1
    assert docs.sequential == [False, False]
    assert not sequential_reads_active()


async def test_under_postgres_a_published_write_a_lagging_replica_lacks_is_confirmed(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Right after a write is published its head is owed nothing, so a replica behind it
    costs the text read one sequential read, which finds the write: the head stays. The
    identifier read is answered by the head."""
    docs.put("doc")
    docs.lag("doc")
    docs.put("doc", revision=2)
    ch = docs.install(monkeypatch)
    postgres = _postgres(monkeypatch, _heads_of(docs))
    assert await _check(_cite(version=2)) == [FOUND]
    assert docs.sequential == [False, False, True]
    assert ch.statements(TEXT_SQL)[1].params["uris"] == ["doc"]
    assert postgres == [("head_revisions", NS), ("heads", NS)]


async def test_under_postgres_a_taken_back_copy_answers_its_earlier_row(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A move that copied over a live row and then took the copy back leaves the source
    with no head and live at its earlier row: read again sequentially, that row answers.
    A replica that shows no row of the source answers missing without a second read,
    which grants nothing."""
    docs.put("doc", revision=2)
    docs.lag("doc")
    docs.put("doc", revision=1)
    ch = docs.install(monkeypatch)
    _postgres(monkeypatch, {})
    assert await _check(_cite(version=1)) == [FOUND]
    assert docs.sequential == [False, True, False, True]

    ch.calls.clear()
    docs.sequential.clear()
    docs.lagging[(NS, "doc")] = None
    assert await _check(_cite(version=1)) == [_unchecked("missing")]
    assert docs.sequential == [False]


async def test_fifth_namespace_is_over_budget(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    namespaces = [NS, "a", "b", "c", "d"]
    for ns in namespaces:
        docs.put("doc", namespace=ns)
    ch = docs.install(monkeypatch)
    gate = _refuse(monkeypatch)
    answers = await _check(*[_cite(namespace=ns) for ns in namespaces], _cite(namespace="a"))
    assert answers == [FOUND] * 4 + [_unchecked("over_budget"), FOUND]
    # The fifth is neither gated nor read.
    assert [ns for _, _, ns in gate] == namespaces[:4]
    assert all(s.params["ns"] != "d" for s in ch.calls)


async def test_document_over_cap_is_never_fetched(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("large", text_bytes=app.MAX_DOCUMENT_BYTES + 1)
    docs.put("at-cap", text_bytes=app.MAX_DOCUMENT_BYTES)
    ch = docs.install(monkeypatch)
    answers = await _check(
        _cite("large"), _cite("large", version=0, sha256=TEXT_SHA), _cite("at-cap")
    )
    assert answers == [_unchecked("too_large")] * 2 + [FOUND]
    assert [s.params["uris"] for s in ch.statements(TEXT_SQL)] == [["at-cap"]]


async def test_budget_is_first_fit_in_citation_order(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A document that does not fit what is left of the request's budget is skipped,
    and a later, smaller one is still read."""
    sizes = {"a": 400_000, "b": 500_000, "c": 500_000, "d": 500_000, "e": 400_000, "f": 100_000}
    assert sum(sizes[k] for k in "abcd") + sizes["e"] > app.MAX_TEXT_BYTES
    assert sum(sizes[k] for k in "abcdf") <= app.MAX_TEXT_BYTES
    for key, size in sizes.items():
        docs.put(key, text_bytes=size)
    ch = docs.install(monkeypatch)
    answers = await _check(*[_cite(key) for key in sizes], _cite("e"))
    assert answers == [FOUND] * 4 + [_unchecked("over_budget"), FOUND, _unchecked("over_budget")]
    assert [s.params["uris"] for s in ch.statements(TEXT_SQL)] == [["a", "b", "c", "d", "f"]]


async def test_budget_runs_across_namespaces_in_citation_order(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("first", text_bytes=app.MAX_DOCUMENT_BYTES)
    docs.put("second", namespace="other", text_bytes=app.MAX_TEXT_BYTES - app.MAX_DOCUMENT_BYTES)
    docs.put("third", text_bytes=app.MAX_DOCUMENT_BYTES)
    docs.heads[("other", "second")]["text_bytes"] = app.MAX_DOCUMENT_BYTES
    docs.put("fourth", namespace="other", text_bytes=app.MAX_DOCUMENT_BYTES)
    docs.put("fifth", namespace="other", text_bytes=app.MAX_DOCUMENT_BYTES)
    docs.put("sixth", text_bytes=app.MAX_DOCUMENT_BYTES)
    docs.install(monkeypatch)
    answers = await _check(
        _cite("first"),
        _cite("second", namespace="other"),
        _cite("third"),
        _cite("fourth", namespace="other"),
        _cite("fifth", namespace="other"),
        _cite("sixth"),
    )
    assert answers == [FOUND] * 4 + [_unchecked("over_budget")] * 2


async def test_fifty_documents_at_the_cap_read_four(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    keys = [f"doc-{n:02d}" for n in range(MAX_CITATIONS)]
    for key in keys:
        docs.put(key, text_bytes=app.MAX_DOCUMENT_BYTES)
    ch = docs.install(monkeypatch)
    answers = await _check(*[_cite(key) for key in keys])
    assert answers == [FOUND] * 4 + [_unchecked("over_budget")] * 46
    assert [s.params["uris"] for s in ch.statements(TEXT_SQL)] == [keys[:4]]
    assert len(ch.calls) == 2


async def test_keys_past_the_list_bound_are_over_budget(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One namespace's keys go in one statement parameter, which ClickHouse bounds: a
    key that does not fit is not sent, and a shorter one after it still is."""
    long_keys = [f"{n:02d}" + "é" * 1022 for n in range(MAX_CITATIONS - 1)]
    docs.put("short")
    ch = docs.install(monkeypatch)
    answers = await _check(*[_cite(key) for key in long_keys], _cite("short"))
    sent = ch.statements(HEADS_SQL)[0].params["uris"]
    assert sum(len(key.encode()) for key in sent) <= MAX_LIST_BYTES
    assert sent[-1] == "short" and 40 < len(sent) < MAX_CITATIONS
    fit = len(sent) - 1
    assert answers == (
        [_unchecked("missing")] * fit
        + [_unchecked("over_budget")] * (len(long_keys) - fit)
        + [FOUND]
    )


async def test_duplicates_read_once_and_keep_order(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc")
    ch = docs.install(monkeypatch)
    forms: list[str] = []
    verdicts = app._verdicts
    monkeypatch.setattr(
        app, "_verdicts", lambda *args, **kw: forms.append(args[1]) or verdicts(*args, **kw)
    )
    altered = _cite(quote="keeps every locked row. It drops")
    answers = await _check(*[_cite(), altered] * (MAX_CITATIONS // 2))
    assert answers == [FOUND, NOT_FOUND] * (MAX_CITATIONS // 2)
    assert [s.params["uris"] for s in ch.calls] == [["doc"], ["doc"]]
    assert forms == [TEXT]


async def test_race_with_upsert_is_found_or_superseded(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write that lands between the two reads: the verdict is made on the row that
    carried the text, so a quote the cited text held never reads
    `not_in_cited_revision`."""
    docs.put("edited")
    docs.put_text("edited", "Retention: the sweep keeps nothing.", revision=2)
    docs.put("rewritten")
    docs.put_text("rewritten", TEXT, revision=2)
    docs.put("deleted")
    del docs.texts[(NS, "deleted")]
    docs.put("grown")
    docs.put_text("grown", "x" * (app.MAX_DOCUMENT_BYTES + 1), revision=2)
    docs.install(monkeypatch)
    answers = await _check(
        _cite("edited"),
        _cite("edited", sha256=TEXT_SHA),
        _cite("rewritten"),
        _cite("rewritten", sha256=TEXT_SHA),
        _cite("deleted"),
        _cite("grown", sha256=TEXT_SHA),
    )
    assert answers == [
        _unchecked("superseded"),
        _unchecked("superseded"),
        _unchecked("superseded"),
        FOUND,
        _unchecked("missing"),
        _unchecked("too_large"),
    ]


async def test_text_budgets_are_held_on_the_bytes_that_were_read(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A write between the two reads can replace a document with a larger one. The
    bound of one document and the request's budget are held again on the UTF-8 bytes of
    the text that was read, not on its characters and not on what the first read
    measured."""
    wide = "行" * 400_000  # 1.2 MiB in 400,000 characters
    assert len(wide) < app.MAX_DOCUMENT_BYTES < len(wide.encode())
    docs.put("wide")
    docs.put_text("wide", wide, revision=2)
    at_bound = TEXT + "x" * (app.MAX_DOCUMENT_BYTES - len(TEXT.encode()))
    for key in ("a", "b", "c", "d", "e"):
        docs.put(key)
        docs.put_text(key, at_bound)
    ch = docs.install(monkeypatch)
    keys = ["wide", "a", "b", "c", "d", "e"]
    answers = await _check(*[_cite(key) for key in keys])
    assert [(a["verdict"], a.get("reason", "")) for a in answers] == [
        ("unchecked", "too_large"),
        *[("found", "")] * 4,
        ("unchecked", "over_budget"),
    ]
    assert [s.params["uris"] for s in ch.statements(TEXT_SQL)] == [keys]


async def test_one_audit_row_for_each_restricted_namespace_named(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The transport's gate writes the audit row of the namespace it admitted, so the
    handler writes the row of every other namespace the references name, and of all of
    them when no transport is in front."""
    for ns in (NS, "team"):
        docs.put("doc", namespace=ns)
    docs.install(monkeypatch)
    noted: list[tuple[str, str, str]] = []

    async def note(auth: Any, *, op: str, org: str, namespace: str, transport: str) -> bool:
        noted.append((op, namespace, transport))
        return True

    monkeypatch.setattr(app, "note_restricted_access", note)
    request_work.begin().admitted = (ORG, NS)
    assert await _check(_cite(), _cite(namespace="team")) == [FOUND] * 2
    assert noted == [(OP, "team", "citation")]
    noted.clear()
    request_work.begin()
    assert await _check(_cite(), _cite(namespace="team")) == [FOUND] * 2
    assert noted == [(OP, NS, "citation"), (OP, "team", "citation")]


async def test_a_call_past_the_usual_one_is_priced_as_its_shape(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The usual call names one namespace and compares at most one document's bound of
    text. More of either is the `bulk` shape, which has a budget of its own."""
    assert set(OP_SHAPE_BUDGETS_P99_MS[OP]) == {app.BULK_SHAPE}
    docs.put("doc")
    docs.put("half", text_bytes=app.MAX_DOCUMENT_BYTES // 2)
    docs.put("other-half", text_bytes=app.MAX_DOCUMENT_BYTES // 2 + 1)
    docs.put("doc", namespace="team")
    docs.install(monkeypatch)
    for citations, shape in (
        ([_cite(), _cite("absent"), _cite("half")], ""),
        ([_cite("half"), _cite("other-half")], app.BULK_SHAPE),
        ([_cite(), _cite(namespace="team")], app.BULK_SHAPE),
        ([_cite(), _cite(namespace="acl-0123456789abcdef01234567")], ""),
    ):
        note_budget_shape("")
        await _check(*citations)
        assert current_budget_shape() == shape, citations


async def test_a_key_at_the_statement_bound_is_cited(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A document's address is bounded by what one statement parameter carries, as it
    is where a document is fetched: the longest key that fits is cited, and one byte
    more is not sent."""
    longest = "k" * (MAX_LIST_BYTES - 4)
    docs.put(longest)
    ch = docs.install(monkeypatch)
    assert await _check(_cite(longest)) == [FOUND]
    assert ch.statements(HEADS_SQL)[0].params["uris"] == [longest]
    ch.calls.clear()
    assert await _check(_cite(longest + "k")) == [_unchecked("over_budget")]
    assert ch.calls == []


async def test_racing_writes_hash_reference_is_superseded(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two writes that took one revision number: a reference by revision is compared
    against the write that won, and a reference by the other write's text hash is not."""
    docs.put("doc", revision=3)
    docs.put_text("doc", "Retention: the sweep keeps every locked row. It drops it.", revision=3)
    docs.install(monkeypatch)
    answers = await _check(_cite(version=3), _cite(version=3, sha256=TEXT_SHA))
    assert answers == [NOT_FOUND, _unchecked("superseded")]


async def test_a_document_whose_text_has_no_hash_is_still_compared_by_revision(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    docs.put("doc", "alpha beta \ud800 gamma delta epsilon", text_bytes=40)
    docs.install(monkeypatch)
    answers = await _check(
        _cite(quote="gamma delta epsilon"), _cite(quote="gamma delta epsilon", sha256="0" * 64)
    )
    assert answers[0]["verdict"] == "found" and "text_sha256" not in answers[0]
    assert answers[1] == _unchecked("superseded")


# ---- the identifier read under the Postgres authority -------------------------------


async def test_revision_heads_under_postgres_takes_the_newer_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The newer of a source's head and its ClickHouse row answers, a deleted one
    answers nothing, and only a head newer than ClickHouse's row has its text measured."""
    from server.core import pg
    from server.knowledge.store import documents as documents_repo
    from server.knowledge.store import pg_documents

    def row(uri: str, version: int, revision: int, size: int, deleted: int = 0) -> dict[str, Any]:
        return {
            "source_uri": uri,
            "version": version,
            "revision": revision,
            "text_bytes": size,
            "deleted": deleted,
        }

    ch = RecordingCH().on(
        HEADS_SQL,
        [
            row("published", 20, 2, 200),
            row("behind", 10, 1, 100),
            row("deleted-in-ch", 10, 1, 9, 1),
        ],
    )
    asked: list[dict[str, int]] = []

    async def head_revisions(org: str, namespace: str, held: dict[str, int]) -> dict[str, Any]:
        asked.append(dict(held))
        return {
            "published": pg_documents.HeadRevision(20, 2, False, 0),
            "behind": pg_documents.HeadRevision(30, 3, False, 333),
            "unpublished": pg_documents.HeadRevision(40, 1, False, 444),
            "deleted-head": pg_documents.HeadRevision(50, 5, True, 0),
        }

    monkeypatch.setattr(pg, "enabled", lambda: True)
    monkeypatch.setattr(pg_documents, "head_revisions", head_revisions)
    uris = ["published", "behind", "unpublished", "deleted-head", "deleted-in-ch", "absent"]
    heads = await documents_repo.revision_heads(ORG, NS, uris, ch=ch)
    assert heads == {
        "published": documents_repo.RevisionHead(2, 20, 200),
        "behind": documents_repo.RevisionHead(3, 30, 333),
        "unpublished": documents_repo.RevisionHead(1, 40, 444),
    }
    # Superseded rows are read too: a deleted row's version is what a head is newer than.
    assert "superseded_at IS NULL" not in ch.statements(HEADS_SQL)[0].sql
    assert asked == [
        {
            "published": 20,
            "behind": 10,
            "unpublished": 0,
            "deleted-head": 0,
            "deleted-in-ch": 10,
            "absent": 0,
        }
    ]


async def test_head_revisions_measures_only_a_head_newer_than_clickhouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from server.core import pg
    from server.knowledge.store import pg_documents

    sent: list[tuple[Any, ...]] = []

    async def fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
        sent.append((sql, *args))
        return [
            {"source_uri": "a", "version": 30, "revision": 3, "deleted": False, "text_bytes": 12},
            {"source_uri": "b", "version": 10, "revision": 1, "deleted": True, "text_bytes": 0},
        ]

    monkeypatch.setattr(pg, "fetch", fetch)
    heads = await pg_documents.head_revisions(ORG, NS, {"b": 10, "a": 20, "bad\x00key": 0})
    assert heads == {
        "a": pg_documents.HeadRevision(30, 3, False, 12),
        "b": pg_documents.HeadRevision(10, 1, True, 0),
    }
    sql, *args = sent[0]
    assert "CASE WHEN h.version > s.version THEN octet_length(h.row->>'content')" in sql
    # A key Postgres cannot store holds no head and is not sent.
    assert args == [ORG, NS, ["a", "b"], [20, 10]]
    assert await pg_documents.head_revisions(ORG, NS, {}) == {} and len(sent) == 1


# ---- the op on each surface -------------------------------------------------------


def test_the_op_is_a_viewer_read_called_by_name() -> None:
    op = OPERATIONS_BY_NAME[OP]
    assert op.read_only and op.required_role is Role.VIEWER and op.maturity == "experimental"
    assert not op.audit and not op.writes
    # A bucket of its own, tighter than the knowledge reads': one call compares up to
    # 2 MiB of text.
    assert op_class_for(OP) == OP
    assert DEFAULT_LIMITS[OP].rate < DEFAULT_LIMITS["knowledge.query"].rate
    assert DEFAULT_LIMITS[OP].capacity < DEFAULT_LIMITS["knowledge.read"].capacity
    # Reached by name through loom_op: in no roster, and not hidden from MCP.
    assert not toolsets.hidden_from_mcp(OP, code_upload_tools=False)
    assert toolsets.op_toolsets(OP) == []
    # The dashboard checks a quote on a document's preview.
    assert OP not in NOT_IN_DASHBOARD


def test_help_row_requires_citations_and_purpose_fits() -> None:
    """The help row is all an agent reads before its first call: the purpose is one
    whole sentence that carries the shape of a citation."""
    from server.transport.mcp_descriptions import TOOL_DESCRIPTIONS

    op = OPERATIONS_BY_NAME[OP]
    row = mcp_op._row(op, mcp_op._purpose(op))
    assert row["required"] == ["citations"] and row["optional"] == ["include_turns"]
    purpose = row["purpose"]
    assert purpose.endswith("citations=[{ref:{key,version},quote}].")
    assert TOOL_DESCRIPTIONS[OP].startswith(purpose + " ")
    # The example in the description is a call the model can send as written.
    example = {
        "ref": {"key": "runbooks/retention.md", "version": 3},
        "quote": "keeps every pinned row",
    }
    assert Citation.model_validate(example)
    assert '"quote": "keeps every pinned row"' in TOOL_DESCRIPTIONS[OP]


def test_help_lists_both_citation_ops_with_distinct_purposes() -> None:
    rows = {row["op"]: row for row in mcp_op.catalog("verify citations")["ops"]}
    assert OP in rows and "code.verify_citations" in rows
    assert rows[OP]["purpose"].startswith("Verify document citations")
    assert "document" not in rows["code.verify_citations"]["purpose"]


async def test_lean_result_keeps_zero_counts_and_drops_empty_fields(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What an MCP client reads: an answer that is not `found` shows its verdict and
    reason only, a count at zero stays, and an empty `reason_counts` is dropped."""
    docs.put("doc")
    docs.install(monkeypatch)
    out = await app.handle_knowledge_citations_check(_input(_cite()))
    assert lean_result(out.model_dump(mode="json"), {}) == {
        "citations": [FOUND],
        "verdict_counts": {"found": 1, "not_in_cited_revision": 0, "unchecked": 0},
        "note": app.NOTE,
    }
    out = await app.handle_knowledge_citations_check(_input(_cite("absent")))
    assert lean_result(out.model_dump(mode="json"), {}) == {
        "citations": [_unchecked("missing")],
        "verdict_counts": {"found": 0, "not_in_cited_revision": 0, "unchecked": 1},
        "reason_counts": {"missing": 1},
        "note": app.NOTE,
    }


def test_the_text_hash_is_not_the_stored_content_hash() -> None:
    """The hash a `found` answer returns covers the text alone, so a title edit does not
    change it; the stored `content_sha256` covers the title too."""
    from server.core.hashing import sha256_document_text

    assert text_sha256(compared_text(TEXT)) == sha256_text(CANONICAL)
    assert sha256_document_text(f"Retention\n{TEXT}") != TEXT_SHA


async def test_a_withheld_copy_answers_as_a_missing_document(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a citation of a copy of a source nobody verified within the bound is
    answered from the stored document: at the identifier read, or at the text read for
    a source that passes the bound between the two. Neither statement may name the
    address."""
    from server.knowledge.app import copy_freshness
    from tests.unit.withheld_copies import SOURCE_ID, withhold

    uri = withhold(ORG, NS)
    docs.put(uri)
    ch = docs.install(monkeypatch)
    assert await _check(_cite(uri)) == await _check(_cite("absent")) == [_unchecked("missing")]
    assert not ch.statements(TEXT_SQL)
    assert all(uri not in call.params["uris"] for call in ch.statements(HEADS_SQL))

    # Served at the identifier read, withheld at the text read.
    answers = iter([frozenset(), frozenset({(NS, SOURCE_ID)})])

    async def passes_the_bound(
        org: str, namespaces: list[str], **_: Any
    ) -> copy_freshness.Withheld:
        assert (org, namespaces) == (ORG, [NS])
        return copy_freshness.Withheld(pairs=next(answers))

    monkeypatch.setattr(copy_freshness, "withheld", passes_the_bound)
    ch = docs.install(monkeypatch)
    assert await _check(_cite(uri)) == [_unchecked("missing")]
    assert [call.params["uris"] for call in ch.statements(HEADS_SQL)] == [[uri]]
    assert all(uri not in call.params["uris"] for call in ch.statements(TEXT_SQL))


# --- where a found quote of a meeting or chat stands in the document's text ---

_MEETING = (
    "[00:00:01] Ben: We keep the Redis session cache for now.\n"
    "[00:00:09] Ana: The ﬁnal  build drops it.\n"
    "[00:00:15] Ben: Then we ship on Tuesday.\n"
)


def _pending(index: int, quote: str, *, revision: int = 3) -> Any:
    ref = CitationRef(key="https://api.zoom.us/v2/meetings/abc/recordings", version=revision)
    return app._Pending(index, ref, compared_text(quote), "")


def test_raw_span_places_a_quote_in_the_raw_text() -> None:
    """Fails when a quote's place in the compared text is not mapped back to the raw
    text's chars: the turns named would be the wrong ones after a ligature or a run of
    spaces, which the compared text folds."""
    from server.knowledge.domain.discussion import raw_span

    canonical = compared_text(_MEETING)
    for quote, raw in (
        ("Redis session cache", "Redis session cache"),
        ("final build", "ﬁnal  build"),
    ):
        token = locate_each(canonical, [compared_text(quote)])[0][0]
        start, end = raw_span(_MEETING, matcher.token_start(token), matcher.token_length(token))
        assert _MEETING[start:end] == raw
    # a text whose words do not fold to the compared text maps nowhere: no turn rather
    # than a wrong one
    from server.knowledge.domain.discussion import raw_index

    assert raw_index(_MEETING, compared_text(_MEETING) + " more") is None


def test_a_check_indexes_a_meeting_once_for_all_its_quotes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fails when each found quote of a meeting builds its own index of the text: a check
    of 50 citations of one 512 KB document would fold the text 50 times. Each answer
    keeps its index and the span `raw_span` gives for its quote."""
    from server.knowledge.domain import discussion

    built: list[int] = []
    raw_index = discussion.raw_index

    def counted(text: str, canonical: str) -> Any:
        built.append(len(text))
        return raw_index(text, canonical)

    monkeypatch.setattr(discussion, "raw_index", counted)
    quotes = ["Redis session cache", "final build drops it", "ship on Tuesday", "not said here"]
    citing = [_pending(i, quotes[i % 4]) for i in range(50)]
    answers = app._verdicts(citing, _MEETING, 3, place=True)
    assert built == [len(_MEETING)]
    assert sorted(answers) == list(range(50))
    canonical = compared_text(_MEETING)
    for i, answer in answers.items():
        if i % 4 == 3:
            assert answer.verdict == "not_in_cited_revision" and answer._quote_doc_span is None
            continue
        token = locate_each(canonical, [compared_text(quotes[i % 4])])[0][0]
        span = discussion.raw_span(
            _MEETING, matcher.token_start(token), matcher.token_length(token)
        )
        assert answer.verdict == "found" and answer._quote_doc_span == span
    # a document that is no meeting or chat builds none
    built.clear()
    plain = app._verdicts(citing[:4], _MEETING, 3)
    assert built == [] and all(a._quote_doc_span is None for a in plain.values())


def test_only_a_found_quote_of_a_meeting_is_placed() -> None:
    """`_cited_span` records the stored address, revision and served link and date of a
    found meeting quote, and nothing for a document that is no meeting or chat."""
    from types import SimpleNamespace

    row = SimpleNamespace(
        namespace="team",
        source_uri="https://api.zoom.us/v2/meetings/abc/recordings",
        revision=3,
        title="Weekly sync",
        metadata='{"discussion_kind": "meeting", "source_link": "http://insecure", '
        '"source_modified_at": "2026-11-03T14:00:00+00:00"}',
    )
    answer = app._verdicts([_pending(0, "ship on Tuesday")], _MEETING, 3, place=True)[0]
    cited = app._cited_span(answer, row, "meeting")
    assert cited is not None
    assert (cited.namespace, cited.source_uri, cited.revision) == (
        "team",
        "https://api.zoom.us/v2/meetings/abc/recordings",
        3,
    )
    # whole words of the raw text: the quote's last word ends at its period
    assert _MEETING[cited.doc_start : cited.doc_end] == "ship on Tuesday."
    assert (cited.base, cited.limit, cited.kind) == (0, None, "meeting")
    # a link that is not https is served as none; the date is the row's
    assert cited.source_link is None and cited.item_time == datetime.fromisoformat(
        "2026-11-03T14:00:00+00:00"
    )
    plain = app._verdicts([_pending(0, "ship on Tuesday")], _MEETING, 3)[0]
    assert app._cited_span(plain, row, "") is None


async def test_a_quote_checked_without_a_hidden_passage_names_its_meeting_and_no_turn(
    docs: Documents, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fails when a found quote of a transcript whose hidden passage the check left out
    answers as if it came from an ordinary document. Its place in the compared text is
    not its place in the document's, so it names no turn, but it names the meeting."""
    from types import SimpleNamespace

    from server.knowledge.app import discussion_hits

    uri = "https://api.zoom.us/v2/meetings/abc/recordings"
    docs.put(uri, _MEETING, revision=3)
    docs.texts[(NS, uri)]["metadata"] = '{"ingested_format": "transcript"}'
    docs.install(monkeypatch)
    hidden = "[00:00:09] Ana: The ﬁnal  build drops it.\n"
    monkeypatch.setattr(
        app.hidden_reads,
        "served",
        lambda content, *_a, **_k: SimpleNamespace(text=content.replace(hidden, "")),
    )
    cited = _input(_cite(uri, "ship on Tuesday", version=3)).citations
    [answer] = (await app.check_citations(ORG, NS, cited, turns=True)).citations
    assert answer.verdict == "found" and answer._cited is not None
    assert (answer._cited.kind, answer._cited.doc_start, answer._cited.doc_end) == (
        "meeting",
        -1,
        -1,
    )
    said = discussion_hits.hit_discussion(None, answer._cited, all_turns=False)
    assert (said.kind, said.turns) == ("meeting", [])
