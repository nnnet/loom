"""The matcher of `knowledge.citations.check`: whether a quote stands in a text.

Both sides are compared in one form, `compared_text`: Unicode compatibility forms are
folded (NFKC: ligatures, full-width and half-width forms, no-break spaces), except
superscript and subscript characters, which stay as written because folding one changes
a number (`10⁶` would read `106`); then every run of whitespace is one space. Nothing
else is ignored: no letter case, punctuation or markup.

A quote matches where its characters stand in the text on whole words: where the quote
starts or ends on a word character (a letter, a digit or an underscore), the character
beside it in the text is not one, so `active namespaces` is not in `inactive
namespaces`. A character of a script written without spaces between words is a word by
itself, so a quote of such text may start and end anywhere in it.

A match is named by a token, `start:length:sha256`, counted in code points of the
compared text. The token is a value to send back, not a position in any text an op
serves.
"""

from __future__ import annotations

import functools
import re
import unicodedata
from collections.abc import Iterable

from server.core.hashing import sha256_text

# A word character of the edge rule: what `\w` matches, less the letters and digits of
# scripts written without spaces between words: Thai and Lao, Myanmar, Khmer, hiragana,
# katakana and Han ideographs. Half-width katakana is not listed: the compared form
# folds it to these ranges.
_UNSPACED = (
    r"\U00000e00-\U00000eff\U00001000-\U0000109f\U00001780-\U000017ff"
    r"\U00003040-\U000030ff\U000031f0-\U000031ff\U00003400-\U00004dbf"
    r"\U00004e00-\U00009fff\U0000a9e0-\U0000a9ff\U0000aa60-\U0000aa7f"
    r"\U0000f900-\U0000faff\U00020000-\U0003ffff"
)
_WORD = rf"[^\W{_UNSPACED}]"
_INSIDE_A_WORD = re.compile(rf"(?<={_WORD})(?={_WORD})")
_WORD_RUN = re.compile(rf"({_WORD}+)")
# What no compared text holds (its whitespace is single spaces): the mark `_marked` puts
# at each end of every run of word characters.
_EDGE = "\n"
# The bytes `_holds_kept` drops before it looks for a kept character.
_ASCII = bytes(range(128))

# The places `str.find` offers that are checked one by one before the text is marked.
# A quote seldom stands inside a longer word even once; past this many (a run of one
# digit, a cell repeated down a table) each further place would cost a pass of this
# loop, up to one per character of the text.
# not a setting: bounds a loop; it changes no answer
_PLACES_BY_FIND = 64


@functools.cache
def _kept() -> re.Pattern[str]:
    """One superscript or subscript character: what the running interpreter's Unicode
    data decomposes with a `<super>` or `<sub>` tag. They are all in planes 0 and 1 (the
    other planes hold ideographs, tags and private-use characters), which a test checks
    against the whole range."""
    runs: list[list[int]] = []
    for point in range(0x20000):
        if unicodedata.decomposition(chr(point)).startswith(("<super>", "<sub>")):
            if runs and runs[-1][1] == point - 1:
                runs[-1][1] = point
            else:
                runs.append([point, point])
    # Ranges, not one literal a character: the scan tests every character of a text
    # against each item of the class.
    return re.compile("([" + "".join(rf"\U{a:08x}-\U{b:08x}" for a, b in runs) + "])")


def _holds_kept(text: str) -> bool:
    """Whether `text` holds a superscript or subscript character. Only its non-ASCII
    characters are tested: a class is tested a character at a time, and most text is
    mostly ASCII."""
    if text.isascii():
        return False
    rest = text.encode("utf-8", "surrogatepass").translate(None, _ASCII)
    return _kept().search(rest.decode("utf-8", "surrogatepass")) is not None


def compared_text(text: str) -> str:
    """`text` in the form quotes are compared in."""
    parts = _kept().split(text) if _holds_kept(text) else [text]
    # The kept characters are the odd items. Each piece between them is normalised by
    # itself: a kept character is a starter, so nothing composes or reorders across it.
    parts[::2] = [unicodedata.normalize("NFKC", part) for part in parts[::2]]
    return " ".join("".join(parts).split())


def text_sha256(canonical: str) -> str:
    """The hash that names a text; '' for text that does not encode as UTF-8."""
    try:
        return sha256_text(canonical)
    except UnicodeEncodeError:
        return ""


def _whole(canonical: str, start: int, end: int) -> bool:
    """Whether `canonical[start:end]` starts and ends on whole words."""
    return not (_INSIDE_A_WORD.match(canonical, start) or _INSIDE_A_WORD.match(canonical, end))


def _marked(text: str) -> str:
    """`text` with `_EDGE` at each end of every run of word characters. A needle marked
    the same way stands in it only at its whole-word places: it starts or ends with the
    mark where it starts or ends on a word character."""
    return _EDGE.join(_WORD_RUN.split(text))


def _find_marked(marked: str, needle: str) -> int:
    """Where `needle` first stands on whole words in the text `marked` was made from;
    -1 when it does not."""
    sought = _marked(needle)
    at = marked.find(sought)
    if at < 0:
        return -1
    at += sought.startswith(_EDGE)
    return at - marked.count(_EDGE, 0, at)


def locate_each(canonical: str, needles: Iterable[str]) -> list[tuple[str, bool]]:
    """For each needle, the token of the first place it stands in `canonical` on whole
    words ('' when there is none) and whether its characters stand in `canonical` at
    all: a needle with no token whose characters do stand is cut inside a word at every
    place."""
    marked = ""
    places: list[tuple[str, bool]] = []
    for needle in needles:
        first = start = canonical.find(needle)
        for _ in range(_PLACES_BY_FIND):
            if start < 0 or _whole(canonical, start, start + len(needle)):
                break
            start = canonical.find(needle, start + 1)
        else:
            marked = marked or _marked(canonical)
            start = _find_marked(marked, needle)
        token = "" if start < 0 else f"{start}:{len(needle)}:{sha256_text(needle)}"
        places.append((token, first >= 0))
    return places


def holds(canonical: str, token: str) -> bool:
    """Whether `canonical` holds, at the token's place and on whole words, text of its
    length and hash."""
    start, length, sha = token.split(":")
    end = int(start) + int(length)
    held = canonical[int(start) : end]
    return (
        len(held) == int(length) and text_sha256(held) == sha and _whole(canonical, int(start), end)
    )


def token_start(token: str) -> int:
    """Where in the canonical text the token's characters start."""
    return int(token.split(":")[0])


def token_length(token: str) -> int:
    """How many characters of canonical text the token names."""
    return int(token.split(":")[1])


# The compared text a passage shows on each side of the quote.
PASSAGE_AROUND = 240  # not a setting: a reviewer's context, a few lines either side


def passage(canonical: str, token: str) -> tuple[str, list[list[int]]]:
    """The passage of `canonical` around the quote `token` names, and the quote's
    `[start, end]` in code points of the passage. The passage runs from up to
    `PASSAGE_AROUND` characters before the quote to as many after it, cut back at each
    end to a word boundary, so it starts and ends on whole words. `canonical` holds the
    token (`holds`)."""
    start = token_start(token)
    end = start + token_length(token)
    low = max(0, start - PASSAGE_AROUND)
    high = min(len(canonical), end + PASSAGE_AROUND)
    while low < start and _INSIDE_A_WORD.match(canonical, low):
        low += 1
    while high > end and _INSIDE_A_WORD.match(canonical, high):
        high -= 1
    # A cut that fell beside a space leaves the space out.
    low += low < start and canonical[low] == " "
    high -= high > end and canonical[high - 1] == " "
    return canonical[low:high], [[start - low, end - low]]


# What stands between two excerpts of one text that do not touch. No compared text holds
# a line break: its whitespace is single spaces.
EXCERPT_BREAK = "\n\n"


def joined_passages(
    found: Iterable[tuple[str, str, list[list[int]]]],
) -> tuple[str, list[list[int]]]:
    """One passage for several quotes of one compared text, and each quote's
    `[start, end]` in code points of it, in order and apart from each other. `found`
    holds, per quote, its token and what `passage` answered for it. The excerpts are
    put in the text's order; two that overlap or touch are one excerpt, two that do not
    are set apart by `EXCERPT_BREAK`; quotes that overlap are one span."""
    # Each excerpt by where it starts in the text: the token's start less the quote's
    # start in the excerpt.
    placed = sorted(
        (token_start(token) - spans[0][0], text, spans[0]) for token, text, spans in found if spans
    )
    joined = ""
    # Where the excerpt being written starts in the text and in `joined`, and its end.
    low = at = high = 0
    marks: list[list[int]] = []
    for start, text, (first, last) in placed:
        if not joined or start > high:
            joined += EXCERPT_BREAK * bool(joined)
            low, at = start, len(joined)
            joined += text
        else:
            joined += text[max(0, high - start) :]
        high = max(high, start + len(text))
        marks.append([at + start - low + first, at + start - low + last])
    spans: list[list[int]] = []
    for first, last in sorted(marks):
        if spans and first <= spans[-1][1]:
            spans[-1][1] = max(spans[-1][1], last)
        else:
            spans.append([first, last])
    return joined, spans
