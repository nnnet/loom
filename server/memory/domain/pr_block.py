"""The Loom decisions block of a pull request description: its format, the escapes that
keep a decision's text inert on the forge, its markers and hash, the splice into a body
and the strip out of one. Pure.

The block sits at the end of the description, between a start marker that carries the
format version, the shown keys and the hash of what follows it, and a comment opening
`<!-- loom:decisions-end` that holds one `Loom-Run:` line per run and closes with `-->` on
its own line. Each decision is one `<details>` fold. Markers count only at a line start
outside a closed code fence, and are found and hashed with CRLF read as LF. This module is
the one renderer and parser of the block: PR history and the anchor parser read it from
here.
"""

from __future__ import annotations

import hashlib
import html
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Final, Literal

from server.code.domain.run_links import TRAILER_IDS, trailer_run_ids
from server.knowledge.domain.section_split import closes_fence, fence_marker
from server.memory.domain.decision_statement import collapse_ws
from server.memory.domain.sensitivity import mask_high

FORMAT_VERSION: Final = 1
HEADING: Final = "### Decisions behind this change"
MAX_BODY_CHARS: Final = 65_536  # not a setting: GitHub's description limit
MAX_SHOWN: Final = 10  # not a setting: collapsed, a block is 12 lines with heading and footer
MAX_RUN_LINES: Final = TRAILER_IDS  # record_trailers reads no more
LINE_CHARS: Final = 100  # a decision's outcome on one line, outside the block
OUTCOME_CHARS: Final = 300
SCENARIO_CHARS: Final = 200
REASONING_CHARS: Final = 400
ALTERNATIVE_CHARS: Final = 200
REALIZED_CHARS: Final = 300
MAX_ALTERNATIVES: Final = 5  # not a setting: the block's format shows at most five
ZWSP: Final = "\u200b"

Stage = Literal["decided", "proposed"]
BrokenReason = Literal["one_marker", "two_blocks", "end_first", "bad_start"]


@dataclass(frozen=True, slots=True)
class BlockEntry:
    """One decision as the block renders it, its fields uncut and unescaped."""

    key: str  # decision:<16 hex>
    stage: Stage
    outcome: str
    scenario: str
    reasoning: str  # "" when the decision states no reason
    alternatives: tuple[str, ...]
    realized_outcome: str = ""
    success: bool | None = None


@dataclass(frozen=True, slots=True)
class SentEntry:
    """One fold found in a sent block."""

    key: str
    line: str  # its summary text as written: dollar spans, entities and ZWSP undone
    stage: Stage
    raw: str  # the fold's exact text, "<details>" to "</details>", LF


@dataclass(frozen=True, slots=True)
class Found:
    """A well-formed block in a body."""

    start: int  # offset in the sent body of the start marker line
    end: int  # offset just past the closing "-->" (its newline stays outside)
    version: int
    keys: tuple[str, ...]  # the marker's keys=, each once
    sha: str  # the marker's sha256=
    below: str  # LF text after the start line through the closing "-->"
    entries: tuple[SentEntry, ...]
    run_ids: tuple[str, ...]  # its Loom-Run lines, at most MAX_RUN_LINES

    @property
    def edited(self) -> bool:
        return block_hash(self.below) != self.sha


@dataclass(frozen=True, slots=True)
class Broken:
    reason: BrokenReason


@dataclass(frozen=True, slots=True)
class Rendered:
    text: str  # "" when nothing is rendered
    hash: str  # block_hash of what follows the start line; "" for ""
    redacted: int  # credential spans masked in the rendered fields, counted before each cut


@dataclass(frozen=True, slots=True)
class Spliced:
    body: str
    changed: bool
    error: Literal["", "body_too_long", "block_markers_broken"] = ""


_KEY = r"decision:[0-9a-f]{16}"
_MARKER_WORDS = "<!-- loom:decisions-"
_START_WORDS = _MARKER_WORDS + "start"
_END_WORDS = _MARKER_WORDS + "end"
# A start marker: column 0 of an LF line. The loose form, matched at a line's offset, finds
# every line that claims to be one; the strict form parses it.
_START_LOOSE = re.compile(r"<!-- loom:decisions-start\b[^\n]*")
START_RE = re.compile(
    rf"^<!-- loom:decisions-start v(?P<v>[1-9][0-9]{{0,2}}) keys=(?P<keys>(?:{_KEY}(?:,{_KEY})*)?)"
    r" sha256=(?P<sha>[0-9a-f]{12}) -->[ \t]*$"
)
_END_LOOSE = re.compile(r"<!-- loom:decisions-end\b[^\n]*")
_CLOSE = re.compile(r"^-->[ \t]*$", re.M)
# One fold. Its lines between the summary and the key line never start a fold, so a fold
# with no key line is no entry and never swallows the next one.
_FOLD = re.compile(
    r"^<details><summary><b>Decision(?P<p> \(proposed\))?:</b> (?P<line>[^\n]*)</summary>\n"
    rf"(?:(?!</?details>)[^\n]*\n)*?\*\*Loom key:\*\* `(?P<key>{_KEY})`\n\n</details>$",
    re.M,
)
_WHY = re.compile(r"^\*\*Why:\*\* ([^\n]*)$", re.M)

# GitHub links a mention, a reference (`#12`, `GH-12`, `owner/repo#12`, and
# `owner/repo/issues/12` with or without a scheme) or a URL in rendered text, and draws an
# emoji for a `:name:` shortcode. A zero-width space inside the token breaks it, where an
# entity would decode back to a live one. It goes before `://`: after it, GitHub still
# links the URL to a host that does not exist.
_INERT = (
    (re.compile(r"@(?=[A-Za-z0-9_-])"), "@" + ZWSP),
    (re.compile(r"([#/])(?=[0-9])"), r"\1" + ZWSP),
    (re.compile(r"(?i)\b(gh)(?=-[0-9])"), r"\1" + ZWSP),
    (re.compile(r"(?=://)"), ZWSP),
    (re.compile(r"(?i)\b(www)(?=\.)"), r"\1" + ZWSP),
    (re.compile(r":(?=[a-z0-9_+-]+:)"), ":" + ZWSP),
)
# GitHub renders the text between two dollars as math, in a summary too, and a dollar
# written `\$` or `&#36;`, or next to a zero-width space, still counts. A dollar in its own
# span does not: the escape GitHub's docs give.
_DOLLAR: Final = "<span>$</span>"
# Markdown in a folded line: the characters that emphasise, quote code, link, strike or
# split a table, and a backslash itself. The line-start escapes keep a line from opening a
# heading or a list; every current caller's text follows a label or a fixed word.
_FOLDED_CHARS = re.compile(r"([\\*_`\[\]|~])")
_LEADING_LIST = re.compile(r"[0-9]+(?=[.)])")
_BACKSLASHED = re.compile(r"\\([!-/:-@\[-`{-~])")
_RESULT = {True: "Worked", False: "Did not work", None: "Recorded"}


def is_marker_line(line: str) -> bool:
    """Whether `line`, at any indentation, is one of the block's markers."""
    return line.strip().startswith((_START_WORDS, _END_WORDS))


def block_hash(below: str) -> str:
    return hashlib.sha256(below.encode()).hexdigest()[:12]


def _offset(body: str, i: int) -> int:
    """`i`, an offset in `body` with each CRLF read as LF, as an offset in `body`."""
    crlfs = 0
    at = body.find("\r\n")
    while at != -1 and at - crlfs < i:
        crlfs += 1
        at = body.find("\r\n", at + 2)
    return i + crlfs


def _markers(lf: str) -> tuple[list[re.Match[str]], list[re.Match[str]]]:
    """The start lines and the end lines of the LF text `lf`, in order, but for those in a
    closed code fence: a block quoted there is an example. A fence left open hides nothing,
    or a block appended after it would never be found, and each splice would append another."""
    lines: list[int] = []
    held: list[int] = []  # marker lines in the fence still open
    fence, at = "", 0
    for line in lf.split("\n"):
        if fence and closes_fence(line, fence):
            fence, held = "", []
        elif not fence and (opened := fence_marker(line)):
            fence = opened
        elif line.startswith(_MARKER_WORDS):
            (held if fence else lines).append(at)
        at += len(line) + 1
    lines += held
    return (
        [m for i in lines if (m := _START_LOOSE.match(lf, i))],
        [m for i in lines if (m := _END_LOOSE.match(lf, i))],
    )


def _plain(text: str) -> str:
    """`text` with the dollar spans undone, then the entities, `&amp;` last, and the
    zero-width spaces dropped."""
    text = text.replace(_DOLLAR, "$").replace("&gt;", ">").replace("&lt;", "<")
    return text.replace("&amp;", "&").replace(ZWSP, "")


def _entries(text: str) -> tuple[SentEntry, ...]:
    return tuple(
        SentEntry(m["key"], _plain(m["line"]), "proposed" if m["p"] else "decided", m.group(0))
        for m in _FOLD.finditer(text)
    )


def find_block(body: str) -> Found | Broken | None:
    """The block in `body`: None when it holds no marker, Broken when its markers do not
    make one block."""
    if "loom:decisions-" not in body:
        return None
    lf = body.replace("\r\n", "\n")
    starts, ends = _markers(lf)
    if not starts and not ends:
        return None
    if len(starts) > 1 or len(ends) > 1:
        return Broken("two_blocks")
    if not starts or not ends:
        return Broken("one_marker")
    s, e = starts[0], ends[0]
    if e.start() < s.start():
        return Broken("end_first")
    m = START_RE.match(s.group(0))
    close = _CLOSE.search(lf, e.end())
    if m is None or close is None:
        return Broken("bad_start")
    return Found(
        start=_offset(body, s.start()),
        end=_offset(body, close.end()),
        version=int(m["v"]),
        keys=tuple(dict.fromkeys(k for k in m["keys"].split(",") if k)),
        sha=m["sha"],
        below=lf[s.end() + 1 : close.end()],
        entries=_entries(lf[s.end() : e.start()]),
        run_ids=tuple(trailer_run_ids(lf[e.end() : close.start()])),
    )


def cut_at_word(text: str, cap: int) -> str:
    """`text` in at most `cap` characters: cut at a word past half the cap, ending `…`."""
    if len(text) <= cap:
        return text
    head = text[: cap - 1]
    space = head.rfind(" ")
    if space > cap // 2:
        head = head[:space]
    return head.rstrip(" ,;:") + "…"


def clean_field(text: str, cap: int) -> tuple[str, int]:
    """`text` with its credential-shaped spans masked, then on one line and cut to `cap`,
    and how many spans it masked. Masking reads the lines as written, so a key block with no
    closing line is masked through its base64 lines, and no secret is cut in half and missed."""
    masked = collapse_ws(mask_high(text))
    return cut_at_word(masked, cap), masked.count("[redacted]") - text.count("[redacted]")


def inert(text: str) -> str:
    """`text` with no mention, issue reference, closing reference or URL GitHub links, and
    no emoji shortcode it draws."""
    for pattern, repl in _INERT:
        text = pattern.sub(repl, text)
    return text


def entities(text: str) -> str:
    return html.escape(text, quote=False)


def escape_folded(text: str) -> str:
    """`text` read word for word as Markdown: a backslash before each character that
    formats, and before what would start a heading or a list at a line start."""
    text = _FOLDED_CHARS.sub(r"\\\1", text)
    if m := _LEADING_LIST.match(text):
        return f"{text[: m.end()]}\\{text[m.end() :]}"
    return "\\" + text if text[:1] in ("#", "-", "+") else text


def summary_text(field: str, cap: int) -> tuple[str, int]:
    """A field as a fold's summary shows it, where GitHub renders no Markdown but math."""
    text, redacted = clean_field(field, cap)
    return entities(inert(text)).replace("$", _DOLLAR), redacted


def folded_text(field: str, cap: int) -> tuple[str, int]:
    """A field as a folded Markdown line shows it."""
    text, redacted = summary_text(field, cap)
    return escape_folded(text), redacted


def unescape(text: str) -> str:
    """A folded line's text as written: `escape_folded`, the dollar spans, the entities and
    the zero-width spaces undone."""
    return _plain(_BACKSLASHED.sub(r"\1", text))


def _named_runs(run_ids: Sequence[str]) -> list[str]:
    """The runs the block names, at most MAX_RUN_LINES: each id a `Loom-Run:` line carries
    and `record_trailers` reads back. Such an id holds no whitespace and no HTML, so the
    footer can name it too."""
    ids = [rid for rid in run_ids if trailer_run_ids(f"Loom-Run: {rid}") == [rid]]
    return ids[:MAX_RUN_LINES]


def _runs_text(run_ids: Sequence[str]) -> str:
    ids = _named_runs(run_ids)
    if not ids:
        return ""
    return f"run {ids[0]}" if len(ids) == 1 else "runs " + ", ".join(ids)


def footer_line(more: int, private: int, run_ids: Sequence[str]) -> str:
    """The block's last line: what it does not show, and the runs its `Loom-Run:` lines
    name. It names no namespace or host, and never says why a decision is kept private."""
    runs = _runs_text(run_ids)
    if more or private:
        parts = [f"{more} more decision{'s' if more != 1 else ''}"] if more else []
        parts += [f"{private} kept private"] if private else []
        line = "Not shown here: " + ", ".join(parts) + "."
        line += f" In ClickHouse Loom: {runs}." if runs else ""
    else:
        line = (
            f"Recorded with ClickHouse Loom: {runs}." if runs else "Recorded with ClickHouse Loom."
        )
    return escape_folded(inert(line))


def trailer_lines(run_ids: Sequence[str]) -> str:
    """One `Loom-Run:` line per run, at most MAX_RUN_LINES, each one `record_trailers`
    reads back."""
    return "\n".join(f"Loom-Run: {rid}" for rid in _named_runs(run_ids))


def _rows(
    e: BlockEntry, field: Callable[[str, int], tuple[str, int]]
) -> tuple[list[tuple[str, str]], int]:
    """A decision's labelled lines as (label, text), each field through `field`, and the
    spans it masked."""
    rows: list[tuple[str, str]] = []
    redacted = 0

    def add(label: str, text: str, cap: int, lead: str = "") -> None:
        nonlocal redacted
        shown, n = field(text, cap)
        rows.append((label, lead + shown))
        redacted += n

    add("Context", e.scenario, SCENARIO_CHARS)
    if e.reasoning:
        add("Why", e.reasoning, REASONING_CHARS)
    for alt in e.alternatives[:MAX_ALTERNATIVES]:
        add("Rejected", alt, ALTERNATIVE_CHARS)
    if e.realized_outcome:
        add("Outcome", e.realized_outcome, REALIZED_CHARS, f"{_RESULT[e.success]}: ")
    elif e.success is not None:
        rows.append(("Outcome", f"{_RESULT[e.success]}."))
    return rows, redacted


def _decision_word(stage: Stage) -> str:
    return "Decision (proposed)" if stage == "proposed" else "Decision"


def _fold(e: BlockEntry) -> tuple[str, int]:
    summary, redacted = summary_text(e.outcome, OUTCOME_CHARS)
    rows, n = _rows(e, folded_text)
    lines = [
        f"<details><summary><b>{_decision_word(e.stage)}:</b> {summary}</summary>",
        "",
        *(f"**{name}:** {text}" for name, text in rows),
        f"**Loom key:** `{e.key}`",
        "",
        "</details>",
    ]
    return "\n".join(lines), redacted + n


def _framed(
    lines: Sequence[str], keys: Sequence[str], run_ids: Sequence[str], redacted: int
) -> Rendered:
    tail = trailer_lines(run_ids)
    below = "\n".join([*lines, _END_WORDS, *([tail] if tail else []), "-->"])
    sha = block_hash(below)
    start = f"{_START_WORDS} v{FORMAT_VERSION} keys={','.join(keys)} sha256={sha} -->"
    return Rendered(f"{start}\n{below}", sha, redacted)


def render(
    entries: Sequence[BlockEntry],
    kept: Sequence[SentEntry],
    *,
    more: int,
    private: int,
    run_ids: Sequence[str],
) -> Rendered:
    """The block: the kept folds word for word in their sent order, then one fold per
    entry. Equal input renders a byte-identical block."""
    if not entries and not kept:
        return Rendered("", "", 0)
    folds, redacted = [k.raw for k in kept], 0
    for e in entries:
        fold, n = _fold(e)
        folds.append(fold)
        redacted += n
    lines = [HEADING, "", *folds, "", footer_line(more, private, run_ids)]
    keys = [*(k.key for k in kept), *(e.key for e in entries)]
    return _framed(lines, keys, run_ids, redacted)


def empty_line(run_ids: Sequence[str]) -> str:
    """The line that says no decision is current: an emptied block's last line."""
    runs = _runs_text(run_ids)
    line = "No current decisions to show here." + (
        f" Recorded with ClickHouse Loom: {runs}." if runs else ""
    )
    return escape_folded(inert(line))


def render_empty(run_ids: Sequence[str]) -> Rendered:
    """The markers around `empty_line`, which replace a block whose decisions all left."""
    return _framed([HEADING, "", empty_line(run_ids)], (), run_ids, 0)


def splice(body: str, rendered: Rendered, found: Found | Broken | None) -> Spliced:
    """`body` with the block replaced, or appended after a blank line when it held none.
    Text outside the markers is kept byte for byte, and a block equal to `rendered` with
    CRLF read as LF is current."""
    if isinstance(found, Broken):
        return Spliced(body, False, "block_markers_broken")
    if found is None:
        if not rendered.text:
            return Spliced(body, False)
        if not body or body.endswith(("\n\n", "\r\n\r\n")):
            sep = ""
        else:
            sep = "\n" if body.endswith("\n") else "\n\n"
        new = body + sep + rendered.text + "\n"
    elif body[found.start : found.end].replace("\r\n", "\n") == rendered.text:
        return Spliced(body, False)
    else:
        new = body[: found.start] + rendered.text + body[found.end :]
    if len(new) > MAX_BODY_CHARS:
        return Spliced(body, False, "body_too_long")
    return Spliced(new, new != body)


def strip_block(body: str) -> str:
    """`body` without the block: from the first start line through the first closing
    `-->` after an end line, or through the end of the text when it has none (an excerpt
    cut inside the block). Text outside comes back unchanged, CR included, and so does a
    block quoted in a closed code fence."""
    if _START_WORDS not in body:
        return body
    lf = body.replace("\r\n", "\n")
    starts, ends = _markers(lf)
    if not starts:
        return body
    s = starts[0]
    e = next((m for m in ends if m.start() > s.start()), None)
    close = _CLOSE.search(lf, e.end()) if e else None
    head = body[: _offset(body, s.start())]
    return head if close is None else head + body[_offset(body, close.end()) :]


def block_claims(found: Found) -> tuple[str, ...]:
    """What an unedited block states, one statement per fold: its outcome, and `because`
    its Why line when it has one. Empty when the block was edited by hand."""
    if found.edited:
        return ()
    claims: list[str] = []
    for entry in found.entries:
        why = _WHY.search(entry.raw)
        claims.append(f"{entry.line} because {unescape(why[1])}" if why else entry.line)
    return tuple(claims)


def preview(entries: Sequence[BlockEntry], kept: Sequence[SentEntry], footer: str) -> str:
    """The block as plain text with every decision expanded: fields cut and masked as in
    the block, with no entities and no escapes. A kept fold shows its line alone."""
    lines = ["Decisions behind this change"]
    lines += [f"{_decision_word(k.stage)}: {k.line}" for k in kept]
    for e in entries:
        lines.append(f"{_decision_word(e.stage)}: {clean_field(e.outcome, OUTCOME_CHARS)[0]}")
        lines += [f"  {name}: {text}" for name, text in _rows(e, clean_field)[0]]
    lines.append(unescape(footer))
    return "\n".join(lines)
