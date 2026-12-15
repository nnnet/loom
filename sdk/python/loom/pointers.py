"""The code pointer block for a task prompt: what the coding-agent plugins' prompt hook
puts beside a prompt, built by a pipeline that writes its agent's prompt itself.

    block = await agent.code.pointer_block(issue_text, namespace="code-myrepo")
    prompt = f"{block}\\n\\n{task}" if block else task

One `code.search` for the request inside the prompt, then a short block that names
the answer's places to edit (file, lines, definition), or "" when the index does not
stand behind its answer. The request carries no source, no annotations, no memories,
no reranker and no model-backed leg, so the query embedding is its one model call;
`server_defaults=True` leaves the last two to the deployment's settings.

What is sent: at most 2,000 characters of the text the index is searched with
(`search_query`), after common credential shapes in it are replaced with `[redacted]`.
Nothing else of the prompt leaves the process: a file or a definition the prompt names
is read from the whole prompt here. `search_request(prompt)` returns the body, so a
caller can read it before sending.

The rule is the plugins' (`integrations/claude-code-plugin/lib/prompt-pack.mjs`), and
`integrations/claude-code-plugin/tests/fixtures/pointer-block.json` holds the plugin,
this module and the TypeScript SDK to it: the same prompt and answer give the same
query and the same block, byte for byte. The requests are not the same field for
field: docs/guides/issue-code-pointers.md lists what the plugin's carries and this
one does not.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

LEAD = (
    "Loom index pointers for this prompt, candidates: "
    "Read a line range to check one, search if none fits:"
)
# The pointers a block lists unless the caller names fewer or up to MAX_POINTERS.
DEFAULT_POINTERS = 3
MAX_POINTERS = 5
# The text the index is searched with is cut here, after its credentials are replaced.
QUERY_MAX_CHARS = 2000
# A prompt, or a request inside one, shorter than this is not a request.
MIN_PROMPT_CHARS = 12
# A range of more lines than this is pointed at by its first line and its length.
LONG_RANGE_LINES = 200
SIGNATURE_MAX_CHARS = 80

# JavaScript's white space (`\s`, `trim`), inside a character class. Python's own set
# has four control characters more and no U+FEFF.
_WS = r"\t\n\x0b\x0c\r \xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000\ufeff"
_WS_CHARS = (
    "\t\n\x0b\x0c\r \xa0\u1680"
    + "".join(map(chr, range(0x2000, 0x200B)))
    + "\u2028\u2029\u202f\u205f\u3000\ufeff"
)


def _js(source: str, flags: int = 0) -> re.Pattern[str]:
    """A JavaScript pattern, written as the hook writes it, compiled to mean the same
    here: `\\w`, `\\d`, `\\b` and letter case are ASCII, `\\s` is JavaScript's white
    space and `$` is the end of the text, not the place before a last line break."""
    out: list[str] = []
    in_class = False
    i = 0
    while i < len(source):
        ch = source[i]
        if ch == "\\":
            pair = source[i : i + 2]
            if pair == r"\s":
                out.append(_WS if in_class else f"[{_WS}]")
            elif pair == r"\S" and not in_class:
                out.append(f"[^{_WS}]")
            else:
                out.append(pair)
            i += 2
            continue
        if ch == "[":
            in_class = True
        elif ch == "]":
            in_class = False
        out.append(r"\Z" if ch == "$" and not in_class else ch)
        i += 1
    return re.compile("".join(out), flags | re.ASCII)


def _units(text: str) -> int:
    """The length JavaScript gives `text`: its UTF-16 code units."""
    return len(text) + sum(1 for ch in text if ord(ch) > 0xFFFF)


def _head(text: str, units: int) -> str:
    """The first `units` UTF-16 code units of `text`, never half a character."""
    if _units(text) <= units:
        return text
    used = 0
    for i, ch in enumerate(text):
        used += 2 if ord(ch) > 0xFFFF else 1
        if used > units:
            return text[:i]
    return text


# ---------------------------------------------------------------- the search text

# The open tag of a block the request is wrapped in by a template or another tool.
_WRAPPED_OPEN = _js(r"<(question|task|issue|request|query|problem)>", re.I)
# A sentence that tells the agent how to work or answer, not what to look for.
_INSTRUCTION = _js(
    r"\b(do not|don't|never)\s+(edit|modify|change|write|run|build)\b"
    r"|\b(end|finish|format)\s+your\s+(reply|answer|response)\b"
    r"|\breply\s+with\b|\bJSON\s+list\b|\bfor example\s+\[",
    re.I,
)
# A prompt that opens as a card of `label: value` lines, up to the value of its request
# field: an optional lead-in line that has no label and ends in a file path and a colon,
# one to twelve fields whose value is one word, a request label, and a YAML block marker
# when one follows the label.
_CARD_REQUEST = _js(
    r"^(?:(?![ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t])(?:[^\n]*[ \t])?(?!//|[^ \t\n/]{2,}:)"
    r"[^ \t\n]*/[\w.-]*\.[A-Za-z]\w*:[ \t\r]*\n)?"
    r"(?:[ \t]*[A-Za-z_][\w-]*[ \t]*:[ \t]+\S+[ \t\r]*\n){1,12}"
    r"[ \t]*(?:question|task|issue|request|query|problem)"
    r"(?:[ _](?:statement|description|text|body))?[ \t]*:\s*"
    r"(?:[|>][-+1-9]{0,2}[ \t\r]*\n\s*)?(?=\S)",
    re.I,
)
# A value that is one quoted scalar: the quote that opens it closes it at the end.
_QUOTED_VALUE = _js(r"""^(?:"(?:[^"\\]|\\.)*"|'(?:[^']|'')*')$""", re.S)
_SENTENCE_END = _js(r"(?<=[.!?])\s+|\n{2,}")
_SPACES = _js(r"\s+")
# A Markdown heading line (`#` to `######`, then text), a form field left empty, and the
# line that opens or closes a fenced block.
_HEADING_LINE = _js(r"^[ \t]{0,3}#{1,6}[ \t]+\S")
_EMPTY_FIELD = _js(r"^[ \t]*_No response_[ \t\r]*$")
_FENCE = _js(r"^[ \t]{0,3}(```|~~~)")
# A text with this many heading lines is a filled-in form: a tracker's issue form puts
# one above every field.
_FORM_MIN_HEADINGS = 3
# What a host opens a turn with that it writes itself, when a command it ran in the
# background ends: nobody asked anything.
_HOST_NOTICE = "<task-notification>"


def _wrapped_block(prompt: str) -> str | None:
    """The trimmed text of the first wrapper block that has a close tag, or None."""
    unclosed: set[str] = set()
    for found in _WRAPPED_OPEN.finditer(prompt):
        name = found[1].lower()
        if name in unclosed:
            continue
        close = re.compile(re.escape(f"</{name}>"), re.I | re.ASCII).search(prompt, found.end())
        if close:
            return prompt[found.end() : close.start()].strip(_WS_CHARS)
        unclosed.add(name)
    return None


def _card_request(prompt: str) -> str | None:
    """The trimmed value of the request field of a prompt that opens as a card of
    labelled lines, to the end of the prompt and without the quotes around it, or None."""
    head = prompt.lstrip(_WS_CHARS)
    found = _CARD_REQUEST.match(head)
    if not found:
        return None
    value = head[found.end() :].strip(_WS_CHARS)
    return value[1:-1].strip(_WS_CHARS) if _QUOTED_VALUE.search(value) else value


def _without_form_lines(text: str) -> str:
    """`text` without the heading lines of a filled-in form and the fields left empty.
    A repository keeps the same headings in its issue template and in the code that
    writes a report for one, and the search ranks those first. A `#` line inside a
    fenced block is a comment of the code pasted there and stays, as does all of a text
    with fewer headings."""
    kept: list[str] = []
    headings = 0
    fence = ""
    for line in text.split("\n"):
        mark = _FENCE.search(line)
        if mark and fence in ("", mark[1]):
            fence = "" if fence else mark[1]
        elif not fence and _HEADING_LINE.search(line):
            headings += 1
            continue
        elif not fence and _EMPTY_FIELD.search(line):
            continue
        kept.append(line)
    return "\n".join(kept) if headings >= _FORM_MIN_HEADINGS else text


def _one_line(body: str) -> str:
    """`body` without the sentences that only instruct the agent, as one line."""
    kept = [s for s in _SENTENCE_END.split(body) if not _INSTRUCTION.search(s)]
    return _SPACES.sub(" ", " ".join(kept)).strip(_WS_CHARS)


def search_query(prompt: str) -> str:
    """The text the index is searched with: the request inside a wrapper block
    (`<issue>…</issue>`), or the value of the request field of a card of labelled
    lines, when there is one, without the sentences that only instruct the agent (how
    to work, how to format the answer). Their words match CI scripts and tests, not the
    code the request is about. The headings of a filled-in form are not searched,
    unless what they leave is no request: under MIN_PROMPT_CHARS, or one word."""
    body = prompt
    for inner in (_wrapped_block(prompt), _card_request(prompt)):
        if inner is not None and _units(inner) >= MIN_PROMPT_CHARS:
            body = inner
            break
    query = _one_line(_without_form_lines(body))
    if _units(query) < MIN_PROMPT_CHARS or " " not in query:
        query = _one_line(body)
    return query if _units(query) >= MIN_PROMPT_CHARS else prompt.strip(_WS_CHARS)


# ---------------------------------------------------------------- which prompts are searched

_SELF_CONTAINED = _js(
    r"^use only (?:the )?(?:(?:provided|supplied) )?(?:source|context|excerpt|evidence)\b"
    r"|^return only this text\b",
    re.I,
)
_LITERAL = _js(
    r"^(?:find|locate|search for|grep for) (?:the )?(?:exact|literal) (?:error )?(?:text|string)\b",
    re.I,
)
_LOCAL = _js(
    r"^i (?:just )?(?:created|edited) (?:an? |the )?(?:untracked|uncommitted|unindexed)\b"
    r"|^(?:review|inspect|read|use) (?:my|this|the) "
    r"(?:uncommitted|untracked|unindexed|working[- ]tree)\b",
    re.I,
)
_CHAT = _js(r"^(?:thanks(?:,? that(?:'s| is) all)?|thank you|hello|hi|good morning)[.!\s]*$", re.I)
# "Which change made X …", "when did X start …": answered from history, not from code.
_HISTORY = _js(
    r"\b(which|what)\s+(change|commit|pr|pull request|release|version)\b|\bwhen did\b"
    r"|\bsince (which|what)\b|\b(introduced|regressed) (by|in)\b",
    re.I,
)
_UNNAMED_CHANGE = _js(r"^what would (?:this change|these changes|it) (?:affect|impact)\b", re.I)
_NAME = r"`?([A-Za-z_]\w*(?:(?:::|\.)[A-Za-z_]\w*)*)`?"
_END_NAME = r"(?=\s|[?,;]|:(?!:)|\.(?:\s|$)|$)"
# A question about one named definition: where it is, who calls it, what a change to it
# affects. The plugins answer these with `code.symbol`, `code.callers` and `code.impact`,
# not with a pointer block.
_NAMED_LOOKUPS = tuple(
    _js(source, re.I)
    for source in (
        rf"^where is {_NAME} (?:defined|implemented)\b",
        rf"^(?:show|explain)(?: me)? (?:the )?(?:definition|implementation) of {_NAME}{_END_NAME}",
        rf"^(?:who|what) (?:directly )?calls {_NAME}{_END_NAME}",
        r"^(?:(?:which|what) callers|(?:show|list)(?: me)? (?:the )?callers) of "
        rf"{_NAME}{_END_NAME}",
        rf"^what would changing {_NAME} affect\b",
        r"^(?:what|which) (?:code|tests|files) (?:could|would|will|might) be affected "
        rf"if I change(?: how)? {_NAME}{_END_NAME}",
    )
)
_ARTICLE = _js(r"^(?:a|an|the|this|that|these|those|it|my|our|your)$", re.I)
_MEMORY = (
    _js(
        r"\b(?:did|have) (?:we|i) (?:decide|choose|say|save)\b"
        r"|\bcite (?:the )?saved (?:decision|memory|preference)\b"
        r"|^(?:remember|recall (?:our|my)|save (?:this|that) (?:fact|decision))\b",
        re.I,
    ),
    _js(
        r"^(?:recall|retrieve|find|show(?: me)?) (?:(?:the|my|our) )?(?:saved|recorded) "
        r"(?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b",
        re.I,
    ),
    _js(
        r"^what (?:is|are) (?:my|our) (?:(?:saved|recorded) )?"
        r"(?:decisions?|memor(?:y|ies)|preferences?|conventions?|lessons?)\b",
        re.I,
    ),
)


def _is_searched(prompt: str) -> bool:
    """Whether the hook answers `prompt` with a pointer search. Not a short prompt, a
    slash command, a host's notice that a background task ended, thanks, a task over
    supplied text only, a literal search, a task about uncommitted work, a question
    about history or saved memory, or a question about one named definition."""
    trimmed = prompt.strip(_WS_CHARS)
    if _units(trimmed) < MIN_PROMPT_CHARS or trimmed.startswith(("/", _HOST_NOTICE)):
        return False
    asked = search_query(trimmed)
    if any(p.search(asked) for p in (_SELF_CONTAINED, _LITERAL, _LOCAL, _CHAT, _HISTORY)):
        return False
    query = _head(search_query(prompt), QUERY_MAX_CHARS)
    if _UNNAMED_CHANGE.search(query):
        return False
    for lookup in _NAMED_LOOKUPS:
        found = lookup.search(query)
        if found and not _ARTICLE.search(found[1]):
            return False
    again = search_query(query)
    return not any(p.search(again) for p in _MEMORY)


# ---------------------------------------------------------------- what is sent

# Best effort, not a guarantee: common credential shapes only. Every open-ended run is
# bounded, so a long text is scanned in linear time.
_PRIVATE_KEY = re.compile(
    r"-----BEGIN [A-Z ]{0,40}PRIVATE KEY-----(?s:.)*?(?:-----END [A-Z ]*PRIVATE KEY-----|\Z)"
)
_TOKEN_SHAPES = _js(
    r"\b(?:(?:AKIA|ASIA)[0-9A-Z]{16}|(?:ghp|gho|ghs|ghu|ghr)_[A-Za-z0-9]{20,}"
    r"|github_pat_\w{20,}|xox[abeprs]-[A-Za-z0-9-]{10,}|sk-(?:ant|proj)-[\w-]{20,}"
    r"|glpat-[\w-]{20,})\b"
)
# `password=…`, `"api_key": "…"`, `AWS_SECRET_ACCESS_KEY=…`: the name stays, the value goes.
_SECRET_ASSIGNMENT = _js(
    r"\b([\w.-]{0,64}?(?:password|passwd|secret|secret[_-]?key|token|api[_-]?key"
    r"|access[_-]?key|private[_-]?key)\b[\"']?\s*[=:]\s*)"
    r"(\"[^\"]*\"|'[^']*'|[^\s\"'\\,;}]+)",
    re.I,
)
_JWT = _js(r"\beyJ[\w-]{0,512}\.[\w-]{1,8192}\.[\w-]{0,1024}")
_BEARER = _js(r"\b(Bearer)\s+[^\s\"'\\]+", re.I)
_BASIC_AUTH = _js(r"(\bAuthorization[\"']?\s*[:=]\s*[\"']?Basic)\s+[^\s\"'\\]+", re.I)
# `https://user:pass@host`: the scheme and host stay, the credentials go.
_URL_CREDENTIALS = _js(r"\b([a-z][a-z0-9+.-]{0,31}://)[^\s/@\"']{1,256}:[^\s/@\"']{0,256}@", re.I)
# Room past a cut for the longest bounded pattern, so a credential that straddles the
# cut is still matched whole.
_REDACT_MARGIN = 16 * 1024


def _quoted(found: re.Match[str]) -> str:
    """A secret assignment with `[redacted]` in the quotes its value had."""
    value = found[2]
    quote = value[0] if value[0] in "\"'" else ""
    return f"{found[1]}{quote}[redacted]{quote}"


def redact_secrets(text: str) -> str:
    """`text` with private keys, cloud, code-host and chat tokens, secret assignments,
    signed tokens, bearer and basic credentials and URL passwords replaced."""
    text = _PRIVATE_KEY.sub("[redacted private key]", text)
    text = _TOKEN_SHAPES.sub("[redacted]", text)
    text = _SECRET_ASSIGNMENT.sub(_quoted, text)
    text = _JWT.sub("[redacted]", text)
    text = _BEARER.sub(lambda m: f"{m[1]} [redacted]", text)
    text = _BASIC_AUTH.sub(lambda m: f"{m[1]} [redacted]", text)
    return _URL_CREDENTIALS.sub(lambda m: f"{m[1]}[redacted]@", text)


def _redact_head(text: str, limit: int) -> str:
    """`redact_secrets` over the head of `text` its caller keeps (`limit` characters,
    plus a margin): a long text is not scanned whole only to be cut. A credential split
    by the cut is not matched and stays at the very end, and earlier replacements can
    pull it inside `limit`, so the last margin of the redacted text is always dropped;
    when that leaves less than `limit`, the scan goes further."""
    cut = limit + _REDACT_MARGIN
    for tries in range(4):
        if cut >= _units(text):
            break
        out = redact_secrets(_head(text, cut))
        keep = _units(out) - _REDACT_MARGIN
        if keep >= limit or tries == 3:
            return _head(out, max(0, keep))
        cut += limit - keep + _REDACT_MARGIN
    return redact_secrets(text)


def search_request(
    prompt: str, *, top_k: int = DEFAULT_POINTERS, server_defaults: bool = False
) -> dict[str, Any] | None:
    """The `code.search` body for `prompt`, without its org and namespace, or None for
    a prompt the hook sends no pointer search for (`_is_searched`). `query` is all of
    the prompt that is sent: at most 2,000 characters of `search_query(prompt)`, with
    credentials replaced first. The server keeps it in its search trace. None too when
    replacing the credentials leaves no text: the server refuses an empty query.

    The body names no reranker and no model-backed leg. With `server_defaults` it
    names neither field, so the search runs what the deployment configures for
    `code.search`: its default reranker and its hypothetical-answer and
    concept-expansion models, a model call each for every block."""
    if not 1 <= top_k <= MAX_POINTERS:
        raise ValueError(f"top_k must be 1 to {MAX_POINTERS}")
    if not _is_searched(prompt):
        return None
    query = _head(_redact_head(search_query(prompt), QUERY_MAX_CHARS), QUERY_MAX_CHARS)
    if not query:
        return None
    request: dict[str, Any] = {
        "query": query,
        "top_k": top_k,
        "token_budget": 600,
        "bodies": "none",  # pointers, no source
        "annotate": False,
        "include_lessons": False,
    }
    if not server_defaults:
        # No model beyond the query embedding, whatever the deployment configures:
        request |= {"rerank": "none", "llm_legs": "none"}
    return request


# ---------------------------------------------------------------- the place test

# Source held to definitions: the general-purpose languages whose functions and classes
# the index chunks one by one. There a `function`, a `class_skeleton` and the `symbol` an
# exact-name search returns name a place to edit; a file's leading comments and imports
# and its module-level code do not. A unit of any other file but the C#, PHP, Kotlin,
# Swift and Scala source below is that file's content and counts whatever its kind.
_DEFINITION_KINDS = frozenset({"function", "class_skeleton", "symbol"})
_DEFINITION_SOURCE = _js(
    r"\.(?:py|pyi|pyw|c|cc|cpp|cxx|h|hpp|hxx|ipp|inl|ts|tsx|mts|cts|js|jsx|mjs|cjs|go|rs|java)$",
    re.I,
)
# C#, PHP, Kotlin, Swift and Scala source: the `file_header` (leading comments, imports
# and usings, a package or namespace line) is no place, and every other unit is. These
# languages' lanes write a `function` per bodied member and no `class_skeleton`, so the
# lines between members (a class's head, its fields, constants and properties) are
# `other`, as top-level code is. A file indexed as text is line windows, all `other`.
_LANE_SOURCE = _js(r"\.(?:cs|php|kt|kts|swift|scala|sc)$", re.I)
# A test path: a test, tests, __tests__, spec, specs or test data directory, or a
# test-named file.
_TEST_PATH = _js(
    r"(?:^|/)(?:tests?|__tests__|specs?|test[-_]?data)/"
    r"|(?:^|/)(?:g?test_[^/]+|[^/]+[_-]test|[^/]+\.(?:test|spec)|[^/]*Tests?)\.\w+$"
)
# A document: the index's document suffixes, a change log, release notes or a README by
# its name, and a text file of a documentation directory that is not a build file.
_DOCUMENTS = (
    _js(r"\.(?:md|mdx|markdown|rst|adoc)$", re.I),
    _js(r"(?:^|/)(?:CHANGES|HISTORY|NEWS)(?:\.txt)?$"),
    _js(r"(?:^|/)(?:changelog|release[-_]?notes|readme)(?:\.txt)?$", re.I),
    _js(
        r"(?:^|/)(?:docs?|documentation)/(?:.*/)?"
        r"(?!(?:requirements|constraints)[^/]*$|CMakeLists\.txt$)[^/]+\.txt$",
        re.I,
    ),
)
# Other files a fix is not made in: a Python migration file named by its number, a C or
# C++ file of a library directory under an `external` directory at any depth, and at the
# top of a repository its `extern` and `release` directories, packaging scripts and
# `pyproject.toml`.
_NOT_SOURCE = (
    _js(
        r"(?:^|/)(?:migrations/\d[^/]*\.py|external/[^/]+/.*\.(?:c|cc|cpp|cxx|h|hpp|hxx|ipp|inl))$"
    ),
    _js(r"^(?:(?:extern|release)/|(?:(?:setup|fabfile|noxfile)\.py|pyproject\.toml)$)"),
)
# The index ranks tests, or documents, first for a query that holds one of these words,
# so the ones it ranked are there on purpose
# (integrations/claude-code-plugin/tests/fixtures/search-intent.json).
TEST_WORDS = frozenset(
    {
        "test",
        "tests",
        "testing",
        "pytest",
        "fixture",
        "fixtures",
        "integration",
        "stateless",
        "regression",
        "flaky",
        "harness",
        "suite",
        "ci",
        "workflow",
        "workflows",
        "praktika",
        "runner",
        "pipeline",
    }
)
DOC_WORDS = frozenset(
    {
        "doc",
        "docs",
        "documentation",
        "documented",
        "readme",
        "changelog",
        "release",
        "releases",
        "guide",
        "tutorial",
        "manual",
    }
)
# A query of more lexemes than this is an issue body, and only its opening can ask for
# tests or documentation.
LONG_QUERY_LEXEMES = 48
INTENT_HEAD_LEXEMES = 16
_IDENTIFIER = re.compile(r"[A-Za-z0-9_]+")
_CAMEL = re.compile(r"[A-Z]+(?![a-z])|[A-Z][a-z0-9]*|[a-z0-9]+")
_LETTERS_OR_DIGITS = re.compile(r"[A-Za-z]+|[0-9]+")
_WORD = "A-Za-z0-9_"


def _intent_lexemes(query: str) -> list[str]:
    """The index's lexemes of a query that can say what it asks for: each identifier,
    then its snake_case, camelCase and letter-digit parts when it has several,
    lowercased, two characters or more, in first-seen order; of a long query, the
    opening ones."""
    seen: dict[str, None] = {}
    for ident in _IDENTIFIER.findall(query):
        parts = [
            run
            for piece in ident.split("_")
            for token in _CAMEL.findall(piece)
            for run in _LETTERS_OR_DIGITS.findall(token)
        ]
        for token in (ident, *(parts if len(parts) > 1 else ())):
            if len(token) >= 2:
                seen.setdefault(token.lower())
    found = list(seen)
    return found[:INTENT_HEAD_LEXEMES] if len(found) > LONG_QUERY_LEXEMES else found


def _names_definition(text: str, unit: Mapping[str, Any]) -> bool:
    """Whether `text` names a unit's definition: the last segment of its name, four
    characters or more, is a whole word of the text."""
    name = re.split(r"::|\.", str(unit.get("symbol") or ""))[-1]
    if _units(name) < 4:
        return False
    return bool(re.search(rf"(?<![{_WORD}]){re.escape(name)}(?![{_WORD}])", text))


def _names_file(text: str, path: str) -> bool:
    """Whether `text` names the file at `path`, as the path spells it: by the path or a
    tail of two or more of its segments, by its base name after `./`, or by a bare base
    name that has an extension."""

    def has(before: str, name: str) -> bool:
        return bool(re.search(rf"(?<![{before}]){name}(?![{_WORD}/-]|\.[{_WORD}])", text))

    segments = path.split("/")
    for first in range(len(segments) - 1):
        if has(f"{_WORD}.-", re.escape("/".join(segments[first:]))):
            return True
    base = segments[-1]
    lone = f"{_WORD}./-"
    return has(lone, r"\./" + re.escape(base)) or ("." in base and has(lone, re.escape(base)))


def _is_place(unit: Mapping[str, Any], *, tests: bool, docs: bool, text: str) -> bool:
    """Whether a unit of a search answer passes the place test. A test passes when the
    query asks for tests, whatever it is, or when `text` names its file; a document
    when the query asks for documentation or `text` names it; any other file a fix is
    not made in only when `text` names it. In source held to definitions a place is a
    definition: not a file's preamble and, unless the query asks for tests, not its
    module-level code. In C#, PHP, Kotlin, Swift and Scala source a place is any unit but
    the file's preamble (`_LANE_SOURCE`)."""
    path = str(unit.get("path") or "")
    if not path:
        return False
    named = _names_file(text, path)
    if _TEST_PATH.search(path):
        if tests:
            return True
        if not named:
            return False
    elif not named and (
        (any(p.search(path) for p in _DOCUMENTS) and not docs)
        or any(p.search(path) for p in _NOT_SOURCE)
    ):
        return False
    kind = unit.get("kind")
    if kind in _DEFINITION_KINDS:
        return True
    if _LANE_SOURCE.search(path):
        return kind != "file_header"
    if not _DEFINITION_SOURCE.search(path):
        return True
    return tests and kind == "other"


def _first(unit: Mapping[str, Any]) -> int:
    return int(unit.get("start_line") or 0)


def _last(unit: Mapping[str, Any]) -> int:
    return max(int(unit.get("end_line") or 0), _first(unit))


def _lines(unit: Mapping[str, Any]) -> int:
    return _last(unit) - _first(unit) + 1


def _within(inner: Mapping[str, Any], outer: Mapping[str, Any]) -> bool:
    """Whether the range of `inner` lies inside the range of `outer`, in one file."""
    return (
        inner.get("path") == outer.get("path")
        and _first(outer) <= _first(inner)
        and _last(inner) <= _last(outer)
    )


def _pointer(unit: Mapping[str, Any]) -> str:
    start, end = _first(unit), int(unit.get("end_line") or 0)
    return f"{unit.get('path')}:{start}-{end}" if end > start else f"{unit.get('path')}:{start}"


def _places(
    results: list[Mapping[str, Any]], *, query: str, text: str, cap: int
) -> list[Mapping[str, Any]]:
    """The pointers a search answer sends: the units that pass the place test, at most
    `cap`, and no range inside another. `query` is the text the search was asked with
    (it says whether tests or documentation were asked for) and `text` the whole prompt
    (it says what is named).

    The first-ranked result's file leads: the highest-ranked of the pointers in that file
    is listed first, also when the unit sent for it ranks below another file's. The
    others keep rank order, as all do when that file has no pointer.

    A range and the ranges inside it (a class and its own methods) send one pointer:
    each innermost definition inside the range that `text` names; else the range when
    `text` names it; else what ranks first of the range and the ranges inside it. What
    that chose, when it is over `LONG_RANGE_LINES` and the answer holds a range inside
    it, gives way to the first-ranked of those, and that one in turn."""
    lexemes = _intent_lexemes(query)
    tests = any(word in TEST_WORDS for word in lexemes)
    docs = any(word in DOC_WORDS for word in lexemes)
    seen: set[str] = set()
    ranked: list[Mapping[str, Any]] = []
    for unit in results:
        pointer = _pointer(unit)
        if pointer in seen or not _is_place(unit, tests=tests, docs=docs, text=text):
            continue
        seen.add(pointer)
        ranked.append(unit)

    def inside(unit: Mapping[str, Any]) -> list[Mapping[str, Any]]:
        return [other for other in ranked if other is not unit and _within(other, unit)]

    def by_name(unit: Mapping[str, Any]) -> list[Mapping[str, Any]]:
        inner = inside(unit)
        named = [one for one in inner if _names_definition(text, one)]
        innermost = [
            one
            for one in named
            if not any(other is not one and _within(other, one) for other in named)
        ]
        if innermost:
            return innermost
        if _names_definition(text, unit):
            return [unit]
        return [next(o for o in ranked if o is unit or any(o is one for one in inner))]

    def by_length(unit: Mapping[str, Any]) -> Mapping[str, Any]:
        inner = inside(unit)
        return by_length(inner[0]) if inner and _lines(unit) > LONG_RANGE_LINES else unit

    outermost = [
        unit
        for unit in ranked
        if not any(other is not unit and _within(unit, other) for other in ranked)
    ]
    sent = [by_length(chosen) for unit in outermost for chosen in by_name(unit)]
    # No range inside another: two ranges that overlap without one holding the other can
    # each choose a unit inside both.
    listed = [
        unit
        for unit in ranked
        if any(unit is one for one in sent)
        and not any(other is not unit and _within(unit, other) for other in sent)
    ]
    lead = next((unit for unit in listed if unit.get("path") == results[0].get("path")), None)
    if lead is not None:
        listed = [lead, *(unit for unit in listed if unit is not lead)]
    return listed[:cap]


# ---------------------------------------------------------------- the block


def _line(unit: Mapping[str, Any], prefix: str) -> str:
    """`- <path>:<first line>-<last line> <name> — <signature>`; a long range as its
    first line and its length."""
    length = _lines(unit)
    long = length > LONG_RANGE_LINES
    where = f"{unit.get('path')}:{_first(unit)}" if long else _pointer(unit)
    name = f" {unit['symbol']}" if unit.get("symbol") else ""
    size = f" ({length} lines)" if long else ""
    signature = unit.get("signature")
    cut = f" — {_head(str(signature), SIGNATURE_MAX_CHARS)}" if signature else ""
    return f"- {prefix}{where}{name}{size}{cut}"


def block_for(
    prompt: str,
    request: Mapping[str, Any],
    reply: Mapping[str, Any] | None,
    *,
    checkout_prefix: str = "",
) -> str:
    """The block to put above `prompt` for the answer `reply` to `request`
    (`search_request(prompt)`), or "" to send the prompt as it is. The gate is the
    index's verdict on its own answer, not the caller's optimism: nothing for an
    abstaining answer, an answer it does not label low risk, or one with no place to
    edit. Low risk says the index probably holds code about the prompt; it does not say
    the pointers are the right ones, and the lead line calls them candidates.

    `checkout_prefix` is written before each path: the checkout's directory under the
    agent's working directory (`repo/`). Empty for an agent at the repository root,
    which is what the plugins' hook writes."""
    if not reply or reply.get("abstain") or reply.get("retrieval_risk") != "low":
        return ""
    results = reply.get("results")
    if not isinstance(results, list) or not results:
        return ""
    sent = _places(results, query=str(request["query"]), text=prompt, cap=int(request["top_k"]))
    return "\n".join([LEAD, *(_line(unit, checkout_prefix) for unit in sent)]) if sent else ""
