"""HTTP client call sites as `http_call` contract facets.

A client call names the route it calls as a URL written in the source; the route side
is the `http_route` test facet (`ts_routes.py`, `py_routes.py`). Each call becomes up to
four rows, the spellings `contracts.call_names` gives its method and URL, at the call's
line:

- TypeScript / JavaScript: `fetch(`, `window.fetch(`, `globalThis.fetch(`, `$fetch(`,
  `ofetch(`, `useFetch(`; `axios(` with `{url, method}`; `<recv>.<method>(` on a known
  client (`axios`, `ky`, `got`, `superagent`, `http`, `httpClient`, `this.http`,
  `this.httpClient`, `$http`) or on a name the file assigns from a client factory; the
  upper-case `<recv>.GET(` of openapi-fetch; `api`, `client`, `apiClient` or `request`
  when the file imports that name and starts no server (confidence × 0.9). `app`,
  `router`, `server`, `fastify`, `instance` and `route(s)` are servers, never clients.
- Python: `requests` / `httpx` `.<method>(` and `.request("M", url`, and the same on a
  session or client the file opens (`requests.Session(`, `httpx.Client(`,
  `httpx.AsyncClient(`, `aiohttp.ClientSession(`, `urllib3.PoolManager(`), assigned or
  bound by `with … as`.
- Go: `http.Get|Post|Head(url`, `http.NewRequest(method, url`,
  `http.NewRequestWithContext(ctx, method, url`.
- Java: the calls on a `RestTemplate` or `RestOperations` (`getForObject(url` …
  `optionsForAllow(url`, and `exchange(url, HttpMethod.M` / `execute(url, HttpMethod.M`), a
  `WebClient` or a `RestClient` (`.get().uri(url` …, `.method(HttpMethod.M).uri(url`)
  whose name the file declares with that type: a field, a local or a parameter. Every
  client read carries its base URL elsewhere (a builder's `rootUri` or `baseUrl`), so a
  URL that is only a path is read after an unknown base (`^M /p`). A verb outside
  `contracts.METHODS` (`TRACE`) states no call. The declarative clients are
  `java_clients.py`'s.

A URL is read from its literal parts: a string, a template or f-string (each
placeholder a hole), a concatenation with names (a hole each), `"%s/…" % …`,
`"{}/…".format(…)`, `urljoin(BASE, "/…")` (its second argument), Go's
`fmt.Sprintf("…", …)` and Java's `String.format("…", …)`. A URL with no literal part, and
a Java URL that holds a text block, names nothing.

Each call's arguments are read no further than the next call opener, so an unclosed
call is not scanned to the end of the file from every opener before it.

Pure: regexes over the text.
"""

from __future__ import annotations

import re
from collections.abc import Iterator

from server.code.domain.contracts import HOLE, HTTP_CALL, METHODS, call_names
from server.code.domain.extract.lang_sql_model import Facet
from server.code.domain.extract.package_keys import TS_ASSIGNED, TS_ID, TsImport
from server.code.domain.extract.text_lines import line_at

_MAX_ARGS = 1000  # not a setting: how far a call's arguments are read
_HEURISTIC = 0.9  # a receiver that is a client only by its name and the file's imports

_QUOTES = "'\"`"
_METHOD_KW_RE = re.compile(r"""\bmethod\s*:\s*['"`]([A-Za-z]+)['"`]""")
_URL_KW_RE = re.compile(r"\burl\s*:\s*")
_STR_RE = re.compile(r"""^(['"`])(.*)\1$""", re.S)

_TS_OPENER_RE = re.compile(
    r"(?<![\w$.])(?:(?:window|globalThis)\.)?(fetch|\$fetch|ofetch|useFetch)\s*\("
    r"|(?<![\w$.])(axios)\s*\("
    rf"|(?<![\w$.])((?:this\.)?{TS_ID})\s*\.\s*"
    r"(get|post|put|patch|delete|head|options|request|GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS)"
    r"\s*(?:<[^<>()\n]*>\s*)?\("
)
_TS_CLIENTS = frozenset(
    {
        "axios",
        "ky",
        "got",
        "superagent",
        "http",
        "httpClient",
        "this.http",
        "this.httpClient",
        "$http",
    }
)
_TS_NAMED_CLIENTS = frozenset({"api", "client", "apiClient", "request"})
_TS_SERVERS = frozenset(
    {"app", "router", "routers", "server", "fastify", "instance", "route", "routes"}
)
_TS_FACTORY_RE = re.compile(
    rf"{TS_ASSIGNED}(?:axios\.create|ky\.create|ky\.extend|got\.extend|createClient"
    r"|new\s+HttpClient|wretch)\s*(?:<[^<>()\n]*>\s*)?\("
)
_TS_SERVER_RE = re.compile(
    r"\bexpress\s*\(|\bRouter\s*\(|\bfastify\s*\(|\bnew\s+Hono\s*\(|\bnew\s+Koa\s*\("
)

_PY_SESSION = (
    r"(?:requests\.Session|httpx\.(?:Async)?Client|aiohttp\.ClientSession|urllib3\.PoolManager)"
    r"\s*\((?:[^()]|\([^()]*\))*\)"
)
_PY_SESSION_RE = re.compile(
    rf"(?<![\w.])((?:self\.)?[A-Za-z_]\w*)\s*=\s*(?:await\s+)?{_PY_SESSION}"
    rf"|\bwith\s+(?:await\s+)?{_PY_SESSION}\s+as\s+([A-Za-z_]\w*)"
)
_PY_OPENER_RE = re.compile(
    r"(?<![\w.])((?:self\.)?[A-Za-z_]\w*)\s*\.\s*"
    r"(get|post|put|patch|delete|head|options|request)\s*\("
)
_PY_STR_RE = re.compile(r"""^[rRuUfF]{0,2}(['"])(.*?)\1(?:\.format\(.*\))?$""", re.S)
_PY_URLJOIN_RE = re.compile(r"^(?:[\w.]+\.)?urljoin\s*\(")

_GO_OPENER_RE = re.compile(r"\bhttp\.(Get|Post|Head|NewRequest|NewRequestWithContext)\s*\(")
_GO_METHOD_RE = re.compile(r'^(?:"([A-Za-z]+)"|http\.Method([A-Z][a-z]+))$')
_GO_SPRINTF_RE = re.compile(r"^fmt\.Sprintf\s*\(")
_GO_ARG_INDEX = {"Get": 0, "Post": 0, "Head": 0, "NewRequest": 1, "NewRequestWithContext": 2}

# A receiver the file declares with a client type; `\b` keeps `TestRestTemplate` out
_JAVA_DECL_RE = re.compile(
    r"\b(RestTemplate|RestOperations|WebClient|RestClient)\s+([A-Za-z_]\w*)\s*[;=,)]"
)
_JAVA_TEMPLATE_RE = re.compile(
    r"\b(?:this\s*\.\s*)?([A-Za-z_]\w*)\s*\.\s*(getForObject|getForEntity|postForObject|"
    r"postForEntity|postForLocation|put|delete|patchForObject|headForHeaders|optionsForAllow|"
    r"exchange|execute)\s*\("
)
_JAVA_FLUENT_RE = re.compile(
    r"\b(?:this\s*\.\s*)?([A-Za-z_]\w*)\s*\.\s*(?:(get|post|put|patch|delete|head|options)"
    r"\s*\(\s*\)|method\s*\(\s*HttpMethod\s*\.\s*([A-Z]+)\s*\))\s*\.\s*uri\s*\("
)
_JAVA_HTTP_METHOD_RE = re.compile(r"^HttpMethod\s*\.\s*([A-Z]+)$")
_JAVA_FORMAT_RE = re.compile(r"^String\s*\.\s*format\s*\(")
_JAVA_ABSOLUTE_RE = re.compile(r"^(?:https?:)?//")
_JAVA_TEMPLATES = frozenset({"RestTemplate", "RestOperations"})
# `exchange` and `execute` take their verb from their second argument
_JAVA_TEMPLATE_VERBS = {
    "getForObject": "GET",
    "getForEntity": "GET",
    "postForObject": "POST",
    "postForEntity": "POST",
    "postForLocation": "POST",
    "put": "PUT",
    "delete": "DELETE",
    "patchForObject": "PATCH",
    "headForHeaders": "HEAD",
    "optionsForAllow": "OPTIONS",
}


def _split(text: str, seps: str, start: int = 0, stop: int | None = None) -> tuple[list[str], int]:
    """`text[start:stop]` cut at each separator outside strings and brackets, up to the
    first closing bracket it did not open, and that bracket's offset (-1 when `stop`
    came first)."""
    end = len(text) if stop is None else stop
    pieces: list[str] = []
    depth, quote, last, i = 0, "", start, start
    while i < end:
        ch = text[i]
        if quote:
            if ch == "\\":
                i += 1
            elif ch == quote:
                quote = ""
        elif ch in _QUOTES:
            quote = ch
        elif ch in "([{":
            depth += 1
        elif ch in ")]}":
            if depth == 0:
                pieces.append(text[last:i])
                return pieces, i
            depth -= 1
        elif depth == 0 and ch in seps:
            pieces.append(text[last:i])
            last = i + 1
        i += 1
    pieces.append(text[last:end])
    return pieces, -1


def _calls(rx: re.Pattern[str], text: str) -> Iterator[tuple[re.Match[str], list[str], str]]:
    """Each call `rx` opens, with its arguments and the text inside its parentheses,
    read no further than the next opener; a call whose first argument is cut off there
    is left out."""
    openers = list(rx.finditer(text))
    for k, m in enumerate(openers):
        stop = openers[k + 1].start() if k + 1 < len(openers) else len(text)
        stop = min(stop, m.end() + _MAX_ARGS)
        args, close = _split(text, ",", m.end(), stop)
        if close >= 0 or len(args) > 1:
            yield m, [a.strip() for a in args], text[m.end() : close if close >= 0 else stop]


def _joined(operands: list[str | None]) -> str | None:
    """The URL a concatenation spells, a hole for each part that is not literal; None
    when no part is."""
    if all(o is None for o in operands):
        return None
    return "".join(HOLE if o is None else o for o in operands)


def _literal(operand: str) -> str | None:
    m = _STR_RE.match(operand.strip())
    return m.group(2) if m else None


def _ts_url(expr: str) -> str | None:
    return _joined([_literal(o) for o in _split(expr, "+")[0]])


def _keyword_url(inside: str) -> str | None:
    """The `url:` member of an options object."""
    m = _URL_KW_RE.search(inside)
    return _ts_url(_split(inside, ",", m.end())[0][0]) if m else None


def _keyword_method(inside: str, default: str) -> str:
    m = _METHOD_KW_RE.search(inside)
    return m.group(1) if m else default


def _facets(method: str, url: str | None, line: int, factor: float = 1.0) -> list[Facet]:
    if url is None:
        return []
    return [
        Facet(kind=HTTP_CALL, name=name, ordinal=0, line=line, confidence=round(conf * factor, 3))
        for name, conf in call_names(method, url)
    ]


def _ts_receiver_factor(recv: str, verb: str, created: set[str], named: bool) -> float:
    """1.0 for a client receiver, the heuristic factor for one named like a client, 0.0
    for anything else."""
    if recv in _TS_SERVERS:
        return 0.0
    if verb.isupper() or recv in _TS_CLIENTS or recv in created:
        return 1.0
    return _HEURISTIC if named and recv in _TS_NAMED_CLIENTS else 0.0


def ts_calls(text: str, newlines: list[int], imports: list[TsImport]) -> list[Facet]:
    created = {m.group(1) for m in _TS_FACTORY_RE.finditer(text)}
    imported = {
        name
        for imp in imports
        for name in (imp.default, imp.namespace, *(local for _, local, _ in imp.named))
        if name
    }
    serves = _TS_SERVER_RE.search(text) is not None
    out: list[Facet] = []
    for m, args, inside in _calls(_TS_OPENER_RE, text):
        line = line_at(newlines, m.start())
        first = args[0]
        if m.group(1):  # a fetch
            out += _facets(_keyword_method(inside, "GET"), _ts_url(first), line)
            continue
        if m.group(2):  # axios(url, options) or axios(options)
            url = _keyword_url(inside) if first.startswith("{") else _ts_url(first)
            out += _facets(_keyword_method(inside, "GET"), url, line)
            continue
        recv, verb = m.group(3), m.group(4)
        factor = _ts_receiver_factor(recv, verb, created, recv in imported and not serves)
        if not factor:
            continue
        if verb != "request":
            out += _facets(verb, _ts_url(first), line, factor)
        elif first.startswith("{"):  # request(options)
            out += _facets(_keyword_method(inside, ""), _keyword_url(inside), line, factor)
        elif (word := _literal(first)) is not None and word.upper() in METHODS and len(args) > 1:
            out += _facets(word, _ts_url(args[1]), line, factor)  # request("GET", url)
        else:
            out += _facets(_keyword_method(inside, ""), _ts_url(first), line, factor)
    return out


def _py_operand(operand: str) -> str | None:
    m = _PY_STR_RE.match(operand.strip())
    return m.group(2) if m else None


def _py_url(expr: str) -> str | None:
    expr = expr.strip()
    if join := _PY_URLJOIN_RE.match(expr):
        args = _split(expr, ",", join.end())[0]
        return _py_url(args[1]) if len(args) > 1 else None
    left = _split(expr, "%")[0][0]  # "%s/x" % base: the format string
    return _joined([_py_operand(o) for o in _split(left, "+")[0]])


def py_calls(text: str, newlines: list[int]) -> list[Facet]:
    clients = {"requests", "httpx"}
    clients |= {m.group(1) or m.group(2) for m in _PY_SESSION_RE.finditer(text)}
    out: list[Facet] = []
    for m, args, _inside in _calls(_PY_OPENER_RE, text):
        if m.group(1) not in clients:
            continue
        line, verb = line_at(newlines, m.start()), m.group(2)
        if verb != "request":
            out += _facets(verb, _py_url(args[0]), line)
        elif len(args) > 1:  # .request("M", url)
            out += _facets(_py_operand(args[0]) or "", _py_url(args[1]), line)
    return out


def _go_url(expr: str) -> str | None:
    if sprintf := _GO_SPRINTF_RE.match(expr):
        return _literal(_split(expr, ",", sprintf.end())[0][0])
    return _ts_url(expr)


def go_calls(text: str, newlines: list[int]) -> list[Facet]:
    out: list[Facet] = []
    for m, args, _inside in _calls(_GO_OPENER_RE, text):
        fn = m.group(1)
        at = _GO_ARG_INDEX[fn]
        if len(args) <= at:
            continue
        method = fn
        if at:
            spelled = _GO_METHOD_RE.match(args[at - 1])
            method = (spelled.group(1) or spelled.group(2)) if spelled else ""
        out += _facets(method, _go_url(args[at]), line_at(newlines, m.start()))
    return out


def _after_base(url: str) -> str:
    """A Java client URL as read after its base (`HOLE` first), unless it is absolute or
    already starts with a placeholder: `"/api/x"` and `"api/x"` → `{}/api/x`."""
    if _JAVA_ABSOLUTE_RE.match(url) or url.startswith(("{", "$", "%")):
        return url
    return HOLE + ("" if url.startswith("/") else "/") + url


def _java_url(expr: str) -> str | None:
    expr = expr.strip()
    if '"""' in expr:
        return None  # a text block, whose indentation and line rules are not read
    if fmt := _JAVA_FORMAT_RE.match(expr):
        url = _literal(_split(expr, ",", fmt.end())[0][0])
    else:
        url = _ts_url(expr)
    return None if url is None else _after_base(url)


def _java_facets(verb: str, url: str | None, line: int) -> list[Facet]:
    """`_facets` for a Java call of `verb`, none for a verb outside `METHODS`, which
    `call_names` would read as a call of every method."""
    return _facets(verb, url, line) if verb in METHODS else []


def java_calls(text: str, newlines: list[int]) -> list[Facet]:
    templates: set[str] = set()
    fluent: set[str] = set()
    for m in _JAVA_DECL_RE.finditer(text):
        (templates if m.group(1) in _JAVA_TEMPLATES else fluent).add(m.group(2))
    if not templates and not fluent:
        return []
    out: list[Facet] = []
    for m, args, _inside in _calls(_JAVA_TEMPLATE_RE, text):
        if m.group(1) not in templates:
            continue
        verb = _JAVA_TEMPLATE_VERBS.get(m.group(2))
        if verb is None:  # exchange(url, HttpMethod.M, …) or execute(url, HttpMethod.M, …)
            spelled = _JAVA_HTTP_METHOD_RE.match(args[1]) if len(args) > 1 else None
            if spelled is None:
                continue
            verb = spelled.group(1)
        out += _java_facets(verb, _java_url(args[0]), line_at(newlines, m.start()))
    for m, args, _inside in _calls(_JAVA_FLUENT_RE, text):
        if m.group(1) in fluent:
            verb = (m.group(2) or "").upper() or m.group(3)
            out += _java_facets(verb, _java_url(args[0]), line_at(newlines, m.start()))
    return out
