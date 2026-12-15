# Document extraction

An uploaded original is parsed into one shape, the extraction artifact, by an extractor service: a separate process with
its own dependencies, never the Loom server. The server sends the original's bytes to the service its format is routed
to, reads the artifact back as untrusted input, and cuts structural chunks from its blocks, so a SQL statement, a TOML
key and a Markdown section are all cited by a locator into the source. Loom ships a reference extractor
(`extractor/loom_extractor/`) for Markdown, HTML, plain text, SQL, TOML, CSV, PDF, DOCX, PPTX, XLSX and, with
`pyarrow` installed, Parquet; an operator can run another behind the same
[wire contract](../reference/extractor-contract.md). `knowledge.ingest` extracts an uploaded original this way
([ingestion](#ingestion)), and the document-source sync calls it for the PDFs, `.pptx` and `.docx` files a registered
folder holds ([syncing a source](../features/knowledge.md#syncing-a-source)); `knowledge.add` takes
text the caller extracted.

## The service boundary

| Side              | Holds                                                                                                                                                                                    |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Loom server       | the contract (`server/knowledge/domain/extract/`), the checks on what an extractor returns, format routing, the structural chunker and the client (`server/knowledge/app/extractors.py`) |
| Extractor service | format detection, strict decoding and every parser; no Loom token, no database credential and no bucket access: it gets bytes and returns JSON                                           |

Parsing a file means running a parser over input an uploader controls. Keeping that out of the server's process keeps a
parser defect, a pathological input or a parser's dependencies away from the process that holds ClickHouse credentials,
signing keys and tenant data, and lets an operator swap in their own utility for a format.
`tests/unit/test_package_contracts.py` checks that no server module imports the extractor, sqlglot or pypdf, and that
the knowledge plane imports no parser library.

**Routing.** The server names the format from what the caller says (a declared format, else the file extension, else the
media type, else `text`) without reading the bytes, and sends the original to the service
`LOOM_DOCUMENT_EXTRACTORS_JSON` names for that format, or for its media type when the media type names that format, else
to `LOOM_DOCUMENT_EXTRACTOR_URL`. A format is extracted only when that service's `/v1/capabilities` declares it; the
declaration is read again after a minute. A `.doc`, `.xls` or `.ppt` name is refused before any call. A route key is a
format name or a media type that names one, matched without its parameters and case; any other key is refused when the
settings load. What a deployment advertises is what these declarations say: `knowledge.formats` reports a format as
available when a service a file of it can go to declares it, and as unknown while that service cannot be read (a format
served only by a media type's route is read when the upload carries that media type). It reads the services together
within 5 s; the formats of one it cannot read within 5 s are unknown for up to a minute, until a capabilities read of it
succeeds.

**Fail closed.** A format with no configured service, a service that does not declare it, is unreachable, takes longer
than `LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S` for a whole call, refuses the server's token (`401`, `403`, `407`), answers
`408`, `429`, `format_unavailable`, a `5xx` or anything else that is neither `200` nor `4xx` (a redirect, a `204`)
raises `ExtractorUnavailable`, and the source can be tried again. A source the service refuses raises `ExtractionFailed`
with the contract's code (`format_mismatch`, `encoding`, `too_large`, `timeout`, `resource_limit`, ...), as does a
response that breaks the contract (`invalid_artifact`). There is no in-process fallback: with no extractor configured,
no original is extracted.

**Tokens.** The server sends each service the token `LOOM_DOCUMENT_EXTRACTOR_TOKENS_JSON` holds for its URL, else
`LOOM_DOCUMENT_EXTRACTOR_TOKEN`, so an operator's own service need not hold the token the reference extractor accepts.

**Untrusted output.** The server asks for a response uncompressed (`Accept-Encoding: identity`), treats a compressed one
as the service being unavailable, and reads an artifact up to `LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES`, refusing a
longer one as `resource_limit`. Then `parse_artifact` checks it before anything is chunked, embedded or published: the
schema version, the format asked for, each block's type, a unique id and a parent that is an earlier block, at most
10,000 keys of 1,024 characters and 64 section-path entries of 500 characters per block (so the chunks cut from a long
block share its keys and per-chunk work stays linear), locator spans that are ranges, coverage counts within their
total, strings that are valid Unicode, numbers that are JSON (no `NaN` or `Infinity`; signed 64-bit integers (-2^63 to
2^63-1), other numbers within a double), each table's shape (a unique id, at most 16,384 typed columns named in at most
500 characters, rows as long as its columns of scalars or cell errors, and a sheet and rows that are a locator), and
nesting depth in `attrs` and `options` (16; the reference TOML parser leaves out the `attrs.value` of a value nested
deeper than 8, whose text the block keeps). `complete` is recomputed from the counts, failures and losses, and an
artifact whose flag disagrees is refused. A field the contract does not name is dropped. The server addresses the
artifact by the SHA-256 of its own serialization, not the service's bytes.

**Isolation in the reference extractor.** Every `/v1` call carries `Authorization: Bearer <token>`; the service
refuses to start without a token of at least 16 characters. Each extraction runs in a child process, and on Linux,
before the child reads the source:

| The child                                | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| has no environment                       | started with only `PYTHONPATH`, `PATH` and `LC_ALL`, so the token is not in it                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| cannot read the service or another child | the service and every child are non-dumpable (`PR_SET_DUMPABLE`), so a process of the same user cannot read their environment, memory or open files through `/proc` or ptrace                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| has bounded resources                    | address space (`LOOM_EXTRACTOR_MEMORY_MB`), CPU seconds, a file size of 0 (it can create empty files, not write to one), no core dump                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| starts no process                        | `RLIMIT_NPROC` 0, so nothing a parser starts outlives the extraction; a child still running at a timeout, a disconnect or a cancel is killed with its process group before its slot is freed                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| opens no socket                          | a seccomp filter set after no-new-privileges makes `socket`, `socketpair` and `io_uring_setup` fail with EPERM, and `ptrace`, `process_vm_readv`, `process_vm_writev`, `pidfd_getfd` and System V IPC (`shmget`, `shmat`, `semop`, `msgrcv` and the rest, whose keys and ids name another process's shared memory, which Landlock does not cover) too (x86_64 and aarch64; the service refuses to start on another architecture), so it reaches no address, the Loom server on its network included. A concurrent sibling stays writable through `/proc/<pid>/mem` until it is non-dumpable, so with `LOOM_EXTRACTOR_CONCURRENCY` above 1 a taken-over child could still patch one before it filters itself |
| gains no privilege on exec               | `PR_SET_NO_NEW_PRIVS` in the service and in each child, so no setuid binary or file capability raises one                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| loads only the package                   | runs in `/` with `-P`, so no current or script directory is on `sys.path`; the package and its dependencies are installed read-only to the service's user, as a file of its own on `sys.path` could change what every later child imports                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| shows no request                         | its command line holds only its limits; the file's name and options come on stdin                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

The service kills a child at the wall-clock timeout, when its caller disconnects or when its output passes the artifact
bound, and reads a source only once one of its `LOOM_EXTRACTOR_CONCURRENCY` slots is free, so that bound covers the
originals held in memory too. The slots are one by default: a child is readable by other processes of its user from its
start until it makes itself non-dumpable, so a child a hostile source has taken over could open a concurrent child's
source in that moment. Scale with service replicas, not slots. The kernel does not hold root, or a process with
`CAP_SYS_RESOURCE` or `CAP_SYS_ADMIN`, to the process limit, so the service refuses to start as root or with either
capability permitted. In the image a child is not denied reads of the file system in its process: the container it runs
in holds no file of anyone's. Where a supervisor runs it as a user with files of their own, as
[Loom Lite](loom-lite.md#the-extractor) does,
`LOOM_EXTRACTOR_PRIVATE_DIR` names the directory that holds their data, and each child applies a Landlock ruleset
to itself before it reads the source: it reads only under the directories Python loads it from (the interpreter's and
the environment's prefixes, the standard library, site-packages and the package's own directory, never a directory at or
above the home directory or the private one, or inside the private one), `/usr`, `/lib`, `/lib64`, `/etc`,
`/proc/self`, `/sys/devices/system/cpu`, `/dev/null`, `/dev/zero` and the random devices (not the rest of `/dev`, where
the user's POSIX shared memory and terminals are), writes only to `/dev/null`, and creates, removes or executes
nothing. On Linux 6.12 or later (Landlock ABI 6) the ruleset also scopes signals, so a child signals no process but
itself; on an older kernel a child can still signal (and kill) the user's other processes, the supervisor included.
With that setting the service refuses to start on a kernel without Landlock (Linux 5.13 or later, with it in the
kernel's `lsm=` list), with a private directory at, above or under one of those system directories, which a Landlock
ruleset cannot close, and with one inside a directory a child loads Python from (site-packages, the standard library,
the package's own directory), which the child would then not read, so it could import none of its parsers. On either
system it refuses a private directory that holds a directory a child loads Python from (a Homebrew prefix that holds
its Python, say), as no extraction could then load its parsers. The service refuses to start on an architecture its
socket filter does not cover. A refused start writes why to stderr and exits 78 (`EX_CONFIG`), which a supervisor
reads as a start that would refuse again. The settings are in [`extractor/README.md`](../../extractor/README.md).

macOS has no seccomp, no-new-privileges or non-dumpable flag, and its kernel takes no address-space limit. There each
child applies a Seatbelt profile to itself (`sandbox_init`) before it reads the source, with or without
`LOOM_EXTRACTOR_PRIVATE_DIR`: it refuses any network use, a new process (fork and exec), a Mach service lookup (DNS and
the user directory among them), any file write, another process's POSIX or System V shared memory, opening a device
driver (IOKit), a signal to another process, and another process's arguments and environment (`kern.procargs2`, where
the service's token is). It reads files only under the directories Python loads it from (chosen as on Linux, so not
every `sys.path` entry: an editable install puts its checkout there; unlike Linux, a directory that holds the private
one stays, as the profile denies the private directory last), `/System/Library`, `/usr/lib`, `/usr/share`,
`/private/etc`, the time zone database, `/dev/null`, `/dev/zero` and the random devices, and Homebrew's installed
software under `/opt/homebrew` and `/usr/local` (its `Cellar`, `opt`, `lib` and `share`, where Tesseract is, not its
`var` or `etc`), and none under `LOOM_EXTRACTOR_PRIVATE_DIR`, wherever it is: the user's home directory, temporary
files, the shared user folder, the volumes under `/System/Volumes` and other volumes stay closed to it. The service
applies the profile in a throwaway child at start and refuses to start where it does not apply. The CPU,
file-size and core-dump limits hold as on Linux; the process limit stops a new process but not a thread, which macOS
does not count there. The service reads each child's physical footprint every 10 ms and kills one past
`LOOM_EXTRACTOR_MEMORY_MB`.

## The artifact

| Part       | Holds                                                                                                                                                                                                                                                                                                                                                                                                                |
| ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `blocks`   | the source's structure in order: `heading`, `paragraph`, `list`, `code`, `sql_statement`, `toml_table`, `toml_key`, ...; each with its text, locator, section path and parent                                                                                                                                                                                                                                        |
| `tables`   | the tables a source holds: each a name, typed columns, its rows of values, a header row count and a locator (CSV, XLSX, PDF, Parquet)                                                                                                                                                                                                                                                                                |
| `coverage` | the unit the format is made of (`lines`, `statements`, `keys`, `chars`, `pages`, `paragraphs`, `slides`, `rows`), how many there are, how many extracted, each failed unit with its reason, and each capability lost                                                                                                                                                                                                 |
| `warnings` | facts a reader should see, such as an ambiguous SQL dialect                                                                                                                                                                                                                                                                                                                                                          |
| `options`  | the overrides the parse ran with (`sql_dialect` for SQL only, `encoding` by its codec name)                                                                                                                                                                                                                                                                                                                          |
| `attrs`    | format facts (`dialect`, `dialect_source`, `dialect_candidates`; an HTML page's or a PDF's `title`; a PDF's `pages` and `furniture`, a deck's `slides`, a workbook's `sheets`; `images_unread`, the PDF pages or PPTX slides of text whose pictures, charts, diagrams or embedded objects are not read; `hidden_checked`, whether a DOCX, HTML or PDF parser checked the whole file for [hidden text](#hidden-text)) |

A block's `id` is `b<ordinal>`, stable within its artifact. `keys` are the exact names a reader can look the block up
by: the objects a SQL statement creates, writes and reads, and its columns (for a statement sqlglot cannot parse, every
name its tokens hold), every qualified name also by its last part (`events` for `analytics.events`), unquoted
(`my.table` for ``db.`my.table` ``; a quoted part keeps its dots); a TOML table's or key's full path and its index-free
form.

A locator sets only the fields that apply: `line_start`/`line_end` (1-based) on every text format,
`char_start`/`char_end` (offsets into the decoded text) on Markdown, plain text, SQL and the text blocks of an invalid
TOML file, `key_path` for TOML, `page_start`/`page_end` (1-based) for a PDF's pages and a PPTX deck's slides, and
`sheet` and `row_start`/`row_end` (the header counted) for a workbook's sheets and a CSV file's rows, and a PDF
table's rows with their pages. A DOCX has no
pages of its own (pagination is the renderer's), so its blocks carry no locator and a citation names their section path.
A Markdown heading's span covers its source line or lines, markup included, while its text is the cleaned title, so a
window of a long heading cites the heading's whole span. A chunk cut from several blocks spans their lines, characters,
pages and rows, and keeps a sheet when all of them name one.

The artifact is serialized as sorted, compact JSON with a `schema_version` and addressed by the SHA-256 of those bytes.
A parser or option change produces a new artifact of the same source revision; an artifact is never edited. A reader
refuses a `schema_version` it does not know. `parser_version` names what a parse depends on: sqlglot's version for SQL,
pypdf's for PDF (and Tesseract's when OCR read a page or a slide), and the Python version for HTML, TOML, CSV and XLSX,
whose parsers ship with it (`csv` and its sniffer; `datetime.fromisoformat` for an XLSX date written as text).

## Formats in the reference extractor

How well the PDF, DOCX and PPTX readers keep a document's text, headings, tables and pages, against a layout-model
baseline, is measured in the [document-parsing results](../benchmarks/results.md#document-parsing).

`detect_format` reads the bytes before the file name. A PDF, a DOCX, PPTX or XLSX container (by the parts inside the
zip) and a Parquet file are recognised by content; a name that claims a format the bytes are not is refused
(`format_mismatch`), and a legacy binary Office file is refused (`unsupported_format`), as is a `.doc`, `.xls` or `.ppt`
name unless a format is declared. Text is decoded strictly: UTF-8, UTF-16 or UTF-32 by its byte-order mark, or a
declared encoding, and a UTF-8 byte-order mark is dropped when the text is UTF-8, declared or not, as is the mark of a
declared byte-order codec (`utf-16-le`). An undecodable byte is an `encoding` failure naming its offset, and a NUL byte
in undeclared UTF-8 text (behind a byte-order mark or not) is binary; neither is replaced and indexed.

| Format     | Parser                                                                | Blocks                                                                       |
| ---------- | --------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Markdown   | a block parser after CommonMark's heading, fence and HTML-block rules | headings, paragraphs, lists, fenced code, front matter                       |
| Plain text | a paragraph splitter                                                  | one paragraph per run of non-blank lines (a `#` line is text, not a heading) |
| HTML       | the standard library's parser                                         | headings, paragraphs, list items, tables, quotes, definitions, `pre`         |
| SQL        | `sqlglot`, never executed                                             | one block per statement                                                      |
| TOML       | `tomllib` and a line scanner                                          | one block per table header and per key                                       |
| PDF        | `pypdf`: its text runs' positions and the lines it draws; OCR         | per page: headings, paragraphs, lists, code, tables; furniture left out      |
| DOCX       | the standard library's zip and XML readers                            | headings, paragraphs, lists, tables, footnotes and endnotes                  |
| PPTX       | the standard library's zip and XML readers                            | per slide: its title as a heading, each text shape, tables, speaker notes    |
| CSV        | the standard library's `csv`                                          | one table; its rows as blocks of up to 20 rows                               |
| XLSX       | the standard library's zip and XML readers                            | per sheet: a table, its name as a heading, its rows as blocks of up to 20    |
| Parquet    | `pyarrow`, from the bytes in memory                                   | one table; its rows as blocks of up to 20 rows                               |

**Markdown.** Headings are ATX, setext and one-line `<hN>`. A paragraph over a setext underline (indented up to three
spaces) is one heading; a list item, a quote or a thematic break over `---` is not. A fenced block keeps its body's
lines without the fences; a fence closes on a bare run of its character at least as long, and its language is the info
string's first word, the rest kept as `info` (an empty block keeps it too). Inside a paragraph only a bullet or an item
numbered 1 starts a list, so a wrapped line that begins `2019.` stays prose. A thematic break (`***`, `- - -`) is
markup: it ends the paragraph or list above it and is no block's text. An HTML block is one paragraph block, as written,
and never a heading's title (CommonMark's start conditions): one opened by a comment, `<?`, `<![CDATA[`, `<!`
(`<!DOCTYPE html>`) or a raw-text tag (`<pre>`, `<script>`, `<style>`, `<textarea>`) ends on the line holding its end
marker (`-->`, `</pre>`), so the line after it can be a setext title; one opened by a block-level tag (`<p
align="center">`, `<div>`) or a line of only tags (`</div>`) ends at a blank line. Each but the tag-only line ends a
paragraph above it, and a tag-only line inside a paragraph is its text. An empty ATX heading (`# #`) is markup that ends
the paragraph above it, while one whose title cleans to nothing (`# <img src="logo.svg">`) stays a paragraph. Leading
YAML front matter (`key:` lines between `---` markers, a `#` at a line's start followed by a blank being a heading, not
a comment) is one block. Blocks carry line and char spans, and coverage counts non-blank lines, every one of which lands
in a block or is a fence or front-matter delimiter, a thematic break or an empty ATX heading (counted from the blocks'
spans, a guard against a parser change that drops a line).

These rules are the extractor's own (`extractor/loom_extractor/markdown.py`). The `knowledge.add` heading splitter,
which sections text a caller extracted, keeps its own rules and can section the same document differently.

A heading's title carries at most its first 500 characters into the section paths under it, a cut marked as the
contract bounds below say; the heading block keeps all of it and is windowed like any block longer than a chunk.

**HTML.** `blockquote`, `dd` and `dt` are paragraphs, and a `<p>` that opens a list item, and the `<p>`s after it, are
the item's text. A block whose end tag is left out closes at the next block, its container's end or the document's end
(a container inside a block leaves it open; `br`, `hr` and a container's start separate words), and an unclosed `head`
closes at the first body element or text. A block's line span runs from its first text line to its last. `script`,
`style`, `template`, `noscript`, `svg`, `title` and `head` are dropped from the blocks (the `<title>` text is the
artifact's `attrs.title`); coverage counts the visible characters outside them and how many the blocks hold (the pipes
joining a table's cells aside), a guard of the same kind. Neither counts what a block loses within itself, such as
stripped inline tags. A hidden element left open hides the rest of the document; the text inside it is counted as not
read, with a failure naming the open elements.

**HTML tables.** A `<table>` is one block, a row per line with its cells joined by a pipe and `attrs.table` its `rows`
and `columns`, as a DOCX table is, but for its rows with no text, which are dropped. A cell after a row's end starts the
next row, and a row group's start or end (`thead`, `tbody`, `tfoot`) ends the open row. Its captions, with any heading
or list inside them, and its text in no cell (between rows) are paragraphs before it, in their order, as a browser shows
them apart; a table inside a caption, like a heading or list there, is read as the caption's text.

Cells are placed in columns as HTML places them: a span (`colspan`, `rowspan`) is read as HTML reads a non-negative
integer, and a cell a `rowspan` carries down holds its columns in the rows below, as an empty cell there, until its row
group ends. A column that only empty cells and cells spanning several columns fill is a spacer and is dropped, unless a
cell with text is carried down into it. Placing counts each row's cells and the cells carried down into it; a table past
a million of those keeps every cell. A table left with one column holds no grid: its rows are one paragraph without
`attrs.table`, as a page wrapped in a table (an email) is.

A table whose cell holds a heading, a list, a `pre`, a table or a second paragraph lays out a page instead (an email, a
page set in a table's cells): its cells, captions and text in no cell are read as the blocks they hold, in order, and a
table inside one is a table. A heading, list, list item, definition, `pre` or table in no cell ends the table, its
`</table>` left out or not, and rows after it are read as paragraphs, so a table left open does not hold the rest of the
page. The end of an element the table is inside is no end of it, as HTML holds a table as a scope of its own: what
follows in no cell is shown before the table, as a browser shows it, and a caption left open holds it. Each paragraph or
container's text in no cell is its own.

**SQL statements.** A statement is split on the dialect's tokens, so a `;` in a string or comment does not end it. A
client's own command lines (`GO`, a lone `/`, `DELIMITER ;;`, backslash commands) are not SQL: a script that holds
them is split on its `;` tokens all the same, and a statement a command line joins is an `UNKNOWN` block that coverage
records as failed. A body the client sends whole (a procedure's `BEGIN … END`) is cut at its inner `;`: the head keeps
the `CREATE` and its name, each statement of the body is a block of its own with its own reads and writes, and the
closing fragment (`END`) is `UNKNOWN`; a T-SQL body with no `BEGIN … END` can read as complete. Splitting by a client's
own rules is not done; declare the dialect, and expect such scripts to report `sql_structure` lost. Its block holds its
kind (`CREATE MATERIALIZED VIEW` apart from `CREATE VIEW`), the object created, the objects written (a view's `TO`
table, the table an index is built on, what a `DROP` or `TRUNCATE` removes, a `MERGE` target), the tables read (a CTE is
not one), its columns and its comments (one after a `;` on its line belongs to that statement). Coverage counts
statements, not comment-only blocks, and names a failed one by its block id.

**SQL dialects.** A declared dialect is used as given, by its name alone; an unknown one, or one with sqlglot settings
after a comma, is `invalid_option`. Otherwise every candidate dialect reads a window of the script: the whole script
when it is at most 50,000 characters, else a prefix up to its 50th `;` within the first 50,000 characters, and a shorter
prefix when its tokenizer refuses one (a cut can land inside a quoted body). A dialect that tokenizes a longer window
ranks first, so a dialect that refuses the script cannot win on a shorter cut of it; then the larger share of its first
50 statements' text turned into syntax trees wins (a share, so a dialect that splits a quoted body into many small
statements does not win), the first of a tie by a fixed order (ClickHouse first). A tie between dialects that parse
anything is reported as `sql_dialect_ambiguous` with the tied candidates, and the script is split with the first of them
whose tokenizer reads it whole; when none of the dialects that read the most of the script parses anything, the first of
them is used with `dialect_source = "default"` and no candidates. Detection reads at most 50,000 characters per window
and at most about seven windows per dialect, so a script whose first statement is longer, or whose first quoted body
outruns every cut, may be detected wrongly: declare its dialect. A statement the chosen dialect cannot turn into a
syntax tree stays a searchable block of kind `UNKNOWN`, is listed in `coverage.failed` and sets `coverage.lost =
["sql_structure"]`; a script the tokenizer cannot split is one such block.

**TOML.** `tomllib` decides validity, types and values; the scanner beside it finds lines, comments and the original
value text, including values that span lines (multi-line strings, arrays, inline tables). A key block's text is `<full
path> = <value text>` with its comments, written so it reads on its own; its line span points into the source. The
comments above a table or key go into its text and its line span; a run of comments no table or key follows is a
paragraph of its own, and a comment inside a multi-line array stays in that key's text. An invalid file, one with an
integer outside signed 64 bits among them, is kept as paragraph blocks with `coverage.lost = ["toml_types"]` and the
reason, which names the line or the key path where it can. A key's `attrs.value` is the JSON value, except that a date
or time is its ISO text and an infinite or NaN float its text (`inf`, `nan`), whatever its `value_type`.

**PDF.** A page is read as it is laid out, from the position pypdf reports for each run of text it shows and the lines
it draws (`extractor/loom_extractor/pdflayout.py`). A run's width comes from its font's widths (`/Widths`, or a CID
font's `/W` through its ToUnicode map, or the standard fonts' metrics), without the text state's character spacing,
word spacing or horizontal scaling; a piece of one text operator (cut where its font changes, such as a ligature from
another font) goes on from the end of the piece before it. Runs on one baseline are a line, cut into segments at a gap
wider than the font size; two runs the geometry sets together are parted when the word they would make is not in the
page's text layer and both of its parts are; a run drawn twice in place (a faked bold, a shadow) is read once. A page
is turned so that the direction most of its text runs in reads left to right, so a page shown sideways (`/Rotate`, or
content drawn turned) is read like any other; text in another direction is kept as its own lines, a paragraph each,
after the page's own (`attrs.orientation`). Then, in order:

- a gutter in the middle of the page that at most a twentieth of the lines cross, with text that fills its column on
  either side, splits the page into two columns, read left then right between the full-width lines;
- a grid of horizontal and vertical lines that meet (stroked lines or thin filled boxes, form XObjects included) is a
  ruled table, its cells the text inside each box, empty rows and columns dropped; one box around text is no table;
- a run of lines cut into segments that sit in two or more bands of the page is a borderless table: a line with text in
  the first band opens a row, one without adds to the cells of the row above (a wrapped cell); a list marker set apart
  from its item's text (`•`, `1.`, a symbol font's bullet) is no column;
- page furniture, a line no table holds as a row, in the top or bottom tenth of a page, that holds a letter and whose
  text, digits aside, recurs there on at least two pages and two fifths of them, or a page number alone, is left out of
  the blocks (a candidate at either end of a borderless table, unless it is a page number alone, is one of its rows only
  when it fills every column, as the table's own header repeated at the top of each page does, or, within half again the
  table's row spacing of it, opens a row or, at the top, fills every column but the first, a header over a column of row
  names; so a running header above, a page number below, and a repeated header with a cell across two columns are not);
  the artifact names each kind (one entry for a footer whose page number changes) with its first text and the number of
  pages it is on (`attrs.furniture`, the first 200 kinds) and warns that it did;
- the rest are paragraphs (lines of one style, split where the gap passes the document's most common line spacing for
  that size by more than 30%), list items (a marker first) and code (a monospaced font, its indentation kept), and
  headings: a paragraph of up to three lines and twenty words (a numbered one that reads as a list item, one line), set
  at least 12% larger than the body text (the size most characters are in) or bold at 95% of that size or more, and not
  ending as a sentence does unless numbered. Larger sizes rank higher; within one style, numbering (`2.1`) gives the
  level.

When the PDF has an outline (bookmarks), its entries are the headings instead: each, in outline order, takes the first
line after the previous heading's that holds its title (or a paragraph whose text is its title), its paragraph split
around it, or stands right after that heading when no line does; a heading set larger than every outlined one (a title
the outline leaves out) stays above them, and the outline's levels sit under it on every page. A table whose rows go on
at the top of the next page in the same columns is one table, over as many pages as it goes on, the next page's repeat
of its header row dropped.

A table is what a tabular source's is (**Tables** below): a typed table in `tables`, its first row the header, its
locator its pages and rows (the header is row 1), and its rows as blocks of `column: value` lines cited by the pages and
rows they hold, so a hit cites its rows and a dataset holds its values. A cell is typed as a CSV field is only when its
value reads back as the page shows it, so `1.50` and a version `1.10` stay text. A page is read as its text layer (its
text split at blank lines, the outline's headings at the lines that hold their titles) when its laid-out reading holds
less than 99.8% of the letters and digits its text layer does (counted apart from spacing and case), when it holds more
than 5,000 lines, or when its layout cannot be read, with a warning naming it and why, so a layout the reader gets wrong
never drops text. A page with no text that draws an image (an image object, or one in a form) is read with OCR (below)
where the extractor has it, and is otherwise a failed unit: its text needs OCR, so a PDF with such a page is not
complete and is published only with `allow_partial`; an image drawn inline, in a page's content or a form's, is not
read, and such a page is a failed unit that says so (a page with text whose inline picture covers a fifth of it, its own
text not filling it, is partial, as is a page with no text whose inline image sits beside pictures OCR reads; an inline
image under a point wide is none). A page with text whose drawing or layout cannot be read, or that names an image
object the file does not hold or draws a form nested inside four others (deeper than the reader walks), is partial when
it may draw a picture, and a page with no text in that state is a failed unit, never the file. An image a page holds in
its resources and never draws is none. A page with text that draws a picture covering a fifth of the page or more (a
screenshot, a whiteboard photo) has its picture read with OCR, each of its lines a paragraph block of its own after the
page's text (`attrs.ocr`), never a table or a heading, or, without OCR, is not complete: the page is read, and a failed
unit says the picture's text needs OCR. A picture the page's own text already fills a tenth of (a scan's text layer,
drawn over its image) is not read again. A page with text that draws a smaller picture, which OCR leaves (one under a
point wide or high is none, nor one the page's own text fills), is read for its text and named in `attrs.images_unread`
(its number) and one warning for the file: text drawn only inside such an image is not extracted; a page partial for its
pictures is named by its reason instead, which names what stopped it, not every picture it holds. A page pypdf cannot
read is a failed unit, not the file; a failed page's outline headings still open their sections. A character a font's
map gives no Unicode character (a lone surrogate) is read as U+FFFD, with a warning naming its page. A PDF that opens
only with a password is `unsupported_format`.

**OCR.** The extractor image installs Tesseract's and Leptonica's libraries and Tesseract's English model (on a host,
Debian's `libtesseract5` and `tesseract-ocr-eng`, or Homebrew's `tesseract` on a Mac, from either Homebrew prefix)
(`LOOM_EXTRACTOR_OCR_LANGUAGES` names others the image holds; the service refuses to start when one is missing, and says
once when the libraries are not installed); the extraction child loads them in its own process through ctypes
(`extractor/loom_extractor/ocr.py`), as it may start no program, with OpenMP held to one thread, and on the first
picture it reads. A build with `OCR=off`, or `LOOM_EXTRACTOR_OCR=off`, reads no image, and the rules above say what is
then not complete. A PDF image is read as the file it holds (JPEG, JPEG 2000, CCITT fax, which pypdf wraps as a TIFF) or
its raw samples (gray, RGB, CMYK by its black, or an index of gray or RGB, 1 or 8 bits) as a PNM; JBIG2, which only a
separate program decodes, is not read, and says so. An image is at most 40 M pixels, decoded or scaled, its size read
from its own header before it is decoded (a GIF's by walking its blocks for its screen and every frame, as each is
decoded at its own size), and a PDF image shown under a point wide (a spacer, a tracking pixel) is not read, as it holds
no text; one shown at under 200 pixels an inch is scaled to about 300 first. The image is read in gray, and Tesseract
sets its own threshold; one mostly dark (light text on a dark screen) is read turned light. Before the words are read,
the strokes longer than half an inch across or a third of an inch down (a ruled table's grid; at most 300 pixels across
and 210 down, as at 600 pixels an inch, so a letter taller than that, about 36 points at 300 pixels an inch or 18 at
1,200, loses its stem with them, and a dark region thicker than a tenth of an inch, such as a heading's background, is
no stroke, nor is a stroke beside it within as much (a rule touching a dark header row) or the gaps between the light
letters it holds) are painted out of the image (the sizes those of 600 pixels an inch at most, so a finely shown
screenshot is read at its own size and its clean-up stays cheap), and are the page's rules for its ruled tables, as
Tesseract reads a ruled table's cells as a picture; a word beside such a rule loses a stroke left on its edge (`[Owner`,
`rota-8|`), a word of vertical bars alone is dropped (a grid line too light to be found), and other words are read as
they are (`timeout = 30`, `__init__`). Each word lands on the page where the image is drawn, at the point size Tesseract
reads from its line's x-height, which it gives at the 300 pixels an inch it reads at and which is turned to the size the
image is shown at (headings come from it, at a step of 8% rather than 12%, as OCR reads whole points, and sizes under 6
points, which OCR's sizes in a finely shown image turn to, are compared at a tenth of a point rather than a half), so
the layout reading above makes paragraphs, headings and tables of a scanned page, and its blocks are marked `attrs.ocr`.
A file reads at most `LOOM_EXTRACTOR_OCR_MAX_IMAGES` images (30), each image once however many times pages or slides
show it, at most 50 on one page among the pictures it reads with OCR, and an image's recognition at most 20 seconds; a
page whose image is past any of these, or whose drawing is too large to collect every picture from, or that OCR cannot
read, is partial (or, with no text of its own, a failed unit) naming why. The artifact lists the pages read with OCR
(`attrs.ocr_pages`; a deck's `attrs.ocr_slides`), and `parser_version` names Tesseract's version when it read one. The
OCR engine adds about 44 MB to the image (12.5 MB compressed). OCR reads what an image shows as text, not a chart's or a
diagram's structure.

**DOCX and PPTX.** Both are zips of XML parts, read with the standard library: no third-party XML or image library runs
on a hostile file. A part must be stored or deflated (the methods OOXML writes) and declare at most 256 MiB
uncompressed, and a package's parts at most 512 MiB in all; a part is inflated only up to what it declares, so a zip
bomb stops there. A part that declares a DOCTYPE (in any encoding) is refused, so no entity is expanded. A part that
cannot be read (damaged, over the bound, not XML, in an encoding the XML parser does not read) fails the unit it belongs
to: a slide, a slide's notes, the styles, the footnotes; the document part itself fails the file as `corrupt`. A DOCX
heading is a paragraph of a `Heading N` or `Title` style, or one with an outline level of its own or along its style's
`basedOn` chain, the nearest one set deciding (level 9, body text, is no heading whatever the style); once a `Title`
paragraph is read as a heading, it is depth 1 (whatever outline level it carries) and every other heading after it one
level under its own (`Heading 1` at depth 2), so the sections sit under the title, and a later title is depth 1 again; a
numbered paragraph or a `List` style is a list item, and a run of them is one list block. Inserted text is read, and a
tracked deletion (its runs, rows and cells) and moved text at its old place are not; a content control's or a custom XML
element's text is read in place, in the body, a table's rows and its cells, and an alternate-content choice once.
Headers, footers and comments are not the body and are not read; footnotes and endnotes follow the body (`attrs.note`).
An embedded document (`altChunk`) is a failed unit, as is a document of pictures, charts, diagrams or embedded objects
and no text. A document of text warns when it holds what a drawing shows and the reader does not read, in its body, its
tables or its notes: an image (in a picture, a group or a shape's fill, a VML shape's picture fill, or an alternate
content's fallback, where a drawing it does not know, such as a 3D model, keeps its picture; drawn text there is the
choice's, read), drawn text (WordArt, a locked canvas's), a chart, a diagram or an embedded object; a page background is
not read, nor named. A tracked deletion is left out, and a text box (its text is read), a line or a plain shape does not
warn. A PPTX deck is read in its slide order (the presentation's slide list, not the parts' names): a slide's title is a
heading its other blocks sit under, each text shape (grouped ones in place, and a shape in alternate content through its
first choice) is a block, and the speaker notes are a block marked `attrs.notes`; a hidden slide (`show` false) is read
and marked `attrs.hidden`. A picture that covers a fifth of its slide or more is read with OCR into a paragraph block
marked `attrs.ocr` after the slide's shapes (an image several slides show is read once, and pictures inflate within a
bound of their own, apart from the package's parts), and without OCR, or for a picture linked rather than held in the
file, the slide is a failed unit that says why. A picture's size is its own, scaled by each group it sits in, or else
its placeholder's in the slide's layout (by index, then by type) and then its master; one stated nowhere is taken as the
slide's, and a deck that names no slide size has the default 10 by 7.5 inches. A slide whose pictures, charts, diagrams
or embedded objects carry all it shows, with no text, is a failed unit, unless OCR read its pictures; one whose only
text is what OCR read is a failed unit too when it holds a chart, diagram or embedded object. So is a slide id whose
relationship names no slide part, a slide nested deeper than the reader walks, and a slide whose relationships cannot be
read, or whose picture takes its size from a placeholder of a layout or master that cannot be read (its text is still
read). A slide of text with a picture OCR does not read (one under a fifth of the slide, a picture-filled shape, group
or table cell, a picture as the slide's own background, or the fallback picture of a drawing the reader does not know,
such as ink, or of an equation, whose math it does not read; a background its layout, master or theme gives is not
read), a chart, a diagram or an embedded object is read for its text and named in `attrs.images_unread` (its number) and
one warning for the file, unless the slide failed for what it shows: its failure names what stopped it, not all it
holds. A table, in either format, is one block, a row per line with its cells joined by a pipe, and `attrs.table` its
`rows` and `columns`.

**Tables (CSV, XLSX, Parquet).** A tabular source is `tables` in the artifact: each a header (the first row with a
value, or two in XLSX, below; a Parquet file's schema), its columns typed by every value they hold (`string`, `number`,
`bool`, `date`, `datetime`, `time`, `duration`, or `mixed`; empty cells and errors do not count; a column of dates and
date-times is `datetime`), and its rows of values. The same rows are blocks, twenty to a block and at most 1,000
characters (a longer row is a block alone, under a chunk's default 1,500 characters, so a chunk cites the rows it
holds), each row a line of `column: value` pairs, cited by sheet and rows, so the lexical and vector legs search them
like any passage; a header with no row of text under it (no rows, or a Parquet file whose every value was left out) is a
block of its own when it names a column, and a block starts and ends at a row with text. A column's name is at most 500
characters of its header cells (one cut shorter is a failed unit, `<table> header`). A float's row text is what a sheet
shows, to 15 significant digits (`0.1+0.2` reads `0.3`), and the table keeps its exact value. In CSV and XLSX a number
that is no JSON number (an integer past signed 64 bits, an infinity, a NaN) is read as a float or as text, and a value
no other rule reads (a style index of 5,000 digits, a date rounded past year 9999) reads as a number or as text, never
failing the file; Parquet reads each by its column's type (below).

**CSV.** For a `.tsv` name the delimiter is a tab, with no quoting. Otherwise it is a comma, semicolon, tab or pipe (a
tab-separated file sent with no such name is sniffed, so it reads quotes as CSV does), guessed from quoted fields in the
whole lines of the file's first 4 KiB, or else from delimiter counts over the whole lines of its first 64 KiB (each
sample is cut mid-line only when its first line runs past it); a field is quoted with `"`, its quotes doubled, whatever
the sniffer guesses, and a value is text unless it is written as a plain number, an ISO date or an ISO date and time
(its zone kept). A row holds only its non-empty fields. A field over a megabyte, a record over 8 MiB, or quoting the
reader cannot close, fails the rows from there on.

**XLSX.** The workbook, its styles, its shared strings and its worksheets are read as they inflate, never held as a
tree; the workbook's relationships are read whole, from a part of at most 4 MiB (past it, or not XML, the file is
refused as `corrupt`: no sheet can be found without them), and name the shared strings and styles. A cell naming a
shared string the workbook does not hold reads empty, and the artifact loses `shared_strings`. A sheet's name is at most
500 characters (one cut shorter is a failed unit, `sheet names`). Worksheets are read in the workbook's order (a chart
or dialog sheet holds no cells; a macro sheet, or a sheet of any other kind, is not read and fails alone), each a table;
a Strict Open XML workbook is refused as `unsupported_format`; a sheet whose relationship names no part fails alone. A
cell is read as the workbook holds it: a shared or inline string without its phonetic reading (one of only whitespace is
empty, as a CSV field is), a number, a bool, an error as `{"error": "#DIV/0!"}`, or a date when its number format is one
(built-in formats 14-17 and 22, East Asian Excel's 27-31, 36 and 50-58, or a custom code of at most 255 characters,
Excel's own bound, with a date letter), from the 1900 system with Excel's 1900-02-29 read as text, or the 1904 one, to
the nearest second. A time-of-day format reads as a `time`, and an elapsed-time format such as `[h]:mm` as a `duration`.
A formula reads as its cached value; one with none reads empty, and the artifact loses `formula_values`. A value over a
megabyte, inline or shared, and one past column 16,384, is left out and counted, as is a cell written twice at one
position (its earlier value lost). A merged range's first value fills each of its cells, so a header merged over columns
names each; a header over two rows, a range merged across columns of the first grouping the text cells of the second
under it (`2025` over `H1` and `H2`), names each column from both (`2025 / H1`; one with nothing above takes the second
row's name), and `header_rows` is 2; the second header row counts against the rows a table holds. Any other cell in that
second row, text or not, that is not merged down from the first makes it data. A range the cell budget left unspread
groups nothing; numbers or dates under a range (`2024 | 2025` written as numbers) read as data too. A title merged over
the whole first row meets the rule too, and heads every name (`Sales 2025 / Region`). So does a first row of data that
is all text under merges covering every column it fills (`Name` over `Alice | Smith`): nothing tells it from names under
the groups, so it is read as the second header row, and the columns keep those names until the sheet is changed. A
merged range fills no row past the last one held, and a merge that would add rows past those a table holds stops there
and is a failed unit. A row or cell that names no position takes the one after the one before it. A hidden sheet is read,
its heading, its rows' blocks and its table marked `attrs.hidden`, and a damaged sheet, or one whose root is no worksheet
(another namespace), fails alone;
shared strings or styles that cannot be read to their end keep what was read, and the artifact loses `shared_strings` or
`number_formats`.

**Parquet.** pyarrow reads the file from the bytes in memory, with no file system, no threads and its system memory
pool: its columns from the schema (the first 16,384, kept by position since a name may repeat; the rest are a failed
unit, `<name> columns`) and its rows a row group at a time, in batches of at most 1,024 rows and no more values than the
cell budget holds, counted by leaf columns (a struct's fields each one). The names are no row of the file, so the table
has no header row (`header_rows` 0) and its rows count from 1. How a column is read is decided once from its type, so
every batch of it reads alike. An integer is a number, as is a decimal and an integer past signed 64 bits (a `uint64`),
each written as its exact digits, since a JSON number reads back as a double (the artifact and its passages keep every
digit; a dataset's first 24 number or duration columns hold nine decimal places, so a `decimal(38,18)` rounds there, the
rest a double, [Datasets](#datasets)); a float is a number, a top-level `float32` or `float16` column's value its
shortest decimal in its own type, a NaN no value (a float column's mark of a missing number), as a null is; a bool, a
date, a timestamp (its zone kept, none when the column has none), a time of day and a duration read as the other readers
write them, a nanosecond unit to the microsecond (inside a list, struct or map too, not a list view, which Arrow casts
to no other element type); text is text, a UUID its text, and a list, struct or map is its JSON (bytes in it as base64);
another extension type reads as what it stores, a `bool8` as a bool. Bytes are no text, and they, an infinity (so a
float column stays a number), a value over 1,048,576 characters and a value Python cannot hold (a date past year 9999)
are left out and counted (`<name> values`, each cause named, over the rows read); a batch with a value Python cannot
hold is split in halves until each part converts, so only that one is, and past 16 of them in a column (across the file)
the rest of the column is left out unread, counted as such. A row of nulls, NaNs or blank text is no row; a file whose
schema has no column has only blank rows, counted from its metadata, and a row group of no rows is passed over; a row
count a footer declares below zero is none, and a footer whose row groups declare 2^63 rows or more is refused
`corrupt`. Pages decode one at a time, so a row group's size does not decide what is held; the rows past the table
budget are not read: those past the batch it ran out in, and past four million values or 256 MiB decoded or 100,000 row
groups read, charged before a batch is read into Python (at least a value a row, every element of a list, struct or map
down to its leaves, a dictionary entry once for each value that names it and a view's value once for each view (those
two in a column read into Python: a bytes column is never copied), so a file of blank rows, of long lists or of long
values is bounded too; the rows from there are their own failed unit, `past what one file decodes`), are counted from
the metadata, never decoded; a row group whose pages do not decode, or hold more or fewer rows than its footer declares
(rows are numbered and counted by the footer), fails the rows from there (`<name> rows N-`). The child's limits bound
one decode (one past the time limit refuses the file, `timeout`, and one that crashes the child `resource_limit`), and
its environment holds the native libraries to one thread and the system allocator, which the address-space limit allows.
A build without pyarrow does not declare Parquet.

**Bounds.** One budget bounds all of an artifact's tables, in three parts: what a source holds, the bytes its tables
write, and the text they index. A source holds at most 1,000,000 non-empty cells in all, merged cells included, their
text within 256 MiB counted at four bytes a character, and 100,000 rows a table; a merge too large for the cells left is
skipped and leaves them to the rest, and a workbook reads at most 1,000,000 merged ranges, a bound on the time they take
(past it, each is counted as not spread, unread). Laying the rows out spends at most 40 MiB, counted as the artifact's
JSON spells it: each row's values, nulls included, its block line with the column names, escapes included, each block's
own fields and sheet name, and the failed units; and the text the table blocks hold is at most 12 M characters, each
block charged 760 more, since a block indexes to at most one chunk (blocks under one heading pack into fewer) and one
longer than a chunk to one per stride, so an artifact's tables index to at most 15,800 chunks, under the 20,000 a source
publishes by default; a sheet whose table does not fit leaves no heading behind. These budgets assume the defaults: a
deployment that raises the extractor's 64 MiB input bound (a CSV is read in time proportional to its size, 34 s for 64
MiB of blank lines, against the child's 120 s) may see a large CSV run out of CPU time, and one that lowers the
extractor's answer bound below about 41 MiB, or the server's chunk size, chunk stride (below 760 characters) or chunk
cap, refuses a large table (`resource_limit`, `too_large`) rather than cutting it. The rows past any of them are a
failed unit, counted, their cells only checked for a value, and never laid out; a header past the bytes fails its table,
and once the budget is spent (its cells, bytes or text) the sheets after it are one failed unit, never read; what is
left of the cells still spreads the merges of the sheet the cut is in, so a merged header names its columns. A
workbook's parts inflate to at most 512 MiB in all, as a DOCX's do (a streamed part is read up to that total whatever
size it declares, and cut there, the rows read before standing; a tag of more than 16 MiB, its attributes included,
nesting past 64 deep, or more than 4,096 distinct element and attribute names, or one over 1,024 characters, cuts its
part alone the same way), and hold at most 25 M elements in all, which bounds the time it is read for; the sheet the
bound runs out in keeps the rows read before it. A workbook is read for its first 10,000 sheets (the rest one failed
unit) and 65,536 styles and number formats (past them, the artifact loses `number_formats`), and its shared strings hold
at most 256 MiB, each counted at four bytes a character and the object it takes (`lost: shared_strings` past it). A
sheet of 100,000 by 20 numbers (62 MB inflated, 4 MB zipped) extracts in about 9 seconds under the child's limits.

**Contract bounds.** Before it answers, the reference extractor fits every block to the contract's bounds: a key over
1,024 characters is left out and the first 10,000 kept, and the section path keeps its first 64 entries, each cut to 500
characters. A block it cut is marked (`attrs.keys_truncated`, `attrs.section_truncated`) and the artifact's
`coverage.lost` names what it lost (`exact_keys`, `section_path`); the block's text and locator still hold all of it.

## Hidden text

An original can hold text its reader never sees: a Word run set vanished, an element styled `display:none`, PDF text
drawn invisibly. Its extracted text holds that text like any other, so the reference extractor marks it where the format
says it is hidden, and declares that it does (`hidden_text: true` in its capabilities). Hidden text is lifted out of the
block that holds it into a `paragraph` block of its own right after that block, one for each run of one reason, marked
`attrs.hidden_text` with its `reason` and its `place` (where a person finds it in the original). The block it came from
keeps the text the file shows (`A B`, not `A H B`). A heading whose text is all hidden is no heading: its text is a hidden
paragraph and opens no section, so hidden text never reaches a section path. The artifact's `attrs.hidden_checked` says
whether the parser checked the whole file, with a warning naming what it could not check. The rules read the bytes
alone, with fixed thresholds that no setting changes, so the same bytes give the same marks.

| Format | Hidden text                                                                                                                                                                                                                                                                                                                            | Place                                                                                 | Not checked when                                              |
| ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| DOCX   | a run set vanished (`vanish`), special-vanished (`spec_vanish`) or web-hidden (`web_hidden`); one of 2 points or less (`tiny_font`); one whose colour is under 1.2:1 against its background (`low_contrast`)                                                                                                                           | `paragraph N` (the body's paragraphs with text), `table N`, `footnote N`, `endnote N` | its styles part cannot be read                                |
| HTML   | an element with a `hidden` attribute (`hidden_attribute`), or an inline style of `display:none` (`display_none`), `visibility:hidden` (`visibility_hidden`), a zero `font-size` (`font_size_zero`), a zero `opacity` (`opacity_zero`), or a text colour under 1.2:1 against its background or transparent (`color_matches_background`) | `line N`                                                                              | its elements nest past 1,024 or as the reader does not follow |
| PDF    | text drawn in render mode 3, which neither fills nor strokes (`render_mode_invisible`), unless it lies over a scan                                                                                                                                                                                                                     | `page N`                                                                              | a page's drawing cannot be read whole                         |

**DOCX.** A run's properties resolve as Word resolves them: the run's own, then its character style's `basedOn` chain,
its paragraph style's (the default paragraph style's for a paragraph that names none), then the document defaults. Set
on the run, `w:vanish` is absolute; between styles it is a toggle, so a character style that sets it shows a run its
paragraph style hides. A web-hidden run of digits, roman numerals and spacing alone is text: Word hides a table of
contents' page numbers that way. A colour is judged against the run's highlight, its shading, its paragraph's shading
(its own, then its style's), its table cell's, its table's, the page colour (`w:background`, which Word shows only when
the settings turn `w:displayBackgroundShape` on), else white. A shading paints its fill under a clear pattern and its
colour when solid; any other pattern (a blend, stripes) leaves the background unknown, and text over it is not judged.
Which cells a table style shades is not read, so in a table whose style sets any shading the background of a cell with
none of its own is unknown. Only a colour with a hex value is judged: `auto` and a theme colour that carries no value
are not, and neither is text in a text box, whose shape's fill is not read. A run set vanished or special-vanished hides
all it holds, a text box it anchors included. The paragraph mark's properties hide no text (a run-in heading sets
`specVanish` there), and a run of spacing alone hides nothing.

**HTML.** The `hidden` attribute hides an element unless its value is exactly `until-found` (the browser's find shows
it) or an inline `display` shows the element: HTML hides it with its own `[hidden] { display: none }`, which an inline
style overrides, while `revert` and a value CSS drops leave it hidden. The elements that hold text and HTML's own
stylesheet does not display (`datalist`, `noembed`, `noframes`, `rp`, a `dialog` without `open`) are hidden as
`display:none` on the same terms. `display:none`, `opacity:0` and `hidden` hide the whole subtree; a descendant's
`visibility:visible` shows it again under `visibility:hidden` or `collapse`, and a descendant's own absolute size
under a zero font size (one relative to a zero size, `2em` or `150%`, stays zero). The
size is that of `font-size` or of a `font` shorthand (`font:0/0 a`), whichever is declared last. Text is judged in the
colour that fills it: a `-webkit-text-fill-color`, else its `color`, set inline or by a `<font color>` or `<body text>`
read as HTML reads those attributes (`fff` is #0f0f0f). Text a `-webkit-text-stroke` of some width outlines is hidden
only when its outline, in `-webkit-text-stroke-color` or else the text colour, cannot be seen either. Both are judged
against the nearest background an element or an ancestor sets inline: the colour of `background-color` or `background`,
whichever is declared last (`currentcolor` is the element's text colour), else the `bgcolor` of a table's element or the
body. A page that holds no stylesheet is black on white; a `<style>` element or a stylesheet `<link>` may set any
element's colours, so with one the text colour and the background are known only where they are set inline. A link (an
`a` with an `href`), `mark`, a dialog and the form controls that hold text have colours of the browser's own: their text
colour is known only where it is set inline, and so is their background, a link's aside. A background image
(`background-image`, an image in `background`, the `background` attribute of a table's element or the body), a gradient
or a value the reader does not resolve (`var()`) leaves the background unknown, and text over it is not judged by
colour. Neither is text under a background clipped to the text (`background-clip: text`, gradient text). An element
whose `role` is `tabpanel` is not hidden by its own `hidden`, `display:none` or `visibility:hidden`, as a documentation
site's inactive tab writes it: its text is the page's. Every declaration of an inline style is read as CSS reads it:
comments part tokens, escapes are decoded (`n\one` is `none`) and `!important` is dropped. Styles follow the elements as
HTML builds them: the end tags HTML lets a writer leave out are implied, an end tag or an implied end closes nothing
across HTML's scopes (a table, a cell, a button, a list, MathML's text elements), so a stray one never ends a hidden
element early, an `option` ends only an `option` that is the innermost open element, and a slash ends no element that is
not void (`<span hidden/>` hides what follows it up to `</span>`). A table ends an open `p` unless the page is in quirks
mode (no doctype, a doctype naming no `html`, or a transitional HTML 4.01 one without its system identifier). Text and
elements a table holds outside its cells read under the table's parent, where HTML puts them, and a formatting element
(`b`, `font`) that a block closed is opened again before the next text, as HTML opens it, until its own end tag or the
end of its cell. A later `<html>` or `<body>` start tag gives the page's one element of that name each attribute it
lacks, as HTML does, so its styles hold for the whole page. Where the reader does not follow the nesting the page is not
checked: a formatting element's end tag that crosses a block (HTML moves the block out of it), more than 64 formatting
elements left open, a table in an open `p` under a doctype whose mode is not known, a later `<html>` or `<body>` whose
attributes restyle text already read or elements open, and past 1,024 open elements, where an element is read under the
styles of the deepest one followed and, once one reads as hidden, the rest of the page reads as hidden too, since end
tags that deep are counted, not matched.

**PDF.** The render mode is graphics state: `q` and `Q` save and restore it, and a form XObject draws in its own. A `Tr`
operand written as a real number is cut to a whole one (`3.0` is 3), and one outside 0 to 7 leaves the mode as it was,
as PDF viewers read them. pypdf hands a line's text over in one piece, so a piece drawn partly invisibly is hidden whole,
invisible spaces included. It also hands text over while an operator runs (where the text's direction changes, and the
line before a `'` or `"`), and a piece handed over while an invisible operator runs is hidden with it. Invisible text
over a scan is the scan's text layer and is read as text: a scan is an image of 50 pixels per inch or more (a one-pixel
image stretched over a page is none) under which any visible text, such as a stamp, a filing header or a page number
added to the scan, holds under a tenth of the invisible text's characters. So invisible text over an image of its own,
with little visible text over that image, reads as text, by design: a scanned page stays readable, OCR's text layers
included. A page's hidden lines are one block after its other blocks, and a page read as its text layer reads its
visible lines and, as rotated paragraphs, its visible text in another direction. A page whose drawing could not be read
whole, or past 2,000,000 tests of a run against a picture, keeps its invisible text over no known scan as text. Colour
is not read.

Not detected: styles from a stylesheet or a class, `aria-hidden`, a closed `<details>`, render mode 7 and colour in a
PDF, Markdown comments, Unicode tag characters, and text drawn in an image. A PPTX hidden slide and an XLSX hidden sheet
are no hidden text: their blocks are read and labelled `attrs.hidden`. Nothing judges what hidden text says. The parsers
that mark it name it in their versions (DOCX 5, HTML 3, PDF 5, XLSX 3), so an extraction with them is a new artifact
generation of the same source revision.

## Qualification

The reference extractor declares a format only when that format passes its floors below, measured separately for each
format and slice so a good mean cannot hide a failed one. `tests/unit/test_extraction_gates.py` reads this table, scores
the reference extractor against labelled fixtures and fails a slice under its floor, and fails when the reference
extractor's capabilities declare a format with no row here or claim anything beyond formats and their options. PDF, DOCX
and PPTX are scored on the parsing bench's corpus (`bench/docparse/corpus`, its gold labels and
`bench/docparse/score.py`); the other formats on labelled fixtures built in the test.

| Format   | Slice                   | Metric         | Floor |
| -------- | ----------------------- | -------------- | ----- |
| pdf      | text layer, every slice | text recall    | 0.97  |
| pdf      | text layer, every slice | reading order  | 0.95  |
| pdf      | text layer, every slice | heading F1     | 0.95  |
| pdf      | text layer, every slice | heading level  | 0.95  |
| pdf      | text layer, every slice | table cell F1  | 0.95  |
| pdf      | text layer, every slice | locator        | 0.90  |
| pdf      | scanned                 | failed units   | 1.00  |
| pdf      | every slice             | announced loss | 1.00  |
| docx     | documents               | text recall    | 0.98  |
| docx     | documents               | heading F1     | 0.98  |
| docx     | documents               | heading level  | 0.98  |
| docx     | documents               | table cell F1  | 0.98  |
| pptx     | decks                   | text recall    | 0.95  |
| pptx     | decks                   | heading F1     | 0.98  |
| pptx     | decks                   | locator        | 0.90  |
| pptx     | decks                   | notes          | 1.00  |
| pptx     | decks                   | announced loss | 1.00  |
| markdown | fixtures                | text recall    | 1.00  |
| markdown | fixtures                | text precision | 1.00  |
| markdown | fixtures                | heading F1     | 1.00  |
| markdown | fixtures                | heading level  | 1.00  |
| markdown | fixtures                | locator        | 1.00  |
| html     | fixtures                | text recall    | 1.00  |
| html     | fixtures                | text precision | 1.00  |
| html     | fixtures                | heading F1     | 1.00  |
| html     | fixtures                | heading level  | 1.00  |
| html     | fixtures                | table rows     | 1.00  |
| text     | fixtures                | text recall    | 1.00  |
| text     | fixtures                | text precision | 1.00  |
| text     | fixtures                | locator        | 1.00  |
| sql      | fixtures                | statements     | 1.00  |
| sql      | fixtures                | locator        | 1.00  |
| sql      | fixtures                | names          | 1.00  |
| toml     | fixtures                | key paths      | 1.00  |
| toml     | fixtures                | locator        | 1.00  |
| csv      | fixtures                | typed cells    | 1.00  |
| csv      | fixtures                | headers        | 1.00  |
| xlsx     | fixtures                | typed cells    | 1.00  |
| xlsx     | fixtures                | headers        | 1.00  |
| parquet  | fixtures                | typed cells    | 1.00  |
| parquet  | fixtures                | headers        | 1.00  |

The metrics:

- **text recall**, **text precision**, **reading order**, **heading F1**, **heading level**, **table cell F1** and
  **locator** are the bench scorer's: the share of the gold's words the parse holds, of the parse's words the gold
  holds, of the gold's blocks in order, F1 over headings matched by their text, the share of the matched headings at
  their level (by rank), F1 over table cells, and the share of the gold's blocks cited on their page or slide. Heading
  level is not gated for decks: every slide title in the corpus is at one level. For Markdown, HTML, text and SQL,
  locator is the share of gold blocks or statements found with exactly their line span; for TOML, of keys whose block's
  span holds their line.
- **failed units**: the share of a scanned file's pages the artifact reads with OCR (`attrs.ocr_pages`) or reports
  failed, never read as empty; with OCR off, every page is a failed unit.
- **announced loss**: per bench category, the share of the gold's text drawn inside images whose page or slide the
  artifact reads with OCR or names as not read, in `coverage.failed` or `attrs.images_unread`.
- **notes**: the share of speaker notes held as notes, on their slide.
- **table rows**: the share of an HTML table's rows held as one row, its cells in order.
- **statements**, **names**, **key paths**: the share of SQL statements found whole, of the objects they define or read
  among their keys, and of TOML key paths found as keys.
- **typed cells** and **headers**: the share of a table's cells read with their value and type, and of its columns read
  with their names, over the gold's count or the extraction's, whichever is larger, so an extra row, column or table
  counts as a miss.

The gates run with OCR off, so they read the same whether or not the OCR engine is installed.

What is not qualified, and so the reference extractor does not claim: the words OCR reads (it reads a scanned page and a
large picture where the extractor image carries the engine, and the scanned and announced-loss gates count a page it
read as read, but no floor measures its text yet), text inside smaller images, charts and diagrams (named in
`attrs.images_unread` and the artifact's warnings, never read), and a Markdown pipe table as a typed table (its rows
stay one paragraph, as written).

## Retrieval floors

These floors gate `knowledge.search` over extracted documents, not what the reference extractor declares.
`tests/integration/test_knowledge_retrieval_floors.py` ingests Markdown runbooks, SQL schemas, a TOML file, CSV tables,
HTML tables and a PDF, with text writes beside them, and asks labelled queries in three slices; each query's target
must be the first hit (**found first**):

- **exact identifiers**: an error code, a table, a view, a key path and a form number.
- **table questions**: a row in each block of a CSV table long enough to be cut into several, a row of another CSV with
  the same columns, and a row of each of two HTML tables with the same columns.
- **filtered recall**: `formats`, `block_types` and `tags` filters that each keep competing documents; every hit is
  inside the filter (**kept in filter**).

A hit counts when it comes from the expected source and shows the expected text in its passage or in the headings the
passage sits under (an error code is often its section's heading). The floors are measured and checked with the fake
n-gram embedder the integration tests run, the same model embedding the chunks and the queries, so the ranking does
not vary between runs; with another embedder the test skips. A code such as `M-41` reaches neither the lexical leg (its
parts are under the minimum term length) nor the exact-key leg, so on the fake embedder it is found through the vector
leg over its section heading.

| Slice             | Metric         | Floor |
| ----------------- | -------------- | ----- |
| exact identifiers | found first    | 1.00  |
| table questions   | found first    | 1.00  |
| filtered recall   | found first    | 1.00  |
| filtered recall   | kept in filter | 1.00  |

## Structural chunks

`chunk_artifact` cuts chunks from blocks instead of fixed windows over flattened text:

- consecutive blocks under one parent (a heading's section, a TOML table with its keys) pack into one chunk up to the
  chunk size;
- a SQL statement is a chunk of its own, so a hit cites one statement;
- a block longer than the chunk size is windowed, and each window keeps its section and, for a block with char
  offsets, its own line and char span (an HTML window, or a valid TOML file's, cites its block's lines);
- heading text is not repeated in chunk text: the section path travels beside it; a heading with no text and no
  subsection under it is a chunk of its own.

Each chunk carries the ids of the blocks it was cut from, their type (`mixed` when they differ), the merged locator of
their span (a field such as `key_path` survives only when every block agrees) and the union of their keys, and records
the document revision and format it was written as.

## Ingestion

`knowledge.ingest` runs a job (`server/knowledge/app/ingest_run.py`, worker `knowledge_ingest`) over an original that
`POST /v1/knowledge.upload` stored. The upload names the format from the file name and media type and never reads the
bytes; the job reads the original and sends it to the extractor through the client above, checks the artifact, stores it
as an original of its own (content-addressed), cuts structural chunks with each chunk's context (`chunk_context`: the
title, description and section breadcrumb), embeds them, reusing the vector of an input this namespace already embedded
under the same model, and publishes the next revision of the source: it decides the revision (and checks an expected
one), inserts the chunks written as it, then, under the source's claim, refuses the publish when the source changed
since the revision was decided, writes the document row and retires the earlier version's chunks. The claim covers those
few statements, not the chunk insert, so its time limits hold for a source of any size. A source the extractor refuses
fails the job with its code; a format no configured extractor takes fails it with `format_unavailable`; an artifact that
breaks the contract fails it with `invalid_artifact`; an extractor that cannot be reached, times out or answers a status
that is neither a result nor a refusal puts the job back with a growing delay (at most an hour) until
`LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS`. Nothing is published before every slow step has run, so a failed or cancelled job
leaves the earlier revision serving. The job row records the chunk version a publish inserts before it writes the
document row; when a run stops between the two, its retry, its failure or its next run retires those chunks. The
document row names the job that wrote it (`ingestion_id`, kept by a metadata edit and a delete) and a rerun looks for
any version row of the source that names it, so a text write since does not hide it, and a run that stopped mid-publish
(still `processing` at the publish stage, which is saved with its chunk version), when a later write of the source (a
text write, a metadata edit or a delete) has landed since and the job's row is not found (a merge may have folded it
away), fails `revision_conflict` rather than perhaps publish its older file over that write; a job a retry put back to
pending is not judged so. A document insert that failed transiently (its own timeout, or the source claim's deadline
cutting it off) may still land, so the run stops there as a crash would and the job stays `processing` at its publish
stage, its chunks live: the run leaves the job's lease to expire rather than release it, so no worker takes the job
until the lease's TTL has run out on the server's clock, past the insert's own bound (a carried send's start window, a
claimed statement's server-side limit and a commit margin), and by then the insert has landed or been stopped: the next
run finishes it published when its row landed (whatever was written after it: a delete or a text write stands), fails it
as overtaken as above, or retires the chunks; a rerun of a job that published finishes without publishing again or
retiring the chunks it published. A cancel is a row of its own (`loom.knowledge_ingest_cancels`; under the Postgres
authority the job's `cancel_requested_at` in `loom.knowledge_jobs`), never a version of the job's, which only the worker
holding the job's lease writes; the worker reads it before the publish and when it takes the job, and a job whose own
publish is found ends published whatever cancel came after. A pass runs one job under
`LOOM_KNOWLEDGE_INGEST_MAX_PASS_SECONDS`, taking one source's jobs one at a time in the order they were asked (only the
oldest open job of a source is offered, a stale one before any later one), and namespaces in turn (the one served
longest ago first), and a run cut off at that deadline or by a stopped process counts toward the job's attempts.

## Faults

Each fault below meets the next revision of a source that already serves one: the job ends in the state shown, its
`error_code` and `error_message` say why, and the earlier revision's document row and chunks are the ones served. A
transient fault puts the job back to `pending` with `retrying` until `LOOM_KNOWLEDGE_INGEST_MAX_ATTEMPTS` is spent, then
fails it `retries_exhausted`. The cases are
`tests/unit/test_knowledge_ingest.py::test_a_fault_on_the_next_revision_fails_typed_and_the_earlier_one_keeps_serving`.

| Fault                                                                                           | Job ends                                   |
| ----------------------------------------------------------------------------------------------- | ------------------------------------------ |
| Extractor unreachable                                                                           | retried, then `failed` `retries_exhausted` |
| Extractor slower than `LOOM_DOCUMENT_EXTRACTOR_TIMEOUT_S`                                       | retried, then `failed` `retries_exhausted` |
| Extractor answers compressed (any `Content-Encoding`)                                           | retried, then `failed` `retries_exhausted` |
| Extractor refuses the source past its own time limit                                            | `failed` `timeout`                         |
| No extractor configured, or the service has no parser for it                                    | `failed` `format_unavailable`              |
| Artifact over `LOOM_DOCUMENT_EXTRACTOR_MAX_ARTIFACT_BYTES`                                      | `failed` `resource_limit`                  |
| Artifact not JSON, out of contract, a block under a missing parent, a locator past the original | `failed` `invalid_artifact`                |
| Object store fails the original's read or the artifact's write                                  | retried, then `failed` `retries_exhausted` |
| Embedder down or past its deadline                                                              | retried, then `failed` `retries_exhausted` |
| Embedder defect (any other error)                                                               | `failed` `internal`                        |
| The store refuses the document row after the chunks                                             | `failed` `internal`                        |

An original gone from the store fails `original_gone` (in the same file).
`tests/integration/test_knowledge_ingest_faults_live.py` runs the extractor down, a block under a missing parent, the
object store's read failing, the embedder down and the document row refused after the chunks against a server and its
ClickHouse, reading the earlier revision back through `knowledge.get` and `knowledge.search`.

## Service levels

The levels a deployment holds knowledge ops to under mixed load: interactive reads at their p95 and p99, and the time
from `knowledge.ingest` to a small document's job ending ready. Each op's p99 is its latency budget
(`OP_BUDGETS_P99_MS` in `server/settings/catalog.py`), which a unit test checks.

| Measure               | p95 ms | p99 ms |
| --------------------- | ------ | ------ |
| `knowledge.search`    | 150    | 250    |
| `knowledge.query`     | 1,000  | 1,500  |
| `knowledge.ingest`    | 40     | 60     |
| ingest small document | 20,000 | 30,000 |

`bench/knowledge_load.py` runs the mixed load against a server and checks it against this table: small-document ingests,
a large PDF and a CSV import at once, with searches and structured queries over what is published, and the namespace's
open jobs sampled for queue depth. Calls arrive at a set rate whether or not earlier ones answered; `--tenants` runs the
load in several orgs at once, since a namespace's rate limits (`server/core/ratelimit.py`) cap what one tenant sends. It
reports p50, p95 and p99 per op, errors and rejected calls (429, 503), and exits non-zero when a measure is past its
level.

Ingest is bounded for the whole deployment: one process runs the ingest worker (the supervisor that holds the workers'
lease under `LOOM_BACKGROUND_WORKERS=auto`) and it runs one job at a time, so the deployment finishes jobs no faster
than they run one after another, however many replicas serve, and a job queued behind a large file waits for it. A pass
that ran a job is followed by the next after `LOOM_KNOWLEDGE_INGEST_INTERVAL_SECONDS` (0: at once); one that found no
job waits `LOOM_KNOWLEDGE_INGEST_IDLE_INTERVAL_SECONDS` (15 s), so on a quiet deployment a document waits up to that
long before its job starts. The small-document level allows for that wait, and holds only while small documents arrive
slower than the worker finishes them.

## Datasets

A table of the artifact (a sheet, a CSV or Parquet file, a PDF's table) also becomes a typed dataset
(`server/knowledge/app/datasets.py`), so its values can be read as values rather than as passages. Two tables hold every
dataset, whatever the files' shapes, so no upload creates a table:

- `loom.datasets`, the catalog: a ReplacingMergeTree row per (source, dataset, document version), read with `FINAL`,
  with the schema, its state (`inferred`, `needs_clarification`, `approved`), what needs an answer, the rows stored and
  rejected, whether the extraction kept every value of the table, and the snapshot that serves it.
- `loom.dataset_rows`, the rows: a column's values sit in the typed slot the schema gives it, 72 in all: text and times
  in `s1`..`s24` (`Nullable(String)`), numbers and durations (in seconds) in `n1`..`n24` (`Nullable(Decimal128(9))`,
  the number columns past those in `f1`..`f8`, `Nullable(Float64)`), dates and date-times in `t1`..`t8`
  (`Nullable(DateTime64(6, 'UTC'))`), booleans in `b1`..`b8`. A column past its kind's slots is not stored and says
  so (`past_capacity`). The key is `(org, namespace, dataset_id, snapshot_id, row_id)`.

A column takes the extractor's type; a `mixed` one is held as text. A row with a cell error, or a value its column's
type cannot hold, is rejected whole and counted, the first 20 with their reason, so a dataset's values are all typed: a
number of 10^29 or more (after rounding to nine places) in an `n` slot, one a double cannot hold in an `f` slot, an
instant outside 1900-2299 (what `DateTime64` holds; a time zone is turned to UTC). A dataset is `complete` only when the
extraction kept every value of its table: none of its rows, merges, values or cells is a failed unit, no shared string
was lost, and the artifact lost none of the capabilities a value depends on (formula values, shared strings, number
formats). The schema asks for an answer (`needs_clarification`) for a mixed column, a generated name (an empty header
cell), a repeated name (an extractor other than the reference one may send one; the dataset names it `<name> (2)`, as
the reference extractor does, since a column is addressed by its name), a header whose every name reads as a number or a
date (the first row may be data; not asked of a table whose names are no row of its source, `header_rows` 0, as a
Parquet file's schema), and the columns no slot holds (one answer for each type, naming the first of them). The answers
about single columns stop at 100; past them, a column's `inferred` type says the rest. Inference runs off the event
loop, since a table may be 16,384 columns wide. A dataset's id is the same in every revision of its source: a sheet by
its name, a CSV or Parquet file's table and a PDF's tables by their ids (a PDF's in the order its pages hold them, so a
table added before another gives the later one a new dataset), and a sheet an extractor split into more than one table
by its name and the table's id.

The ingest job writes each dataset after the chunks and before the source's claim: an empty catalog row, so a run that
stops midway finds the rows it wrote, its rows in batches of 5,000 under a new snapshot (typed off the event loop, the
job read again before each, so an erasure that deleted it stops the rest), then its catalog row, with the document
version the job's row takes. Nothing reads them until that row lands: a dataset is served while the source's live
document row has the version it was published with, so the document row is the switch for the chunks and the datasets
alike, and a text write or a delete of the source stops serving them at once. A metadata edit
(`knowledge.update_metadata`) keeps them: under the source's claim it writes each catalog row at its new version, the
same snapshot, before its document row. Once the row lands, the source's snapshots of earlier versions are deleted; a
run that stops before it deletes its own. A revision of a source whose live dataset was approved keeps the approved
types when its columns are the same names in the same order; an approval that lands after the publish read the live
datasets (it takes the claim first) puts the job back to run again at once, the attempt not counted, so it is carried,
not dropped.

`knowledge.dataset_approve` approves a dataset's schema, retyping the columns it names. A retype types the rows again
from the stored artifact under a new snapshot, written before the source's claim is taken (the same claim an ingest's
publish takes); under the claim the approval checks that the document is the one it read and the snapshot the one the
caller reviewed, writes the catalog row that switches to the new snapshot (its version stamped there, past the row it
replaces), and deletes the rows of the one it replaced. An approval that finds another write moved the source, cannot
take the claim or fails before its catalog row is sent writes no catalog row and deletes its own rows; one whose catalog
insert fails once sent keeps them, since the row may have landed. The catalog row is the approver's write: its `actor`
and `approved_by` name the approver and its `source_class` is `asserted`; the rows stay the uploader's (`user_id`,
their own `source_class`), as a user erasure finds them.

Snapshots go by lightweight `DELETE FROM` with `lightweight_deletes_sync = 0`: nothing reads a snapshot once no catalog
row serves it, so no request waits on one. `knowledge.delete` deletes the datasets of the document versions it retires,
up to the one it read; an ingest running meanwhile writes a later version, which it leaves whole to that ingest (a
delete takes no claim, so it may land between the ingest's batches). A carried snapshot's rows keep the version they
were written at, so a delete keeps the rows of any snapshot a catalog row past its bound still serves; an edit whose
carry lands after the delete read the catalog may revive the document over the delete, when its version is the later
one: its chunks are tombstoned and its datasets serve with their rows deleted, as a claim-free delete racing an edit
leaves it, and a delete of the source settles both. A delete of a source already deleted deletes what is left of its
retired versions again (an approval's snapshot that landed as the first delete ran, or one build N-1 left). A text write
over an ingested source leaves its snapshot unserved until the source's next ingest or delete. Erasure deletes both
tables' rows of the scope with the documents (`documents.tombstone`).

### Queries

`knowledge.query` (`server/knowledge/app/query.py`) calculates over datasets with a typed plan: up to four datasets of
the caller's namespace, each under an alias; filters on their columns, all of which must hold; an inner equi-join of
each dataset past the first to one before it; groups (a date or date-time by day, month or year, in UTC); and aggregates
(`count`, `count_distinct`, `sum`, `avg`, `min`, `max`), or the rows themselves with their row ids. The plan is checked
against the datasets' schemas (`server/knowledge/domain/query.py`): every column it names is one a schema stores, every
filter value is read as its column's type (as a row's value is, but a decimal past nine places is refused, not rounded;
a number column held as a double compares as one), and every comparison, join, group and aggregate is one its columns'
types allow; join keys must sit in the same kind of slot, since a decimal and a double have no common type. It compiles
to one read-only statement over `loom.dataset_rows` (`server/knowledge/store/dataset_query.py`) built from slot names,
result names `c0`, `c1`, ... and typed parameters alone, so nothing a caller wrote is SQL. Each dataset is a subquery
held to its snapshot and the caller's org and namespace, with its own filters, before any join, so a row of another
tenant or snapshot never reaches a count. A sum of a decimal column is taken in `Decimal256`, which no dataset's rows
overflow, and an average is that sum over the count, divided at 18 places and rounded to nine (ClickHouse's `avg` of a
decimal is a double, and a decimal division truncates); a dataset's number columns past its first 24 number or duration
columns are held, so summed and averaged, as doubles.

Each dataset is read at the snapshot its source's live document serves; a dataset whose schema needs an answer
(`needs_clarification`) is refused until it is approved. The statement runs under the caller-shaped ceilings as the
read-only reader user where `LOOM_CH_READER_USER` is set (`ch.caller_shaped`), so a plan past the deployment's rows,
time or memory for one request fails (`422`) rather than returning part of an aggregate. Before the rows are released
each dataset must still be served by the snapshot read (a publish or a retyping approval serves another and deletes the
rows read without waiting; an erasure serves none; a metadata edit keeps it): one replaced or erased while the statement
ran answers `409 PRECONDITION_FAILED`, to run again, as does a publish that lands while the query looks the dataset up.
The result names each snapshot read in its receipt, with the plan as validated, the statement and its parameters, and is
`complete: false`, saying why, when a dataset's extraction left part of its table out or rejected rows. Nothing is
stored: the receipt is the response.

`knowledge.synthesize` with `datasets` (`server/knowledge/app/synthesize.py`, the prompt and the reading of the reply in
`server/knowledge/domain/answer_plan.py`) asks the model once for a `knowledge.query` plan from the task and each
dataset's alias, name, row count and stored columns, or for the question it would need to ask (`ambiguous`). The
datasets are the caller's: a plan's own `datasets`, `org` and `namespace` are dropped. The plan is validated as a
`knowledge.query` input and run by its handler, so it is checked against the schemas, pinned, bounded and revalidated as
any query is; a plan refused by either is proposed once more with the reason, then the answer abstains (`invalid_plan`).
The result's columns and first 50 rows, with what it may not cover, are one more note for the reduce, cited as
`[knowledge.query#1]` and grounded like a chunk citation (`ground_citations`), so a citation of a calculation that was
not run is removed. Column names, dataset names and the task are untrusted input to the plan, which grants nothing: the
query runs in the caller's scope, as the reader user where one is set.

## Dependencies

The reference extractor's parsers need `sqlglot` for SQL, `pypdf` (and `cryptography`, for a PDF encrypted with AES) for
PDF, `pyarrow` for Parquet, and the standard library otherwise. They are installed with the service
(`extractor/pyproject.toml`), and in a development environment by the `extractor` extra; the server's image carries none
of them. Its image (`extractor/Dockerfile`, `ghcr.io/clickhouse/loom-extractor`) installs the package and its locked
dependencies (`extractor/uv.lock`) into a venv root owns and runs the service as a user that owns nothing in it, so no
file on a child's `sys.path` is writable to the child. The compose stack and the Helm chart run it apart from the
server: Compose on an internal network shared with the server alone, the chart behind a NetworkPolicy that admits only
Loom's pods and allows no egress, with no credential but its token; on either, an extraction makes no socket while it
runs alone (`LOOM_EXTRACTOR_CONCURRENCY` 1, the default) ([deployment](../operations/deployment.md#container-images),
[Kubernetes](../operations/kubernetes.md#document-extractor)).

## Invariants

- A text format's content lands in blocks; what a parser could not structure is recorded in `coverage` (failed units,
  lost capabilities), never dropped in silence. Only the HTML elements listed above are left out, by design.
- A block's locator points at the source text it came from.
- An artifact is addressed by the SHA-256 of its bytes and never edited; a parser change bumps that parser's
  `PARSER_VERSION`, so its output is a new artifact.
- Extraction never executes what it parses.
- The server parses no original: every format goes to an extractor service, and nothing it returns is used before
  `parse_artifact` accepts it.

## Source entry points

| What                       | Where                                                                                           |
| -------------------------- | ----------------------------------------------------------------------------------------------- |
| The artifact               | `server/knowledge/domain/extract/artifact.py` (`Artifact`, `Block`, `Locator`, `Coverage`)      |
| Checks on a response       | `server/knowledge/domain/extract/validate.py` (`parse_artifact`)                                |
| Format routing             | `server/core/document_formats.py` (`format_of`)                                                 |
| Calls to extractors        | `server/knowledge/app/extractors.py` (`extract`, `available_formats`)                           |
| Structural chunks          | `server/knowledge/domain/extract/structural.py` (`chunk_artifact`)                              |
| Dataset schemas and typing | `server/knowledge/domain/datasets.py` (`infer`, `typed_rows`)                                   |
| Dataset publish, approval  | `server/knowledge/app/datasets.py`, rows in `server/knowledge/store/datasets.py`                |
| Dataset queries            | `server/knowledge/app/query.py`, the plan in `domain/query.py`, SQL in `store/dataset_query.py` |
| The reference service      | `extractor/loom_extractor/service.py`, one extraction per `child.py` process                    |
| Format detection, decoding | `extractor/loom_extractor/source.py` (`detect_format`, `decode`, `extract`)                     |
| SQL                        | `extractor/loom_extractor/sql.py` (`extract_sql`, `detect_dialect`)                             |
| TOML                       | `extractor/loom_extractor/tomlfile.py`                                                          |
| Markdown, plain text, HTML | `extractor/loom_extractor/text.py`, heading rules in `markdown.py`                              |
| HTML hidden text           | `extractor/loom_extractor/htmltree.py` (`Tree`), styles in `htmlstyle.py` (`declared`, `Css`)   |
