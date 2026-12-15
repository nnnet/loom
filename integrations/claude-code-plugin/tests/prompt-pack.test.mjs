import "./temp-home.mjs";
import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import {
  CAUSE_MAX_CHARS,
  DEADLINE_MARGIN_MS,
  DEADLINE_MAX_MS,
  DEADLINE_MIN_MS,
  DOC_WORDS,
  INTENT_HEAD_LEXEMES,
  ISSUE_MIN_WORDS,
  ISSUE_WORD_PREFIXES,
  LONG_QUERY_LEXEMES,
  LONG_RANGE_LINES,
  PICK,
  REPORT_MAX_CHARS,
  TEST_WORDS,
  accept,
  asksForDocs,
  asksForTests,
  checkPointer,
  codeLookup,
  historyCue,
  historyQuery,
  issueShaped,
  lookupBody,
  memoryRequested,
  pickAsked,
  pickDeadline,
  places,
  pointerBlock,
  renderPack,
  searchBody,
  searchQuery,
  shouldAsk,
  shouldRecall,
} from "../lib/prompt-pack.mjs";
import { TEST_QUERY } from "../lib/pointers-status.mjs";

// What the hook's rule shares with the index, checked against the server by
// tests/unit/test_plugin_code_query_contract.py.
const INTENT = JSON.parse(readFileSync(new URL("./fixtures/search-intent.json", import.meta.url), "utf8"));
// The pointer block's rule, which the Python and TypeScript SDKs follow too:
// tests/unit/test_sdk_pointer_block.py and sdk/typescript/src/pointers.test.ts
// run the same cases.
const BLOCKS = JSON.parse(readFileSync(new URL("./fixtures/pointer-block.json", import.meta.url), "utf8"));
// Prompts that ask about past sessions, and prompts that only look like they do.
const HISTORY_CUES = JSON.parse(readFileSync(new URL("./fixtures/history-cues.json", import.meta.url), "utf8"));

const RES = {
  abstain: false,
  retrieval_confidence: 0.81,
  retrieval_risk: "low",
  results: [
    { path: "src/A.cpp", start_line: 10, end_line: 40, symbol: "DB::A::run", signature: "void run()" },
    { path: "src/B.cpp", start_line: 5, end_line: 9, symbol: "DB::B::go", signature: "" },
    { path: "src/C.cpp", start_line: 1, end_line: 3, symbol: "", signature: "" },
    { path: "src/D.cpp", start_line: 7, end_line: 8, symbol: "DB::D", signature: "" },
  ],
};

test("shouldAsk skips short prompts and slash commands", () => {
  assert.equal(shouldAsk("yes"), false);
  assert.equal(shouldAsk("/compact"), false);
  assert.equal(shouldAsk("where do we retry s3 uploads"), true);
});

test("accept follows the index's own abstain and risk label, or a named confidence", () => {
  assert.equal(accept(RES), true);
  assert.equal(accept({ ...RES, abstain: true }), false);
  // The label is the deployment's own band: a confidence the plugin would
  // call high is not sent when the index rates the answer a risk.
  for (const risk of ["medium", "high", "abstain", undefined])
    assert.equal(accept({ ...RES, retrieval_risk: risk }), false, String(risk));
  assert.equal(accept({ ...RES, retrieval_confidence: 0.3 }), true);
  // A threshold the caller names replaces the label.
  assert.equal(accept({ ...RES, retrieval_confidence: 0.45, retrieval_risk: "medium" }, 0.4), true);
  assert.equal(accept({ ...RES, retrieval_confidence: 0.3 }, 0.4), false);
  assert.equal(accept({ ...RES, results: [] }), false);
  assert.equal(accept(null), false);
  // A picked answer (the pick model worded it high or medium) is not held to the label.
  for (const risk of ["medium", "high"]) assert.equal(accept({ ...RES, retrieval_risk: risk }, null, true), true, risk);
  // It is held to everything else: an abstention, an empty answer, a threshold the caller names.
  assert.equal(accept({ ...RES, abstain: true, retrieval_risk: "abstain" }, null, true), false);
  assert.equal(accept({ ...RES, results: [], retrieval_risk: "medium" }, null, true), false);
  assert.equal(accept({ ...RES, retrieval_confidence: 0.3, retrieval_risk: "medium" }, 0.4, true), false);
});

const unit = (kind, path) => ({ path, start_line: 1, end_line: 9, kind });
// The suffixes of the languages the hook holds to definitions.
const HELD = INTENT.definition_source_paths.map((path) => path.slice(path.lastIndexOf(".")).toLowerCase());
const ASK = "where do we retry s3 uploads";
/** The pointers the hook sends of `results` for `prompt`: tests are read from the query the hook sent. */
const sent = (results, prompt = ASK, cap = 3) =>
  places({ results }, { query: searchBody({ org: "o", namespace: "n" }, prompt).query, text: prompt, cap });
/** Whether the hook sends any pointer of `results` for `prompt`. */
const speaks = (results, prompt = ASK) => sent(results, prompt).length > 0;

test("in source held to definitions a definition speaks, and its preamble and module-level code do not", () => {
  for (const kind of INTENT.definition_kinds) assert.equal(speaks([unit(kind, "src/io/retry.py")]), true, kind);
  for (const path of INTENT.definition_source_paths)
    for (const kind of ["other", "file_header"]) assert.equal(speaks([unit(kind, path)]), false, `${kind} ${path}`);
  const silent = [unit("file_header", "src/io/retry.py"), unit("other", "setup.py"), unit("other", "src/io/retry.h")];
  assert.equal(speaks(silent), false);
  // What is not a place does not ride along with what is: the block carries the definition alone.
  const definition = unit("function", "src/io/retry.py");
  assert.deepEqual(sent([...silent, definition]), [definition]);
  assert.equal(speaks([]), false);
  assert.deepEqual(places({}, { query: ASK }), []);
  assert.deepEqual(places(null, { query: ASK }), []);
  assert.equal(speaks([{ path: "src/io/retry.py", start_line: 1 }]), false);
  assert.equal(speaks([{ start_line: 1, kind: "function" }]), false);
});

test("a unit of any other file speaks with no definition in the answer", () => {
  for (const path of INTENT.other_paths)
    for (const kind of ["other", "file_header", "comment_block", "function"]) {
      assert.equal(speaks([unit(kind, path)]), true, `${kind} ${path}`);
      assert.equal(speaks([unit("other", "setup.py"), unit(kind, path)]), true, `${kind} ${path}`);
    }
});

test("in C#, PHP, Kotlin, Swift and Scala source every unit speaks but the file's preamble", () => {
  const fixture = "which pytest fixture builds the temporary database";
  const query = "uploaded files get the wrong permissions";
  for (const path of INTENT.lane_source_paths) {
    const at = (kind, start, end, symbol = "") => ({ path, start_line: start, end_line: end, symbol, kind });
    const header = at("file_header", 1, 4);
    // A class's head and fields: the lane writes the lines between its methods as `other`.
    const members = at("other", 5, 8);
    // A file indexed as text is line windows, and each is a place.
    const windows = [at("other", 1, 30), at("other", 31, 60)];
    assert.deepEqual(sent(windows), windows, path);
    assert.equal(speaks([header]), false, path);
    for (const kind of INTENT.definition_kinds) {
      const definition = at(kind, 9, 12, "Upload.S3Uploader.Put");
      assert.deepEqual(sent([header, members, definition]), [members, definition], `${kind} ${path}`);
    }
    // The same for a tests request and as a picked answer's first result, where a preamble is no place either.
    const method = at("function", 9, 12, "Upload.S3Uploader.Put");
    assert.deepEqual(sent([header, members, method], fixture), [members, method], path);
    assert.deepEqual(places({ results: [members, method] }, { query, picked: true }), [members, method], path);
    assert.deepEqual(places({ results: [header, method] }, { query, picked: true }), [], path);
  }
});

// The documents of the fixture: by suffix or place, and by a change-log name the index's ranking reads too.
const DOCUMENTS = [...INTENT.document_paths, ...INTENT.change_log_paths];

test("a file a fix is not made in is a place only for a prompt that names it", () => {
  for (const path of [...DOCUMENTS, ...INTENT.not_source_paths])
    for (const kind of ["function", "class_skeleton", "comment_block", "other"]) {
      assert.equal(speaks([unit(kind, path)]), false, `${kind} ${path}`);
      assert.equal(speaks([unit(kind, path)], "add a test for the s3 retry"), false, `${kind} ${path}`);
      // Named, the file is a place as source is: in a language held to definitions, by its definitions.
      const named = unit(kind, path);
      const place = INTENT.definition_kinds.includes(kind) || !HELD.some((suffix) => path.endsWith(suffix));
      // A name is a path, or a base name with an extension: a bare word such as CHANGES names no file.
      // A bare word the index reads as asking for documentation (ChangeLog, Readme) keeps a document.
      for (const name of [path, path.split("/").pop()]) {
        const prompt = `the s3 retry in ${name} is wrong`;
        const asked = DOCUMENTS.includes(path) && asksForDocs(prompt);
        const kept = place && (name.includes("/") || name.includes(".") || asked) ? [named] : [];
        assert.deepEqual(sent([named], prompt), kept, `${kind} ${name}`);
      }
    }
  // A name that only looks like one of them is source: a framework's migration code, a module named for news.
  for (const path of INTENT.source_paths) assert.equal(speaks([unit("function", path)]), true, path);
  // The measured answers: a numbered migration, a release script and module-level code filled a slot each.
  const field = { path: "pkg/db/models/fields/__init__.py", start_line: 968, end_line: 1028, symbol: "CharField" };
  const form = { path: "pkg/forms/fields.py", start_line: 206, end_line: 237, symbol: "CharField" };
  const migration = { path: "pkg/contrib/admin/migrations/0001_initial.py", start_line: 6, end_line: 47 };
  assert.deepEqual(
    sent(
      [
        { ...migration, symbol: "Migration", kind: "class_skeleton" },
        { ...field, kind: "class_skeleton" },
        { ...form, kind: "class_skeleton" },
      ],
      "makemigrations writes a wrong path for an inner class of CharField",
    ).map((u) => u.path),
    [field.path, form.path],
  );
  const solver = {
    path: "pkg/solvers/solver.py",
    start_line: 212,
    end_line: 351,
    symbol: "solve_all",
    kind: "function",
  };
  assert.deepEqual(
    sent(
      [
        solver,
        { path: "release/fabfile.py", start_line: 172, end_line: 197, symbol: "gitrepos", kind: "function" },
        { path: "pkg/core/symbol.py", start_line: 18, end_line: 31, symbol: "", kind: "other" },
      ],
      "solve_all with permute=True still drops a solution",
    ),
    [solver],
  );
  // Another file's path that ends in the same base name names another file, and so does a longer name.
  const page = unit("comment_block", "docs/howto/retry.rst");
  assert.equal(speaks([page], "the example in guides/retry.rst is wrong"), false);
  assert.equal(speaks([page], "the example in retry.rst.in is wrong"), false);
  assert.equal(speaks([page], "the example in my_retry.rst is wrong"), false);
  assert.equal(speaks([page], "see /work/checkout/docs/howto/retry.rst, the example is wrong."), true);
  // A tail of the path names the file under any directory: a checkout prefix cannot be told from another one.
  assert.equal(speaks([page], "the example in other/howto/retry.rst is wrong"), true);
  // A file at the top of the repository is named by its bare name, not by a path that ends in it.
  const packaging = unit("function", "setup.py");
  assert.equal(speaks([packaging], "the build in examples/demo/setup.py fails on the s3 extra"), false);
  assert.equal(speaks([packaging], "setup.py drops the s3 extra"), true);
  assert.equal(speaks([packaging], "the build in ./setup.py drops the s3 extra"), true);
  // A longer path names its own file, not the file a part of it spells.
  assert.equal(speaks([unit("other", "notes/CHANGES")], "the list in notes/CHANGES/1.2.rst is stale"), false);
  assert.equal(speaks([unit("other", "CHANGES")], "BREAKING CHANGES in the retry default are not applied"), false);
  // A named file lifts the rule on its path, not the rule on definitions, and a named test needs no request for tests.
  assert.equal(speaks([unit("file_header", "src/io/retry.py")], "fix the retry in src/io/retry.py"), false);
  assert.equal(speaks([unit("function", "specs/retry_cases.py")], "the s3 upload fails"), false);
  assert.equal(speaks([unit("function", "specs/retry_cases.py")], "specs/retry_cases.py fails on the s3 upload"), true);
  assert.equal(
    speaks([unit("file_header", "specs/retry_cases.py")], "specs/retry_cases.py fails on the s3 upload"),
    false,
  );
  // Of a documentation directory only the text files are documents by their place: source kept there is source.
  for (const path of [
    "docs/_ext/retry_directive.py",
    "app/controllers/docs/pages_controller.rb",
    "docs/api/uploads.yaml",
  ])
    assert.equal(speaks([unit("function", path)]), true, path);
  // A file with no document suffix outside those directories is the file's content.
  assert.equal(speaks([unit("other", "requirements.txt")], "which version of the s3 client do we pin"), true);
  assert.equal(speaks([unit("other", "docs/requirements.txt")], "which version of the docs builder do we pin"), true);
  // A script named history is source, though the index's ranking reads the name as a change log in any case.
  assert.equal(speaks([unit("function", "bin/history")], "the history command drops the last entry"), true);
  // A migration is a Python file named by its number: one written by hand in another language is source.
  for (const path of ["db/migrate/20240101120000_add_uploads.rb", "schemas/migrations/042_uploads.sql"])
    assert.equal(speaks([unit("other", path)], "add a column for the upload deadline"), true, path);
  // What is kept under a test directory is a test: sent when the prompt asks for tests, whatever it is.
  for (const path of ["tests/README.md", "tests/migrations/test_squashed/0001_initial.py"]) {
    assert.equal(speaks([unit("class_skeleton", path)]), false, path);
    assert.equal(speaks([unit("class_skeleton", path)], "which test fixtures cover squashed migrations"), true, path);
  }
  // A tail of two or more segments of the path names the file; after `./` so does a name with no extension.
  const numbered = unit("function", "app/migrations/0003_add_index.py");
  assert.equal(speaks([numbered], "the index added in migrations/0003_add_index.py has the wrong column order"), true);
  assert.equal(speaks([numbered], "the index added in 0003_add_index has the wrong column order"), false);
  assert.equal(speaks([unit("other", "CHANGES")], "add an entry for the retry default to ./CHANGES"), true);
  assert.equal(speaks([unit("other", "CHANGES")], "add an entry for the retry default to ../CHANGES"), false);
});

test("a document is a place for a prompt that asks for documentation as the index reads it", () => {
  const pages = [unit("comment_block", "docs/howto/retry.rst"), unit("other", "CHANGES")];
  const asks = "update the documentation for the retry default";
  for (const path of DOCUMENTS)
    for (const kind of ["comment_block", "other"]) assert.equal(speaks([unit(kind, path)], asks), true, path);
  // The index ranked the documents first on purpose: they are sent in its order, beside source.
  const definition = unit("function", "src/io/retry.py");
  assert.deepEqual(sent([pages[0], definition, pages[1]], asks), [pages[0], definition, pages[1]]);
  // A request to change a page that holds none of those words asks for none, and names no file.
  assert.equal(speaks(pages, "update the retry settings page to mention the new default"), false);
  // The other files a fix is not made in stay out, and so does a document under a top-level extern or release directory.
  for (const path of [...INTENT.not_source_paths, "extern/raster/README.md", "release/notes.rst"])
    assert.equal(speaks([unit("function", path)], asks), false, path);
  // A document kept with the tests is a test: the index demotes it unless the prompt asks for tests.
  assert.equal(speaks([unit("comment_block", "tests/README.md")], asks), false);
  // A document's preamble counts as the rest of it does; a preamble of held source does not.
  assert.equal(speaks([unit("file_header", "src/io/retry.py")], asks), false);
});

const at = (symbol, start_line, end_line, path = "pkg/ops/models.py") => ({
  path,
  start_line,
  end_line,
  symbol,
  kind: symbol.includes("::") ? "function" : "class_skeleton",
});

test("a class and its own methods send one pointer, the innermost the prompt names", () => {
  const cls = at("RenameIndex", 879, 1025);
  const forwards = at("RenameIndex::database_forwards", 934, 969);
  const describe = at("RenameIndex::describe", 990, 998);
  const symbols = (prompt, results = [cls, forwards, describe]) => sent(results, prompt).map((u) => u.symbol);
  const orders = [
    [cls, forwards, describe],
    [cls, describe, forwards],
    [forwards, describe, cls],
    [describe, cls, forwards],
  ];
  // The measured answer: three slots for one place. The prompt names the class alone.
  for (const results of orders)
    assert.deepEqual(symbols("RenameIndex crashes when an unnamed index moves backward", results), ["RenameIndex"]);
  // No name in the prompt: the one ranked first, whichever it is.
  assert.deepEqual(symbols("the rename operation crashes when an index moves backward"), ["RenameIndex"]);
  assert.deepEqual(symbols("the rename operation crashes", [forwards, cls, describe]), [
    "RenameIndex::database_forwards",
  ]);
  // A method the prompt names stands for its class, whatever the order of the answer.
  for (const results of orders) {
    assert.deepEqual(symbols("RenameIndex: describe() returns the old name", results), ["RenameIndex::describe"]);
    assert.deepEqual(symbols("database_forwards crashes on an unnamed index", results), [
      "RenameIndex::database_forwards",
    ]);
  }
  // Two methods the prompt names are two places.
  assert.deepEqual(symbols("database_forwards and describe disagree on the name"), [
    "RenameIndex::database_forwards",
    "RenameIndex::describe",
  ]);
  // Methods of a class the answer does not hold are apart: each is a place.
  assert.deepEqual(sent([forwards, describe], "the rename operation crashes"), [forwards, describe]);
  // A range in another file, or beside it in the same file, is another place.
  const other = at("RenameIndex", 879, 1025, "pkg/ops/fields.py");
  const next = at("RenameModel", 1030, 1100);
  assert.deepEqual(sent([cls, other, next], "the rename operation crashes"), [cls, other, next]);
  // The same range twice is one pointer, and the cap counts places.
  assert.deepEqual(sent([cls, { ...cls }, next], "the rename operation crashes"), [cls, next]);
  assert.deepEqual(sent([cls, forwards, describe, other, next], "the rename operation crashes", 2), [cls, other]);
  // Ranges that overlap without one holding the other: a unit inside both stands for one of them only.
  const left = at("Alpha", 1, 100, "b.py");
  const right = at("Beta", 50, 150, "b.py");
  const shared = at("Beta::part", 60, 90, "b.py");
  assert.deepEqual(sent([shared, left, right], "Alpha drops the last item"), [left]);
});

test("a range over the stated length gives way to what ranks first inside it", () => {
  // The names are read first, the length second: the class the prompt names is chosen, and being
  // long it gives way to the method the search matched inside it, named or not.
  const long = at("Permutation", 643, 1014, "pkg/combinatorics/permutations.py");
  const product = at("Permutation::__mul__", 900, 930, "pkg/combinatorics/permutations.py");
  const cycles = at("Permutation::cyclic_form", 940, 975, "pkg/combinatorics/permutations.py");
  for (const results of [
    [long, product, cycles],
    [product, long, cycles],
  ])
    assert.deepEqual(sent(results, "Permutation multiplication gives the wrong order"), [product]);
  assert.deepEqual(sent([long, product, cycles], "Permutation.cyclic_form drops fixed points"), [cycles]);
  assert.deepEqual(sent([long], "Permutation multiplication gives the wrong order"), [long]);
  // So does a long range inside a long range: the definition matched is the innermost.
  const nested = [
    at("Outer", 1, 400, "a.py"),
    at("Outer::Middle", 10, 300, "a.py"),
    at("Outer::Middle::leaf", 20, 30, "a.py"),
  ];
  assert.deepEqual(sent(nested, "the rename operation crashes"), [nested[2]]);
  assert.deepEqual(sent(nested, "Middle drops the last item"), [nested[2]]);
  assert.deepEqual(sent(nested.slice(0, 2), "the rename operation crashes"), [nested[1]]);
  // A class of 200 lines or fewer keeps its pointer when the prompt names it.
  const short = at("Permutation", 880, 1079, "pkg/combinatorics/permutations.py");
  assert.deepEqual(sent([short, product, cycles], "Permutation multiplication gives the wrong order"), [short]);
});

test("a picked answer is sent only when its first result is a place", () => {
  const first = {
    path: "pkg/contrib/admin/migrations/0001_initial.py",
    start_line: 6,
    end_line: 47,
    symbol: "Migration",
  };
  const second = {
    path: "pkg/solvers/solver.py",
    start_line: 212,
    end_line: 351,
    symbol: "solve_all",
    kind: "function",
  };
  const query = "solve_all drops a solution";
  // A picked answer's first result decides: the results below it are not sent in its place.
  assert.deepEqual(places({ results: [{ ...first, kind: "class_skeleton" }, second] }, { query, picked: true }), []);
  assert.deepEqual(places({ results: [{ ...first, kind: "class_skeleton" }, second] }, { query }), [second]);
  assert.deepEqual(places({ results: [second, { ...first, kind: "class_skeleton" }] }, { query, picked: true }), [
    second,
  ]);
  assert.deepEqual(places({ results: [] }, { query, picked: true }), []);
  // A picked answer is its first results: what is dropped among them is not replaced from below.
  const third = { path: "pkg/solvers/other.py", start_line: 1, end_line: 9, symbol: "later", kind: "function" };
  const ranked = [second, { ...first, kind: "class_skeleton" }, third];
  assert.deepEqual(places({ results: ranked }, { query, picked: true, cap: 2 }), [second]);
  assert.deepEqual(places({ results: ranked }, { query, cap: 2 }), [second, third]);
});

test("a picked answer lists the first pick's file first", () => {
  // A long first pick is sent as its method, ahead of another file's function ranked between them.
  const long = { path: "pkg/store.py", start_line: 10, end_line: 300, symbol: "Store", kind: "class_skeleton" };
  const other = { path: "pkg/solvers/other.py", start_line: 1, end_line: 9, symbol: "later", kind: "function" };
  const method = { path: "pkg/store.py", start_line: 50, end_line: 90, symbol: "Store::put_object", kind: "function" };
  const query = "objects are written twice when memory runs low";
  assert.deepEqual(places({ results: [long, other, method] }, { query, picked: true }), [method, other]);
});

test("the first result of a picked answer is a place when it is source outside the definitions", () => {
  const chunk = (kind, path, start, end, symbol = "") => ({ path, start_line: start, end_line: end, symbol, kind });
  const query = "uploaded files get the wrong permissions";
  const picks = (results, text = query) => places({ results }, { query, text, picked: true });
  const setting = chunk("other", "pkg/conf/defaults.py", 305, 307);
  const method = chunk("function", "pkg/files/storage.py", 215, 217, "Storage::file_mode");
  // The pick model read the candidates and put module-level code first: it is sent, and the places below it.
  assert.deepEqual(picks([setting, method]), [setting, method]);
  for (const path of INTENT.definition_source_paths)
    assert.deepEqual(picks([unit("other", path)]), [unit("other", path)], path);
  // An answer no model ordered keeps the plain rule: for a request that asks for no test, definitions.
  assert.deepEqual(places({ results: [setting, method] }, { query }), [method]);
  // The first result only: below it the plain rule decides, and the same code is a place for a tests request alone.
  const constant = chunk("other", "pkg/files/storage.py", 1, 9);
  assert.deepEqual(picks([setting, constant, method]), [setting, method]);
  assert.deepEqual(picks([method, setting]), [method]);
  const fixture = "which pytest fixture builds the temporary database";
  assert.deepEqual(places({ results: [method, setting] }, { query: fixture, picked: true }), [method, setting]);
  // Every other rule of the place test holds for the first result: its kind, and a path the prompt does not name.
  const dropped = [
    chunk("file_header", "pkg/conf/defaults.py", 1, 4),
    chunk("comment_block", "pkg/conf/defaults.py", 1, 4),
    { path: "pkg/conf/defaults.py", start_line: 305, end_line: 307 },
    chunk("other", "", 305, 307),
    chunk("other", "tests/test_defaults.py", 305, 307),
    ...INTENT.not_source_paths.map((path) => chunk("other", path, 6, 47)),
  ];
  for (const first of dropped) assert.deepEqual(picks([first, method]), [], `${first.kind} ${first.path}`);
  // A prompt that names the file lifts the rule on its path, as for any place.
  for (const path of ["setup.py", "tests/test_defaults.py"]) {
    const named = chunk("other", path, 6, 47);
    assert.deepEqual(picks([named, method], `${path} sets the wrong mode`), [named, method], path);
  }
  // It is a range as any place is: a definition inside it that the prompt names is the pointer.
  const source = chunk("other", "pkg/core/function.py", 1053, 1227);
  const skeleton = chunk("class_skeleton", "pkg/core/function.py", 1053, 1172, "Derivative");
  const create = chunk("function", "pkg/core/function.py", 1268, 1383, "Derivative::__new__");
  assert.deepEqual(picks([source, skeleton, create], "Derivative reports the wrong kind"), [skeleton, create]);
  assert.deepEqual(picks([source, skeleton, create]), [source, create]);

  // By the model's word: `high` and `medium` send it, `low` none, and no word the answer under the plain rules.
  const report = "why do uploaded files get the wrong permissions";
  const body = searchBody({ org: "o", namespace: "code-x" }, report, { token: "" });
  assert.equal(body.rerank, PICK);
  const answer = (word) => ({
    abstain: false,
    retrieval_risk: "low",
    results: [setting, method],
    ...(word === undefined ? {} : { pick_confidence: word }),
  });
  for (const word of ["high", "medium"]) {
    const block = pointerBlock(body, answer(word), report);
    assert.deepEqual(block.pointers, [setting, method], word);
    assert.match(
      block.text,
      /\n- pkg\/conf\/defaults\.py:305-307\n- pkg\/files\/storage\.py:215-217 Storage::file_mode$/,
      word,
    );
    // Where only the word admits the answer, the first pick alone is sent, and it is that unit.
    assert.deepEqual(pointerBlock(body, { ...answer(word), retrieval_risk: "medium" }, report).pointers, [setting]);
  }
  assert.deepEqual(pointerBlock(body, answer("low"), report), { pointers: [], text: "" });
  for (const word of ["", undefined])
    assert.deepEqual(pointerBlock(body, answer(word), report).pointers, [method], String(word));
});

test("a range over the stated length is pointed at by its first line and its length", () => {
  assert.equal(LONG_RANGE_LINES, 200);
  const line = (unit) => renderPack({ results: [unit] }).text.split("\n")[1];
  const cls = { path: "pkg/combinatorics/permutations.py", start_line: 643, end_line: 1014, symbol: "Permutation" };
  assert.equal(line(cls), "- pkg/combinatorics/permutations.py:643 Permutation (372 lines)");
  assert.equal(
    line({ ...cls, signature: "class Permutation(Atom):" }),
    "- pkg/combinatorics/permutations.py:643 Permutation (372 lines) — class Permutation(Atom):",
  );
  // A long function the fix is in keeps its range: 140 lines and 200 lines are read whole.
  const solver = { path: "pkg/solvers/solver.py", start_line: 212, end_line: 351, symbol: "solve_all" };
  assert.equal(line(solver), "- pkg/solvers/solver.py:212-351 solve_all");
  assert.equal(line({ ...solver, end_line: 411 }), "- pkg/solvers/solver.py:212-411 solve_all");
  assert.equal(line({ ...solver, end_line: 412 }), "- pkg/solvers/solver.py:212 solve_all (201 lines)");
});

test("a unit of a test file counts only when the prompt asks for tests", () => {
  const tests = [
    "tests/test_retry.py",
    "src/io/tests/retry.py",
    "pkg/retry_test.go",
    "web/retry.test.ts",
    "web/__tests__/retry.ts",
    "spec/retry_spec.rb",
    "src/RetryTest.java",
    "src/gtest_retry.cpp",
    "src/retry-test.cpp",
    "pkg/test-data/cases/retry_case.py",
    "pkg/test_data/retry_case.py",
    "internal/store/testdata/retry_golden.go",
  ];
  for (const path of tests) {
    assert.equal(speaks([unit("function", path)]), false, path);
    assert.equal(speaks([unit("function", path)], "add a test for the s3 retry"), true, path);
    assert.equal(speaks([unit("function", path)], "why is the stateless suite flaky for the s3 retry"), true, path);
  }
  // A test with no definition in the answer (a SQL test) is still what the prompt asked for.
  const sql = [unit("other", "tests/queries/0_stateless/01234_retry.sql")];
  assert.equal(speaks(sql, "which stateless tests cover the s3 retry"), true);
  assert.equal(speaks(sql), false);
  // A directory named for tests reads as tests whatever it holds.
  assert.equal(speaks([unit("function", "django/test/client.py")]), false);
  // A name that only contains the word is a source file.
  for (const path of ["src/contest.py", "src/latest/retry.py", "src/attestation.go", "src/testing_utils.py"])
    assert.equal(speaks([unit("function", path)]), true, path);
});

test("module-level code of held source counts when the prompt asks for tests", () => {
  // The index chunks a pytest fixture and a CI definition written as assignments as
  // module-level code, on paths that are not test paths.
  const fixture = "which pytest fixture builds the temporary database";
  const workflow = "which CI workflow runs the integration suite";
  for (const kind of INTENT.test_intent_kinds) {
    assert.equal(speaks([unit(kind, "conftest.py"), unit(kind, "src/app/conftest.py")], fixture), true, kind);
    assert.equal(speaks([unit(kind, "ci/workflows/pull_request.py")], workflow), true, kind);
    for (const path of INTENT.definition_source_paths) {
      assert.equal(speaks([unit(kind, path)], fixture), true, path);
      assert.equal(speaks([unit(kind, path)]), false, path);
    }
  }
  // Leading comments and imports name no fixture, whatever the prompt asks for.
  assert.equal(speaks([unit("file_header", "conftest.py")], fixture), false);
  assert.equal(speaks([{ path: "conftest.py", start_line: 1 }], fixture), false);
});

test("the hook reads whether a query asks for tests or for documentation as the index does", () => {
  assert.deepEqual([...TEST_WORDS].sort(), INTENT.test_words);
  assert.deepEqual([...DOC_WORDS].sort(), INTENT.doc_words);
  assert.equal(LONG_QUERY_LEXEMES, INTENT.long_query_lexemes);
  assert.equal(INTENT_HEAD_LEXEMES, INTENT.intent_head_lexemes);
  for (const { query, tests, docs } of INTENT.intent) {
    assert.equal(asksForTests(query), tests, query);
    assert.equal(asksForDocs(query), docs, query);
  }
});

test("the wrapped request is the query that is read", () => {
  const onlyTests = [unit("function", "tests/test_upload.py")];
  assert.equal(speaks(onlyTests, "<task>fix the bucket name check</task> Then run the tests."), false);
  assert.equal(speaks(onlyTests, "<task>fix the bucket name check and its tests</task>"), true);
});

test("renderPack caps and deduplicates one answer without hiding later evidence", () => {
  const reply = { ...RES, results: [RES.results[0], ...RES.results] };
  const first = renderPack(reply, { cap: 3 });
  // The confidence says the index holds an answer, not that these pointers are it: not shown.
  assert.doesNotMatch(first.text, /confidence|0\.81/);
  assert.match(first.text, /- src\/A.cpp:10-40 DB::A::run — void run\(\)/);
  assert.equal(first.text.split("\n").length, 4);
  assert.equal(first.text.match(/src\/A.cpp/g).length, 1);
  // Candidates under a prefix the server knows as Loom's own words; nothing tells the model to stop looking.
  assert.match(
    first.text,
    /^Loom index pointers for this prompt, candidates: Read a line range to check one, search if none fits:\n/,
  );
  assert.doesNotMatch(first.text, /do not|search again/i);
  assert.equal(
    renderPack(reply, { cap: 1, header: "Callers:" }).text,
    "Callers:\n- src/A.cpp:10-40 DB::A::run — void run()",
  );
  assert.doesNotMatch(first.text, /src\/D.cpp/);
  const changed = structuredClone(reply);
  changed.results[0].signature = "void run(bool strict)";
  assert.match(renderPack(changed).text, /void run\(bool strict\)/);
});

test("the test line is about the file of the first pointer whose definition the prompt names", () => {
  const unit = (path, symbol, start_line = 10) => ({ path, start_line, end_line: start_line + 9, symbol });
  const solver = unit("pkg/solvers/solver.py", "pkg.solvers.solver::solve_all");
  const file = (results, prompt) => checkPointer(results, prompt);
  assert.equal(file([solver], "solve_all(x, permute=True) drops a solution"), "pkg/solvers/solver.py");
  // A method is named by its own name, and a dotted name by its last part.
  assert.equal(
    file([unit("pkg/ops.py", "pkg.ops::RenameIndex::describe")], "describe() returns the old name"),
    "pkg/ops.py",
  );
  assert.equal(file([unit("src/parser.py", "Parser.parse_record")], "parse_record loses a prefix"), "src/parser.py");
  // A pointer with no definition, and a definition the prompt does not name, say nothing.
  assert.equal(file([unit("pkg/solvers/solver.py", "")], "solve_all drops a solution"), "");
  assert.equal(file([solver], "the solver drops a solution"), "");
  // A whole word: not a part of a longer name, and as the definition spells it.
  assert.equal(file([solver], "resolve_all_pending drops a solution"), "");
  assert.equal(file([solver], "solve_all_twice drops a solution"), "");
  assert.equal(file([solver], "Solve_All drops a solution"), "");
  // A name under four characters is a word of too many prompts.
  assert.equal(file([unit("pkg/core/add.py", "pkg.core.add::Add")], "Add drops a term"), "");
  // A test file and a file of another language have no pytest test named after them.
  assert.equal(file([unit("tests/test_solver.py", "tests.test_solver::test_solve_all")], "test_solve_all fails"), "");
  assert.equal(file([unit("pkg/solver_test.py", "solve_all")], "solve_all fails"), "");
  assert.equal(file([unit("src/Solver.cpp", "DB::Solver::solve_all")], "solve_all fails"), "");
  // The first named pointer decides: an unnamed one before it is passed over, a later one is not tried.
  const unnamed = unit("pkg/base.py", "pkg.base::Basic", 30);
  assert.equal(file([unnamed, solver], "solve_all drops a solution"), "pkg/solvers/solver.py");
  const other = unit("src/fields/Fields.cpp", "DB::CharField");
  assert.equal(file([other, solver], "CharField and solve_all"), "");
  // A name with characters a pattern reads is matched as text.
  assert.equal(file([unit("pkg/ops.py", "pkg.ops::a+b$")], "why does a+b$ fail"), "pkg/ops.py");
  for (const none of [null, undefined, []]) assert.equal(checkPointer(none, "solve_all"), "");
});

test("shared qualification skips self-contained tasks while keeping memory and mixed questions", () => {
  for (const prompt of [
    "Find the exact error string 'invalid record' locally.",
    "Review my uncommitted changes in parser.py.",
    "<issue>Use only the supplied excerpt. What is its return value?</issue>",
    "Return only this text in uppercase: ready for review",
  ])
    assert.equal(shouldAsk(prompt), false, prompt);
  for (const prompt of [
    "What did we decide about record prefixes?",
    "Explain exact string matching in the parser and its callers.",
    "How does the parser handle tracked and untracked files?",
  ])
    assert.equal(shouldAsk(prompt), true, prompt);
});

test("typed selection stays conservative and refuses secret-bearing identifiers", () => {
  const repo = { org: "o", namespace: "code-x" };
  assert.equal(codeLookup("Where is API_TOKEN defined?", "API_TOKEN"), null);
  assert.equal(lookupBody(repo, { op: "code.callers", name: "API_TOKEN" }, { token: "API_TOKEN" }), null);
  assert.equal(lookupBody(repo, { op: "code.callers", name: "Parser.parse; secret" }), null);
  for (const prompt of [
    "Can you explain where the parser is defined and why?",
    "Which callers use a parser when a record is incomplete?",
    "Who calls Parser.parse-record in this checkout?",
    "Who calls the parser in this module?",
    "Which callers of this function can you establish?",
    "Explain exact string matching in the parser and its callers.",
  ])
    assert.equal(codeLookup(prompt).op, "code.search", prompt);
  assert.equal(codeLookup("What did we decide about record prefixes?"), null);
});

test("the index is asked about the request, not about how to answer it", () => {
  const prompt =
    "Below is a question about the repository in the current directory. Find the source files " +
    "that answer it. Do not edit any file and do not run tests or builds.\n\n" +
    'When you are done, end your reply with one line holding a JSON list of at most 3 paths, for example ["src/a.cpp"].\n' +
    "<question>\nTables with ENGINE = Alias don't get parallel replicas reads. What do I need to change?\n</question>";
  assert.equal(
    searchQuery(prompt),
    "Tables with ENGINE = Alias don't get parallel replicas reads. What do I need to change?",
  );
  const plain = "where is the merge selector decided? Do not edit anything.";
  assert.equal(searchQuery(plain), "where is the merge selector decided?");
  assert.equal(searchQuery("why is FINAL slow on ReplacingMergeTree"), "why is FINAL slow on ReplacingMergeTree");
  assert.equal(
    searchQuery("<task>\n\n  why does the merge selector skip small parts?  \n\n</task>"),
    "why does the merge selector skip small parts?",
  );
  // Trimmed, the body is shorter than MIN_PROMPT_CHARS, so the whole prompt is searched.
  assert.equal(
    searchQuery("<task>" + " ".repeat(12) + "fix it</task> in the merge selector code"),
    "<task> fix it</task> in the merge selector code",
  );
  const task = "why does the merge selector skip parts?";
  assert.equal(searchQuery(`<question> see <question> below <task>${task}</task>`), task, "an unclosed tag is skipped");
  assert.equal(searchQuery(`<Task>${task}</TASK>`), task, "tags pair across case");
  assert.equal(
    searchQuery(`<task>x <task>${task}</task> and more</task>`),
    `x <task>${task}`,
    "the first open tag pairs with the nearest close",
  );
});

// A tracker form as it is pasted: a title, then one heading for every field.
const FORM = [
  "Uploads are retried in the wrong order",
  "",
  "### What happened",
  "",
  "```python",
  "# the second attempt starts before the first ends",
  "retry_upload(bucket, attempts=3)",
  "```",
  "",
  "### Settings file",
  "",
  "_No response_",
  "",
  "### Command used",
  "",
  "```shell",
  "uploader --retries 3 archive.tar",
  "```",
  "",
  "### Expected outcome",
  "",
  "Each attempt starts after the one before it ends",
].join("\n");

test("the headings of a pasted form and its empty fields are not searched", () => {
  const query =
    "Uploads are retried in the wrong order ```python # the second attempt starts before the first ends " +
    "retry_upload(bucket, attempts=3) ``` ```shell uploader --retries 3 archive.tar ``` " +
    "Each attempt starts after the one before it ends";
  assert.equal(searchQuery(FORM), query);
  for (const words of ["What happened", "Settings file", "Command used", "Expected outcome", "No response"])
    assert.equal(query.includes(words), false, words);
  // the index reads the definitions a request names from the request as it is written
  const body = searchBody({ org: "o", namespace: "n" }, FORM, { token: "" });
  assert.equal(body.query, query);
  assert.equal(body.report, FORM);
  assert.equal(searchQuery(`repo: acme/uploads\nproblem_statement: ${FORM}`), query, "a card's request field");
  assert.equal(searchQuery(FORM.replaceAll("\n", "\r\n")), query, "lines that end in a carriage return");
});

test("fewer than three headings, or comment lines inside a fence, are searched as written", () => {
  for (const prompt of [
    "# Uploads fail after one bucket timeout",
    "## Background\nthe upload retry gives up early\n## Expected\nthree attempts with backoff",
    "why does this loop stall?\n```sh\n# first\n# second\n# third\nuploader --all\n```",
    "why does this loop stall?\n~~~sh\n# first\n```\n# second\n# third\n~~~\n## Expected\nit ends",
  ])
    assert.equal(searchQuery(prompt), prompt.replace(/\s+/g, " "), prompt);
});

test("a form that leaves less than a request is searched as it is written", () => {
  const form = (field) => `### Summary\n\n${field}\n\n### Steps taken\n\n_No response_\n\n### Version\n\n_No response_`;
  // under MIN_PROMPT_CHARS, and one word: a file name alone ranks that file's preamble
  for (const field of ["fix it now", "src/uploads/retry.py"])
    assert.equal(
      searchQuery(form(field)),
      `### Summary ${field} ### Steps taken _No response_ ### Version _No response_`,
    );
  assert.equal(searchQuery(form("retry gives up")), "retry gives up");
});

// The turn a host writes itself when a command it ran in the background ends.
const NOTICE = [
  "<task-notification>",
  "<task-id>b7</task-id>",
  "<output-file>/tmp/tasks/b7.output</output-file>",
  "<status>completed</status>",
  '<summary>Background command "Rebuild the lessons index" completed (exit code 0)</summary>',
  "</task-notification>",
].join("\n");

test("a host's notice that a background task ended is no prompt", () => {
  for (const notice of [NOTICE, `\n  ${NOTICE}`]) {
    assert.equal(shouldAsk(notice), false);
    assert.equal(codeLookup(notice), null);
    for (const asksMemory of [false, true]) assert.equal(shouldRecall(notice, asksMemory), false);
  }
  const mention = "why does the session get a <task-notification> turn after a background command?";
  assert.equal(shouldAsk(mention), true);
  assert.equal(codeLookup(mention).op, "code.search");
  for (const asksMemory of [false, true]) assert.equal(shouldRecall(mention, asksMemory), true);
});

test("a prompt that opens as a card of labelled lines is searched by its request field", () => {
  const report = "Float value formatting in FITS header\n\nA float is written with more digits than it was read with.";
  const card =
    "Fix this bug to solve the issue based on ../manual.yaml:\n" +
    "  instance_id: project__project-1\n" +
    "  repo: project/project\n" +
    "  base_commit: a3f4ae6cd24d5ecdf49f213d77b3513dd509a06c\n" +
    `  problem_statement: ${report}`;
  const query = "Float value formatting in FITS header A float is written with more digits than it was read with.";
  assert.equal(searchQuery(report), query);
  assert.equal(searchQuery(card), query);
  assert.equal(searchBody({ org: "o", namespace: "n" }, card).query, query, "the request the hook sends");
  assert.equal(searchQuery(`\n\nrepo: project/project\nIssue: ${report}`), query, "no lead-in line");
  assert.equal(
    searchQuery(`repo: project/project\ntask description:\n${report}`),
    query,
    "the value starts on the next line",
  );
  assert.equal(
    searchQuery(`repo: project/project\ntask: T-123\nproblem_statement: ${report}`),
    query,
    "a request label with a one-word value is a field",
  );
  assert.equal(searchQuery(card.replace(/\n/g, "\r\n")), query, "CRLF line ends");
  // The lead-in's file path is relative or absolute, a file mention or under a variable or a
  // drive, with any characters in its directory names. A URL with no scheme reads as one.
  for (const path of [
    "./manual.yaml",
    "tasks/manual.yaml",
    "/work/tasks/manual.yaml",
    "~/tasks/manual.yaml",
    "@../manual.yaml",
    "@tasks/manual.yaml",
    "$HOME/tasks/manual.yaml",
    "${WORKSPACE}/manual.yaml",
    "C:/work/manual.yaml",
    "app/[id]/manual.yaml",
    "pages/(group)/manual.yaml",
    "c++/manual.yaml",
    "node_modules/@scope/pkg/manual.yaml",
    "données/manual.yaml",
    "example.org/v2/openapi.json",
    "www.example.org/lib.js",
  ])
    assert.equal(searchQuery(card.replace("../manual.yaml", () => path)), query, path);
  // A YAML block marker after the label, and quotes around the whole value, are not request text.
  for (const [open, close] of [
    ["|\n    ", ""],
    [">-\n    ", ""],
    ['"', '"'],
    ["'", "'"],
  ])
    assert.equal(searchQuery(`repo: project/project\nproblem_statement: ${open}${report}${close}`), query, open);
  // Quotes that do not enclose the whole value stay: an opening quote that closes early,
  // and a first and a last word each in quotes of their own.
  for (const asWritten of [
    '"No such part" is raised when the merge selector runs',
    '"No such part" is raised when the selector reads "small"',
    "'MergeSelector::select' is not called by 'MergeTask::run'",
  ])
    assert.equal(searchQuery(`repo: project/project\nissue: ${asWritten}`), asWritten, asWritten);
  // Inside a quoted value a double quote is escaped and a single quote is doubled.
  for (const [quoted, inside] of [
    [
      '"The selector raises \\"No such part\\" after a restart"',
      'The selector raises \\"No such part\\" after a restart',
    ],
    ["'The selector''s merge skips small parts'", "The selector''s merge skips small parts"],
  ])
    assert.equal(searchQuery(`repo: project/project\nissue: ${quoted}`), inside, quoted);
  // A wrapper block too short to search with leaves the card's request as the search text.
  const tagged = "The <task>build</task> element of a pipeline file is dropped when it is read back.";
  assert.equal(searchQuery(`repo: project/project\nissue: ${tagged}`), tagged);
  // Not a card: one labelled line, a labelled line of prose above the request, a first
  // line that is no lead-in (a question that ends in a colon, in a dotted name that is
  // no path or in a word that opens with `//` or has a colon before its first slash, a
  // labelled line, with or without a file name), labelled lines below a question, no
  // request field, and a request too short to search with.
  for (const prose of [
    "Task: why does the merge selector skip small parts?",
    "Context: the merge selector skips small parts.\nTask: find where it decides and say why.",
    "Why does this pipeline step not run when I push:\nname: build\nimage: node:20\ntask: compile the frontend and upload artifacts",
    "Why does this workflow not trigger on Node.js:\nname: build\non: push\ntask: compile the frontend and upload artifacts",
    "Why does this step not run in ci.yml:\nname: build\non: push\ntask: compile the frontend and upload artifacts",
    "Why does the client fail against https://example.org:\nrepo: a/b\ntask: find where it retries",
    "Why does the client fail against https://example.org/v1.2:\nrepo: a/b\ntask: find where it retries",
    "Why does the client fail against https://example.org/v2/openapi.json:\nrepo: a/b\ntask: find where it retries",
    "Why does the client fail against http://localhost:8080/v2/openapi.json:\nrepo: a/b\ntask: find where it retries",
    "Why is the setting not read from file:///etc/app/config.yaml:\nrepo: a/b\ntask: find where it retries",
    "Why does the page not load //cdn.example.org/lib.js:\nrepo: a/b\ntask: find where it retries",
    "Why does the clone fail for git@example.org:team/app.git:\nrepo: a/b\ntask: find where it retries",
    "Context: the selector skips small parts, see config:\nrepo: a/b\nTask: find where it decides",
    "Context: the selector skips small parts, see config.yaml:\nrepo: a/b\nTask: find where it decides",
    "why does this job fail on the merge selector?\n\nname: build\ntask: compile the merge selector",
    "repo: project/project\nbranch: main\nwhere is the merge selector decided?",
    "repo: project/project\nissue: fix it",
  ])
    assert.equal(searchQuery(prose), prose.replace(/\s+/g, " "), prose);
  // `never run` makes the one sentence of this prompt an instruction, so it comes back as
  // written; read as a card it would come back as the `task:` value.
  const neverRun =
    "Why does this pipeline step never run when I push:\nname: build\nimage: node:20\ntask: compile the frontend and upload artifacts";
  assert.equal(searchQuery(neverRun), neverRun);
});

test("a card is asked about, recalled for and looked up as its request field reads", () => {
  const card = (request) => `Solve the task in ../task.yaml:\n  repo: project/project\n  task: ${request}`;
  const supplied = card("Use only the provided source. What does the merge selector return?");
  assert.equal(shouldAsk(supplied), false);
  assert.equal(codeLookup(supplied), null);
  for (const asksMemory of [false, true]) assert.equal(shouldRecall(supplied, asksMemory), false);
  for (const marked of ["|\n    Use only the provided source.", '"Use only the provided source."'])
    assert.equal(shouldAsk(card(marked)), false, marked);
  const saved = card("Remember how we name the merge selector settings.");
  assert.equal(memoryRequested(saved), true);
  assert.equal(codeLookup(saved), null, "a memory request gets no code pointers");
  assert.equal(shouldRecall(saved, true), true);
  assert.deepEqual(codeLookup(card("Where is MergeSelector::select defined?")), {
    op: "code.symbol",
    name: "MergeSelector::select",
    includeBody: false,
  });
  const report = card("the merge selector skips small parts after a restart");
  assert.equal(memoryRequested(report), false);
  assert.equal(codeLookup(report).op, "code.search");
  assert.equal(shouldRecall(report, false), true);
});

test("a long run of labelled lines, colons, dotted words, slashes, quotes or whitespace is matched in linear time", () => {
  const prompts = [
    "k: v\n".repeat(20000) + "issue: why does the merge selector skip parts?",
    "a: ".repeat(20000) + "\nrepo: project/project\nissue: why does the merge selector skip parts?",
    " ".repeat(20000) + "repo: project/project\n" + "issue:" + " ".repeat(20000),
    "repo: " + "x".repeat(20000) + " y\nissue: why does the merge selector skip parts?",
    "a.b ".repeat(20000) + "\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "a.".repeat(20000) + "b\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "/a.".repeat(20000) + "\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "/" + "a.".repeat(20000) + "b\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "a/b.c ".repeat(20000) + "\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "a/".repeat(20000) + "b\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "https://a.b/c.d ".repeat(20000) + "\nrepo: project/project\nissue: why does the merge selector skip parts?",
    "repo: project/project\nissue: |\n" + " ".repeat(20000),
    'repo: project/project\nissue: "' + '" '.repeat(20000) + "x",
    'repo: project/project\nissue: "' + "\\".repeat(20001),
    "repo: project/project\nissue: '" + "''".repeat(20000) + "x",
  ];
  const start = performance.now();
  for (const prompt of prompts) searchQuery(prompt);
  assert.ok(performance.now() - start < 500, "the card match backtracks over the run");
});

test("a wrapper tag followed by a long whitespace run and no close tag is matched in linear time", () => {
  const prompt = "please look at this <task>" + " ".repeat(2000) + "why";
  const start = performance.now();
  shouldAsk(prompt);
  searchQuery(prompt);
  assert.ok(performance.now() - start < 500, "the wrapper match backtracks over the whitespace run");
});

test("a question about a change in history gets no code pointers", () => {
  for (const q of [
    "Which change made HTTP clients get 403 instead of 500 for ACCESS_DENIED?",
    "When did FINAL queries stop using the lazy plan?",
    "since which release does use_partition_pruning also disable the minmax condition?",
    "<question>What PR introduced the S3 schema check?</question>",
  ]) {
    assert.equal(shouldAsk(q), false, q);
  }
  for (const q of [
    "how is an API token authenticated on the chat routes?",
    "where is max_threads applied to the pipeline",
  ]) {
    assert.equal(shouldAsk(q), true, q);
  }
});

test("searchBody sends the prompt redacted: code.search keeps its query in code_search_trace", () => {
  const body = searchBody({ org: "o", namespace: "code-x" }, "why does login fail with password=hunter2 here", {
    topK: 2,
    token: "",
  });
  assert.equal(body.query, "why does login fail with password=[redacted] here");
  assert.equal(body.top_k, 2);
  assert.equal(body.namespace, "code-x");
  assert.equal(body.include_lessons, false); // the hook renders pointers only
});

test("the hook sends the shared request and builds the shared block for every case", () => {
  const repo = { org: "o", namespace: "code-x" };
  assert.ok(BLOCKS.cases.length > 50);
  for (const c of BLOCKS.cases) {
    const prompt = c.prompt + (c.pad ? c.pad[0].repeat(c.pad[1]) : "") + (c.tail ?? "");
    const topK = c.top_k ?? BLOCKS.request.top_k;
    const lookup = codeLookup(prompt, "");
    if (c.query === null) {
      // No pointer search: nothing at all, or one of the hook's named lookups.
      assert.notEqual(lookup?.op, "code.search", c.name);
      continue;
    }
    assert.equal(lookup?.op, "code.search", c.name);
    const body = lookupBody(repo, lookup, { topK, token: "" });
    // `llm_legs` is "none", as the SDKs send it, and so is `rerank` for a query that is no bug report.
    const sent = { ...repo, ...BLOCKS.request, query: c.query, top_k: topK, consumer: "claude-code-prompt-pack" };
    // The pick is the hook's alone, and so is the request with its lines (the next test).
    if (issueShaped(c.query)) sent.rerank = PICK;
    if ("report" in body) sent.report = body.report;
    assert.deepEqual(body, sent, c.name);
    // The bound is chosen from the lookup, before there is a body: one rule for both.
    assert.equal(pickAsked(lookup, ""), body.rerank === PICK, c.name);
    assert.ok(body.query.length <= 2000, c.name);
    const reply =
      typeof c.reply?.results === "string" ? { ...c.reply, results: BLOCKS.results[c.reply.results] } : c.reply;
    assert.equal(pointerBlock(body, reply, prompt, { topK }).text, c.block, c.name);
  }
});

test("the request goes with its lines beside a query that is not all of it", () => {
  const repo = { org: "o", namespace: "code-x" };
  const { prompt, query, max_chars: maxChars } = INTENT.report;
  // the search reads one line; the index reads the traceback's frames by their lines
  const body = searchBody(repo, prompt, { token: "" });
  assert.equal(body.query, query);
  assert.equal(body.report, prompt);
  // a request of one line the query holds whole sends nothing more, however its words are spaced
  for (const gap of [" ", "  ", "\t"]) {
    const oneLine = searchBody(repo, `why does login fail${gap}on an empty bucket name`, { token: "" });
    assert.equal("report" in oneLine, false);
  }
  // the query stops at 2,000 characters and the report at the server's own bound
  assert.equal(REPORT_MAX_CHARS, maxChars);
  const frame = '  File "/venv/lib/python3.12/site-packages/pkg/query.py", line 88, in combine\n';
  const long = searchBody(repo, `combine() drops the alias\n${frame.repeat(400)}`, { token: "" });
  assert.equal(long.query.length, 2000);
  assert.equal(long.report.length, maxChars);
  assert.equal(
    searchBody(repo, `combine() drops the alias ${"word ".repeat(600)}`, { token: "" }).report.length > 2000,
    true,
  );
  // the request of a wrapper, without the sentences that tell the agent how to work, and redacted
  const wrapped = searchBody(
    repo,
    "Do not edit any file.\n<question>\nwhy does login fail\nwith password=hunter2 here? Do not run tests.\n</question>",
    { token: "" },
  );
  assert.equal(wrapped.query, "why does login fail with password=[redacted] here?");
  assert.equal(wrapped.report, "why does login fail\nwith password=[redacted] here?");
});

test("the hook reads a bug report as the search does", () => {
  assert.equal(ISSUE_MIN_WORDS, INTENT.issue_min_words);
  assert.deepEqual(ISSUE_WORD_PREFIXES, INTENT.issue_word_prefixes);
  for (const { query, issue } of INTENT.issue) assert.equal(issueShaped(query), issue, query);
});

test("a search the pick is asked for carries a deadline the server takes", () => {
  assert.equal(DEADLINE_MIN_MS, INTENT.deadline_min_ms);
  assert.equal(DEADLINE_MAX_MS, INTENT.deadline_max_ms);
  // what is left of the prompt's bound, less the margin for the page and the network
  assert.equal(pickDeadline(6000), 6000 - DEADLINE_MARGIN_MS);
  // The margin or less is left: the difference is zero, which the server reads as no
  // deadline, or negative, which it refuses. The floor is sent.
  for (const left of [DEADLINE_MARGIN_MS + DEADLINE_MIN_MS - 1, DEADLINE_MARGIN_MS, 1])
    assert.equal(pickDeadline(left), DEADLINE_MIN_MS, String(left));
  // more than the server takes: the most it takes
  assert.equal(pickDeadline(DEADLINE_MAX_MS + DEADLINE_MARGIN_MS + 1), DEADLINE_MAX_MS);
  assert.equal(pickDeadline(90000), DEADLINE_MAX_MS);
  // an integer, as the field is
  assert.equal(pickDeadline(1500.4), 1200);
});

test("the texts name what the server starts a pick with, and the bound that leaves it none", () => {
  // The server skips a pick with less than the floor left of its deadline, and the
  // deadline is the prompt's bound less the margin.
  const floor = INTENT.pick_start_floor_ms;
  const least = floor + DEADLINE_MARGIN_MS;
  const ms = (n) => `${n.toLocaleString("en-US")} ms`;
  const seconds = (n) => `${n / 1000} s`;
  for (const [file, say, hook = true] of [
    ["../hooks/loom-prompt-pack.mjs", ms],
    ["../hooks/HOOKS.md", ms],
    ["../../../docs/features/integrations/claude-code.md", seconds],
    // the server's page: the floor alone, the hook's bound is not its subject
    ["../../../docs/architecture/code-index-architecture.md", seconds, false],
  ]) {
    // one line, with a comment's markers off
    const text = readFileSync(new URL(file, import.meta.url), "utf8").replace(/\s*\n[\s/]*/g, " ");
    assert.ok(text.includes(`only with ${say(floor)} of its deadline left`), `${file}: ${say(floor)}`);
    if (hook) assert.ok(text.includes(`under about ${say(least)} plus`), `${file}: ${say(least)}`);
  }
});

test("the pick is asked for every bug report and for no other request", () => {
  const repo = { org: "o", namespace: "code-x" };
  const report = "why does the upload crash on an empty bucket name";
  const asked = searchBody(repo, report, { token: "" });
  assert.equal(asked.rerank, PICK);
  // the pick is the one model call a prompt asks for: no model-backed leg beside it
  assert.equal(asked.llm_legs, "none");
  assert.equal(pickAsked({ op: "code.search", prompt: report }, ""), true);
  assert.deepEqual(lookupBody(repo, { op: "code.search", prompt: report }, { token: "" }), asked);
  // a question is not a bug report: the server would not pick for it, and the request names no reranker
  const plain = searchBody(repo, "where do we retry s3 uploads", { token: "" });
  assert.deepEqual(plain, { ...asked, query: plain.query, rerank: "none" });
  assert.equal(pickAsked({ op: "code.search", prompt: "where do we retry s3 uploads" }, ""), false);
  // a typed lookup has no pick, whatever its name reads as
  const typed = lookupBody(repo, { op: "code.callers", name: "crash_upload" }, { token: "" });
  assert.equal("rerank" in typed, false);
  assert.equal(pickAsked({ op: "code.callers", name: "crash_upload" }, ""), false);
  // the status check's question is no bug report: its test search waits for no model call
  assert.equal(searchBody(repo, TEST_QUERY, { token: "" }).rerank, "none");
});

test("a picked answer is sent by the model's word: high and medium its first three, low none, no word as served", () => {
  const repo = { org: "o", namespace: "code-x" };
  const report = "why does the upload crash on an empty bucket name";
  const body = searchBody(repo, report, { topK: 4, token: "" });
  const results = [1, 2, 3, 4].map((n) => ({
    path: `src/upload${n}.py`,
    start_line: 10,
    end_line: 14,
    symbol: `send${n}`,
    kind: "function",
  }));
  const answer = (word, units = results) => ({
    abstain: false,
    retrieval_risk: "low",
    results: units,
    ...(word === undefined ? {} : { pick_confidence: word }),
  });
  const sent = (res) => pointerBlock(body, res, report, { topK: 4 });
  for (const word of ["high", "medium"]) {
    const block = sent(answer(word));
    // at most three pointers of a picked answer, whatever the page holds
    assert.deepEqual(block.pointers, results.slice(0, 3), word);
    assert.match(block.text, /src\/upload3\.py:10-14 send3$/, word);
  }
  // the model says probably none of its picks is the place: none is sent, the ranking it replaced included
  assert.deepEqual(sent(answer("low")), { pointers: [], text: "" });
  // no word (no pick model, a skipped, cut or failed call): the answer as served, under the plain rules
  for (const word of ["", undefined]) assert.deepEqual(sent(answer(word)).pointers, results, String(word));
  // One rule for both words: when the first pick is no place, the picks below it are not sent for it.
  const misplaced = [{ ...results[0], path: "app/migrations/0001_initial.py" }, ...results.slice(1)];
  for (const word of ["high", "medium"]) assert.deepEqual(sent(answer(word, misplaced)).pointers, [], word);
  assert.deepEqual(sent(answer("", misplaced)).pointers, results.slice(1));
  assert.deepEqual(sent(null).pointers, []);
});

test("a pick worded high or medium is sent at a medium or high risk label, as its first unit alone; low, no word and an abstention are not", () => {
  const report = "why does the upload crash on an empty bucket name";
  const body = searchBody({ org: "o", namespace: "code-x" }, report, { topK: 4, token: "" });
  const results = [1, 2, 3, 4].map((n) => ({
    path: `src/upload${n}.py`,
    start_line: 10,
    end_line: 14,
    symbol: `send${n}`,
    kind: "function",
  }));
  const misplaced = [{ ...results[0], path: "app/migrations/0001_initial.py" }, ...results.slice(1)];
  const answer = (word, risk, units = results) => ({
    abstain: false,
    retrieval_confidence: 0.5,
    retrieval_risk: risk,
    results: units,
    ...(word === undefined ? {} : { pick_confidence: word }),
  });
  const sent = (res, minConfidence = null) => pointerBlock(body, res, report, { topK: 4, minConfidence }).pointers;
  for (const risk of ["medium", "high"]) {
    // The label bands the scores of the search, which ran before the pick model read the
    // candidates: its word about them is the later reading. Past the label only that word
    // stands behind the answer, and the reply proves one unit to be the model's: the first.
    for (const word of ["high", "medium"]) {
      const block = pointerBlock(body, answer(word, risk), report, { topK: 4 });
      assert.deepEqual(block.pointers, results.slice(0, 1), `${word} ${risk}`);
      // The page's other units, which the model read and may not have chosen, are not in the text either.
      assert.doesNotMatch(block.text, /upload[234]/, `${word} ${risk}`);
    }
    // the model says probably none of its picks is the place
    assert.deepEqual(sent(answer("low", risk)), [], risk);
    // No word, or a value that is none of the three: no model read the answer, and the label gates it.
    for (const word of ["", undefined, "sure"]) assert.deepEqual(sent(answer(word, risk)), [], `${word} ${risk}`);
    // the place test is the same at any label: a first pick that is no place sends nothing
    for (const word of ["high", "medium"]) assert.deepEqual(sent(answer(word, risk, misplaced)), [], `${word} ${risk}`);
  }
  // an abstention sends nothing, whatever word it carries
  assert.deepEqual(sent({ ...answer("high", "abstain"), abstain: true }), []);
  // a confidence the caller names is a floor under every answer, a picked one included
  assert.deepEqual(sent(answer("high", "medium"), 0.6), []);
  // an answer the caller's confidence admits is sent as one the label admits: its first three
  for (const word of ["high", "medium"]) assert.deepEqual(sent(answer(word, "medium"), 0.5), results.slice(0, 3), word);
  assert.deepEqual(sent(answer("", "medium"), 0.5), results);
  // and it does not send an answer the pick worded low
  assert.deepEqual(sent(answer("low", "medium"), 0.5), []);
});

test("the cause sentence is the last line of a block built from a high pick, and of no other", () => {
  const report = "why does the upload crash on an empty bucket name";
  const body = searchBody({ org: "o", namespace: "code-x" }, report, { topK: 4, token: "" });
  const results = [1, 2, 3, 4].map((n) => ({
    path: `src/upload${n}.py`,
    start_line: 10,
    end_line: 14,
    symbol: `send${n}`,
    kind: "function",
  }));
  const cause = "send1 reads the first character of the bucket name unchecked, so an empty name crashes the upload.";
  const answer = (word, sentence, units = results) => ({
    abstain: false,
    retrieval_risk: "low",
    results: units,
    ...(word === undefined ? {} : { pick_confidence: word }),
    ...(sentence === undefined ? {} : { pick_cause: sentence }),
  });
  const text = (res) => pointerBlock(body, res, report, { topK: 4 }).text;
  const sure = text(answer("high"));
  // the line says what the sentence is: a model wrote it and nothing checked it
  const LABEL = "Cause (a candidate a model wrote from the indexed code, not checked):";
  // under the three pointers, and the lines above it are the block without it, byte for byte
  assert.equal(text(answer("high", cause)), `${sure}\n${LABEL} ${cause}`);
  assert.equal(sure.split("\n").length, 4);
  // one line, whatever the reply's field holds
  assert.equal(text(answer("high", `  ${cause.replace(", so", ",\n so")} \n`)), `${sure}\n${LABEL} ${cause}`);
  // the server's cap is the hook's: a sentence at it is printed, a longer one is dropped, never cut
  assert.equal(CAUSE_MAX_CHARS, INTENT.cause_max_chars);
  const long = `${cause} ${"x".repeat(CAUSE_MAX_CHARS)}`.slice(0, CAUSE_MAX_CHARS);
  assert.equal(text(answer("high", long)), `${sure}\n${LABEL} ${long}`);
  assert.equal(text(answer("high", `${long}x`)), sure);
  assert.equal(text(answer("high", `  ${long} \n`)), `${sure}\n${LABEL} ${long}`);
  // counted in characters as the server counts them: one outside the Basic Multilingual Plane is one
  const astral = `${long.slice(0, -1)}\u{1F512}`;
  assert.equal(astral.length, CAUSE_MAX_CHARS + 1);
  assert.equal(text(answer("high", astral)), `${sure}\n${LABEL} ${astral}`);
  assert.equal(text(answer("high", `${astral}x`)), sure);
  // no sentence (the model could not tell, the call was skipped, cut or lost, a server that sends none)
  for (const none of ["", " \n", undefined, null, 7]) assert.equal(text(answer("high", none)), sure, String(none));
  // any other word, and no word: the block as it is
  for (const word of ["medium", "", undefined])
    assert.equal(text(answer(word, cause)), text(answer(word)), String(word));
  assert.equal(text(answer("low", cause)), "");
  // the sentence goes with the block of a high pick at a medium label too, under its one pointer
  const first = text({ ...answer("high"), retrieval_risk: "medium" });
  assert.equal(first.split("\n").length, 2);
  assert.equal(text({ ...answer("high", cause), retrieval_risk: "medium" }), `${first}\n${LABEL} ${cause}`);
  // no block, no sentence: a first pick that is no place to edit, an answer that abstains
  const misplaced = [{ ...results[0], path: "app/migrations/0001_initial.py" }, ...results.slice(1)];
  assert.equal(text(answer("high", cause, misplaced)), "");
  assert.equal(text({ ...answer("high", cause), abstain: true, retrieval_risk: "abstain" }), "");
  // The server writes the sentence from the reply's picks and the block lists those that are places:
  // a later pick that is none (a test the prompt does not ask for) gets no pointer, and the sentence stays.
  const tested = [results[0], { ...results[1], path: "tests/test_upload2.py" }, ...results.slice(2)];
  const block = pointerBlock(body, answer("high", cause, tested), report, { topK: 4 });
  assert.deepEqual(block.pointers, [results[0], results[2]]);
  assert.equal(block.text, `${text(answer("high", undefined, tested))}\n${LABEL} ${cause}`);
  assert.doesNotMatch(block.text, /test_upload2/);
});

test("a history cue is a prompt about past sessions, and a present-tense question is none", () => {
  assert.equal(HISTORY_CUES.match.length, 20);
  assert.equal(HISTORY_CUES.no_match.length, 22);
  assert.ok(HISTORY_CUES.no_match.includes("why did I get this error"));
  for (const prompt of HISTORY_CUES.match) assert.equal(historyCue(prompt), true, prompt);
  for (const prompt of HISTORY_CUES.no_match) assert.equal(historyCue(prompt), false, prompt);
});

test("a history cue is no memory request: the code pointers search the prompt as any other", () => {
  for (const prompt of [
    "have we seen this ECONNRESET error before?",
    "why did we drop Redis from the cache layer",
    // A task that names a last time is no cue either.
    "store the last time the user logged in in the session table",
  ]) {
    assert.equal(memoryRequested(prompt), false, prompt);
    assert.deepEqual(codeLookup(prompt), { op: "code.search", prompt }, prompt);
  }
});

test("historyQuery drops every cue phrase and keeps the topic", () => {
  assert.equal(historyQuery("why did we drop Redis"), "drop Redis");
  assert.equal(historyQuery("Why did we pin the parser last time?"), "pin the parser ?");
  assert.equal(historyQuery("Have we ever seen this ECONNRESET error?"), "this ECONNRESET error?");
  // A prompt without a cue is its search query; one of cue phrases alone has no search words.
  assert.equal(historyQuery("why does this test fail"), searchQuery("why does this test fail"));
  assert.equal(historyQuery("why did we, last time?"), "");
});
