# Code index for coding agents over MCP

With code workers enabled for a repository, Loom indexes it into ClickHouse and answers structure questions through
the `code.*` operations: where a symbol is defined, who calls it, what a change
reaches, which merged PR touched a line. Agents call them over MCP, HTTP
(`POST /v1/code.<op>`) or the Python SDK (`agent.code`). Every agent reads the same
rows, so a repository is parsed and embedded once per merge, not once per session. How
the index is built is in
[code index architecture](../../architecture/code-index-architecture.md).

The [language support table](#language-support) distinguishes fast-tier symbols and
edges from compiler-tier coverage.

`code_ingest` is on by default and finds nothing to do until a repository is configured
([repositories](repositories.md)); [Workers](#workers) lists each worker's default. The
default `core` MCP toolset lists no code tools unless `LOOM_MCP_CODE_TOOLS=true`;
`?toolset=coding` always does.

![The Repositories page: an indexed repository, its branches and its tracker](../../images/dashboard-repositories.png)

## What it answers

| You want to know                                                               | Ask                                                     |
| ------------------------------------------------------------------------------ | ------------------------------------------------------- |
| Where is the code that does X?                                                 | `code.search`, or `code.ask` for a cited answer         |
| Where is this exact string, message or identifier?                             | `code.grep` (`mode: "message"` for a printed log line)  |
| What is `Foo::bar`, and what does its body say?                                | `code.symbol`                                           |
| What does this directory hold, read as one bundle within a token budget?       | [`code.read` with `prefix`](operations.md#find)         |
| Who calls it, and what does it call?                                           | `code.callers`, `code.callees`                          |
| What does my change reach, and which tests must run?                           | `code.impact`, `code.test_gate`                         |
| Can you draw this change, a symbol's calls, a directory or a group's services? | [`code.diagram`](operations.md#draw-a-mermaid-diagram)  |
| Which merged PR touched this line, and what did reviewers say?                 | `code.blame_range`, `code.history`, `code.review_brief` |
| Does a PR like the one I am about to open already exist?                       | `code.pr_check`                                         |
| Is the index current enough to answer?                                         | `code.index_status`, `as_of` when returned              |

Every op, grouped by task, is on [operations.md](operations.md).

Python symbol lookups accept dotted import names such as `package.encoder.dumps`
and package names such as `package::dumps` for a definition in
`package/__init__.py`. A unique match reports `resolved_by: python_module` and
retains the stored qualified name and symbol id. Ambiguous matches remain unresolved.
This name matching reads the existing index and requires no reindexing.

## One namespace is one branch

A code namespace tracks one repository branch. Each index tier advances its own commit
watermark. Loom keeps a bare git mirror, walks the branch's first-parent history, and
stores what it extracts in `loom.code_*` tables keyed by `(org, namespace)`.

- Nothing is read from an agent's checkout. Uncommitted and unpushed changes are never
  in the index. A feature branch is indexed only when configured as its own entry.
- Each branch is its own namespace; branches of one repository share one mirror. "Is
  this fix on the release branch?" is a question to that branch's namespace, or to
  several at once (`code.grep mode=presence namespaces=[…]`, or `repo_group=…` for every
  repository of a [repository group](repository-groups.md)).
- Names are `[a-z0-9-]`: `code-<repo>` for the default branch,
  `code-<repo>-<branch-slug>` for others (`code-myrepo-2-4`).
- A code namespace has `kind=code`. It holds the repository's team file rules, written by
  its members, and its design decisions, and is hidden from memory pickers. Access follows
  the usual grant rules ([identities and namespaces](../../concepts/identities-and-namespaces.md)).

What the index holds, per namespace:

| Unit                                                            | Table                                                 | Produced by                                                             |
| --------------------------------------------------------------- | ----------------------------------------------------- | ----------------------------------------------------------------------- |
| files and their last parse                                      | `code_files`                                          | fast tier                                                               |
| chunks (functions, class skeletons, file headers, doc sections) | `code_chunks`                                         | fast tier; embeddings also by `code_embed_recovery`                     |
| symbols (definitions, signatures, spans)                        | `code_symbols`                                        | fast tier and compiler tier                                             |
| edges (calls, inherits, overrides, includes, …)                 | `code_edges`                                          | fast tier and compiler tier                                             |
| test → code mapping                                             | `code_test_map`                                       | `code_graph_stats` worker, `loom code crossref`, `code_coverage_import` |
| merged PRs, reviews, issues                                     | `code_pr_history`, `code_pr_reviews`, `code_gh_items` | `code_pr_history` worker                                                |
| per-PR context packs                                            | `code_context_packs`                                  | fast tier                                                               |
| watermarks and worker state                                     | `code_index_state`                                    | every code worker                                                       |
| query traces and outcomes                                       | `code_search_trace`, `code_search_outcome`            | every read op, `code.outcome`                                           |

## Two tiers

Structure is extracted twice. Each symbol and edge names its tier (`tier`: `scip` or
`treesitter`). Where both tiers hold the same row, the compiler row wins.

- **Fast tier.** The `code_ingest` worker diffs the branch from its watermark to the
  mirror's fetched tip and re-parses changed files with tree-sitter and the language
  lanes. It writes chunks, symbols and a heuristic call graph: a call bound in the same
  file has confidence 1.0, through the enclosing class 0.8, by a repository-wide name
  match 0.6. A call it cannot bind is declined, not guessed. Until
  `LOOM_CODE_READY_EMBED_COVERAGE` (0.95) of chunks carry a vector, `code.search`
  answers from its lexical legs and says so.
- **Compiler tier.** SCIP indexes from `scip-clang` (C/C++), `scip-typescript`,
  `scip-python` and `scip-go`, run by the `code_scip_*_delta` workers, with
  `code_scip_full` seeding and re-indexing C/C++ entries (see
  [code index operations](../../operations/code-index-operations.md#compiler-tier)). An
  external producer can upload with `code.scip_ingest`. Java and Scala get their compiler
  tier that way only: `scripts/scip_harness/run_jvm_delta.sh` runs `scip-java` and the
  SemanticDB compiler plugin over each Maven module and uploads the result. It gives
  exact call, override and inheritance edges. Its C/C++, Go and TypeScript steps and the
  JVM harness execute the repository's own build code; they run inside the
  [repository-job sandbox](../../operations/code-index-operations.md#repository-job-sandbox).

Why two: the fast tier is cheap, so a merge is searchable after one ingest pass. The
compiler tier needs a build environment and trails. Serving both, labelled, gives an
answer at once and an exact one when the compiler tier catches up.

### Workers

| Worker                                          | Default | Does                                              |
| ----------------------------------------------- | ------- | ------------------------------------------------- |
| `code_ingest`                                   | on      | fast tier, per merge; builds self-service entries |
| `code_embed_recovery`                           | off     | embeds chunks the ingest pass left unembedded     |
| `code_pr_history`                               | off     | merged PRs, reviews and issues from GitHub        |
| `code_scip_delta`, `code_scip_{ts,py,go}_delta` | on      | compiler-tier deltas per merge                    |
| `code_scip_apply`                               | off     | applies staged SCIP deltas                        |
| `code_graph_stats`                              | off     | weekly PageRank, degrees, the test map            |
| `code_summary`                                  | off     | weekly LLM file and module summary cards          |
| `code_backport_gaps`                            | on      | nightly backport report; needs `code_pr_history`  |
| `code_coverage_notify`                          | on      | delivers `code.coverage.watch` events             |

Settings and intervals are in the [workers reference](../../reference/workers.md) and
the [configuration reference](../../reference/configuration.md#code).

> **Note: the extractor stamp.** Rows are content-addressed, so an unchanged file
> re-ingests to the same rows even after the extractor code changes. A hash of the
> extractor modules and grammar versions (the stamp) closes that gap: when it moves,
> `code_ingest` re-derives the affected stage for every file in that language family,
> in paced batches. A code change to an extractor module therefore re-indexes every
> repository on the next deploy; comments and docstrings are outside the stamp. Lane
> parsers outside the stamp (TypeScript, Rust, Go, Java, …) need
> `loom code backfill --paths-file` instead. An
> hourly reconciliation also re-ingests files whose rows predate their last change.
> Details: [code index architecture](../../architecture/code-index-architecture.md).

## Language support

A file's language comes from `treesitter.lang_for_path` (C/C++, Python, shell, SQL,
docs, config), then `lang_detect.LANG_BY_EXTENSION` for the lane languages, then
shebangs and shell detection. "Edges" are what `code.callers` / `code.callees` walk.
`code.impact` adds linked tests and co-change partners, so a language without call edges
still gets file-level impact.

| Language (extensions)                                                                  | Symbols                | Fast-tier edges                                                                                                     | Compiler tier                  |
| -------------------------------------------------------------------------------------- | ---------------------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------ |
| C / C++ (`.c`, `.cc`, `.cpp`, `.cxx`, `.h`, `.hpp`, `.hxx`, `.ipp`, `.inl`)            | yes                    | calls, includes, inherits, overrides                                                                                | `scip-clang`                   |
| Python (`.py`, `.pyi`, `.pyw`, `.ipynb` code cells, `python` shebang)                  | yes                    | calls, imports, inherits, overrides                                                                                 | `scip-python`                  |
| TypeScript / JavaScript (`.ts`, `.tsx`, `.mts`, `.cts`, `.js`, `.jsx`, `.mjs`, `.cjs`) | yes                    | calls (including `new`), imports, inherits, overrides                                                               | `scip-typescript`              |
| Vue, Svelte, Astro components                                                          | yes                    | as TypeScript / JavaScript, from the script block                                                                   | —                              |
| Angular component templates (`.component.html`)                                        | yes                    | the component as one unit                                                                                           | —                              |
| Go (`.go`)                                                                             | yes                    | calls, inherits (interface embedding, structural implementation); SQL islands                                       | `scip-go`                      |
| Rust (`.rs`)                                                                           | yes                    | calls, `use` imports, inherits (trait impls)                                                                        | —                              |
| Java (`.java`)                                                                         | yes                    | calls, `import` includes (Java, Kotlin and Scala files), inherits; SQL islands; Spring, JAX-RS and Micronaut routes | `scip-java` (uploaded)         |
| Shell (`.sh`, `.bash`, `.bats`, shebang, rc files)                                     | yes                    | calls (commands), `source` includes                                                                                 | —                              |
| Prisma (`.prisma`)                                                                     | yes                    | model relations                                                                                                     | —                              |
| Protocol Buffers (`.proto`), FlatBuffers (`.fbs`)                                      | yes                    | imports, type uses                                                                                                  | —                              |
| Thrift IDL (`.thrift`)                                                                 | yes                    | includes, type uses, service `extends`                                                                              | —                              |
| Go templates and Helm charts (`.tpl`, `.tmpl`, `.gotmpl`, templated manifests)         | yes                    | template calls                                                                                                      | —                              |
| Terraform / HCL (`.tf`, `.tfvars`, `.hcl`), Kubernetes manifests                       | yes                    | references (`reads`)                                                                                                | —                              |
| Jsonnet (`.jsonnet`, `.libsonnet`)                                                     | yes                    | calls, imports                                                                                                      | —                              |
| Lua (`.lua`)                                                                           | yes                    | calls, `require` includes                                                                                           | —                              |
| Ruby (`.rb`, `.rake`, `.gemspec`, `Gemfile`, `Rakefile`)                               | yes                    | calls, `require` includes, inherits (superclasses, mixins); SQL islands                                             | —                              |
| C# (`.cs`)                                                                             | yes                    | calls (including `new`), inherits (base lists); no import edges                                                     | —                              |
| Kotlin (`.kt`, `.kts`)                                                                 | yes                    | calls, `import` includes (Kotlin, Java and Scala files), inherits                                                   | —                              |
| Swift (`.swift`)                                                                       | yes                    | calls, inherits (superclasses, protocols, extensions); no import edges                                              | —                              |
| PHP (`.php`)                                                                           | yes                    | calls (including `new`), `use`/`require` includes, inherits (bases, traits)                                         | —                              |
| GraphQL schemas (`.graphql`, `.gql`)                                                   | yes                    | type uses, inherits (`implements`)                                                                                  | —                              |
| TLA+ (`.tla`, TLC configs), CMake (`CMakeLists.txt`, `.cmake`)                         | yes                    | includes; TLA+ operators; the CMake link graph                                                                      | —                              |
| Markdown and docs (`.md`, `.mdc`, `.mdx`, `.rst`, `.html`, `.htm`)                     | sections (`.md` only)  | relative links, backticked names as `reads` to the code                                                             | —                              |
| SQL (`.sql`)                                                                           | with a switch          | table references, with statement records on                                                                         | —                              |
| Host files (Dockerfile, Makefile, Jenkinsfile, CI YAML)                                | with a switch          | invoked scripts                                                                                                     | —                              |
| Scala (`.scala`)                                                                       | from the compiler tier | none; chunked for search and grep                                                                                   | `semanticdb-scalac` (uploaded) |
| Other source languages (Dart, Elixir, Zig, Clojure, …)                                 | no                     | text search only: chunked for search and grep                                                                       | —                              |
| Config, CSS and other text files                                                       | no                     | none; chunked for search and grep only                                                                              | —                              |

Switches (all need a `loom code backfill --paths-file` of the affected tree when turned
on for an existing namespace):

| Setting                           | Default | Effect                                                            |
| --------------------------------- | ------- | ----------------------------------------------------------------- |
| `LOOM_CODE_SQL_STATEMENT_RECORDS` | off     | `.sql` as statement records instead of line windows               |
| `LOOM_CODE_PY_SQL_ISLANDS`        | off     | SQL inside Python becomes statements and table edges              |
| `LOOM_CODE_SHELL_ISLANDS`         | off     | SQL strings in shell tests become statements                      |
| `LOOM_CODE_HOST_ISLANDS`          | off     | Dockerfile, Makefile, Jenkinsfile and CI YAML jobs become symbols |

`code.coverage` reports what one namespace holds per language and tier. Read it before
trusting callers or impact for a language. Each language row carries `tier`: `compiler`,
`fast` or `text_search_only`. `text_languages` names the source languages present only as
text (`lang_text.TEXT_SOURCE_LANGUAGES` lists them): search and grep find them, and no
symbol or caller does. A language read as text before this build parsed it is listed as
"(not re-read yet)", and its `next_step` is the command that re-reads it. A repository's
**Health** tab in the dashboard shows the same: a Tier column in its coverage table, the
languages searched only as text below it, and the re-read command beside a language not
re-read yet. Adding a language:
[adding language support](../../development/adding-language-support.md).

A C# `using` names a namespace and a Swift `import` names a module, not a file, so
neither lane records import edges. A C# partial class is one symbol per file that
declares it, and each holds only the members its own file declares. A Swift extension is
a symbol of its own, of kind `type_extension`, under the name of the type it extends: its
members read as the type's, and its protocol conformances inherit from it. An extension in
another file holds only the members that file declares. A construction or a conformance
never binds to an extension, so `Date()` in a repository that extends `Date` names no
repository symbol.

A Kotlin or Java `import` names a file under the importing file's source root, the Java,
Kotlin or Scala root beside it, and, from a test source set, the main roots
(`src/test/kotlin` → `src/main/kotlin`, `src/main/java`, `src/main/scala`), so Kotlin code
that imports a Java class has an include edge to its `.java` file, and a test that imports
a main class has one to the main file. A name before a nested class is tried as a file only
when it starts upper-case. In a project that leaves its common root package out of its
directories, as Kotlin recommends for pure Kotlin code (`src/main/kotlin/model/Item.kt` in
`com.acme.inventory.model`), an import under that package names the file whose path leaves
it out the same way. An import of a top-level function names a file only when the file is
named after the function. A Kotlin extension function is a member of its receiver type
(`String::slug`), a companion object's members are members of its class, and code outside
every definition, such as a Gradle script's top level, calls from no unit.

A Java class's `extends` and `implements` names are `inherits` edges. A base binds only to a
type in a file its name can come from: the file its import names, or a file named after it
in the class's own package or in a package the file imports with `*`. A name a library
import, a library `*` import or `java.lang` gives (`extends RuntimeException`,
`implements CrudRepository` from Spring Data) is no edge, even where the repository has a
type of that name in another package or another language. A base named like a `java.lang`
type (`Record`, `Module`, `Process`) is no edge unless the file imports it by name or
declares it, also when the class's own package declares a type of that name. A base written
with its outer types (`extends RecyclerView.ViewHolder`) binds only to a type of that chain,
never to a nested `ViewHolder` of the class's own file, and a type the file itself declares
is a base only where Java's scope reaches it (a top-level type, or a member of a type
enclosing the class). A class nested in a type that extends or implements another binds a
base only to a type declared inside the nearest such type, because a member type that type
inherits can be the one Java binds: in `class LruMap<K, V> extends AbstractMap<K, V>`, a
nested class's `implements Entry<K, V>` is no edge, since `Entry` may be the `Map.Entry`
that `LruMap` inherits. A class declared inside an anonymous class or an enum constant's
body gets no `inherits` edge to its bases. A class declared inside a method, an initializer
or an anonymous class is no base outside that block, and its own base named like such a
class is no edge. A base written with its package (`extends org.lib.Base`), a base declared
in a file not named after it, and a base from another build module are no edge. In a file
holding syntax the parser does not read, such as an `import module` declaration, a statement
before `super(…)`, or a template's `${…}` placeholders or `<#…>` directives, a base binds
only to a type the file declares: an import the parser could not place is invisible, so the
index cannot tell which package the base comes from. `code.index_errors` does not list such
a file: its parse succeeds, and its symbols and calls are read. `code.callers` on a Java
class includes its methods' callers, and on an override the callers of the base method it
overrides. Java calls have no receiver types: a call through a variable typed as the base
(`void go(Base b) { b.run(); }` in another file) binds only when the method's name is unique
in the repository, so with an override present it is listed as a candidate site
(`include_ambiguous`), not as a caller. Until the Java files are re-read ("After upgrading",
below), `code.callers` on a Java override answers `lower_bound` with
`dispatch_seeds_missing`, a cause that also stays after the re-read on an override whose
base the index does not find.

A PHP `use` resolves to the file PSR-4 would load, guessed without the autoload map:
`App\Models\Order` is `App/Models/Order.php`, `app/Models/Order.php`, `Models/Order.php`,
`models/Order.php`, then `Order.php`, each under the importing file's directory, its
ancestors and the root, nearest first. A class from a package the repository does not hold
resolves to nothing, unless a file at the end of its path (`Eloquent/Model.php` or
`Model.php` for `Illuminate\Database\Eloquent\Model`) is under the importing file's
directory, an ancestor or the root; then the edge names that file. A `require` or
`include` of a literal path resolves beside the file when it starts with `./` or `../` or
is joined to `__DIR__` or `dirname(__FILE__)`, and under the same directories otherwise;
`require 'helpers'` names a file called `helpers`, not `helpers.php`. A bare call (`b()`)
binds a free function and a call on an object or a class (`$a->b()`, `A::b()`) a method of
any class: the class `A::b()` names is not read, as a receiver's type is not, so a facade
call such as `Auth::user()` binds the repository's only `user()` method. A name a
`use … as` declares binds the class or function it imports: after
`use Illuminate\Routing\Controller as BaseController`, `extends BaseController` names
`Controller`, not the repository's own `BaseController`. PHP names bind as written, though
PHP itself reads function and class names whatever their case.

C#, PHP and Java files carry the HTTP routes they serve as `http_route` facets named
`<METHOD> <path>`, as TypeScript, JavaScript and Python files do, which `code.tests_for`
reads:

- C#: ASP.NET Core attribute routes under their controller's `[Route]`, with `[controller]`
  and `[action]` filled in lower case, and minimal-API `MapGet` … `MapMethods` calls under
  their `MapGroup` prefixes.
- PHP: Laravel registrations under their group prefixes (`routes/api.php` under `/api`),
  a resource route as each of its actions, its parameter written `{id}`
  (`GET /photos/{id}`), and Symfony route attributes and annotations under their class
  prefix.
- Java: Spring `@RequestMapping`/`@GetMapping` … under the class's `@RequestMapping`,
  JAX-RS `@Path` with `@GET` …, Micronaut `@Controller` with `@Get` …, and Spring
  functional `RouterFunction` routes of `@Bean` methods under their `nest(path(…))`
  prefixes, in a file that imports the framework.

A parameter keeps its name without its constraint or optional mark (`{id:int}`, `{id?}` and
`{id<\d+>}` are `{id}`), and a route whose path is not a string literal (in Java: neither a
literal nor a constant of the class or of a class enclosing it) is left out. A C#
controller with no `[Route]` of its own that derives from a class other than `Controller` or
`ControllerBase` keeps only its absolute templates, since the `[Route]` it may inherit is not
read; an abstract or generic C# class's routes that name `[controller]`, and an abstract
Symfony class's routes, are left out, since each class derived from it serves them under its
own name or prefix, which is not read; a `Map*` call on a `RouteGroupBuilder` parameter is
left out, since the prefix its caller gives the group is not read; and a Laravel resource
route expands to every action whatever `only` or `except` keep. A file keeps its first 400
routes.

The index reads Java routes with these limits:

- **Classes.** The index reads no route from an interface, an abstract class, a generic
  class, a class declared inside a method, or a nested class not declared `static`. It reads
  none from a Spring class without `@RestController` or `@Controller`, whatever
  mappings it carries: such a class may be the base of a controller that serves its methods
  under the controller's own prefix. It reads none from a Spring Data REST controller
  (`@RepositoryRestController`, `@BasePathAwareController`). It reads none from a Spring
  controller with no `@RequestMapping` of its own that extends a class, implements an
  interface, or carries an annotation outside this list, because a superclass, an interface
  or a composed annotation can give it a prefix the index does not read: `@RestController`,
  `@Controller`, `@ResponseBody`, `@CrossOrigin`, `@ResponseStatus`, `@SessionAttributes`,
  `@Validated`, `@Transactional`, `@PreAuthorize`, `@PostAuthorize`, `@Secured`,
  `@RolesAllowed`, `@PermitAll`, `@DenyAll`, `@Profile`, `@Lazy`, `@Scope`, `@Primary`,
  `@Order`, `@Timed`, `@Observed`, `@Tag`, `@Tags`, `@Api`, `@Hidden`,
  `@SecurityRequirement`, `@SecurityRequirements`, `@Slf4j`, `@Log4j2`, `@Log`,
  `@CommonsLog`, `@RequiredArgsConstructor`, `@AllArgsConstructor`, `@NoArgsConstructor`,
  `@Getter`, `@Setter`, `@Deprecated` and `@SuppressWarnings`, each matched by its simple
  name. It reads no path from configuration (`${…}`) or from a constant declared outside
  the class and the classes enclosing it, and no Spring mapping whose `method` names a verb
  other than `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD` or `OPTIONS`, or a value it
  cannot read.
- **Functional routes.** The index reads a functional route only in the one `return`
  statement of a `@Bean` method that returns a `RouterFunction` and whose name its class
  declares once, in a class annotated `@Configuration`, `@Component`,
  `@SpringBootApplication`, `@SpringBootConfiguration` or `@AutoConfiguration` that
  extends no other class and sits in no class that does: a member a superclass declares in
  another file can hide the DSL's names or share the method's bean name. It reads none
  from a `@Bean` method with two `return` statements, wherever they sit, or from a
  `() -> { … }` lambda in it with two. It reads none from a router value held in a
  variable or a field, passed to a helper method or to a method or function of another
  class, built in another method of the same class, or built outside a method: Spring
  serves such a value under whatever prefix it is later composed into, and Java picks the
  method a call runs, inherited ones included, by its arguments. So a builder kept in a
  variable (`var b = route(); b.GET(…); return b.build();`), a variable added at the root
  (`route().add(users)`), a route wrapped by a helper (`secured(route(…))`) and routes
  built in a helper of the same class (`route(GET("/a"), …).and(userRoutes())` gives
  `GET /a` only) give none. Under a `nest` it reads routes only when the predicate is one
  `path(…)` or a combination of `accept`, `contentType`, `headers`, `method`, `queryParam`
  and `all`, and it reads a verb only as a route's own predicate, never as a `nest`
  predicate or a predicate held in a variable. It counts a bare `route`, `nest`, `path` or
  `GET` only under its static import (`import static …RouterFunctions.*`,
  `…RequestPredicates.*`), and only when no method of the file has that name and no single
  `import static` of another class imports that name. It counts a qualified call
  (`RouterFunctions.route(…)`) only when the file imports `RouterFunctions` or
  `RequestPredicates` by name (`import …server.RequestPredicates;`) or the call writes the
  package, and the file declares nothing of that name: under only `import …server.*`, a
  class of that name in the file's own package would take precedence. It reads no
  functional route from a file too large for its step bound: more than about 1,500
  registrations written as chains, or about 500 inside builder lambdas.
- **Files the parser does not fully read.** The index reads no route from a Java file
  holding syntax its parser does not read, such as an `import module` declaration, a
  statement before `super(…)`, or a template's `${…}` placeholders or `<#…>` directives: in
  a partly read file it cannot tell that a clause or a statement it checks for is absent.
  `code.index_errors` does not list such a file, because its parse succeeds and its symbols
  and calls are read. Across a repository group, `code.callers` and `code.impact` on a
  handler whose route the index skipped answer the `cross_repo.note` that the index holds
  no route for it and does not see a route it skipped, never that it serves none.
- **Prefixes set outside the file.** The index does not read the context path,
  `@ApplicationPath` on another class, Micronaut's `context-path` or Spring's
  `addPathPrefix`, and writes the routes under such a prefix without it. It reads no route
  from a router value passed to a function of another class, which may nest it under any
  prefix.
- **Handler links.** The index links a functional route to its handler only through a
  method reference of the handler's type, written `UserHandler::list` or through a
  parameter of the registering method declared once with that type (`UserHandler h` …
  `h::list`), as an argument of the route's call after its verb, and only when no other
  type of the repository has the handler type's simple name. It links none for a handler
  held in a field or in a variable the method's body declares (a local, a loop variable,
  a lambda parameter), referenced through `this` (`this::list`), named on a later line
  than the route's verb or wrapped in another call, none on a line that registers two or
  more routes or holds two or more method references, and, in a method longer than
  `LOOM_CODE_CHUNK_MAX_CHARS` (6,000 characters by default), which the index splits into
  chunks, none through a parameter after the first chunk. It links a handler of a library
  type to a repository type that has the same simple name and a method of the same name.

**After upgrading** to a build with a new language lane, files indexed before the lane
existed stay text until re-read. Run
`loom code backfill --org <org> --namespace <ns> --languages <lane> --embed` once per
namespace (an operator command,
[code index operations](../../operations/code-index-operations.md)), for C#
`--languages csharp`, for Kotlin `--languages kotlin`, for Swift `--languages swift` and for
PHP `--languages php`; `code.coverage` names each language not re-read yet. After upgrading
to a build that resolves JVM imports, reads Java inheritance or reads Java routes, re-read
the Java and Kotlin files once per namespace with `loom code backfill --paths-file` at the
indexed commit (an operator command,
[code index operations](../../operations/code-index-operations.md#repairs)); one run after
the newest such build covers the earlier ones. `code.coverage` and the Health
tab do not show whether this step ran, and no other answer does; when unsure, run it again,
which is harmless.

## How an agent uses it

```mermaid
flowchart LR
  Q["question in words"] --> S["code.search / code.ask"]
  G["exact string"] --> R["code.grep"]
  S --> Y["code.symbol"]
  R --> Y
  Y --> C["code.callers"]
  C --> I["code.impact (diff)"]
  I --> P["code.pr_check"]
  P --> O["open the PR"]
```

1. **Find.** `code.search` for a question in words, `code.grep` for a string you hold.
   Each hit names its enclosing unit, so you rarely open the file.
2. **Pin the symbol.** `code.symbol` returns definition, signature, body and recent
   PRs, led by the definition's callers, tests and changing PRs (`lead`).
3. **Walk the graph.** `code.callers` with `depth` hops. Read `epistemic` to know
   whether the list is exact or a lower bound.
4. **Measure the change.** `code.impact` with `files` or a unified `diff` returns the
   touched symbols, the tests that reach them, and `co_change_missing`.
5. **Check for a duplicate.** `code.pr_check`: `verdict` is `duplicate_of`, `related`
   or `none` ([history-and-prs.md](history-and-prs.md)).

These are the ops the `coding` toolset lists. `code.callees` and `code.test_gate` are
callable by name or through `loom_op`. Report what you did with the hits through
`code.outcome` (every result carries a `trace_run_id`).

Clients:

- The Claude Code and Codex plugins ([claude-code.md](../integrations/claude-code.md),
  [codex.md](../integrations/codex.md)) resolve the checkout's remote to its code
  namespace, send `X-Loom-Code-Scope: <org>/<namespace>` and list `?toolset=coding`.
  In an indexed checkout their code hook, by default, refuses two kinds of call with
  the index's answer: a whole-file read of a file over 800 lines, with the file's
  declarations, and a one-file grep for a symbol, with its definition, once per symbol
  per session. It answers only for files unchanged since the indexed commit: a file
  changed by a commit since then, by an edit or that git does not track runs locally,
  and so do targeted reads, tree-wide greps and any call the index does not answer in
  full. With
  `LOOM_SHUNT_READ_CAP` set, a ranged read longer than the cap is refused with the
  declarations in its span, at most twice per file per session. The index holds merged
  commits, never uncommitted or unpushed work.
- The `loom-code` skill (`skills/loom-code/SKILL.md`) is the routing guide for other
  Agent-Skills clients.
- The [grep shim](../integrations/grep-shim.md) annotates `grep` / `rg` output with each
  hit's enclosing function.
- In a pipeline, call the ops at fixed steps (triage, ownership, backport presence).
- A person walks the same graph from the repository's **Explore** tab in the dashboard
  ([clip](../../assets/screenshots/clip-code-callers.webm)):

  ![A repository's Explore tab: payments.fx.convert with its definition and callers](../../assets/screenshots/code-callers.webp)

  The repository's **Agent use** tab shows how coding agents used the index: what the code
  hook answered, what ran locally and why, and what the agent did after an answer
  ([the Agent use tab](agent-use.md#the-agent-use-tab)).

If you expose `code.grep` to your own model, pass `as_of`, `abstain_code`, `note` and
`coverage_floor` with the hits. A model that sees only matches cannot tell an empty
index from an empty repository.

## Reading an answer

Every operation answers with its own typed schema, over HTTP and MCP alike, so an agent
reads fields rather than prose. A `code.search` answer, trimmed:

```json
{
  "results": [
    {
      "path": "src/quota/limiter.cpp",
      "start_line": 412,
      "end_line": 468,
      "symbol": "acme::RequestLimiter::admit",
      "kind": "function",
      "description": "Charges a request against its tenant's window and rejects it once the quota is spent.",
      "tested": true,
      "next": "code.symbol name=acme::RequestLimiter::admit"
    }
  ],
  "next_cursor": "eyJjIjoiN2Q0…",
  "has_more": true,
  "abstain": false,
  "retrieval_risk": "low",
  "retrieval_confidence": 0.71,
  "as_of": { "branch": "main", "status": "fresh", "commit": "4be19c07a" },
  "trace_run_id": "8f0e2c41…"
}
```

`code.symbol` answers definitions with their signature and index tier; `code.callers`
answers call-graph edges with `epistemic` (`exact` or `lower_bound`) and its `causes`;
`code.impact` answers the affected symbols, tests and files; `code.ask` answers prose
inside a structured response with citations. The Python and TypeScript SDKs carry types
generated from the same schemas.

- **Freshness.** Inspect `as_of.stale` when the answer returns `as_of`. Otherwise use
  `code.index_status` and the relevant tier's watermark; missing metadata is unknown.
  A completed first build does not establish freshness
  ([freshness.md](freshness.md#the-as_of-block)).
- **`abstain_code` before the hits.** An abstain is a statement about the question:

  | `abstain_code`                                 | Meaning                                                                               | Do                                         |
  | ---------------------------------------------- | ------------------------------------------------------------------------------------- | ------------------------------------------ |
  | `""`                                           | answered                                                                              | read the results                           |
  | `no_match`                                     | the literal occurs in no indexed chunk in the scope sent                              | widen the scope; check `coverage_floor`    |
  | `identifier_absent`                            | the identifier missed the symbol table and appears in no indexed chunk                | check the spelling and the branch          |
  | `not_covered`                                  | `path_prefix` lies outside the indexed prefixes (`note` lists them)                   | read locally                               |
  | `pattern_too_broad`                            | a `code.search pattern=` matched more than `LOOM_CODE_SEARCH_PATTERN_MAX_FILES` files | add `langs` / `path_globs` / `path_prefix` |
  | `below_threshold`, `low_calibrated_confidence` | nothing the search trusts for the question                                            | rephrase, or grep an identifier you hold   |
  | `off_domain`                                   | no file of this namespace is near the question                                        | check the namespace                        |

- **`retrieval_risk`** (`low`, `medium`, `high`, `abstain`) bands
  `retrieval_confidence`, the search's estimate that the index holds an answer to the
  question. `low`: the best semantic match is about as close as a confident hit for
  the embedding model. `high`: it is little closer than unrelated text, as is usual
  for a question about another repository, though some of those still read `low`. A
  search with no semantic leg reads `medium`. `abstain`: the search abstained, which
  it decides apart from the confidence (`abstain_code` says why). The band does not
  say which result is right: verify the results at any band
  ([how it is computed](../../architecture/code-index-architecture.md#query-patterns)).
- **Coverage is a floor.** `coverage_floor: true` means the index holds every chunk the
  chunker admitted, not every byte. Files over `LOOM_CODE_INGEST_MAX_FILE_BYTES`,
  vendored and generated trees, and excluded paths are absent. An empty grep does not
  prove absence. A `path_prefix` naming one file asks only that file.
- **Structural ops answer with a verdict.** `code.impact`, `code.outline` (`verdict`)
  and `code.verify` (`index_verdict`) say why an empty walk is empty:

  | Verdict             | Meaning                                                              | `abstain` |
  | ------------------- | -------------------------------------------------------------------- | --------- |
  | `no_indexed_paths`  | no path in the request declares anything (tests, data, config, docs) | false     |
  | `no_seeds_in_hunks` | every hunk falls outside every function                              | false     |
  | `no_static_callers` | the seeds resolved and nothing calls, inherits or overrides them     | false     |
  | `not_covered`       | a source path the index does not hold                                | true      |
  | `no_match`          | nothing resolved and the index cannot say why                        | true      |

  The first three are answers; no fallback grep is needed.

- **`epistemic`.** `code.callers` and `code.impact` answer `exact` when the compiler
  tier covers every seed file, no call site named like a seed was declined, no
  override seed lacks its base, and no file in the namespace is marked stale because the
  compiler tier skipped its document (it may hold a caller no edge shows). Otherwise
  `lower_bound`, with `causes`:
  `unresolved_calls`, `ambiguous_calls`, `dispatch_seeds_missing`,
  `treesitter_only_files`, `external_calls`, `ctor_edges_absent`, `scip_stale_files`,
  `truncated`, `contract_match`, `cross_repo_not_searched:<group>`. The last two come
  from a target with a contract key (an HTTP route it serves, an IDL type or method it
  defines, a published package it is in), which makes the answer `lower_bound` even when
  the conditions above hold: given `repo_group`, the causes end with `contract_match`;
  without it, in a namespace a group holds beside another repository, they end with
  `cross_repo_not_searched:<group>`
  ([callers in other repositories](repository-groups.md#callers-in-other-repositories)).
  History answers are always `lower_bound`. No static index sees dispatch through
  function pointers.
- **Enclosing unit.** Grep hits carry `scope`, `scope_start_line`, `scope_end_line`;
  search hits carry `symbol`, `start_line`, `end_line`.
- **Literal cost.** Literals are answered from a 3-gram index. A rare identifier is
  cheap; a common word or a pattern under three characters touches most of the
  namespace. Use the most specific token you hold, and `mode: "files"` first on a broad
  one.

## Limits

- Only merged code on configured branches. Your working tree is yours to grep: the
  code hook answers only for files unchanged since the indexed commit, and never lays
  your changes over the index.
- The index does not check code as you edit: your editor's diagnostics do.
- The fast-tier graph binds by name and declines ambiguous sites. Languages without a
  compiler tier never answer `exact`.
- Open pull requests are not indexed. `pr_number` on `code.callers` / `code.impact`
  overlays one open PR's post-image when the mirror holds its head
  (`git_fetch_pr_heads`); those edges carry tier `overlay`.
- Renames are planned, never applied on the server: `code.rename_plan` answers a diff
  that you apply to your checkout ([rename a symbol](../../guides/rename-a-symbol.md)).
  Moving a definition or changing its signature is out of its scope.

## Troubleshooting

Start with `code.index_status` (watermarks, lags, tiers, worker errors) and
`code.coverage` (what the namespace holds).

| Symptom                                    | Cause                                                     | Fix                                                                   |
| ------------------------------------------ | --------------------------------------------------------- | --------------------------------------------------------------------- |
| a symbol you just added is not found       | uncommitted, unpushed, or not yet ingested                | grep your tree; `code.index_status` shows the lag                     |
| `lag_commits: 0` but merges are missing    | the mirror stopped fetching                               | `clone_fetched_at` / `fetch_overdue`, then `/v1/admin/workers.status` |
| a fix you know exists is not found         | wrong branch namespace                                    | `code.grep mode=presence namespaces=[…]`                              |
| `AUTH_INSUFFICIENT` on every `code.*` call | the token does not name the code namespace                | join the repository, or mint with `--namespaces`                      |
| a call that names no namespace is refused  | no `X-Loom-Code-Scope` header and no deployment default   | pass `namespace`, or set `LOOM_CODE_ORG` / `LOOM_CODE_NAMESPACE`      |
| no code tools in the MCP list              | the `core` toolset without `LOOM_MCP_CODE_TOOLS=true`     | mount `?toolset=coding`, or set the flag                              |
| `code.search` says lexical-only            | embedding coverage below `LOOM_CODE_READY_EMBED_COVERAGE` | enable `code_embed_recovery`; watch `embedding_coverage`              |
| callers look incomplete for a language     | the language has only the fast tier                       | read `epistemic` / `causes`; `code.coverage` shows the `scip` column  |
| every namespace re-indexing after a deploy | an extractor module changed (the stamp moved)             | expected; progress is in `code_index_state`                           |
| a self-service repository stuck in `error` | clone or first index failed                               | read `stage_detail` on `code.repos`                                   |

Operator signals (tier lag, stale files, failed passes) are in
[code index operations](../../operations/code-index-operations.md).

## Related

- [repository questions](../../guides/repository-questions.md): calibration, documentation retrieval and answer completeness
- [operations.md](operations.md): every `code.*` op by task
- [freshness.md](freshness.md): `as_of`, commit coverage, CI refresh
- [repositories.md](repositories.md): adding a repository, branches, who can read
- [repository-groups.md](repository-groups.md): named sets of an org's repositories and who edits them
- [agent-use.md](agent-use.md): what code hooks record, which clients have one, the adoption report (`code.agent_use`), its sessions and one session's timeline
- [history-and-prs.md](history-and-prs.md): PR history, backports, bisect
- [tracker/overview.md](../tracker/overview.md): issue, test and incident records linked to a repository
- [operations reference](../../reference/operations.md#code): generated arguments
