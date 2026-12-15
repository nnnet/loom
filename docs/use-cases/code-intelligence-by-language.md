---
title: "ClickHouse Loom: code index by language"
description: ClickHouse Loom's code index answers definition, caller and impact questions in the languages a repository holds, with a compiler tier for C++, Python, TypeScript and Go.
seo:
  title: "ClickHouse Loom: code index by language"
---

# ClickHouse Loom: code intelligence by language

ClickHouse Loom's code index answers a coding agent's structure questions in the languages a repository holds.

## Short answer

Use ClickHouse Loom when agents need definitions, callers and impact for the languages in the [language table](../features/code-index/overview.md#language-support). Every language with a parser gets the fast tier. C/C++, Python, TypeScript and Go can add a compiler tier that resolves names the way the compiler does. Other source languages are indexed as text, found by search and grep, with no symbols or callers. The published file-localization and caller numbers are not broken out by language. [Code index](code-intelligence.md#short-answer).

It answers where a symbol is defined, who calls it, and what a change touches.
Needs a repository added. The fast tier is parsed with tree-sitter grammars or
hand-written scanners. The full list of extensions and edges is the
[language support table](../features/code-index/overview.md#language-support), and the
compiler tiers' setup is in
[code index operations](../operations/code-index-operations.md#compiler-tier).

An answer names the tier behind it (`tier: "scip"` for the compiler tier, `"treesitter"`
for the fast tier), and `code.coverage` reports what a namespace holds per language and
tier: each language's `tier` (`compiler`, `fast` or `text_search_only`) and, in
`text_languages`, the source languages it holds only as text. Read it before trusting
`code.callers` or `code.impact` answers in a language you have not used Loom with.

## C and C++

Symbols, calls, includes, inheritance and overrides come from the fast tier; the
compiler tier (`scip-clang`) resolves overloads, templates and namespaces from the
project's build, so `code.symbol` with `uses_brief: true` on a qualified name such as
`DB::IMergeTreeDataPart::getBytesOnDisk` returns the one definition, its call-site count
and its top call sites with their enclosing functions, each marked `tier: "scip"`. The
compiler tier needs the project's CMake build setup.

## Python

Calls, imports, inheritance and overrides come from the fast tier, notebooks' code cells
included; the compiler tier (`scip-python`) resolves names across modules. In Loom's own
repository, `code.symbol` on `writer_actor` returns its definition in
`server/memory/app/provenance.py` with its signature and docstring at the compiler tier,
and `uses_brief: true` adds its call sites.

## TypeScript and JavaScript

Calls (including `new`), imports, inheritance and overrides come from the fast tier, as
do the script blocks of Vue, Svelte and Astro components; an Angular `.component.html`
template is indexed as one unit with its component. The compiler tier (`scip-typescript`)
resolves names through the project's `tsconfig.json`, `jsconfig.json` or `package.json`.

## Go

Calls, interface embedding and structural implementation come from the fast tier, and
SQL in Go strings becomes table references; the compiler tier (`scip-go`) resolves names
across packages, monorepos included.

## Rust and Java

Rust gets calls, `use` imports and trait implementations; Java gets calls, imports as
include edges (Java, Kotlin and Scala files), inheritance, Spring, JAX-RS and Micronaut
routes, and SQL in Java strings. Rust has the fast tier only; Java's compiler tier is an
uploaded `scip-java` run. In the fast tier, a call bound in the same file has confidence
1.0, through the enclosing class 0.8 and by a repository-wide name match 0.6, a call it
cannot bind is declined rather than guessed, and `code.impact` adds mapped tests and
co-change partners at file level.

## C# and PHP

C# gets calls (including `new`) and base-list inheritance, with no import edges: a
`using` names a namespace, not a file. PHP gets calls (including `new`), `use` and
`require` includes, and inheritance from base classes and traits; a `use` resolves to the
file PSR-4 would load, guessed without the autoload map. Both record the HTTP routes a
file serves as `http_route` facets named `<METHOD> <path>`, which `code.tests_for` reads:

- ASP.NET Core attribute routes under their controller's `[Route]`, and minimal-API
  `MapGet` … `MapMethods` calls under their `MapGroup` prefixes.
- Laravel route registrations under their group prefixes, a resource route as each of its
  actions.
- Symfony route attributes and annotations under their class prefix.

Both have the fast tier only.

## Kotlin and Swift

Kotlin gets calls, inheritance and `import` includes; an import of a Java or Scala class is
an include edge to its `.java` or `.scala` file, and a test's import of a main class is one
to the main file. Swift gets calls and inheritance from superclasses, protocols and
extensions, with no import edges: an `import` names a module. A Swift extension is a symbol
of its own whose members read as the extended type's. Both have the fast tier only.

## Scala

Scala (`.scala`, `.sc`) gets calls (constructions included) and inheritance, with members
named as its compiler tier names them (`Type.member`). A type name binds only to a type in a
file it can come from: its own package's, or a repository package's it imports with a
wildcard. Its compiler tier is an uploaded `semanticdb-scalac` run.

## Files indexed before an upgrade

C#, PHP, Kotlin, Swift and Scala files indexed before the server's build parsed them stay
text until an operator re-reads them with
`loom code backfill --org <org> --namespace <ns> --languages csharp --embed` (or `php`,
`kotlin`, `swift`, `scala`); `code.coverage` lists each such language as "(not re-read yet)"
with that command ([language support](../features/code-index/overview.md#language-support)).
Java and Kotlin files indexed before a build that resolves JVM imports, reads Java
inheritance or reads Java routes keep what an earlier build read from them until an
operator re-reads them with `loom code backfill --paths-file`
([code index operations](../operations/code-index-operations.md#repairs)); `code.coverage`
does not show this step. The Scala command re-reads the Scala files only: a repository that
also holds `.java`, `.kt` or `.kts` files re-reads those after it with
`loom code backfill --paths-file`.

## SQL and migrations

`.sql` files are indexed for search and grep by default. With
`LOOM_CODE_SQL_STATEMENT_RECORDS` on, each statement becomes a record with its table
references, so an agent asks which migrations and queries read or write a table. Turning
it on for a namespace already indexed needs a `loom code backfill --paths-file` of the SQL
files ([switches](../features/code-index/overview.md#language-support)).

## Infrastructure as code

Terraform and HCL, Kubernetes manifests, Helm charts and Go templates, Jsonnet, CMake,
Protocol Buffers, Thrift IDL and shell scripts are indexed with their references, includes and calls,
so an agent follows a Helm `include` to its `define`, or a Terraform reference to what it
names. Dockerfile, Makefile, Jenkinsfile and CI YAML jobs become symbols with
`LOOM_CODE_HOST_ISLANDS` on, after a backfill of those files when the namespace is already
indexed.

## Start

1. [Index a repository](../features/code-index/repositories.md). Which compiler tiers run
   for it is in [code index operations](../operations/code-index-operations.md#compiler-tier).
2. [Connect a coding agent](../getting-started/connect-a-coding-agent.md) on the `coding`
   toolset.
3. Ask a structure question; check `code.coverage` for the languages you rely on.

## Related

- [A code index for coding agents](code-intelligence.md)
- [Code operations](../features/code-index/operations.md)
- [Adding language support](../development/adding-language-support.md)
