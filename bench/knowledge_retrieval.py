"""Document retrieval quality of `knowledge.search` on a small labelled corpus.

The fixture (`bench/fixtures/knowledge_retrieval/`) is synthetic: handbooks of
four fictional products that share one heading layout, runbooks keyed by error
code, an old and a current version of one policy, design notes and meeting
notes. Each query names its relevant passages as (source_uri, answer text)
pairs: a hit is relevant when it comes from that document and its content holds
that text, so the labels survive a chunker change that keeps each answer inside
one chunk. Queries the corpus cannot answer carry no gold and measure how
similar the top hit still looks.

Two phases, run together by default into a fresh namespace that is erased when
the run ends. To compare arms on one ingest, ingest once into a namespace you
name, which is kept, and search it per arm:

    PYTHONPATH=$PWD .venv/bin/python bench/knowledge_retrieval.py \\
        --base-url http://localhost:7790 --namespace knowledge-retrieval-eval --phase ingest
    PYTHONPATH=$PWD .venv/bin/python bench/knowledge_retrieval.py \\
        --base-url http://localhost:7790 --namespace knowledge-retrieval-eval --phase search \\
        --param search_mode=hybrid --out /tmp/kr.json

A named namespace must start with `knowledge-retrieval-`, the prefix of every
namespace the harness writes, so it never touches anyone else's; it stays until
it is erased with the `loom namespaces-gc` command the ingest prints first. A
run's own fresh namespace (`knowledge-retrieval-run-…`) cannot be named. A
run records the server's embedding model and build (`instrument`) and refuses a
fake embedder.

`--param KEY=VALUE` (JSON value, or a plain string) sets one of the ranking
knobs of `knowledge.search` (`SEARCH_FIELDS`), so two arms differ by one flag;
the depth, scope, filters and order the harness fixes (`FIXED_FIELDS`) and any
other key are refused, and a search over a namespace that does not hold exactly the
fixture's documents fails the run. An arm that names no reranker runs with
`rerank="none"`, whatever the deployment default, and an arm whose reranker did
not run as it says fails (`check_reranked`).

Reports recall@1/5/10 (a query counts when any relevant passage is in the top k,
so a query listing two accepted passages counts either), MRR, all-gold recall@10
and passage-level nDCG@10 (both reward finding every listed passage; see
`score_query`), overall and per query kind, plus the mean cosine similarity of
the top hit on answerable and on unanswerable queries (every hit carries one, in
every mode). A hybrid or lexical arm whose lexical leg never fired fails the run.
The `freshness` and `multi` kinds hold three and five queries, so their per-kind
figures are coarse; a superseded policy ranked above the current one shows in a
freshness query's R@1, MRR and nDCG@10, not its R@5. Ingesting embeds 21
documents: a few cents with a hosted embedder, free with a local one.

Two arms are compared per query, not by their means. `--compare` reads `--out`
reports and asks no server: the first is the baseline, each other one a pass of
the treatment.

    PYTHONPATH=$PWD .venv/bin/python bench/knowledge_retrieval.py \\
        --compare /tmp/kr.json /tmp/kr_rerank_1.json /tmp/kr_rerank_2.json

It prints every report's metrics, overall and per query kind, and with a
treatment the mean of the treatments minus the baseline per query, with its
interval from `bench.bootstrap.paired_bootstrap` over each row's `cluster` (the
fixture's: the queries whose results move together, one question asked of each
product and the queries that share a gold chunk), and how many treatment scores
are below the baseline's. The lower bound is what a change ships on. Reports pair
by query `id`, only when their `instrument` names the same corpus, queries, chunk
count and embedder (`PAIRED_BY`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import secrets
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx

from bench._http import post_json
from bench.bench_namespaces import (
    SyncPost,
    erase_on_exit_sync,
    gc_command,
    register_bench_namespace_sync,
    remember_bench_namespace,
)
from bench.bootstrap import paired_bootstrap
from bench.quality import run_metadata
from server.knowledge.api.models_knowledge import KnowledgeSearchInput

FIXTURE = Path(__file__).parent / "fixtures" / "knowledge_retrieval"
KS = (1, 5, 10)
TOP_K = max(KS)


def digest(value: object) -> str:
    """A short digest of a JSON value, so two reports pair only over the same inputs."""
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()[:12]


def fixture_tag(docs: list[dict]) -> str:
    """A tag naming this version of the corpus, put on every ingested document so a
    search can tell an ingest of an older corpus from this one."""
    return f"fixture:{digest(docs)}"


def load_fixture(root: Path) -> tuple[list[dict], list[dict]]:
    docs = json.loads((root / "corpus.json").read_text())
    lines = (root / "queries.jsonl").read_text().splitlines()
    queries = [json.loads(line) for line in lines if line and not line.startswith("//")]
    return docs, queries


def relevant(hit: dict, gold: list[list[str]]) -> list[int]:
    """The indexes of the gold passages `hit` holds."""
    content = hit["content"]
    return [i for i, (uri, text) in enumerate(gold) if hit["source_uri"] == uri and text in content]


def score_query(hits: list[dict], gold: list[list[str]]) -> dict[str, float]:
    """Per-query metrics. A gold passage counts once, at the rank of the first hit that
    holds it. nDCG is passage-level: each passage discounted at that rank, over the
    ideal of one passage per rank, capped at 1 (a chunk holding two passages credits
    both at its rank). At the default chunk size every passage of one query sits in a
    chunk of its own, so the cap never applies there; compare nDCG across chunkings with that
    in mind."""
    found: dict[int, int] = {}
    for rank, hit in enumerate(hits, start=1):
        for g in relevant(hit, gold):
            found.setdefault(g, rank)
    first = min(found.values(), default=None)
    out = {f"recall@{k}": float(first is not None and first <= k) for k in KS}
    # `hits` is the top TOP_K, so every found passage is within it.
    out[f"all_gold@{TOP_K}"] = float(len(found) == len(gold))
    out["mrr"] = 1.0 / first if first else 0.0
    dcg = sum(1.0 / math.log2(r + 1) for r in found.values())
    ideal = sum(1.0 / math.log2(r + 1) for r in range(1, min(len(gold), TOP_K) + 1))
    out[f"ndcg@{TOP_K}"] = min(1.0, dcg / ideal) if ideal else 0.0
    return out


def mean_by_kind(rows: list[dict]) -> dict[str, dict[str, float]]:
    groups: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        groups["all"].append(r)
        groups[r["kind"]].append(r)
    out = {}
    for kind, items in sorted(groups.items()):
        keys = items[0]["metrics"].keys()
        out[kind] = {k: round(sum(i["metrics"][k] for i in items) / len(items), 3) for k in keys}
        out[kind]["n"] = len(items)
    return out


# Fields that define the measurement: the depth the metrics are computed at, what is
# searched, the filters that would score a subset of the corpus as the whole, and the
# order and its cursor: a page ordered by date is not a ranking these metrics score.
# `known_as_of` is one of those filters and stays unset: a record time reads the passages
# the namespace held at that instant, not the corpus `check_corpus` counted. `match` and
# `contains` are two more: the queries ask by meaning, and a search that keeps only the
# passages holding every word or a literal string is measured by the literal leg of
# `bench/documents_scale.py`. `include_hidden` stays unset too: it adds the passages an
# original hid, which no agent's search reads. `include_turns` lists a meeting hit's
# turns, which changes no ranking.
FIXED_FIELDS = (
    "top_k",
    "org",
    "namespace",
    "namespaces",
    "namespace_scope",
    "query",
    "match",
    "contains",
    "tags",
    "tags_every",
    "uri_prefix",
    "since_seconds",
    "since",
    "until",
    "session_ids",
    "source_classes",
    "formats",
    "block_types",
    "known_as_of",
    "live_sources",
    # The fixture promotes no definition, so `glossary` would add nothing to measure.
    "glossary",
    "glossary_namespaces",
    "order",
    "cursor",
    "include_hidden",
    "include_turns",
)
# The ranking knobs an arm may set. An allow-list: a field added to knowledge.search later
# is refused until it is named here, and the unit test fails until it is in one list.
SEARCH_FIELDS = frozenset(
    ("search_mode", "lexical_weight", "narrow_spans", "collapse_sections", "rerank", "brute_force")
)


def parse_params(pairs: list[str]) -> dict:
    """`KEY=VALUE` pairs as search fields; a key outside SEARCH_FIELDS is refused."""
    out = {}
    for pair in pairs:
        if "=" not in pair:
            raise SystemExit(f"--param {pair!r} needs KEY=VALUE")
        key, _, raw = pair.partition("=")
        if key in FIXED_FIELDS:
            raise SystemExit(
                f"--param {key} is refused: the harness fixes depth, scope, filters and order"
            )
        if key not in SEARCH_FIELDS:
            raise SystemExit(f"--param {key} is refused: not a ranking knob an arm may set")
        try:
            out[key] = json.loads(raw)
        except json.JSONDecodeError:
            out[key] = raw
    return out


# Every namespace the harness writes starts with this; a named one must too, so the
# harness never registers, fills or prints an erase command for anyone else's. A
# run's own fresh namespace has a sub-prefix a caller may not name, so no named run
# writes into a concurrent run's namespace.
PREFIX = "knowledge-retrieval-"


def require_real_embedder(instrument: dict) -> None:
    """Refuse a run whose server embeds with no model or a fake one: its numbers would
    measure trigram overlap, not retrieval."""
    model = instrument["embedding_model"]
    if not model or model.startswith("fake"):
        raise SystemExit(f"embedding model {model!r} is unknown or fake: no numbers")


def run_namespace(named: str | None, prefix: str = PREFIX) -> tuple[str, bool]:
    """(the namespace a run uses, whether it outlives the run). A named namespace is
    kept for later search arms; a made-up one (`<prefix>run-…`) is erased when the run
    ends."""
    fresh = f"{prefix}run-"
    if named:
        if not named.startswith(prefix) or named.startswith(fresh):
            raise SystemExit(f"--namespace must start with {prefix!r}, not {fresh!r}: {named!r}")
        return named, True
    return f"{fresh}{secrets.token_hex(4)}", False


def ingest(post: SyncPost, org: str, namespace: str, docs: list[dict], keep: bool) -> None:
    if keep:  # printed first, so a failed ingest leaves the command behind
        print(f"kept; erase it with: {gc_command(org, [namespace])}", file=sys.stderr)
    register_bench_namespace_sync(
        post, org=org, namespace=namespace, description="knowledge retrieval fixture", keep=keep
    )
    remember_bench_namespace(org, namespace)
    tag = fixture_tag(docs)
    for d in docs:
        body = {"org": org, "namespace": namespace, **d, "tags": [*d["tags"], tag]}
        post("/v1/knowledge.upsert", body)
    print(f"ingested {len(docs)} documents into {org}/{namespace}", file=sys.stderr)


def listed_documents(post: SyncPost, org: str, namespace: str) -> list[dict]:
    """Every live document of the namespace (`knowledge.list`, all pages)."""
    rows: list[dict] = []
    cursor = None
    while True:
        page = post(
            "/v1/knowledge.list",
            {
                "org": org,
                "namespace": namespace,
                "limit": 500,
                "cursor": cursor,
                "fields": ["tags", "chunk_count"],
            },
        )
        rows.extend(page["rows"])
        cursor = page.get("next_cursor")
        if not cursor:
            return rows


def check_corpus(
    post: SyncPost, org: str, namespace: str, docs: list[dict], tag: str | None = None
) -> int:
    """Refuse a namespace whose documents are not exactly `docs`, each carrying `tag`
    (default: this fixture's) and holding a chunk: an older or partial ingest skews
    every number without failing a query. Returns its chunk count, which names the
    chunking the run measured."""
    tag = tag or fixture_tag(docs)
    rows = listed_documents(post, org, namespace)
    have = {row["source_uri"] for row in rows}
    stale = sum(tag not in (row.get("tags") or []) for row in rows)
    empty = sum(not row.get("chunk_count") for row in rows)
    want = {d["source_uri"] for d in docs}
    if have != want or stale or empty:
        raise SystemExit(
            f"{org}/{namespace} is not this corpus: missing {len(want - have)}, "
            f"extra {len(have - want)}, from another version {stale}, without chunks "
            f"{empty}; ingest into a fresh namespace"
        )
    return sum(int(row.get("chunk_count") or 0) for row in rows)


def check_reranked(rerank: str, reranked: int) -> None:
    """Fail an arm whose reranker did not run as it says: `rerank="none"` with an answer
    naming a reranker (a deployment default reached the baseline), or a named reranker
    no answer names. A reranker that keeps the fused order names none, so a rerank arm
    needs one reranked answer, not every one."""
    if rerank == "none" and reranked:
        raise SystemExit(f"{reranked} answers name a reranker, though the arm names none")
    if rerank != "none" and not reranked:
        raise SystemExit("no answer names a reranker: the rerank arm did not run")


def search(post: SyncPost, org: str, namespace: str, queries: list[dict], params: dict) -> dict:
    rows, top_answerable, top_unanswerable = [], [], []
    any_hits = False
    lexical_fired = 0  # queries with a hit the lexical leg scored
    reranked = 0
    # An arm that names no reranker runs without one, whatever the deployment default.
    rerank = params.get("rerank") or "none"
    no_hits = {"answerable": 0, "unanswerable": 0}
    for q in queries:
        body = {
            **params,
            "rerank": rerank,
            "org": org,
            "namespace": namespace,
            "namespace_scope": "this",
            "query": q["query"],
            "top_k": TOP_K,
        }
        out = post("/v1/knowledge.search", body)
        if out.get("ignored_args"):
            raise SystemExit(f"knowledge.search ignored {out['ignored_args']}: the arm did not run")
        hits = out["results"]
        lexical_fired += any(h.get("lexical_score", 0) > 0 for h in hits)
        reranked += bool(out.get("reranked_by"))
        if not hits:
            no_hits["answerable" if q["gold"] else "unanswerable"] += 1
        elif q["gold"]:
            top_answerable.append(hits[0]["similarity"])
        else:
            top_unanswerable.append(hits[0]["similarity"])
        if not q["gold"]:
            continue
        any_hits = any_hits or bool(hits)
        m = score_query(hits, q["gold"])
        rows.append({"id": q["id"], "cluster": q["cluster"], "kind": q["kind"], "metrics": m})
    if not any_hits:
        raise SystemExit(f"no query found anything in {org}/{namespace}: was it ingested?")
    # A hybrid search over a corpus with no lexical statistics runs its vector leg alone.
    mode = params.get("search_mode", KnowledgeSearchInput.model_fields["search_mode"].default)
    if mode != "semantic" and not lexical_fired:
        raise SystemExit("the lexical leg never fired: the arm ran as semantic")
    check_reranked(rerank, reranked)
    return {
        "params": {**params, "rerank": rerank},
        "metrics": mean_by_kind(rows),
        # The gap between the two is the room a similarity floor has to abstain.
        # Means over the queries that returned a hit; `no_hits` counts the others of each
        # kind (an unanswerable query with none abstained, an answerable one missed).
        "top_similarity": {
            "answerable": round(sum(top_answerable) / max(1, len(top_answerable)), 3),
            "unanswerable": round(sum(top_unanswerable) / max(1, len(top_unanswerable)), 3),
            "no_hits": no_hits,
        },
        "lexical_fired": lexical_fired,
        "misses@5": [r["id"] for r in rows if not r["metrics"]["recall@5"]],
        "queries": rows,
    }


# What makes two reports one measurement: the corpus, the query set, the chunking and
# the embedder.
PAIRED_BY = ("fixture", "queries", "chunks", "embedding_model", "embedding_dim")


def compare(baseline: dict, treatments: list[dict]) -> dict[str, dict]:
    """Reports the harness wrote, side by side: per query kind its `n` and, per metric,
    each report's mean (`values`, the baseline first). With a treatment, also `delta`,
    the paired bootstrap over the fixture's clusters of each query's mean over the
    treatments minus its baseline score, and `below`, how many treatment scores are
    under the baseline's (a query that drops in one treatment and gains in another
    shows there, not in the mean). Reports that differ on a `PAIRED_BY` field are
    refused; those that agree scored the same queries."""
    for treatment in treatments:
        differ = [k for k in PAIRED_BY if treatment["instrument"][k] != baseline["instrument"][k]]
        if differ:
            raise SystemExit(f"the reports are not one measurement: they differ on {differ}")
    # By id: the bootstrap draws clusters by position, so its bounds follow the order of
    # the rows, and two files of one run must give one interval.
    rows = [sorted(r["queries"], key=lambda q: q["id"]) for r in (baseline, *treatments)]
    means = [mean_by_kind(r) for r in rows]
    out: dict[str, dict] = {}
    for kind, base_means in means[0].items():
        base, *others = ([q for q in r if kind in ("all", q["kind"])] for r in rows)
        metrics: dict[str, dict] = {}
        for metric in (m for m in base_means if m != "n"):
            row: dict[str, Any] = {"values": [m[kind][metric] for m in means]}
            if others:
                scores = [[q["metrics"][metric] for q in other] for other in others]
                deltas = [
                    sum(per_query) / len(others) - b["metrics"][metric]
                    for b, per_query in zip(base, zip(*scores, strict=True), strict=True)
                ]
                row["delta"] = paired_bootstrap(deltas, [q["cluster"] for q in base])
                row["below"] = sum(
                    s < b["metrics"][metric]
                    for one in scores
                    for b, s in zip(base, one, strict=True)
                )
            metrics[metric] = row
        out[kind] = {"n": base_means["n"], "metrics": metrics}
    return out


def print_comparison(paths: list[Path]) -> None:
    """What `--compare` prints: each report's instrument, arm and top-hit similarity,
    then `compare` by query kind, the paired delta in percentage points."""
    reports = [json.loads(p.read_text()) for p in paths]
    result = compare(reports[0], reports[1:])
    for i, (path, report) in enumerate(zip(paths, reports, strict=True)):
        print(f"{'treatment' if i else 'baseline'} {path}")
        for field in ("instrument", "params", "top_similarity"):
            print(f"  {field} {json.dumps(report[field])}")
    for kind, block in result.items():
        print(f"{kind} (n={block['n']})")
        for metric, row in block["metrics"].items():
            line = f"  {metric:<12}" + "".join(f" {v:.3f}" for v in row["values"])
            if "delta" in row:
                line += f"  {row['delta'].line(unit='pp', scale=100)}"
                line += f"; {row['below']} treatment scores below the baseline"
            print(line)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--base-url", default=os.environ.get("LOOM_BASE_URL", "http://localhost:7777"))
    ap.add_argument("--token", default=os.environ.get("LOOM_API_KEY", ""))
    ap.add_argument("--org", default="bench")
    ap.add_argument(
        "--namespace",
        help=f"the namespace to ingest into or search, never erased; starts with {PREFIX!r} "
        "(default: a fresh one per run, erased at its end)",
    )
    ap.add_argument("--phase", choices=("ingest", "search", "both"), default="both")
    ap.add_argument("--param", action="append", default=[], help="ranking knob KEY=VALUE")
    ap.add_argument("--out", type=Path, help="write the full report (per query) as JSON")
    ap.add_argument(
        "--compare",
        nargs="+",
        type=Path,
        metavar="REPORT",
        help="offline: print the metrics of the --out reports named, the first as the "
        "baseline, and the paired interval of the others against it; no server is asked",
    )
    args = ap.parse_args()
    if args.compare:
        print_comparison(args.compare)
        return 0
    if args.phase != "both" and not args.namespace:
        ap.error(f"--phase {args.phase} needs a --namespace (one ingest, many searches)")

    params = parse_params(args.param)
    namespace, keep = run_namespace(args.namespace)
    docs, queries = load_fixture(FIXTURE)
    headers = {"Authorization": f"Bearer {args.token}"} if args.token else {}
    base = args.base_url.rstrip("/")
    with httpx.Client(headers=headers) as client:

        def post(path: str, body: dict[str, Any]) -> Any:
            return post_json(client, f"{base}{path}", body, attempts=3, timeout_s=120.0)

        health = client.get(f"{base}/v1/health", timeout=30)
        if health.status_code != 200:
            raise SystemExit(f"{base}/v1/health answered {health.status_code}: no run")
        instrument = run_metadata(health.json())
        require_real_embedder(instrument)
        # Two reports pair only when they scored one corpus, one query set and one chunking.
        instrument["fixture"] = fixture_tag(docs)
        instrument["queries"] = digest(queries)
        with erase_on_exit_sync(post, org=args.org, keep=keep):
            if args.phase in ("ingest", "both"):
                ingest(post, args.org, namespace, docs, keep)
            if args.phase == "ingest":
                return 0
            instrument["chunks"] = check_corpus(post, args.org, namespace, docs)
            report = search(post, args.org, namespace, queries, params)
    report = {"instrument": instrument, **report}
    if args.out:
        args.out.write_text(json.dumps(report, indent=1) + "\n")
    summary = {k: v for k, v in report.items() if k != "queries"}
    print(json.dumps(summary, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
