"""The comparison behind code.branch.diff: two files manifests and two symbol sets, pure.

Both sides are one branch's indexed rows, so nothing here knows a namespace: the handler
reads, this module decides what differs.
"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

# path -> (git blob sha, content sha256); either may be '' on a row older than its column.
Manifest = dict[str, tuple[str, str]]
# (path, symbol_id) -> a hash of the texts of the chunks that carry the definition, in line
# order; a definition no chunk carries is absent.
Fingerprints = dict[tuple[str, str], str]


@dataclass(frozen=True)
class FileDiff:
    added: list[str]
    removed: list[str]
    changed: list[str]

    @property
    def paths(self) -> list[str]:
        return sorted({*self.added, *self.removed, *self.changed})


@dataclass(frozen=True)
class DefinitionChange:
    path: str
    qualified_name: str
    kind: str
    change: str  # added | removed | changed
    reasons: tuple[str, ...]
    head: dict[str, Any] | None
    base: dict[str, Any] | None


def same_blob(a: tuple[str, str], b: tuple[str, str]) -> bool:
    """One file on both sides is unchanged when the git blobs match; a row with no blob
    sha is judged by its content hash, and a row with neither differs."""
    if a[0] and b[0]:
        return a[0] == b[0]
    return bool(a[1]) and a[1] == b[1]


def diff_files(head: Manifest, base: Manifest) -> FileDiff:
    """The paths `head` has and `base` lacks, the reverse, and those both have with another
    blob, each sorted."""
    added = sorted(p for p in head if p not in base)
    removed = sorted(p for p in base if p not in head)
    changed = sorted(p for p in head if p in base and not same_blob(head[p], base[p]))
    return FileDiff(added, removed, changed)


def _span_size(row: dict[str, Any]) -> int:
    return int(row.get("end_line") or 0) - int(row.get("start_line") or 0)


def _pair_group(
    head: list[dict[str, Any]], base: list[dict[str, Any]]
) -> list[tuple[dict[str, Any] | None, dict[str, Any] | None]]:
    """Pair the definitions of one (path, name, kind): equal signatures first, then the
    rest in line order, so an overload added above another does not make both look changed."""
    head = sorted(
        head, key=lambda r: (int(r.get("start_line") or 0), str(r.get("symbol_id") or ""))
    )
    base = sorted(
        base, key=lambda r: (int(r.get("start_line") or 0), str(r.get("symbol_id") or ""))
    )
    pairs: list[tuple[dict[str, Any] | None, dict[str, Any] | None]] = []
    unmatched_base = list(base)
    left: list[dict[str, Any]] = []
    for h in head:
        match = next(
            (
                b
                for b in unmatched_base
                if str(b.get("signature") or "") == str(h.get("signature") or "")
            ),
            None,
        )
        if match is None:
            left.append(h)
        else:
            unmatched_base.remove(match)
            pairs.append((h, match))
    for h in left:
        pairs.append((h, unmatched_base.pop(0) if unmatched_base else None))
    pairs.extend((None, b) for b in unmatched_base)
    return pairs


def _fingerprint(fps: Fingerprints | None, path: str, row: dict[str, Any]) -> str:
    return (fps or {}).get((path, str(row.get("symbol_id") or "")), "")


def definitions_read_digest(
    symbols: dict[str, list[dict[str, Any]]], fingerprints: Fingerprints
) -> dict[str, str]:
    """Per path, one hash over the definitions a read returned and the fingerprints it
    weighed them by: each symbol row's identity, kind, span and signature, and each
    definition's text hash. `code.branch.diff` reads `live_symbols_for_paths` and
    `definition_fingerprints` together, builds the diff from both, and digests them with
    this, so the check after the read can ask the same two reads again and compare what
    the diff was built from rather than a digest standing in for it: a second read of the
    same rows digests equal, and a publish that changed a listed definition between the
    two does not — whether it moved a row's span, replaced its text or retied the
    definition to another chunk the capture had already counted. A path neither read
    returned is absent, on both reads alike."""
    lines: dict[str, list[str]] = defaultdict(list)
    for path, rows in symbols.items():
        for r in rows:
            lines[path].append(
                "|".join(
                    (
                        str(r.get("symbol_id") or ""),
                        str(r.get("qualified_name") or ""),
                        str(r.get("kind") or ""),
                        str(r.get("start_line") or ""),
                        str(r.get("end_line") or ""),
                        str(r.get("signature") or ""),
                    )
                )
            )
    for (path, symbol_id), fingerprint in fingerprints.items():
        lines[path].append(f"~{symbol_id}|{fingerprint}")
    return {
        path: hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest()
        for path, rows in lines.items()
        if rows
    }


def _reasons(
    path: str,
    h: dict[str, Any],
    b: dict[str, Any],
    head_fps: Fingerprints | None,
    base_fps: Fingerprints | None,
) -> tuple[str, ...]:
    """What differs between two paired definitions: `signature`, `size` (the span's
    length) and `body` (the text, when both sides' chunks carry the definition)."""
    hf, bf = _fingerprint(head_fps, path, h), _fingerprint(base_fps, path, b)
    checks = (
        ("signature", str(h.get("signature") or "") != str(b.get("signature") or "")),
        ("size", _span_size(h) != _span_size(b)),
        ("body", bool(hf) and bool(bf) and hf != bf),
    )
    return tuple(reason for reason, differs in checks if differs)


def diff_definitions(
    head: dict[str, list[dict[str, Any]]],
    base: dict[str, list[dict[str, Any]]],
    head_fps: Fingerprints | None = None,
    base_fps: Fingerprints | None = None,
) -> tuple[list[DefinitionChange], int]:
    """The definitions one side has and the other lacks or holds with another signature,
    span length or text, by path then line, and how many only moved (equal in all three,
    another start line). `head` and `base` map a path to its live symbol rows; the
    fingerprints, when given, compare each definition's text."""
    out: list[DefinitionChange] = []
    moved = 0
    for path in sorted({*head, *base}):
        groups: dict[tuple[str, str], tuple[list[dict[str, Any]], list[dict[str, Any]]]] = (
            defaultdict(lambda: ([], []))
        )
        for r in head.get(path, []):
            groups[(str(r.get("qualified_name") or ""), str(r.get("kind") or ""))][0].append(r)
        for r in base.get(path, []):
            groups[(str(r.get("qualified_name") or ""), str(r.get("kind") or ""))][1].append(r)
        for (name, kind), (hs, bs) in groups.items():
            for h, b in _pair_group(hs, bs):
                if h is None or b is None:
                    out.append(
                        DefinitionChange(
                            path, name, kind, "added" if b is None else "removed", (), h, b
                        )
                    )
                    continue
                reasons = _reasons(path, h, b, head_fps, base_fps)
                if reasons:
                    out.append(DefinitionChange(path, name, kind, "changed", reasons, h, b))
                elif int(h.get("start_line") or 0) != int(b.get("start_line") or 0):
                    moved += 1
    out.sort(
        key=lambda c: (
            c.path,
            int((c.head or c.base or {}).get("start_line") or 0),
            c.qualified_name,
            c.kind,
        )
    )
    return out, moved


def _overlap_key(c: DefinitionChange) -> tuple[str, ...]:
    """One definition across two diffs against the same base. A changed or removed
    definition is its base row, which both diffs paired from the same rows; an added one
    is its signature. Distinct overloads of one name therefore never match."""
    if c.base is not None:
        row, side = c.base, "base"
    else:
        row, side = c.head or {}, "added"
    return (
        c.path,
        c.qualified_name,
        c.kind,
        side,
        str(row.get("signature") or ""),
        str(row.get("symbol_id") or "") if side == "base" else "",
        str(row.get("start_line") or 0) if side == "base" else "",
    )


def shared_changes(
    here: list[DefinitionChange], there: list[DefinitionChange]
) -> list[tuple[DefinitionChange, DefinitionChange]]:
    """The definitions both lists change, in `here`'s order. Both lists diff against the
    same base, so a changed or removed definition matches the one paired with the same
    base row, and an added one matches an addition with the same signature."""
    by_key = {_overlap_key(c): c for c in there}
    return [(c, by_key[k]) for c in here if (k := _overlap_key(c)) in by_key]
