"""What a document's `decisions:` names, how a decision change reads on a link, and the
decision cause's constants.

A document rests on a decision through a `rests_on` edge whose target is the decision's
key in its namespace, and is marked with cause `decision` when that decision changes.
Both are written only once every replica reads them (`DECISION_LINKS_MIGRATION`).

Pure: no I/O.
"""

from __future__ import annotations

import re
from typing import Final, Literal, NamedTuple

from server.core.naming import NAMESPACE_MAX_LEN
from server.memory.domain.decision_schema import DECISION_KEY

DECISIONS_MAX: Final = 20  # not a setting: keys one document links
FM_KEY: Final = "decisions"  # the frontmatter key, and the `fm_links` pair kind
LINK_KIND: Final = "rests_on"  # document_links.kind
CAUSE: Final = "decision"  # document marks' cause
# The migration that lets every table hold the decision cause and the rests_on kind: no
# build writes either until every replica runs it. Tied to its file by
# tests/unit/test_decision_links_migration_constant.py.
DECISION_LINKS_MIGRATION: Final = 252
DECISIONS_SINCE_PARSE_VERSION: Final = 7  # the parse version whose records hold decisions pairs
MEMORY_PREFIX: Final = "memory:"

WarningCode = Literal[
    "unknown",
    "not_live",
    "not_a_key",
    "not_linked_yet",
    "own_namespace_only",
    "still_names_changed",
    "decision_key_in_supersedes",
]
ChangeKind = Literal["superseded", "revised", "outcome_recorded", "retired", "expired"]


class DecisionRef(NamedTuple):
    """One decision a document names: its namespace, its key and the entry as written."""

    namespace: str
    key: str  # decision:<16 hex>
    as_written: str

    @property
    def address(self) -> str:
        """`<namespace>/decision:<hex>`: the part key, the `fm_links` address, the edge's
        target as one string."""
        return f"{self.namespace}/{self.key}"


_REF = re.compile(
    rf"(?:{re.escape(MEMORY_PREFIX)})?"
    rf"(?:(?P<ns>[^\s/@][^\s/]{{0,{NAMESPACE_MAX_LEN - 1}}})/)?"
    rf"(?P<key>{DECISION_KEY.pattern})"
)
# A trailing comment on an item as an agent may write it in a `decisions` argument
# (`decision:<hex>  # retry policy`): YAML would have dropped it in frontmatter.
_TRAILING_COMMENT = re.compile(r"\s+#.*\Z", re.DOTALL)


def parse_ref(item: str, home_ns: str) -> DecisionRef | None:
    """`item` as a decision reference: `decision:<hex>` (in `home_ns`),
    `<namespace>/decision:<hex>` or `memory:<namespace>/decision:<hex>`, optionally
    followed by whitespace and a `#` comment, which is not part of the reference; None for
    any other text. Surrounding whitespace is ignored; hex is lower case."""
    text = _TRAILING_COMMENT.sub("", item.strip())
    m = _REF.fullmatch(text)
    if m is None:
        return None
    return DecisionRef(m["ns"] or home_ns, m["key"], text)


def display_key(address: str, doc_namespace: str) -> str:
    """How a note prints a decision of a document in `doc_namespace`: bare in the
    document's own namespace, else `<namespace>/decision:<hex>`."""
    ns, key = split_address(address)
    return key if ns == doc_namespace else address


def split_address(address: str) -> tuple[str, str]:
    """(namespace, key) of a `<namespace>/decision:<hex>` address."""
    ns, _, key = address.rpartition("/")
    return ns, key
