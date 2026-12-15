"""The sentences a person reads about reviewing a decision: why a review action is closed to
them, looked up by the action and the reason (`review_state.allowed_actions`) and written
for where the decision came from, and decision.review's error messages. Pure: no I/O.

A refusal's sentence is served in the reads' `review_refusal_text`, so the dashboard and
the CLI keep none of their own. frontend/src/lib/decisionWords.ts builds the dashboard's
own sentences (the Confirm tooltip) on the same origin words
(tests/unit/test_decision_review_words.py)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final, NamedTuple

from server.memory.domain.review_state import (
    HASH,
    MARKED_WRONG,
    NO_PARTICIPANT_EMAILS,
    NOT_A_DECISION,
    NOT_PARTICIPANT,
    NOTHING_TO_WITHDRAW,
    PERSON_REQUIRED,
    REVIEW_HISTORY_FULL,
    WRITER_REQUIRED,
)


class OriginWords(NamedTuple):
    on_list: str  # where a participant's email is looked for
    no_emails: str  # the item records no participant email


# The words review copy uses for a discussion decision's source. `chat` covers Slack
# threads and channel-days alike, so it names neither.
ORIGIN_WORDS: Final[dict[str, OriginWords]] = {
    "meeting": OriginWords(
        on_list="on this meeting's attendee list",
        no_emails="This meeting has no attendee emails",
    ),
    "chat": OriginWords(
        on_list="among the people of this Slack conversation",
        no_emails="Loom has no emails for the people of this Slack conversation",
    ),
}
_ASK_A_WRITER = "Ask someone with write access to this namespace to confirm it."
# (action, reason) -> the sentence, with {on_list} and {no_emails} from ORIGIN_WORDS and
# {as_emails} naming the caller's own verified emails. Every pair allowed_actions returns,
# plus (action, person_required) for each action decision.review takes: a call with no
# person or service account behind it is refused every action.
REFUSAL_COPY: Final[dict[tuple[str, str], str]] = {
    ("confirm", NOT_PARTICIPANT): "You aren't {on_list}{as_emails}. " + _ASK_A_WRITER,
    ("confirm", NO_PARTICIPANT_EMAILS): (
        "{no_emails}, so only people with write access to this namespace can confirm it."
    ),
    ("confirm", WRITER_REQUIRED): "Confirming needs write access to this namespace.",
    ("confirm", PERSON_REQUIRED): "Confirming needs a signed-in person or a service account.",
    ("withdraw", PERSON_REQUIRED): (
        "Only a person withdraws a confirmation or a mark; a service account's confirm is "
        "recorded as checked by a process."
    ),
}
# The not_participant sentence for a caller with no verified email to look for.
NO_VERIFIED_EMAIL: Final = (
    "You have no verified email in Loom, so Loom can't find you {on_list}. " + _ASK_A_WRITER
)
# decision.review's error messages, by reason. None names an email: a refused call's
# message is stored with the request's event.
ERROR_COPY: Final[dict[str, str]] = {
    NOT_A_DECISION: "decision.review takes a decision; this memory is a {memory_type}.",
    HASH: "if_match_sha256 must be the 64-character content_sha256 you read.",
    MARKED_WRONG: "This decision is marked wrong, so it can't be confirmed.",
    NOTHING_TO_WITHDRAW: "You have no confirmation on this decision to withdraw.",
    REVIEW_HISTORY_FULL: (
        "This decision holds more review records than Loom reads for one decision, so it "
        "takes no further review; record it again with decision.record to review it."
    ),
}
# decision.review's 409: the decision holds other content than the hash the caller read.
CHANGED: Final = "Someone changed this decision since you opened it"


def _as_emails(emails: Sequence[str]) -> str:
    """' as <first email> (+N more)' of the caller's spellings that are emails; '' with
    none."""
    found = [e for e in emails if "@" in e]
    if not found:
        return ""
    more = f" (+{len(found) - 1} more)" if len(found) > 1 else ""
    return f" as {found[0]}{more}"


def refusal_text(action: str, reason: str, *, origin: str, emails: Sequence[str] = ()) -> str:
    """The sentence shown beside a refused action. `emails`: the caller's own spellings
    (lower-cased aliases); those holding "@" are named, and with none the not_participant
    sentence says the caller has no verified email. Without `emails` (decision.review's
    error message) no email is named. KeyError for a pair not in REFUSAL_COPY, or one whose
    sentence needs words `origin` has none of: a refusal without copy fails its test,
    never a person."""
    template = REFUSAL_COPY[(action, reason)]
    as_emails = " under any of your verified emails"
    if emails:
        as_emails = _as_emails(emails)
        if not as_emails and reason == NOT_PARTICIPANT:
            template = NO_VERIFIED_EMAIL
    words = ORIGIN_WORDS[origin]._asdict() if origin in ORIGIN_WORDS else {}
    return template.format_map({**words, "as_emails": as_emails})


__all__ = [
    "CHANGED",
    "ERROR_COPY",
    "NO_VERIFIED_EMAIL",
    "ORIGIN_WORDS",
    "REFUSAL_COPY",
    "OriginWords",
    "refusal_text",
]
