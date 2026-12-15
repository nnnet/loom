"""The sentences of review refusals (`server.memory.domain.review_copy`): looked up by action
and reason, written for where the decision came from, naming only the caller's own
emails, and never an email in decision.review's error message."""

from __future__ import annotations

import pytest

from server.memory.domain.review_copy import ERROR_COPY, REFUSAL_COPY, refusal_text
from server.memory.domain.review_state import (
    DISCUSSION_ORIGINS,
    NO_PARTICIPANT_EMAILS,
    NOT_PARTICIPANT,
    PERSON_REQUIRED,
    WRITER_REQUIRED,
)

ASK = "Ask someone with write access to this namespace to confirm it."
SENTENCES = {
    "meeting": {
        ("confirm", NOT_PARTICIPANT): (
            f"You aren't on this meeting's attendee list as ana@acme.com (+1 more). {ASK}"
        ),
        ("confirm", NO_PARTICIPANT_EMAILS): (
            "This meeting has no attendee emails, so only people with write access to this "
            "namespace can confirm it."
        ),
    },
    "chat": {
        ("confirm", NOT_PARTICIPANT): (
            "You aren't among the people of this Slack conversation as ana@acme.com (+1 more). "
            f"{ASK}"
        ),
        ("confirm", NO_PARTICIPANT_EMAILS): (
            "Loom has no emails for the people of this Slack conversation, so only people "
            "with write access to this namespace can confirm it."
        ),
    },
}
EVERY_ORIGIN = {
    ("confirm", WRITER_REQUIRED): "Confirming needs write access to this namespace.",
    ("confirm", PERSON_REQUIRED): "Confirming needs a signed-in person or a service account.",
    ("withdraw", PERSON_REQUIRED): (
        "Only a person withdraws a confirmation or a mark; a service account's confirm is "
        "recorded as checked by a process."
    ),
}
EMAILS = ["ana", "ana@acme.com", "ana.ruiz@acme.com"]


@pytest.mark.parametrize("origin", DISCUSSION_ORIGINS)
def test_each_sentence_is_written_for_the_decisions_origin(origin: str) -> None:
    expected = {**SENTENCES[origin], **EVERY_ORIGIN}
    assert set(expected) == set(REFUSAL_COPY)
    for (action, reason), sentence in expected.items():
        assert refusal_text(action, reason, origin=origin, emails=EMAILS) == sentence
        if origin == "meeting":
            assert "Slack" not in sentence
        else:
            for word in ("meeting", "attended", "transcript", "thread"):
                assert word not in sentence


def test_only_the_person_required_sentences_name_a_service_account() -> None:
    for (action, reason), sentence in REFUSAL_COPY.items():
        names_one = "service account" in sentence
        assert names_one == (reason == PERSON_REQUIRED), (action, reason)


def test_a_document_or_recorded_decisions_refusal_needs_no_origin_words() -> None:
    for origin in ("document", "recorded"):
        assert (
            refusal_text("confirm", WRITER_REQUIRED, origin=origin)
            == (EVERY_ORIGIN[("confirm", WRITER_REQUIRED)])
        )


def test_the_not_participant_sentence_names_only_the_callers_own_emails() -> None:
    one = refusal_text("confirm", NOT_PARTICIPANT, origin="meeting", emails=["ana@acme.com"])
    assert one == f"You aren't on this meeting's attendee list as ana@acme.com. {ASK}"
    # A handle with no "@" is no email to look for.
    assert refusal_text("confirm", NOT_PARTICIPANT, origin="meeting", emails=["ana"]) == (
        "You have no verified email in Loom, so Loom can't find you on this meeting's "
        f"attendee list. {ASK}"
    )
    # The op's error message, which the request's event row stores, names none.
    op = refusal_text("confirm", NOT_PARTICIPANT, origin="chat")
    assert op == (
        "You aren't among the people of this Slack conversation under any of your verified "
        f"emails. {ASK}"
    )
    assert "@" not in op


def test_a_pair_without_a_sentence_fails_loudly() -> None:
    with pytest.raises(KeyError):
        refusal_text("confirm", "admin_required", origin="meeting")
    with pytest.raises(KeyError):
        refusal_text("confirm", NOT_PARTICIPANT, origin="document")


def test_no_error_message_names_an_email() -> None:
    for message in ERROR_COPY.values():
        assert "@" not in message
