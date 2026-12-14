"""The writing principal a memory row is stamped with: the request's token,
else the enclosing pipeline stage's actor. It reads the request's auth
context, so it lives in app; the source-class rules and the pipeline actor
are server.memory.domain.provenance."""

from __future__ import annotations

from typing import TYPE_CHECKING

from server.memory.domain import trust
from server.memory.domain.provenance import (
    pipeline_actor_var,
    pipeline_capture_origin_var,
    pipeline_session_owner_var,
    source_class_for,
)
from server.settings import settings

if TYPE_CHECKING:
    from server.memory.api.models_crud import MemorySetInput
    from server.memory.store import MemoryRow


def writer_actor(fallback: str = "") -> str:
    """The writing principal as `kind:subject`, kind from the token; then the
    pipeline actor of the enclosing stage (`pipeline_actor`); then `fallback`."""
    # Lazy: server.auth.context pulls in authz → operations → handlers, and
    # the handlers import this module at load time.
    from server.auth.context import current_auth

    auth = current_auth()
    if auth is None:
        return pipeline_actor_var.get() or fallback or ""
    subject = str(getattr(auth, "subject", "") or "")
    if not subject:
        return pipeline_actor_var.get() or fallback or ""
    return trust.actor_for(subject, is_service_account=bool(auth.is_service_account))


def others_writer(actor: str) -> str:
    """The writer a line names for a served row the caller did not write: `actor`, or
    "unknown" when the row records none, on a server with sign-in. "" for the caller's
    own row, and on every server without sign-in, where every row is the one user's and
    a direct write records no actor."""
    if not settings.auth_actually_required():
        return ""
    mine = writer_actor()
    return "" if mine and actor == mine else (actor or "unknown")


def session_owner() -> str:
    """Whom a raw turn (a conversation row, its embedding, an evidence row) belongs to, as
    `kind:subject`: the person behind the credential (`person_behind`: a sign-in, a personal
    token, a root user token) as `human:<subject>`; otherwise `writer_actor()`, the token's
    own actor. With no auth bound (a deferred replay), the owner the enclosing pipeline
    stage carries, else `writer_actor()`. Reads no table, so it cannot fail."""
    from server.auth.context import current_auth
    from server.auth.own_namespace import person_behind

    auth = current_auth()
    if auth is None:
        return pipeline_session_owner_var.get() or writer_actor()
    person = person_behind(auth)
    return trust.actor_for(person, is_service_account=False) if person else writer_actor()


def capture_origin() -> str:
    """The integration origin bound to the verified token, else the one the enclosing
    pipeline acts for (`pipeline_actor`); request fields never set it."""
    from server.auth.context import current_auth

    auth = current_auth()
    if auth is None:
        return pipeline_capture_origin_var.get()
    # `verify_token` refuses a token whose claim names no known integration.
    return str(getattr(auth, "capture_origin", "") or "")


def revision_capture_origin(existing_sha256: str, new_sha256: str) -> str | None:
    """The writer's verified origin for a changed value; None for an unchanged one, which
    keeps the row's own (`rows.build_revision_row`)."""
    return capture_origin() if existing_sha256 != new_sha256 else None


def acting_actor() -> str:
    """`writer_actor()`, else who acts for the single user of a server only this machine
    reaches (`server.auth.single_user`): the person, `human:you`, on the user's own call
    over HTTP from this machine (`deciding_actor`); the user's agent, `process:you`, on
    any other call, as a token that stands for no person writes as `process:<subject>`.
    The name a correction, a copy, a copy rule's proposals and a knowledge document's
    rows (`server.knowledge.app.document_rules.review_actor`) are recorded under. Other
    row stamps keep `writer_actor`."""
    from server.auth.single_user import single_user_subject

    actor = deciding_actor()
    if actor:
        return actor
    you = single_user_subject()
    return trust.actor_for(you, is_service_account=True) if you else ""


def deciding_actor() -> str:
    """`writer_actor()`, else the single user deciding from the HTTP op transport of a
    server only this machine reaches (`human:you`,
    `server.auth.single_user.single_user_person`): the name a decision on content (a
    skill's publish, reject or archive, a proposal's or a candidate's decision) is
    recorded under. A call without a token over MCP or from another host is no person,
    and its decision names no one, as before."""
    from server.auth.single_user import single_user_person

    actor = writer_actor()
    if actor:
        return actor
    you = single_user_person()
    return trust.actor_for(you, is_service_account=False) if you else ""


def label_actor() -> str:
    """The principal an agent's usage label (`used`, `evidence`, `harm`) is stamped
    with: the token's actor, '-' with no auth. Never '', which marks the server's own
    usage events, so a caller's retraction never reaches them. Case-folded
    (`trust.fold_principal`): a subject is one principal in any case, so
    `run.retract_credit` and a user erasure match the spellings, folded the same way,
    exactly and through the `actor` index."""
    return trust.fold_principal(writer_actor() or "-")


def setter_actor() -> str:
    """The principal a setting records as its setter (a repository's automatic-anchor
    switches): `writer_actor()`, case-folded as `label_actor` is, so a user erasure finds
    it exactly among the user's folded spellings
    (`server.erasure.store.predicates.label_actors`)."""
    return trust.fold_principal(writer_actor())


def set_source_trace(input: MemorySetInput) -> str:
    """The source trace a `memory.set` commit stores: the server's own trace
    (`MemorySetInput._trace`) standing in for the caller's."""
    return input._trace or input.source_trace


def set_source_class(input: MemorySetInput) -> str:
    """The source class a `memory.set` commit stamps: from the op and its source trace
    (`set_source_trace`); the body may only downgrade it to derived, external or
    imported."""
    return source_class_for(
        default="asserted", requested=input.source_class, source_trace=set_source_trace(input)
    )


def revision_authorship(existing: MemoryRow, pipeline: bool) -> dict[str, str]:
    """The `actor` of a revision of `existing`, and the `source_class` of a pipeline's.

    A caller's version is the reviser's, not the original writer's, and keeps the row's
    class. A pipeline's stays its writer's row (a member still revises and deletes the
    rule they wrote) and is never promoted: what its writer asserted becomes `derived`,
    since the text is no longer what they stated, and every other class is kept, so an
    `external` row stays on probation."""
    if not pipeline:
        return {"actor": writer_actor(fallback=existing.actor)}
    source_class = "derived" if existing.source_class == "asserted" else existing.source_class
    return {"actor": str(existing.actor or ""), "source_class": str(source_class or "")}
