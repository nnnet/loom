import { useId, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  ageSince,
  authorLabel,
  createsDocument,
  decideDraft,
  getDraft,
  type DecideResult,
  type Draft,
  type DraftRead,
  type MarkRef,
} from "../../api/documentDrafts";
import type { DerivedFromOut } from "../../api/knowledge";
import { DiffView } from "../../components/DiffView";
import { sourceChip, sourceName } from "../../components/docs/BuiltFromPanel";
import { RevealedText } from "../../components/docs/RevealedText";
import { SuiteHoldNotice, suiteHold } from "../../components/SuiteHoldNotice";
import { toast } from "../../components/Toast";
import { Alert, Loading } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { ListState } from "../../components/ui/ListState";
import { ApiError } from "../../lib/errors";
import { errorLine } from "../../lib/errorWords";
import { useAbortableEffect, useMounted } from "../../lib/hooks";
import { docsCount, docsText, linkedName, type DocsTextKey } from "../../lib/docsText";
import { fmtInt } from "../../lib/format";
import { countAdded } from "../../lib/invisibleChars";
import { isOpAbsent } from "../../lib/opAbsent";
import { notAPerson } from "../../lib/reviewPolicy";
import { useStore } from "../../lib/state";
import { AnswerText } from "../assistant/AnswerText";

// The server's bound of a decision note (`NOTE_CHARS_MAX`).
const NOTE_MAX = 500;

/** A mark as a person reads it: its section, or the document as a whole. */
const markLine = (m: MarkRef) =>
  docsText(m.cause === "code" ? "ui.review.mark.code" : "ui.review.mark.source", {
    section: m.section || docsText("ui.review.whole_document"),
  });

/** Whether the publish of `d` wrote its `published_revision`: one that applied the links of
 *  a draft of the live text alone records the revision it linked, its base. */
const wroteRevision = (d: Draft) => (d.published_revision ?? 0) > d.base_revision;

/** What became of a decided or outdated draft: who decided it and their note, or the
 *  revision `live` published after it. */
function decisionLine(d: Draft, live: number): string {
  if (d.state === "outdated") return docsText("ui.review.outdated", { revision: String(live) });
  const by = authorLabel(d.decided_by ?? "", "");
  const revision = String(d.published_revision ?? 0);
  const decision =
    d.state === "published"
      ? docsText(wroteRevision(d) ? "ui.review.published" : "ui.review.published_links", { revision, by })
      : docsText("ui.review.rejected", { by });
  return d.note ? docsText("ui.review.decision_note", { decision, note: d.note }) : decision;
}

/** What a decision's toast says: the revision a publish wrote, or the live one whose links
 *  it applied. */
function decidedToast(r: DecideResult): string {
  if (r.outcome === "rejected") return docsText("ui.review.rejected_toast");
  const key = wroteRevision(r.draft) ? "ui.review.published_toast" : "ui.review.published_links_toast";
  return docsText(key, { revision: String(r.revision) });
}

/** A run of an agent's text with each character that renders as nothing as its chip. */
const revealed = (text: string) => <RevealedText text={text} />;

/** One side of the review: its heading over the text, every character that renders as
 *  nothing drawn as its escape chip. */
function Side({ heading, text }: { heading: string; text: string }) {
  return (
    <section className="min-w-0 rounded-lg border border-border p-3">
      <h3 className="m-0 mb-2 text-xs font-semibold text-text-muted">{heading}</h3>
      {text ? (
        <AnswerText text={text} plain={revealed} />
      ) : (
        <p className="m-0 text-sm text-text-muted">{docsText("ui.review.no_text")}</p>
      )}
    </section>
  );
}

/** One source a review names, at the revision it names; `unread` for one the reader
 *  can't read. */
const sourceLine = (s: DerivedFromOut, namespace: string, unread: DocsTextKey) =>
  s.readable ? `${sourceName(s, namespace)} · ${sourceChip(s).text}` : docsText(unread);

/** The review's lines for publishing: the document it creates or the live revision it
 *  keeps, those it marks replaced and the sources it records, those it no longer marks
 *  replaced and the sources it no longer records, the marks it clears, those it leaves,
 *  the drafts it outdates and the source that syncs the document. */
function Consequences({ draft, namespace }: { draft: Draft; namespace: string }) {
  const review = draft.review;
  if (!review) return null;
  const others = review.outdates.map((o) => authorLabel(o.author, o.author_kind)).join(", ");
  const replaced = review.replaces ?? [];
  const sources = review.derived_from ?? [];
  const unreplaced = review.ends_replaces ?? [];
  const unrecorded = review.ends_derived_from ?? [];
  return (
    <div className="flex flex-col gap-2 text-sm">
      {createsDocument(draft) && <p className="m-0">{docsText("ui.review.creates", { uri: draft.source_uri })}</p>}
      {review.writes_revision === false && (
        <p className="m-0">{docsText("ui.review.links_only", { revision: String(review.live_revision) })}</p>
      )}
      {replaced.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.replaces")}</h3>
          <ul className="m-0 pl-5">
            {replaced.map((r) => (
              <li key={`${r.namespace ?? ""}\n${r.source_uri ?? ""}`}>
                {r.readable
                  ? linkedName(r, namespace)
                  : docsText("ui.review.replaces_refused", { name: linkedName(r, namespace) })}
              </li>
            ))}
          </ul>
        </div>
      )}
      {sources.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.sources")}</h3>
          <ul className="m-0 pl-5">
            {sources.map((s, i) => (
              <li key={s.readable ? `${s.namespace ?? ""}\n${s.source_uri ?? ""}` : `refused-${i}`}>
                {sourceLine(s, namespace, "ui.review.sources_refused")}
              </li>
            ))}
          </ul>
        </div>
      )}
      {unreplaced.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.unreplaces")}</h3>
          <ul className="m-0 pl-5">
            {unreplaced.map((r, i) => (
              <li key={r.readable ? `${r.namespace ?? ""}\n${r.source_uri ?? ""}` : `unread-${i}`}>
                {r.readable ? linkedName(r, namespace) : docsText("ui.review.unread")}
              </li>
            ))}
          </ul>
        </div>
      )}
      {unrecorded.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.unrecords")}</h3>
          <ul className="m-0 pl-5">
            {unrecorded.map((s, i) => (
              <li key={s.readable ? `${s.namespace ?? ""}\n${s.source_uri ?? ""}` : `unread-${i}`}>
                {sourceLine(s, namespace, "ui.review.unread")}
              </li>
            ))}
          </ul>
        </div>
      )}
      {review.clears_marks.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.clears")}</h3>
          <ul className="m-0 pl-5">
            {review.clears_marks.map((m) => (
              <li key={m.mark_id}>{markLine(m)}</li>
            ))}
          </ul>
        </div>
      )}
      {review.after_draft_marks.length > 0 && (
        <div>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.after_draft")}</h3>
          <ul className="m-0 pl-5">
            {review.after_draft_marks.map((m) => (
              <li key={m.mark_id}>{markLine(m)}</li>
            ))}
          </ul>
        </div>
      )}
      {review.outdates.length > 0 && (
        <p className="m-0">
          {review.outdates.length === 1
            ? docsText("ui.review.outdates_one", { authors: others })
            : docsText("ui.review.outdates", { n: fmtInt(review.outdates.length), authors: others })}
        </p>
      )}
      {review.synced_from && <p className="m-0">{docsText("ui.review.synced", { source: review.synced_from })}</p>}
    </div>
  );
}

/**
 * The review of one agent's draft of a document: its change note first, then the draft
 * beside the published revision (rendered, or as source with their diff), both authors,
 * the revision it builds on, its age and, while it is open, what publishing it does. A
 * writer publishes it (an optional note) or rejects it (a required note); an outdated
 * draft can only be rejected, and a decided one is shown read only with its decision.
 *
 * Every text an agent wrote is shown with the characters that render as nothing written as
 * escapes, and a draft that adds any says how many above Publish.
 */
export function DraftReview({
  org,
  namespace,
  sourceUri,
  draftId,
  onDecided,
}: {
  org: string;
  namespace: string;
  sourceUri: string;
  draftId: string;
  onDecided?: (outcome: "published" | "rejected") => void;
}) {
  const [read, setRead] = useState<DraftRead | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reloads, setReloads] = useState(0);
  const [source, setSource] = useState(false);
  const [note, setNote] = useState("");
  const [busy, setBusy] = useState<"publish" | "reject" | null>(null);
  const [refusal, setRefusal] = useState<unknown>(null);
  const [noteMissing, setNoteMissing] = useState(false);
  const mounted = useMounted();
  // The server refuses a decision from an agent's token; the controls say so first.
  const personOnly = notAPerson(useStore((st) => st.whoami)) ? docsText("ui.review.decide_person_only") : null;
  const noteId = useId();
  const scope = { org, namespace };

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      getDraft(scope, sourceUri, draftId, signal)
        .then((r) => live() && setRead(r))
        .catch((e: unknown) => live() && setError(e));
    },
    [org, namespace, sourceUri, draftId, reloads],
  );

  if (error) {
    if (isOpAbsent(error))
      return <p className="m-0 text-sm text-text-muted">{docsText("ui.review.draft_not_served")}</p>;
    return <ListState kind="error" things="draft" error={error} onRetry={() => setReloads((n) => n + 1)} />;
  }
  if (!read) return <Loading label={docsText("ui.review.draft_loading")} className="h-24" />;
  const draft = read.draft;
  if (!draft) return <p className="m-0 text-sm text-text-muted">{docsText("ui.review.gone")}</p>;

  const text = draft.content ?? "";
  const added = countAdded(read.published, text);
  const decide = async (decision: "publish" | "reject") => {
    if (decision === "reject" && !note.trim()) {
      setNoteMissing(true);
      return;
    }
    setBusy(decision);
    setRefusal(null);
    try {
      const r = await decideDraft(scope, draft, decision, note.trim());
      if (!mounted.current) return;
      toast(decidedToast(r), "ok");
      setNote("");
      // The sidebar's Review queue badge counts again.
      useStore.setState((st) => ({ reviewDecisions: st.reviewDecisions + 1 }));
      onDecided?.(r.outcome);
      setReloads((n) => n + 1);
    } catch (e) {
      if (!mounted.current) return;
      // An outdated draft, or one changed or decided since it was read: what it is now is
      // read again, and the person decides on that.
      if (e instanceof ApiError && (e.code === "DRAFT_OUTDATED" || e.code === "PRECONDITION_FAILED")) {
        toast(e.detail.reason === "approved_sha256" ? docsText("ui.review.changed") : errorLine(e), "info");
        setReloads((n) => n + 1);
      } else setRefusal(e);
    } finally {
      if (mounted.current) setBusy(null);
    }
  };
  const hold = suiteHold(refusal);
  const live = draft.review?.live_revision ?? read.revision;
  const publishedBy = draft.review?.published_author
    ? authorLabel(draft.review.published_author, draft.review.published_author_kind)
    : "";
  const draftHeading = docsText("ui.review.side_draft");
  const publishedHeading = read.found
    ? docsText("ui.review.side_published", { revision: String(live) })
    : docsText("ui.review.side_none");

  return (
    <div className="flex flex-col gap-4">
      {draft.change_note && (
        <section>
          <h3 className="m-0 text-xs font-semibold text-text-muted">{docsText("ui.review.change_note")}</h3>
          <p className="m-0 text-sm whitespace-pre-wrap break-words">
            <RevealedText text={draft.change_note} />
          </p>
        </section>
      )}
      <p className="m-0 text-xs text-text-muted">
        {docsText(createsDocument(draft) ? "ui.review.byline_new" : "ui.review.byline", {
          author: authorLabel(draft.author, draft.author_kind),
          age: ageSince(draft.created_at),
          base: String(draft.base_revision),
        })}
        {read.found &&
          publishedBy &&
          docsText("ui.review.byline_live", { revision: String(live), author: publishedBy })}
      </p>
      {draft.state !== "open" && (
        <Alert state={draft.state === "outdated" ? "warning" : "info"} text={decisionLine(draft, live)} />
      )}
      <div>
        <Button
          type="secondary"
          htmlType="button"
          iconLeft={source ? "document" : "code"}
          aria-pressed={source}
          onClick={() => setSource((v) => !v)}
        >
          {docsText("ui.review.source")}
        </Button>
      </div>
      {source ? (
        <DiffView prev={read.published} next={text} prevLabel={publishedHeading} nextLabel={draftHeading} tall />
      ) : (
        <div className="grid gap-3 md:grid-cols-2">
          <Side heading={draftHeading} text={text} />
          <Side heading={publishedHeading} text={read.published} />
        </div>
      )}
      {draft.state === "open" && <Consequences draft={draft} namespace={namespace} />}
      {hold && <SuiteHoldNotice hold={hold} scope={scope} admin={false} retry="save" />}
      {refusal != null && !hold && (
        <Alert
          role="alert"
          state="danger"
          text={isOpAbsent(refusal) ? docsText("ui.review.draft_not_served") : errorLine(refusal)}
        />
      )}
      {(draft.state === "open" || draft.state === "outdated") && (
        <div className="flex flex-col gap-2">
          {draft.state === "open" && added > 0 && (
            <Alert role="status" state="warning" text={docsCount("ui.review.invisible", added)} />
          )}
          {personOnly && <p className="m-0 text-sm text-text-muted">{personOnly}</p>}
          <TextField
            id={noteId}
            label={docsText(draft.state === "open" ? "ui.review.note_optional" : "ui.review.note_required")}
            value={note}
            maxLength={NOTE_MAX}
            disabled={!!personOnly}
            error={noteMissing && !note.trim() ? docsText("ui.review.note_missing") : undefined}
            onChange={(v: string) => {
              setNote(v);
              setNoteMissing(false);
            }}
          />
          <div className="flex flex-wrap justify-end gap-2">
            <BusyButton
              type="secondary"
              htmlType="button"
              busy={busy === "reject"}
              disabled={busy !== null || !!personOnly}
              onClick={() => void decide("reject")}
            >
              {docsText("ui.review.reject")}
            </BusyButton>
            {draft.state === "open" && (
              <BusyButton
                type="primary"
                htmlType="button"
                busy={busy === "publish"}
                disabled={busy !== null || !!personOnly}
                onClick={() => void decide("publish")}
              >
                {docsText("ui.review.publish")}
              </BusyButton>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
