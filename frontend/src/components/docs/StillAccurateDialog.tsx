import { useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import type { ConfirmIn, MarkOut } from "../../api/knowledge";
import { CONFIRM_NOTE_MAX, confirmSections } from "../../api/livingDocs";
import { docsText } from "../../lib/docsText";
import { errorLine } from "../../lib/errorWords";
import { type WriteConflict, conflictOf, overRevision } from "../../lib/guardedWrite";
import { notApplied } from "../../lib/notApplied";
import { declaration, openParts, partLine } from "../../lib/trust";
import { toast } from "../Toast";
import { WriteConflictNotice } from "../WriteConflictNotice";
import { Alert } from "../ui";
import { BusyButton } from "../ui/BusyButton";
import { Modal, ModalFooter } from "../ui/Modal";

/** The document a confirm is sent for, at the revision the person read. */
export interface ConfirmTarget {
  org: string;
  namespace: string;
  sourceUri: string;
  revision?: number;
}

/** What the dialog confirms: the mark's open parts (Still accurate), or only its missing
 *  anchors, which a confirm stops tracking (Ignore the missing anchors). */
export type ConfirmMode = "confirm" | "ignore";

/** A mark's confirm entries: its section at the commit read; for a built-from mark, each
 *  open source at its revision now (its last one, with `deleted`, for a deleted source),
 *  then the mark itself when a source is no longer available, which closes the parts that
 *  name none; for a decision mark, each open decision the person reads at its version now. */
export function confirmEntries(mark: MarkOut): ConfirmIn[] {
  switch (mark.cause) {
    case "code":
      return [{ section: mark.section, seen_commit: mark.latest_commit ?? "" }];
    case "source": {
      const parts = openParts(mark);
      const seen = parts.flatMap(({ source: s }) =>
        s?.readable && s.source_uri
          ? [
              {
                section: "",
                seen_source: {
                  namespace: s.namespace ?? "",
                  source_uri: s.source_uri,
                  revision: s.revision_now ?? 0,
                  deleted: s.state === "deleted",
                },
              },
            ]
          : [],
      );
      return parts.some((p) => p.state === "gone") ? [...seen, { section: "", mark_id: mark.mark_id }] : seen;
    }
    case "decision":
      return openParts(mark).flatMap(({ decision: d }) =>
        d?.readable && d.key
          ? [{ section: "", seen_decision: { namespace: d.namespace ?? "", key: d.key, version: d.version_now ?? 0 } }]
          : [],
      );
    default: {
      const never: never = mark.cause;
      throw new Error(`unknown mark cause: ${String(never)}`);
    }
  }
}

export interface StillAccurateDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  target: ConfirmTarget;
  mark: MarkOut;
  mode: ConfirmMode;
  /** The mark was closed: the view reads the document again. */
  onConfirmed: () => void;
  /** A conflict's Reload: the person reads the document again before confirming. */
  onReload: () => void;
}

/**
 * Still accurate, or Ignore the missing anchors: one confirm of the mark at what the person
 * read (`confirmEntries`), with a required note. A confirm closes every open part of the
 * mark, so the dialog lists each one first. A section whose code or source changed again
 * since is a conflict: nothing is written and the server's note says what changed. So is a
 * document written since the revision read, which the write-conflict notice shows.
 */
export function StillAccurateDialog({
  open,
  onOpenChange,
  target,
  mark,
  mode,
  onConfirmed,
  onReload,
}: StillAccurateDialogProps) {
  const [note, setNote] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  // The server's note when the section's code changed again since the commit read.
  const [moved, setMoved] = useState<string | null>(null);
  const [conflict, setConflict] = useState<WriteConflict | null>(null);
  const stopped = moved !== null || conflict !== null;
  const parts = openParts(mark);
  const title = docsText(mode === "ignore" ? "ui.callout.ignore_missing" : "ui.callout.still_accurate");

  const submit = async () => {
    if (!note.trim()) {
      setError(docsText("ui.still_accurate.note_required"));
      return;
    }
    setBusy(true);
    setError("");
    try {
      const answer = await confirmSections(target, target.sourceUri, {
        confirm: confirmEntries(mark),
        note: note.trim(),
        ...overRevision(target.revision ?? 0),
      });
      const ignored = notApplied(answer, ["confirm"]);
      if (ignored.length) {
        setError(docsText("ui.not_supported_write", { field: ignored[0] }));
        return;
      }
      // Both conflicts answer `outcome: "conflict"`; only the code's names a confirm entry.
      if (answer.confirm_results?.some((r) => r.result === "conflict")) {
        setMoved(answer.note ?? "");
        return;
      }
      const conflicted = conflictOf(target.sourceUri, answer);
      if (conflicted) {
        setConflict(conflicted);
        return;
      }
      toast(docsText("ui.still_accurate.done"), "ok");
      onOpenChange(false);
      onConfirmed();
    } catch (e) {
      setError(errorLine(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <Modal open={open} onOpenChange={onOpenChange} title={title} description={mark.section || undefined}>
      <div className="space-y-3 text-sm">
        {mode === "ignore" ? (
          <p className="m-0">{docsText("ui.ignore.text")}</p>
        ) : (
          <>
            <p className="m-0">{docsText("ui.still_accurate.text")}</p>
            <p className="m-0">{docsText("ui.still_accurate.parts")}</p>
          </>
        )}
        <ul className="m-0 list-disc space-y-1 pl-5 text-xs">
          {parts.map((p) => (
            <li key={p.key}>{mode === "ignore" ? <code>{declaration(p)}</code> : partLine(p, target.namespace)}</li>
          ))}
        </ul>
        <TextAreaField
          id={`still-accurate-note-${mark.mark_id}`}
          label={docsText("ui.still_accurate.note")}
          value={note}
          onChange={setNote}
          rows={3}
          maxLength={CONFIRM_NOTE_MAX}
          disabled={busy || stopped}
        />
        {moved !== null && (
          <Alert
            role="alert"
            state="warning"
            text={
              <span className="flex flex-wrap items-center gap-2">
                <span>{moved}</span>
                <Button type="secondary" htmlType="button" onClick={onReload}>
                  {docsText("ui.still_accurate.reload")}
                </Button>
              </span>
            }
          />
        )}
        {conflict && <WriteConflictNotice act="edit" conflict={conflict} onReload={onReload} />}
        {error && <Alert role="alert" state="danger" text={error} />}
      </div>
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={() => onOpenChange(false)}>
          {docsText("ui.dialog.cancel")}
        </Button>
        {!stopped && (
          <BusyButton type="primary" htmlType="button" busy={busy} onClick={submit}>
            {title}
          </BusyButton>
        )}
      </ModalFooter>
    </Modal>
  );
}
