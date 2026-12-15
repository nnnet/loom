import { useEffect, useId, useRef, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { entityDecide, type ClusterView, type DecideAnswer, type DecideInput } from "../api/entity";
import { ApiError } from "../lib/errors";
import { errorLine } from "../lib/errorWords";
import * as E from "../lib/entityIdentity";
import { inTurn } from "../lib/inTurn";
import { EntityNamePicker } from "./EntityNamePicker";
import { isBatch, openDecision, type BatchDecision, type OneDecision, type DecisionRequest } from "./entityDecisions";
import { toast } from "./Toast";
import { ChoiceGroup, Loading } from "./ui";
import { Modal, ModalFooter } from "./ui/Modal";

/**
 * The decision dialog: pick, preview, reason, Confirm. The dry run runs once the names are
 * known, with no reason; Confirm stays off until a reason is typed and every warning that asks
 * for it is acknowledged. A failed call shows its state and keeps the pick and the reason. A
 * commit closes the dialog, tells the surface (`onDone`) and raises a toast whose Revoke… (a
 * batch's Revoke all) opens this dialog again for the decisions just made, telling the same
 * surface while its host is mounted (`live`). A commit that applied nothing (the decision was
 * already in force, or already revoked) says so in the toast and tells no one.
 */
export function EntityDecisionModal({ request, live, onClose }: ModalProps<DecisionRequest>) {
  return isBatch(request) ? (
    <BatchModal request={request} live={live} onClose={onClose} />
  ) : (
    <OneModal request={request} live={live} onClose={onClose} />
  );
}

type ModalProps<R> = { request: R; live: () => boolean; onClose: () => void };

/** A refusal in the dialog's words, with what can follow it. */
type Refusal =
  | { kind: "blocked"; lines: { text: string; decision: string }[] }
  | { kind: "unknown"; near: Record<string, string[]> }
  | { kind: "retry"; text: string }
  | { kind: "final"; text: string };

function refusal(e: unknown): Refusal {
  if (E.rollingOut(e)) return { kind: "final", text: E.ROLLOUT };
  if (!(e instanceof ApiError)) return { kind: "retry", text: errorLine(e) };
  const reason = typeof e.detail.reason === "string" ? e.detail.reason : "";
  const blocking = Array.isArray(e.detail.blocking_decisions) ? e.detail.blocking_decisions : [];
  if (e.status === 409 && blocking.length)
    return {
      kind: "blocked",
      lines: blocking.map((b) => ({ text: E.blockingLine(b), decision: String(b.decision_id) })),
    };
  if (reason === "cluster_too_large") return { kind: "final", text: E.CLUSTER_TOO_LARGE };
  if (reason === "identifiers_differ") return { kind: "final", text: E.IDENTIFIERS_DIFFER };
  if (reason === "identity_unavailable") return { kind: "retry", text: E.UNAVAILABLE_NOTHING_RECORDED };
  if (reason === "unknown_name")
    return { kind: "unknown", near: (e.detail.did_you_mean as Record<string, string[]>) ?? {} };
  if (e.status === 403) return { kind: "final", text: E.ONLY_ADMIN };
  return { kind: "retry", text: errorLine(e) };
}

/** A dry run already settled: in force, or revoked. */
function settledLine(input: DecideInput, answer: DecideAnswer): string | null {
  const d = answer.decision;
  if (!d) return null;
  if (input.decision === "revoke") return d.revoked_at ? E.alreadyRevoked(d) : null;
  return E.alreadyInForce(d);
}

const names = (c: ClusterView | null | undefined) => new Set((c?.members ?? []).map((m) => m.name));
const hiddenNames = (c: ClusterView | null | undefined) =>
  new Set((c?.members ?? []).filter((m) => m.hidden).map((m) => m.name));
const minus = (a: Set<string>, b: Set<string>) => [...a].filter((n) => !b.has(n));

/** The names a decision changes, by how: joined, separated, hidden or shown again. */
function changes(answer: DecideAnswer): [string, string[]][] {
  const before = answer.cluster_before;
  const after = answer.cluster_after;
  return [
    [E.NAMES_JOIN, minus(names(after), names(before))],
    [E.NAMES_SEPARATE, minus(names(before), names(after))],
    [E.NAMES_HIDE, minus(hiddenNames(after), hiddenNames(before))],
    [E.NAMES_SHOW, minus(hiddenNames(before), hiddenNames(after))],
  ];
}

/** What the preview shows: the names joined, separated, hidden or shown again, each with its
 *  counts, then the values that stop being current and the rest. A count the server did not
 *  finish is named, never printed as 0. */
function Preview({ input, answer, onAgain }: { input: DecideInput; answer: DecideAnswer; onAgain: () => void }) {
  const incomplete = new Set(answer.preview_incomplete ?? []);
  const groups = changes(answer);
  const counts = (n: string) => {
    if (incomplete.has("facts_by_name")) return null;
    const c = answer.facts_by_name?.[n];
    return c ? <span className="text-text-muted"> · {E.factCounts(c.triples, c.rows)}</span> : null;
  };
  const lost = answer.facts_no_longer_current ?? [];
  const total = answer.facts_no_longer_current_total;
  return (
    <div className="space-y-2 text-sm" data-testid="entity-preview">
      {groups
        .filter(([, list]) => list.length)
        .map(([label, list]) => (
          <section key={label} aria-label={label}>
            <div className="text-xs text-text-muted">{label}</div>
            <ul className="m-0 list-none p-0">
              {list.map((n) => (
                <li key={n} className="break-words">
                  <span className="font-mono">{n}</span>
                  {counts(n)}
                </li>
              ))}
            </ul>
          </section>
        ))}
      {lost.length > 0 && (
        <ul className="m-0 list-none p-0">
          {lost.map((f) => (
            <li key={`${f.subject}|${f.relation}|${f.losing_value}`}>{E.stopsCurrent(f)}</li>
          ))}
          {total != null && total > lost.length && <li className="text-text-muted">{E.andMore(total, lost.length)}</li>}
        </ul>
      )}
      {answer.type_conflict && <p className="m-0">{E.typeConflict(answer.type_conflict)}</p>}
      {(answer.rows_not_separated ?? 0) > 0 && (
        <p className="m-0">{E.rowsNotSeparated(answer.rows_not_separated ?? 0)}</p>
      )}
      {incomplete.size > 0 && (
        <div className="space-y-1">
          <ul className="m-0 list-none p-0">
            {[...incomplete].map((count) => (
              <li key={count}>{E.notCounted(count)}</li>
            ))}
          </ul>
          <Button type="secondary" htmlType="button" onClick={onAgain}>
            {E.PREVIEW_AGAIN}
          </Button>
        </div>
      )}
      {Object.entries(answer.did_you_mean ?? {}).map(([n, near]) => (
        <p key={n} className="m-0">
          {E.unknownName(n, near)}
        </p>
      ))}
      {input.decision === "not_entity" && <p className="m-0 text-text-muted">{E.NOT_ENTITY_LATER}</p>}
    </div>
  );
}

/** The refusal shown in place of the preview, with a Revoke… for each blocking decision. */
function RefusalLines({
  refused,
  scope,
  onRetry,
}: {
  refused: Refusal;
  scope: OneDecision["scope"];
  onRetry: () => void;
}) {
  if (refused.kind === "blocked")
    return (
      <ul role="alert" className="m-0 list-none space-y-1 p-0 text-sm">
        {refused.lines.map((l) => (
          <li key={l.decision} className="flex flex-wrap items-center gap-2">
            <span className="min-w-0 flex-1">{l.text}</span>
            <Button
              type="secondary"
              htmlType="button"
              onClick={() => openDecision({ scope, input: { decision: "revoke", decision_id: l.decision } })}
            >
              {E.REVOKE}
            </Button>
          </li>
        ))}
      </ul>
    );
  if (refused.kind === "unknown") return null;
  return (
    <div role="alert" className="flex flex-wrap items-center gap-2 text-sm">
      <span className="min-w-0 flex-1">{refused.text}</span>
      {refused.kind === "retry" && (
        <Button type="secondary" htmlType="button" onClick={onRetry}>
          {E.TRY_AGAIN}
        </Button>
      )}
    </div>
  );
}

/** The toast after a commit: its Revoke… opens the revoke dialog of the decision made. A toast
 *  outlives its surface: once the host is gone, the host that opens the revoke hears it. */
function doneToast(request: OneDecision, live: () => boolean, input: DecideInput, answer: DecideAnswer) {
  const line = E.doneLine(input, answer);
  const made = answer.decision_id;
  if (input.decision === "revoke" || !made) return toast(line, "ok");
  toast(line, "ok", {
    action: {
      label: E.REVOKE,
      run: () =>
        openDecision({
          scope: request.scope,
          input: { decision: "revoke", decision_id: made },
          onDone: live() ? request.onDone : undefined,
        }),
    },
  });
}

function OneModal({ request, live, onClose }: ModalProps<OneDecision>) {
  const { scope } = request;
  const [other, setOther] = useState(request.input.other ?? "");
  const [keep, setKeep] = useState<"entity" | "other">(request.input.keep ?? "other");
  const [ack, setAck] = useState(!!request.acknowledge);
  const [acked, setAcked] = useState<Set<string>>(new Set());
  const [allowUnknown, setAllowUnknown] = useState(false);
  const [reason, setReason] = useState("");
  const [preview, setPreview] = useState<DecideAnswer | null>(null);
  const [refused, setRefused] = useState<Refusal | null>(null);
  const [checking, setChecking] = useState(false);
  const [busy, setBusy] = useState(false);
  const [runs, setRuns] = useState(0);
  const formId = useId();
  // The dry run goes without the identifier acknowledgement, so its warning stays listed
  // with the box ticked; the commit sends it.
  const input: DecideInput = {
    ...request.input,
    ...(request.input.decision === "same" ? { other, keep } : {}),
    ...(allowUnknown ? { allow_unknown: true } : {}),
  };
  const ready = request.input.decision !== "same" || other.trim() !== "";
  const key = JSON.stringify(input);
  // The latest dry run's answer only: one asked before it is dropped.
  const asked = useRef("");
  // Keyed by `key`, the input read whole.
  useEffect(() => {
    setPreview(null);
    setRefused(null);
    if (!ready) return;
    const mine = `${key}#${runs}`;
    asked.current = mine;
    setChecking(true);
    const sent = { ...input, reason: undefined, dry_run: true };
    entityDecide(scope, sent)
      .then((a) => {
        if (asked.current === mine) setPreview(a);
      })
      .catch((e: unknown) => {
        if (asked.current === mine) setRefused(refusal(e));
      })
      .finally(() => {
        if (asked.current === mine) setChecking(false);
      });
  }, [key, runs, ready]);

  const settled = preview ? settledLine(input, preview) : null;
  const warnings = (preview?.warnings ?? []).filter((w) => w !== "unknown_name");
  const allAcked = warnings.every((w) => (w === "identifier_mismatch" ? ack : acked.has(w)));
  const canConfirm = !!preview && !settled && !checking && !busy && reason.trim() !== "" && allAcked;

  const confirm = async () => {
    setBusy(true);
    setRefused(null);
    try {
      const answer = await entityDecide(scope, {
        ...input,
        ...(ack ? { allow_identifier_mismatch: true } : {}),
        reason: reason.trim(),
        dry_run: false,
      });
      if (answer.applied) {
        request.onDone?.(input, answer);
        doneToast(request, live, input, answer);
      } else toast(settledLine(input, answer) ?? E.NOTHING_CHANGED, "ok");
      onClose();
    } catch (e) {
      setRefused(refusal(e));
    } finally {
      setBusy(false);
    }
  };

  const warningLabel = (w: string) =>
    w === "identity_capped" ? E.CAPPED_WARNING : w === "type_conflict" ? E.TYPE_DIFFERS : w;
  return (
    <Modal open onOpenChange={(o) => !o && onClose()} title={E.TITLE[request.input.decision]} className="max-w-[560px]">
      <div className="space-y-4">
        {request.input.decision !== "revoke" && (
          <p className="m-0 font-mono text-sm break-words">{request.input.entity}</p>
        )}
        {request.input.decision === "revoke" && preview?.decision && (
          <p className="m-0 text-sm">{E.decisionWords(preview.decision)}</p>
        )}
        {request.pick && (
          <>
            <EntityNamePicker
              scope={scope}
              id={`${formId}-pick`}
              exclude={request.input.entity}
              value={other}
              onPick={setOther}
            />
            {other && (
              <ChoiceGroup
                label={E.KEEP_WHICH}
                value={keep}
                onChange={setKeep}
                options={[
                  { value: "entity", label: request.input.entity ?? "" },
                  { value: "other", label: other },
                ]}
              />
            )}
          </>
        )}
        {checking && (
          <p role="status" className="m-0 text-sm text-text-muted">
            {E.CHECKING}
          </p>
        )}
        {preview && settled && (
          <p role="status" className="m-0 text-sm">
            {settled}
          </p>
        )}
        {preview && !settled && <Preview input={input} answer={preview} onAgain={() => setRuns((n) => n + 1)} />}
        {preview && !settled && warnings.length > 0 && (
          <div className="space-y-1">
            {warnings.map((w) =>
              w === "identifier_mismatch" ? (
                <Checkbox key={w} checked={ack} onCheckedChange={(x) => setAck(x === true)} label={E.ONE_THING} />
              ) : (
                <Checkbox
                  key={w}
                  checked={acked.has(w)}
                  onCheckedChange={(x) =>
                    setAcked((s) => {
                      const n = new Set(s);
                      if (x === true) n.add(w);
                      else n.delete(w);
                      return n;
                    })
                  }
                  label={warningLabel(w)}
                />
              ),
            )}
          </div>
        )}
        {refused && (
          <RefusalLines
            refused={refused}
            scope={scope}
            onRetry={() => (preview ? void confirm() : setRuns((n) => n + 1))}
          />
        )}
        {refused?.kind === "unknown" && (
          <>
            {Object.entries(refused.near).map(([n, near]) => (
              <p key={n} className="m-0 text-sm">
                {E.unknownName(n, near)}
              </p>
            ))}
            <Checkbox
              checked={allowUnknown}
              onCheckedChange={(x) => setAllowUnknown(x === true)}
              label={E.DECIDE_UNKNOWN}
            />
          </>
        )}
        {!settled && (
          <TextAreaField id={`${formId}-reason`} label={E.REASON} value={reason} onChange={setReason} rows={2} />
        )}
        <p className="m-0 text-xs text-text-muted">{E.appliesTo(scope.namespace)}</p>
      </div>
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Cancel
        </Button>
        {!settled && (
          <Button type="primary" htmlType="button" disabled={!canConfirm} loading={busy} onClick={() => void confirm()}>
            {E.CONFIRM}
          </Button>
        )}
      </ModalFooter>
    </Modal>
  );
}

type Item = BatchDecision["items"][number];
type ItemState = { preview: DecideAnswer | null; refused: string | null };

/** A listed name whose dry run says its decision is already in force, or already revoked. */
const settledItem = (item: Item, s: ItemState | undefined) => (s?.preview ? settledLine(item.input, s.preview) : null);

/** What one listed name's dry run says, in a line: the counts of the names this one decision
 *  hides, shows again, joins or separates, as the single dialog's preview groups them. */
function itemLine(item: Item, s: ItemState | undefined): string {
  if (!s) return E.CHECKING;
  if (s.refused) return s.refused;
  const a = s.preview;
  if (!a) return E.CHECKING;
  const settled = settledLine(item.input, a);
  if (settled) return settled;
  if (a.preview_incomplete?.includes("facts_by_name")) return E.NOT_COUNTED;
  const changed = new Set(changes(a).flatMap(([, list]) => list));
  const total = [...changed].reduce(
    (acc, n) => {
      const c = a.facts_by_name?.[n];
      return c ? { triples: acc.triples + c.triples, rows: acc.rows + c.rows } : acc;
    },
    { triples: 0, rows: 0 },
  );
  return E.factCounts(total.triples, total.rows);
}

function BatchModal({ request, live, onClose }: ModalProps<BatchDecision>) {
  const { scope } = request;
  const items = request.items.slice(0, E.BATCH_NAMES);
  const [ticked, setTicked] = useState<Set<number>>(new Set(items.map((_, i) => i)));
  const [states, setStates] = useState<Map<number, ItemState>>(new Map());
  const [reason, setReason] = useState("");
  const [busy, setBusy] = useState(false);
  // After the commits, when some names were refused or applied nothing: a line for each.
  const [result, setResult] = useState<{ done: number; left: string[] } | null>(null);
  const [runs, setRuns] = useState(0);
  const formId = useId();
  // The dry runs read once per Preview again.
  useEffect(() => {
    let live = true;
    setStates(new Map());
    void inTurn(items, E.BATCH_CALLS, async (item) => {
      const i = items.indexOf(item);
      const s: ItemState = await entityDecide(scope, { ...item.input, dry_run: true })
        .then((preview) => ({ preview, refused: null }))
        .catch((e: unknown) => ({ preview: null, refused: refusalText(e) }));
      if (live) setStates((m) => new Map(m).set(i, s));
    });
    return () => {
      live = false;
    };
  }, [runs]);

  // A name already settled by an earlier decision is shown with its line and not sent.
  const unsettled = (i: number) => !settledItem(items[i], states.get(i));
  const chosen = items.filter((_, i) => ticked.has(i) && unsettled(i));
  const untickedNames = items.filter((_, i) => !ticked.has(i) && unsettled(i)).map((it) => it.label);
  const confirm = async () => {
    setBusy(true);
    const answers = await inTurn(chosen, E.BATCH_CALLS, (item) =>
      entityDecide(scope, { ...item.input, reason: reason.trim(), dry_run: false })
        .then((answer) => ({ item, answer, refused: null as string | null }))
        .catch((e: unknown) => ({ item, answer: null, refused: refusalText(e) })),
    );
    setBusy(false);
    // Only a decision the commit applied counts and can be revoked from the toast: one already
    // in force names the earlier decision, which this batch did not make.
    const done = answers.flatMap((a) => (a.answer?.applied ? [{ input: a.item.input, answer: a.answer }] : []));
    const left = answers.flatMap((a) => {
      const why = a.refused ?? (a.answer && !a.answer.applied ? settledLine(a.item.input, a.answer) : null);
      return why ? [E.refusedLine(a.item.label, why)] : [];
    });
    const line = E.batchDone(request.batch, done.length, chosen.length);
    request.onDone?.(done, line);
    if (request.batch === "not_entity" && done.length)
      toast(line, "ok", {
        action: {
          label: E.revokeAll(done.length),
          run: () =>
            openDecision({
              scope,
              batch: "revoke",
              items: done.map((d) => ({
                label: d.input.entity ?? "",
                input: { decision: "revoke", decision_id: d.answer.decision_id ?? "" },
              })),
              onDone: live() ? request.onDone : undefined,
            }),
        },
      });
    else toast(line, "ok");
    if (left.length) setResult({ done: done.length, left });
    else onClose();
  };

  return (
    <Modal open onOpenChange={(o) => !o && onClose()} title={E.BATCH_TITLE[request.batch]} className="max-w-[560px]">
      <div className="space-y-3">
        {result ? (
          <div role="status" className="space-y-1 text-sm">
            <p className="m-0">{E.batchDone(request.batch, result.done, result.done + result.left.length)}</p>
            <ul className="m-0 list-none p-0">
              {result.left.map((r) => (
                <li key={r}>{r}</li>
              ))}
            </ul>
          </div>
        ) : (
          <>
            <ul
              className="m-0 max-h-72 list-none space-y-1 overflow-auto p-0"
              aria-label={E.BATCH_TITLE[request.batch]}
            >
              {items.map((item, i) => (
                <li key={`${item.label}-${i}`} className="flex flex-wrap items-center gap-2 text-sm">
                  <Checkbox
                    checked={ticked.has(i) && unsettled(i)}
                    disabled={!unsettled(i)}
                    onCheckedChange={(x) =>
                      setTicked((s) => {
                        const n = new Set(s);
                        if (x === true) n.add(i);
                        else n.delete(i);
                        return n;
                      })
                    }
                    label={<span className="font-mono">{item.label}</span>}
                    aria-label={item.label}
                  />
                  <span className="text-xs text-text-muted">{itemLine(item, states.get(i))}</span>
                </li>
              ))}
            </ul>
            {request.notListed ? <p className="m-0 text-xs text-text-muted">{E.notListed(request.notListed)}</p> : null}
            {request.batch === "not_entity" && untickedNames.length > 0 && (
              <p className="m-0 text-xs text-text-muted">{E.staysVisible(untickedNames)}</p>
            )}
            {request.batch === "not_entity" && <p className="m-0 text-xs text-text-muted">{E.NOT_ENTITY_LATER}</p>}
            {[...states.values()].some((s) => s.preview?.preview_incomplete?.length) && (
              <Button type="secondary" htmlType="button" onClick={() => setRuns((n) => n + 1)}>
                {E.PREVIEW_AGAIN}
              </Button>
            )}
            {states.size < items.length && <Loading layout="inline" label={E.CHECKING} />}
            <TextAreaField id={`${formId}-reason`} label={E.REASON} value={reason} onChange={setReason} rows={2} />
            <p className="m-0 text-xs text-text-muted">{E.appliesTo(scope.namespace)}</p>
          </>
        )}
      </div>
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          {result ? "Close" : "Cancel"}
        </Button>
        {!result && (
          <Button
            type="primary"
            htmlType="button"
            disabled={busy || !reason.trim() || chosen.length === 0}
            loading={busy}
            onClick={() => void confirm()}
          >
            {E.CONFIRM}
          </Button>
        )}
      </ModalFooter>
    </Modal>
  );
}

/** A batch member's refusal in one line. */
function refusalText(e: unknown): string {
  const r = refusal(e);
  if (r.kind === "blocked") return r.lines.map((l) => l.text).join(" ");
  if (r.kind === "unknown") return E.unknownName(Object.keys(r.near)[0] ?? "", Object.values(r.near)[0] ?? []);
  return r.text;
}
