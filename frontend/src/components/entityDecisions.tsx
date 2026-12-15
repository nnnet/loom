import { Suspense, lazy, useEffect, useRef, useState } from "react";
import type { DecideAnswer, DecideInput } from "../api/entity";
import { useStore } from "../lib/state";

// The decision dialog is a chunk of its own: only an admin who opens it loads it.
const EntityDecisionModal = lazy(() =>
  import("./EntityDecisionModal").then((m) => ({ default: m.EntityDecisionModal })),
);

type Scope = { org: string; namespace: string };

/** One decision: a dry run first, then a reason and Confirm. */
export interface OneDecision {
  scope: Scope;
  batch?: never;
  input: DecideInput;
  /** Ask for the other name in the dialog (Same entity as…). */
  pick?: boolean;
  /** Tick the identifier acknowledgement from the start (an upgrade separation's pair). */
  acknowledge?: boolean;
  onDone?: (input: DecideInput, answer: DecideAnswer) => void;
}

/** A decision a commit applied, with the input that asked for it. */
export type Decided = { input: DecideInput; answer: DecideAnswer };

/** One decision per listed name or decision, previewed each, under one reason. */
export interface BatchDecision {
  scope: Scope;
  batch: "not_entity" | "revoke";
  items: { label: string; input: DecideInput }[];
  /** Members a multi-member node holds past the 50 the dialog lists. */
  notListed?: number;
  /** The decisions the batch applied, and its result line. A name whose decision was already
   *  in force, or already revoked, applied nothing and is left out. */
  onDone?: (done: Decided[], line: string) => void;
}

export type DecisionRequest = OneDecision | BatchDecision;

export const isBatch = (r: DecisionRequest): r is BatchDecision => "batch" in r;

// Every surface that records decisions mounts a host; a request goes to the newest one still
// mounted. A toast's Revoke… can outlive the surface that raised it: with no host left, it
// opens Settings → Structure, whose Entity identity panel hosts the dialog.
const hosts: ((r: DecisionRequest) => void)[] = [];
let pending: DecisionRequest | null = null;

export function openDecision(request: DecisionRequest): void {
  const host = hosts.at(-1);
  if (host) return host(request);
  pending = request;
  useStore.getState().navigate("setup", { query: { tab: "structure" }, namespace: request.scope.namespace });
}

/** Where the decision dialog opens for the surface that mounts it. A toast's Revoke… tells the
 *  surface that raised it only while that surface's host is mounted; `onOther` hears a commit
 *  made here for a request that tells no surface, such as one whose surface is gone. */
export function DecisionHost({ onOther }: { onOther?: () => void }) {
  // Numbered, so a request made from inside the dialog (a Revoke… on a refusal) starts afresh.
  const [open, setOpen] = useState<{ request: DecisionRequest; n: number } | null>(null);
  const mounted = useRef(false);
  const other = useRef(onOther);
  other.current = onOther;
  useEffect(() => {
    mounted.current = true;
    const host = (request: DecisionRequest) =>
      setOpen((o) => ({
        request: request.onDone ? request : { ...request, onDone: () => other.current?.() },
        n: (o?.n ?? 0) + 1,
      }));
    hosts.push(host);
    if (pending) {
      host(pending);
      pending = null;
    }
    return () => {
      mounted.current = false;
      hosts.splice(hosts.indexOf(host), 1);
    };
  }, []);
  if (!open) return null;
  return (
    <Suspense fallback={null}>
      <EntityDecisionModal
        key={open.n}
        request={open.request}
        live={() => mounted.current}
        onClose={() => setOpen(null)}
      />
    </Suspense>
  );
}
