import { useEffect, useRef, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { entityHistory, type ClusterMember, type DecideInput, type HistoryAnswer } from "../../api/entity";
import { openDecision, type Decided } from "../../components/entityDecisions";
import { Loading, SectionHeading, Tip, Unavailable } from "../../components/ui";
import { ListState } from "../../components/ui/ListState";
import { callReason } from "../../lib/callReason";
import * as E from "../../lib/entityIdentity";
import { errorLine } from "../../lib/errorWords";
import { useAbortableEffect } from "../../lib/hooks";
import { useNamespaceRoleRead } from "../../lib/namespaceRole";
import { useStore } from "../../lib/state";

type Read = { state: "loading" } | { state: "read"; answer: HistoryAnswer } | { state: "failed"; error: unknown };

/**
 * The Inspector's Identity section for the selected node: its display name, each other name
 * of its cluster with how it joined (automatic: the strategy and a confidence band; decided:
 * who, when and why), the decisions in force that name it, and the upgrade's separations of
 * the last 90 days. A namespace admin records decisions here; anyone else reads the section
 * with each control unavailable and its reason. A failed read says so with Retry, and keeps
 * the decision controls off, as does an identity the server could not read.
 */
export function IdentitySection({
  scope,
  entity,
  asOf,
  version,
  focusDecision,
  onFocused,
  headingRef,
  onDecided,
}: {
  scope: { org: string; namespace: string };
  entity: string;
  /** A past time set on the Graph: decisions hold for every date. */
  asOf: string;
  /** Moves after each decision, so the section reads its node again. */
  version: number;
  /** The decision whose row takes the focus once it is listed (after a `different`). */
  focusDecision?: string | null;
  /** The row took the focus: later reads of the section leave the focus where it is. */
  onFocused?: () => void;
  headingRef?: React.Ref<HTMLDivElement>;
  /** The decisions a dialog applied, and the batch's line when it was a batch. */
  onDecided: (done: Decided[], line?: string) => void;
}) {
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(scope.namespace);
  const readReason = callReason("entity.history", roleRead, whoami, scope.namespace);
  const [read, setRead] = useState<Read>({ state: "loading" });
  const [retries, setRetries] = useState(0);
  const listRef = useRef<HTMLDivElement>(null);
  useAbortableEffect(
    (signal, live) => {
      if (readReason) return;
      setRead({ state: "loading" });
      entityHistory(scope, { entity, limit: E.MEMBERS_SHOWN }, { signal })
        .then((answer) => live() && setRead({ state: "read", answer }))
        .catch((error: unknown) => live() && setRead({ state: "failed", error }));
    },
    [scope.org, scope.namespace, entity, version, retries, readReason],
  );
  useEffect(() => {
    if (!focusDecision || read.state !== "read") return;
    const row = listRef.current?.querySelector<HTMLElement>(`[data-decision-id="${CSS.escape(focusDecision)}"] button`);
    if (!row) return;
    row.focus();
    onFocused?.();
  }, [focusDecision, read]);

  const answer = read.state === "read" ? read.answer : null;
  const view = answer?.entity ?? null;
  const unread = !!view && (view.known === null || E.identityUnread(answer?.degraded));
  const rollout = read.state === "failed" && E.rollingOut(read.error);
  const decideReason =
    callReason("entity.decide", roleRead, whoami, scope.namespace) ??
    (rollout
      ? E.ROLLOUT
      : read.state === "failed"
        ? E.UNREAD
        : unread
          ? E.UNREAD
          : read.state === "loading"
            ? E.LOADING_IDENTITY
            : null);
  const decide = (input: DecideInput, extra: { pick?: boolean; acknowledge?: boolean } = {}) =>
    openDecision({ scope, input, ...extra, onDone: (input, answer) => onDecided([{ input, answer }]) });

  const members = view?.members ?? [];
  const display = view?.display_name ?? entity;
  const others = members.filter((m) => m.name !== entity);
  const decidedBy = (m: ClusterMember) => answer?.decisions.find((d) => d.decision_id === m.decision_id);
  const active = (answer?.decisions ?? []).filter((d) => !d.revoked_at);
  const separated = (answer?.upgrade_separated ?? []).filter((s) => !s.restored && E.stillListed(s.separated_at));
  // Every listed name an earlier decision has not hidden yet; the rest go uncounted.
  const hideAll = () => {
    const shown = members.length ? members.filter((m) => !m.hidden) : [{ name: entity }];
    const notListed = Math.max(0, (view?.members_total ?? 0) - members.length);
    // No listed name is left to hide: the node's own dialog, whose dry run says whether a
    // decision already hides it.
    if (shown.length === 0) return decide({ decision: "not_entity", entity });
    if (shown.length === 1 && !notListed) return decide({ decision: "not_entity", entity: shown[0].name });
    openDecision({
      scope,
      batch: "not_entity",
      items: shown.map((m) => ({ label: m.name, input: { decision: "not_entity", entity: m.name } })),
      notListed,
      onDone: onDecided,
    });
  };

  return (
    <div className="mt-4" ref={listRef}>
      <div ref={headingRef} tabIndex={-1} className="outline-none">
        <SectionHeading label={E.SECTION} />
      </div>
      {readReason ? (
        <p className="m-0 text-xs text-text-muted">{readReason}</p>
      ) : read.state === "loading" ? (
        <Loading layout="inline" label={E.LOADING_IDENTITY} />
      ) : read.state === "failed" ? (
        rollout ? (
          <p className="m-0 text-xs text-text-muted">{E.ROLLOUT}</p>
        ) : (
          <ListState kind="error" things={E.THE_IDENTITY} error={read.error} onRetry={() => setRetries((n) => n + 1)} />
        )
      ) : (
        <div className="space-y-2 text-xs">
          {unread && <p className="m-0 text-text-muted">{E.UNREAD}</p>}
          {E.identityCapped(answer?.degraded) && <p className="m-0 text-text-muted">{E.CAPPED_WARNING}</p>}
          {asOf && <p className="m-0 text-text-muted">{E.PAST_TIME}</p>}
          {display !== entity && (
            <p className="m-0">
              {E.SHOWN_AS} <span className="font-mono">{display}</span>
            </p>
          )}
          {view?.hidden && <p className="m-0">{E.hiddenNotice(entity, view.hidden.by, view.hidden.at)}</p>}
          {others.length > 0 && (
            <ul className="m-0 list-none space-y-1 p-0" aria-label={E.OTHER_NAMES}>
              {others.map((m) => {
                const decided = m.source === "person" ? decidedBy(m) : undefined;
                return (
                  <li key={m.name} className="pane-card">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="min-w-0 flex-1 break-words font-mono">{m.name}</span>
                      {m.hidden && <Badge text={E.HIDDEN} state="neutral" size="sm" />}
                      {m.source === "automatic" && (
                        <Tip content={E.confidenceTip(m.confidence)} disabled={m.confidence == null}>
                          <span>
                            <Badge text={E.AUTOMATIC} state="neutral" size="sm" />
                          </span>
                        </Tip>
                      )}
                      {m.source === "person" && <Badge text={E.DECIDED} state="info" size="sm" />}
                    </div>
                    <div className="mt-0.5 text-text-muted">
                      {m.source === "automatic" && E.automaticDetail(m)}
                      {decided && E.decidedLine(decided)}
                    </div>
                    <div className="mt-1 flex flex-wrap gap-1">
                      {m.source === "automatic" && (
                        <Unavailable reason={decideReason}>
                          <Button
                            type="secondary"
                            htmlType="button"
                            aria-label={E.notTheSameName(m.name)}
                            onClick={() => decide({ decision: "different", entity: m.name, other: entity })}
                          >
                            {E.NOT_THE_SAME}
                          </Button>
                        </Unavailable>
                      )}
                      {m.source === "person" && m.decision_id && (
                        <Unavailable reason={decideReason}>
                          <Button
                            type="secondary"
                            htmlType="button"
                            aria-label={E.revokeName({ decision: "same", names: [m.name, entity] })}
                            onClick={() => decide({ decision: "revoke", decision_id: m.decision_id ?? "" })}
                          >
                            {E.REVOKE}
                          </Button>
                        </Unavailable>
                      )}
                    </div>
                  </li>
                );
              })}
            </ul>
          )}
          {(view?.members_total ?? 0) > E.MEMBERS_SHOWN && (
            <p className="m-0 text-text-muted">{E.andMore(view?.members_total ?? 0)}</p>
          )}
          {separated.map((s) => (
            <p key={s.decision_id} className="m-0 flex flex-wrap items-center gap-1.5">
              <span>{E.separatedLine(s, entity)}</span>
              {s.joinable ? (
                <Unavailable reason={decideReason}>
                  <Button
                    type="secondary"
                    htmlType="button"
                    onClick={() =>
                      decide({ decision: "same", entity: s.mention, other: s.former_canonical }, { acknowledge: true })
                    }
                  >
                    {E.SAME_ENTITY_AS}
                  </Button>
                </Unavailable>
              ) : (
                <span className="text-text-muted">{E.NOT_JOINABLE}</span>
              )}
            </p>
          ))}
          {active.length > 0 && (
            <section aria-label={E.DECISIONS_ON_NAME}>
              <div className="section-label text-text-muted">{E.DECISIONS_ON_NAME}</div>
              <ul className="m-0 list-none space-y-1 p-0">
                {active.map((d) => (
                  <li
                    key={d.decision_id}
                    data-decision-id={d.decision_id}
                    className="flex flex-wrap items-center gap-1.5"
                  >
                    <span className="min-w-0 flex-1">
                      {E.decisionWords(d, entity)}
                      <span className="block text-text-muted">{E.decidedLine(d)}</span>
                    </span>
                    <Unavailable reason={decideReason}>
                      <Button
                        type="secondary"
                        htmlType="button"
                        aria-label={E.revokeName(d)}
                        onClick={() => decide({ decision: "revoke", decision_id: d.decision_id })}
                      >
                        {E.REVOKE}
                      </Button>
                    </Unavailable>
                  </li>
                ))}
              </ul>
            </section>
          )}
          <div className="flex flex-wrap gap-1">
            <Unavailable reason={decideReason}>
              <Button
                type="secondary"
                htmlType="button"
                aria-label={E.sameEntityAsName(entity)}
                onClick={() => decide({ decision: "same", entity }, { pick: true })}
              >
                {E.SAME_ENTITY_AS}
              </Button>
            </Unavailable>
            <Unavailable reason={decideReason}>
              <Button type="secondary" htmlType="button" aria-label={E.notAnEntityName(entity)} onClick={hideAll}>
                {E.NOT_AN_ENTITY}
              </Button>
            </Unavailable>
          </div>
          <Link
            component="button"
            type="button"
            size="sm"
            onClick={() => useStore.getState().navigate("setup", { query: { tab: "structure" } })}
          >
            {E.FULL_HISTORY}
          </Link>
        </div>
      )}
    </div>
  );
}

type HiddenMembers = { names: string[]; ids: string[] } | { failed: unknown } | null;

/**
 * The Graph search's notice for a seed a person marked not an entity, with Revoke…. When other
 * names of its cluster are hidden too, it names them all and offers Revoke all, so revoking
 * from here never brings back one spelling and leaves the others hidden without a word; a
 * failed read of those names offers the single Revoke… with the read's error.
 */
export function HiddenNameNotice({
  scope,
  asked,
  line,
  hiddenBy,
  onDecided,
}: {
  scope: { org: string; namespace: string };
  asked: string;
  line: string;
  hiddenBy: string | null;
  onDecided: (done: Decided[], line?: string) => void;
}) {
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(scope.namespace);
  const reason = callReason("entity.decide", roleRead, whoami, scope.namespace);
  const [hidden, setHidden] = useState<HiddenMembers>(null);
  useAbortableEffect(
    (signal, live) => {
      setHidden(null);
      entityHistory(scope, { entity: asked, decided_by: "person", limit: E.MEMBERS_SHOWN }, { signal })
        .then((r) => {
          const held = (r.entity?.members ?? []).filter((m) => m.hidden);
          if (live()) setHidden({ names: held.map((m) => m.name), ids: held.map((m) => m.hidden?.decision_id ?? "") });
        })
        .catch((failed: unknown) => live() && setHidden({ failed }));
    },
    [scope.org, scope.namespace, asked],
  );
  const together = hidden && "names" in hidden && hidden.names.length > 1 ? hidden : null;
  return (
    <p role="status" className="m-0 flex flex-wrap items-center gap-2 text-xs">
      <span>{together ? E.hiddenTogether(together.names) : line}</span>
      {together ? (
        <Unavailable reason={reason}>
          <Button
            type="secondary"
            htmlType="button"
            onClick={() =>
              openDecision({
                scope,
                batch: "revoke",
                items: together.names.map((n, i) => ({
                  label: n,
                  input: { decision: "revoke", decision_id: together.ids[i] },
                })),
                onDone: onDecided,
              })
            }
          >
            {E.revokeAll(together.names.length)}
          </Button>
        </Unavailable>
      ) : (
        hiddenBy && (
          <Unavailable reason={reason}>
            <Button
              type="secondary"
              htmlType="button"
              onClick={() =>
                openDecision({
                  scope,
                  input: { decision: "revoke", decision_id: hiddenBy },
                  onDone: (input, answer) => onDecided([{ input, answer }]),
                })
              }
            >
              {E.REVOKE}
            </Button>
          </Unavailable>
        )
      )}
      {hidden && "failed" in hidden && (
        <span className="text-text-muted">{errorLine(hidden.failed, { read: true })}</span>
      )}
    </p>
  );
}
