import { useEffect, useState } from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { Icon } from "@clickhouse/click-ui/Icon";
import { Link } from "@clickhouse/click-ui/Link";
import { entityHistory, type DecisionView, type EntityView } from "../api/entity";
import { callReason } from "../lib/callReason";
import * as E from "../lib/entityIdentity";
import { identityHref, isModifiedClick } from "../lib/graphLink";
import { useNamespaceRoleRead } from "../lib/namespaceRole";
import { useStore } from "../lib/state";
import { openDecision } from "./entityDecisions";
import { Unavailable } from "./ui";

/** The alias the chip names: the cluster's display name, or the name joined to this one. */
function aliasOf(entity: string, view: EntityView, decisions: DecisionView[]) {
  const members = view.members ?? [];
  const joined =
    view.display_name !== entity
      ? { other: view.display_name, member: members.find((m) => m.name === entity) }
      : { other: members.find((m) => m.name !== entity)?.name, member: members.find((m) => m.name !== entity) };
  const { other, member } = joined;
  if (!other || !member?.source) return null;
  // The pair a `different` separates: the joined name leaves the head's cluster.
  const pair = member.name === entity ? { entity, other } : { entity: member.name, other: entity };
  if (member.source === "person") {
    // The decision may be older than the decisions read: then the line names no one.
    const by = decisions.find((d) => d.decision_id === member.decision_id)?.actor ?? null;
    return { line: E.sameAsLine(other, { decidedBy: by }), other, pair, revoke: member.decision_id ?? null };
  }
  return { line: E.sameAsLine(other, { automatic: member.strategy_label ?? "" }), other, pair, revoke: null };
}

/**
 * The entity chip's identity lines: "Same entity as <x> (automatic, spelling variant)" or
 * "(decided by <who>)", read when the popover opens; **Not the same** (or **Revoke…** for a
 * name a person joined) for a namespace admin; and **Open identity**, the Graph view with the
 * node selected and its Identity section open, at an address a person can share. A failed read
 * leaves the alias line out.
 */
export function EntityChipIdentity({
  entity,
  scope,
  elsewhere,
  onLeave,
}: {
  entity: string;
  scope: { org: string; namespace: string };
  /** The memory was read in another namespace than the page's. */
  elsewhere: boolean;
  /** Closes the popover before the page moves on. */
  onLeave: (go: () => void) => void;
}) {
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(scope.namespace);
  const reason = callReason("entity.decide", roleRead, whoami, scope.namespace);
  const [alias, setAlias] = useState<ReturnType<typeof aliasOf>>(null);
  const { org, namespace } = scope;
  useEffect(() => {
    const ctl = new AbortController();
    entityHistory({ org, namespace }, { entity, decided_by: "person", limit: 20 }, { signal: ctl.signal })
      .then((r) => setAlias(r.entity ? aliasOf(r.entity.name || entity, r.entity, r.decisions) : null))
      .catch(() => undefined);
    return () => ctl.abort();
  }, [org, namespace, entity]);
  const href = identityHref(entity, elsewhere ? namespace : undefined);
  return (
    <section aria-label={E.SECTION} className="space-y-1">
      {alias && <div className="text-xs text-text-muted break-words">{alias.line}</div>}
      {alias && (
        <Unavailable reason={reason}>
          <Button
            type="secondary"
            htmlType="button"
            aria-label={
              alias.revoke
                ? E.revokeName({ decision: "same", names: [entity, alias.other] })
                : E.notTheSameName(alias.other)
            }
            onClick={() =>
              onLeave(() =>
                openDecision(
                  alias.revoke
                    ? { scope, input: { decision: "revoke", decision_id: alias.revoke } }
                    : { scope, input: { decision: "different", ...alias.pair } },
                ),
              )
            }
          >
            {alias.revoke ? E.REVOKE : E.NOT_THE_SAME}
          </Button>
        </Unavailable>
      )}
      <Link
        href={href}
        size="sm"
        onClick={(e: React.MouseEvent) => {
          if (isModifiedClick(e)) return;
          e.preventDefault();
          onLeave(() =>
            useStore.getState().navigate("graph", {
              query: { seed: entity.trim().toLowerCase(), panel: "identity" },
              namespace: elsewhere ? namespace : undefined,
            }),
          );
        }}
      >
        {E.OPEN_IDENTITY}
        <Icon name="arrow-right" size="sm" aria-hidden="true" />
      </Link>
    </section>
  );
}
