import { useEffect, useRef, useState } from "react";
import { Badge, type BadgeState } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { Link } from "@clickhouse/click-ui/Link";
import { Table } from "@clickhouse/click-ui/Table";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  LONG_CALL_MS,
  exportErasureScope,
  getErasureStatus,
  listErasures,
  requestErasure,
  type ErasureExport,
  type ErasureListRow,
  type ErasureScope,
  type ErasureStatus,
  type SourceWithoutReader,
  type WaitingOnHold,
} from "../../api";
import { useIdentity, useStore } from "../../lib/state";
import { collectionTitleOf, useSharedCollections } from "../../lib/collectionPlaces";
import { kindLabel } from "../../lib/knowledgeSources";
import { hasAdminClaim, hasOrgAdminClaim, hasWriterClaim } from "../../lib/role";
import { NO_NAMESPACE_PICKED, needsRole, useNamespaceRoleRead } from "../../lib/namespaceRole";
import { ACCESS_LOADING, roleGap, rolesUnseen } from "../../lib/callReason";
import { useAbortableEffect } from "../../lib/hooks";
import { ApiError } from "../../lib/errors";
import { listTime } from "../../lib/format";
import { humanizeError } from "../../lib/errorWords";
import { NameBadge } from "../../components/AgentBadge";
import { ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { TableSkeleton } from "../../components/Skeleton";
import { confirmAction } from "../../components/ConfirmDialog";
import { toast } from "../../components/Toast";
import {
  Alert,
  ChoiceGroup,
  Loading,
  MetaList,
  MetaRow,
  SectionHeading,
  TipTarget,
  Unavailable,
  fieldError,
} from "../../components/ui";
import { saveJson } from "../../lib/download";
import { holdBadge, leftBehindLabel, waitsOn } from "../../lib/erasureHolds";
import { holdLink } from "../../lib/legalHolds";

const ERASURE_STATE: Record<string, BadgeState> = { completed: "success", failed: "danger" };

type ScopeKind = ErasureScope["scope_type"];

/**
 * The erasure sagas of the org, and the controls to start one or export a scope's data.
 * erasure.list scopes the rows by caller (an org admin sees every one; anyone else the
 * namespace-scoped erasures of the namespaces they reach). Each scope is offered by the
 * rule its handler applies: erasing a namespace needs admin there (a grant counts) and a
 * flat claim of writer or above (the op is authorized for the org before the handler
 * reads the grant), exporting one an admin claim (the op is authorized for the org, where
 * only a claim reaches), and either for one user across the org an org admin claim.
 */
export function ErasuresPanel() {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const { role } = roleRead;
  const [rows, setRows] = useState<ErasureListRow[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [dialog, setDialog] = useState<"request" | "export" | null>(null);
  const [details, setDetails] = useState<string | null>(null);

  const orgWide: ScopeKind[] = hasOrgAdminClaim(whoami) ? ["user_id"] : [];
  // With no namespace picked there is no namespace to name: only the org-wide scope is left.
  const here: ScopeKind[] = identity.namespace ? ["namespace"] : [];
  const eraseScopes: ScopeKind[] = [...(role === "admin" && hasWriterClaim(whoami) ? here : []), ...orgWide];
  const exportScopes: ScopeKind[] = [...(hasAdminClaim(whoami) ? here : []), ...orgWide];
  // Both stay in view for whoever reaches no scope, with what the token or the role lacks:
  // export gates on the token's flat claim alone, erasure on admin here and a writer claim.
  // Before whoami is read neither is known, and export never turns on a namespace role.
  const exportReason =
    exportScopes.length > 0
      ? null
      : !whoami
        ? ACCESS_LOADING
        : hasAdminClaim(whoami)
          ? NO_NAMESPACE_PICKED
          : "Exporting data needs a token with an admin claim.";
  // erasure.request names no namespace to the transport, which refuses a token scoped per
  // namespace outright (`_check_scoped_without_target`): its line is the flat claim's, never
  // the server-decides one roleGap gives such a token.
  const eraseNeeds = (): string | null => {
    const ns = identity.namespace;
    const writerClaim = "Erasing data needs a token with a writer claim or above.";
    if (eraseScopes.length > 0) return null;
    if (!whoami) return ACCESS_LOADING;
    if (rolesUnseen(whoami)) return writerClaim;
    // Picking a namespace helps only a token that may erase: admin there is what is left.
    if (!ns) return hasWriterClaim(whoami) ? NO_NAMESPACE_PICKED : writerClaim;
    const gap = roleGap(roleRead, whoami, ns);
    if (gap) return gap;
    if (role === "admin") return writerClaim;
    if (hasWriterClaim(whoami)) return needsRole("admin", ns);
    return `Erasing data needs admin on ${ns} and a token with a writer claim or above.`;
  };
  const eraseReason = eraseNeeds();
  // A reason that appears while its dialog is idle closes it (and its open confirm), so nothing
  // is sent below the gate. A dialog whose request runs stays: its answer or refusal lands
  // there, and no second request can start over it.
  const running = useRef(false);
  useEffect(() => {
    if (running.current) return;
    if ((dialog === "request" && eraseReason) || (dialog === "export" && exportReason)) setDialog(null);
  }, [dialog, eraseReason, exportReason]);

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      setRows(null);
      listErasures({ org: identity.org }, { limit: 100, signal })
        .then((r) => {
          if (live()) setRows(r.rows || []);
        })
        .catch((e) => {
          if (live()) setError(e);
        });
    },
    [identity.org, reload],
  );

  const actions = (
    <div className="mb-4 flex flex-wrap justify-end gap-2">
      <Unavailable reason={exportReason}>
        <Button type="secondary" htmlType="button" onClick={() => setDialog("export")}>
          Export data
        </Button>
      </Unavailable>
      <Unavailable reason={eraseReason}>
        <Button type="danger" htmlType="button" onClick={() => setDialog("request")}>
          Erase data
        </Button>
      </Unavailable>
    </div>
  );

  let body: React.ReactNode;
  if (error) {
    body = <ListState kind="error" things="erasures" error={error} onRetry={() => setReload((n) => n + 1)} />;
  } else if (rows !== null && rows.length === 0) {
    body = (
      <ListState
        kind="empty"
        icon="trash"
        title="No erasures yet"
        description="An erasure removes everything Loom holds for one namespace or one user, across every table and external backend, and lands here with its status. Single memories deleted by hand are under Memories → Recently deleted."
      />
    );
  } else {
    body = <ErasuresTable rows={rows} onDetails={setDetails} />;
  }

  return (
    <>
      {actions}
      {body}
      {dialog && (
        <ScopeDialog
          mode={dialog}
          scopes={dialog === "request" ? eraseScopes : exportScopes}
          onRunning={(r) => {
            running.current = r;
          }}
          onClose={(changed) => {
            setDialog(null);
            if (changed) setReload((n) => n + 1);
          }}
        />
      )}
      {details && <ErasureDetails erasureId={details} onClose={() => setDetails(null)} />}
    </>
  );
}

function ErasuresTable({ rows, onDetails }: { rows: ErasureListRow[] | null; onDetails: (id: string) => void }) {
  return (
    <Table
      aria-label="Erasures"
      aria-busy={rows === null || undefined}
      noDataMessage={rows === null ? <TableSkeleton label="Loading erasures" /> : undefined}
      size="sm"
      headers={[
        { label: "Scope" },
        { label: "Requester" },
        { label: "Status" },
        { label: "Steps", width: "80px" },
        { label: "Requested", width: "120px" },
        { label: "Completed", width: "120px" },
        { label: <span className="sr-only">Actions</span>, width: "96px" },
      ]}
      rows={(rows ?? []).map((r) => ({
        id: r.erasure_id,
        items: [
          {
            label: (
              <span className="font-mono text-xs">
                <span className="text-text-muted">{r.scope_type}=</span>
                {r.scope_value}
              </span>
            ),
          },
          { label: <NameBadge name={r.requester} /> },
          {
            label: (
              <span className="inline-flex items-center gap-2">
                <Badge text={r.status} state={ERASURE_STATE[r.status] ?? "neutral"} size="sm" />
                <HoldBadge waiting={r.waiting_on_holds} />
                {r.reversals_count > 0 && (
                  <TipTarget
                    tip={`${r.reversals_count} memor${r.reversals_count === 1 ? "y" : "ies"} restored after the erasure — the "completed" status overstates what's actually erased.`}
                  >
                    <Badge text={`${r.reversals_count} reversed`} state="warning" size="sm" />
                  </TipTarget>
                )}
              </span>
            ),
          },
          { label: <span className="tabular">{r.steps_completed_count}</span> },
          { label: <ListTime time={r.requested_at} quiet /> },
          { label: r.completed_at ? <ListTime time={r.completed_at} quiet /> : "—" },
          {
            label: (
              <Button
                type="empty"
                htmlType="button"
                aria-label={`Details of the erasure of ${r.scope_type}=${r.scope_value} requested ${listTime(r.requested_at)}`}
                onClick={() => onDetails(r.erasure_id)}
              >
                Details
              </Button>
            ),
          },
        ],
      }))}
    />
  );
}

// The toast for an erasure still running when the dialog closes: no answer, or the
// saga's run stepped aside for another run of it that is still working.
const STILL_RUNNING = "The erasure may still be running; it shows below as in progress until it ends";

const SCOPE_LABEL: Record<ScopeKind, string> = {
  namespace: "This namespace",
  user_id: "One user, across the org",
};

/** The erase and export dialogs: the same scope choice, then either the saga (after a
 *  confirmation) or the export, saved as a JSON file. */
function ScopeDialog({
  mode,
  scopes,
  onRunning,
  onClose,
}: {
  mode: "request" | "export";
  scopes: ScopeKind[];
  /** Whether a request is running: the panel's gate keeps a running dialog open. */
  onRunning: (running: boolean) => void;
  onClose: (changed: boolean) => void;
}) {
  const identity = useIdentity();
  const namespace = identity.namespace;
  const requester = useStore((s) => s.whoami?.subject) || "dashboard";
  const [pickedKind, setPickedKind] = useState<ScopeKind>(scopes[0]);
  // The scope a running request was sent for: the dialog shows it until the answer lands,
  // whatever is offered by then. Idle, it shows the scope still offered: a namespace that
  // empties while the dialog is open (Back) leaves the org-wide one.
  const [sent, setSent] = useState<ErasureScope | null>(null);
  const busy = sent !== null;
  const [userId, setUserId] = useState("");
  const [error, setError] = useState<string | null>(null);
  // Closed by the gate, the dialog dismisses its open confirm, so nothing is sent below it.
  const gone = useRef<AbortController | null>(null);
  useEffect(() => {
    const leaving = new AbortController();
    gone.current = leaving;
    return () => leaving.abort();
  }, []);

  const user = userId.trim();
  const idleKind = scopes.includes(pickedKind) ? pickedKind : scopes[0];
  const scope: ErasureScope = sent ?? {
    scope_type: idleKind,
    scope_value: idleKind === "namespace" ? namespace : user,
  };
  const kind = scope.scope_type;
  const userError = kind === "user_id" && userId !== "" && ["-", "*"].includes(user) ? "Name one user" : null;
  // A refusal that lands once the gate has a reason leaves the dialog open with no scope offered.
  const ready = !busy && scopes.includes(kind) && scope.scope_value !== "" && !userError;
  const target = kind === "namespace" ? `namespace ${scope.scope_value}` : `user ${scope.scope_value} across the org`;
  const erase = mode === "request";

  const submit = async () => {
    if (!ready) return;
    if (erase) {
      const ok = await confirmAction({
        title: `Erase everything for ${target}?`,
        message: "Every row is deleted, in every table and external backend. Nothing can be restored.",
        confirmLabel: "Erase",
        danger: true,
        signal: gone.current?.signal,
      });
      if (!ok) return;
    }
    setSent(scope);
    onRunning(true);
    setError(null);
    const signal = AbortSignal.timeout(LONG_CALL_MS);
    try {
      if (erase) {
        const r = await requestErasure(identity.org, scope, requester, signal);
        if (r.status === "in_progress") toast(STILL_RUNNING, "info");
        else if (r.status === "failed") toast(`Erasure failed: ${r.failure_reason}`, "error");
        else toast(`Erasure ${r.status}`, "ok");
        onClose(true);
      } else {
        const data = await exportErasureScope(identity.org, scope, requester, SECTION_LIMIT, signal);
        saveJson(data, `loom-export-${scope.scope_value}.json`);
        const cut = truncatedSections(data);
        if (cut.length) toast(`The export stopped at its limit in ${cut.join(", ")}`, "info");
        onClose(false);
      }
    } catch (e) {
      // Only a 4xx is a refusal. Without an answer, or after a 5xx (Loom's own may come
      // after the saga was registered), the saga may still be running, and a second Erase
      // would start another.
      if (erase && !(e instanceof ApiError && e.status < 500)) {
        toast(STILL_RUNNING, "info");
        onClose(true);
        return;
      }
      // The dialog may show another scope once idle: the refusal names the one it was for.
      setError(`Couldn't ${erase ? "erase" : "export"} ${target}: ${humanizeError(e, { bare: true })}`);
      setSent(null);
    } finally {
      onRunning(false);
    }
  };

  return (
    <Modal
      open
      onOpenChange={(v) => !v && !busy && onClose(false)}
      title={erase ? "Erase data" : "Export data"}
      className="w-full max-w-[520px]"
    >
      <form
        onSubmit={(e) => {
          e.preventDefault();
          void submit();
        }}
      >
        <div className="space-y-4">
          <p className="text-sm text-text-muted leading-relaxed">
            {erase
              ? "Removes every memory, document, conversation and event Loom holds for the scope, then checks that none is left."
              : `Downloads the memories, documents, conversations and events Loom holds for the scope as one JSON file, up to ${SECTION_LIMIT.toLocaleString()} rows a section; conversations also stop at a size limit.`}
          </p>
          {scopes.length > 1 && (
            <ChoiceGroup
              label="Scope"
              value={kind}
              onChange={setPickedKind}
              options={scopes.map((s) => ({ value: s, label: SCOPE_LABEL[s] }))}
              disabled={busy}
            />
          )}
          {/* A single scope is still said: one user's spans the org. */}
          {(scopes.length === 1 || kind === "namespace") && (
            <MetaList>
              {scopes.length === 1 && <MetaRow label="Scope">{SCOPE_LABEL[kind]}</MetaRow>}
              {kind === "namespace" && (
                <MetaRow label="Namespace">
                  <span className="font-mono">{scope.scope_value}</span>
                </MetaRow>
              )}
            </MetaList>
          )}
          {kind === "user_id" && (
            <TextField
              id="erasure-user-id"
              label="User id"
              value={userId}
              onChange={setUserId}
              disabled={busy}
              {...fieldError("erasure-user-id-error", userError)}
            />
          )}
          {error && <Alert role="alert" state="danger" text={error} />}
        </div>
        <ModalFooter>
          <Button type="secondary" htmlType="button" disabled={busy} onClick={() => onClose(false)}>
            Cancel
          </Button>
          <Button type={erase ? "danger" : "primary"} htmlType="submit" disabled={!ready} loading={busy}>
            {erase ? "Erase" : "Download"}
          </Button>
        </ModalFooter>
      </form>
    </Modal>
  );
}

// erasure.export's default `section_limit`.
const SECTION_LIMIT = 10_000;

const SECTIONS = ["memory", "knowledge", "conversations", "conversation_threads", "agent_events", "audit_log"] as const;

/** The sections the export cut at their limit. */
function truncatedSections(data: ErasureExport): string[] {
  return SECTIONS.filter((s) => data[s].truncated).map((s) => s.replaceAll("_", " "));
}

/** One saga's state from erasure.status: where it stands and what the final census found. */
function ErasureDetails({ erasureId, onClose }: { erasureId: string; onClose: () => void }) {
  const [status, setStatus] = useState<ErasureStatus | null>(null);
  const [error, setError] = useState<unknown>(null);
  useAbortableEffect(
    (signal, live) => {
      getErasureStatus(erasureId, { signal })
        .then((s) => live() && setStatus(s))
        .catch((e) => live() && setError(e));
    },
    [erasureId],
  );
  const residue = Object.entries(status?.residue ?? {}).filter(([, n]) => n > 0);
  return (
    <Modal open onOpenChange={(v) => !v && onClose()} title="Erasure details" className="w-full max-w-[560px]">
      {!!error && <Alert role="alert" state="danger" text={humanizeError(error, { read: true })} />}
      {!error && status === null && <Loading label="Loading erasure" />}
      {status && !status.found && <Alert state="warning" text="This erasure is no longer recorded." />}
      {status?.found && (
        <MetaList>
          <MetaRow label="Scope">
            <span className="font-mono text-xs">
              {status.scope_type}={status.scope_value}
            </span>
          </MetaRow>
          <MetaRow label="Status">
            <span className="inline-flex items-center gap-2">
              <Badge
                text={status.status ?? "unknown"}
                state={ERASURE_STATE[status.status ?? ""] ?? "neutral"}
                size="sm"
              />
              <HoldBadge waiting={status.waiting_on_holds} />
            </span>
          </MetaRow>
          <MetaRow label="Requester">{status.requester && <NameBadge name={status.requester} />}</MetaRow>
          {status.requested_at && (
            <MetaRow label="Requested">
              <ListTime time={status.requested_at} />
            </MetaRow>
          )}
          {status.completed_at && (
            <MetaRow label="Completed">
              <ListTime time={status.completed_at} />
            </MetaRow>
          )}
          {status.verified_at && (
            <MetaRow label="Verified">
              <ListTime time={status.verified_at} />
            </MetaRow>
          )}
          {status.failure_reason && <MetaRow label="Failure">{status.failure_reason}</MetaRow>}
          <MetaRow label={leftBehindLabel(status.holds_partial)}>
            {!status.verified_at ? (
              status.status === "in_progress" ? (
                "Not checked yet"
              ) : (
                "Counts unavailable"
              )
            ) : residue.length === 0 ? (
              <HeldLeft waiting={status.waiting_on_holds ?? []} onClose={onClose} />
            ) : (
              residue.map(([table, n]) => (
                <div key={table} className="font-mono text-xs">
                  {table}: {n}
                </div>
              ))
            )}
          </MetaRow>
        </MetaList>
      )}
      {status?.found && <UnreadSources status={status} />}
      <ModalFooter>
        <Button type="secondary" htmlType="button" onClick={onClose}>
          Close
        </Button>
      </ModalFooter>
    </Modal>
  );
}

/** The badge of an erasure whose documents wait on legal holds: admins of their
 *  namespaces only, since only they are answered the waits. */
function HoldBadge({ waiting }: { waiting: WaitingOnHold[] | undefined }) {
  const badge = holdBadge(waiting);
  if (!badge) return null;
  return (
    <TipTarget tip={badge.tip}>
      <Badge text={badge.text} state="warning" size="sm" />
    </TipTarget>
  );
}

/** Nothing left behind, less the documents legal holds keep: each hold a link to it. */
function HeldLeft({ waiting, onClose }: { waiting: WaitingOnHold[]; onClose: () => void }) {
  const navigate = useStore((s) => s.navigate);
  if (waiting.length === 0) return <>Nothing</>;
  return (
    <>
      Nothing outside legal holds
      {waiting.map((w) => {
        const holdId = w.hold_id;
        return (
          <span key={`${w.namespace}/${holdId ?? ""}`}>
            {" · "}
            {waitsOn(w)}
            {holdId === null ? null : (
              <>
                {" "}
                <Link
                  component="button"
                  type="button"
                  size="sm"
                  aria-label={`Open legal hold ${holdId} in ${w.namespace}`}
                  onClick={() => {
                    onClose();
                    navigate("admin:legal_holds", holdLink({ hold_id: holdId, namespace: w.namespace }));
                  }}
                >
                  {holdId}
                </Link>
              </>
            )}
          </span>
        );
      })}
    </>
  );
}

/** What a user erasure leaves for a person to decide: the organization's sources in
 *  collections no one can read now. Its present state, no part of the receipt. */
function UnreadSources({ status }: { status: ErasureStatus }) {
  const sources = status.sources_without_reader;
  const truncated = status.sources_without_reader_truncated === true;
  // A server a release behind states no list, and an empty whole one leaves nothing to
  // decide. An empty list that is cut is not "none": the sources past the bound were not read.
  if (status.scope_type !== "user_id" || sources === undefined) return null;
  if (sources?.length === 0 && !truncated) return null;
  return (
    <section aria-labelledby="unread-sources-heading" className="mt-4 space-y-2 text-sm">
      <SectionHeading
        id="unread-sources-heading"
        level={3}
        label="Collections no one can read now, in this organization"
      />
      {sources === null ? (
        <p className="text-text-muted">Could not be read. Open the details again in a moment.</p>
      ) : sources.length === 0 ? (
        <p className="text-text-muted">
          None of the first 1,000 sources is in such a collection. The rest were not examined.
        </p>
      ) : (
        <UnreadSourceList sources={sources} truncated={truncated} />
      )}
    </section>
  );
}

function UnreadSourceList({ sources, truncated }: { sources: SourceWithoutReader[]; truncated: boolean }) {
  const { org } = useIdentity();
  const collections = useSharedCollections(org);
  const mine = useStore((s) => s.myNamespaces);
  const navigate = useStore((s) => s.navigate);
  // Only a collection the viewer reads opens in the Library; any other is its name.
  const readable = new Set((collections ?? []).map((c) => c.namespace));
  return (
    <>
      <ul className="space-y-1">
        {sources.map((s) => (
          <li key={`${s.namespace}/${s.name}`} className="break-words">
            {readable.has(s.namespace) ? (
              <Link
                component="button"
                type="button"
                size="sm"
                onClick={() => navigate("knowledge", { query: { collection: s.namespace } })}
              >
                {collectionTitleOf(s.namespace, collections, mine)}
              </Link>
            ) : (
              <span className="font-mono text-xs">{s.namespace}</span>
            )}
            : {s.name} ({kindLabel(s.kind)})
          </li>
        ))}
      </ul>
      {truncated && <p className="text-text-muted">More sources than are listed here.</p>}
      <p className="text-text-muted">
        Nothing was retired: each source keeps syncing. Erase the collection, or ask a platform administrator to grant a
        reader.
      </p>
    </>
  );
}
