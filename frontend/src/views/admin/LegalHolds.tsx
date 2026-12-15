import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Switch } from "@clickhouse/click-ui/Switch";
import { Table } from "@clickhouse/click-ui/Table";
import { TextAreaField } from "@clickhouse/click-ui/TextAreaField";
import { TextField } from "@clickhouse/click-ui/TextField";
import {
  getLegalHold,
  listLegalHolds,
  releaseLegalHold,
  updateLegalHold,
  type HeldDocument,
  type HoldTarget,
  type HoldTargetInput,
  type LegalHold,
  type LegalHoldList,
  type WaitingErasure,
  type WouldRun,
} from "../../api/legalHolds";
import { PageLink } from "../../components/PageLink";
import { ScopeBadge } from "../../components/ScopeBadge";
import { TableSkeleton } from "../../components/Skeleton";
import { toast } from "../../components/Toast";
import { Alert, ListTime, PageHeader, SectionHeading, Summary } from "../../components/ui";
import { BusyButton } from "../../components/ui/BusyButton";
import { ListState } from "../../components/ui/ListState";
import { Modal, ModalFooter } from "../../components/ui/Modal";
import { PlaceLegalHoldDialog } from "../../flows/PlaceLegalHoldDialog";
import { PageContainer } from "../../layout/PageContainer";
import { collectionTitleOf, useSharedCollections } from "../../lib/collectionPlaces";
import { errorLine } from "../../lib/errorWords";
import { ApiError } from "../../lib/errors";
import { useAbortableEffect, useMounted } from "../../lib/hooks";
import {
  canPlace,
  causeWords,
  holdLink,
  letGoSentence,
  nothingRuns,
  rememberPlacement,
  runSentences,
  usePlacement,
  waitingDeletions,
} from "../../lib/legalHolds";
import { hasOrgAdminClaim } from "../../lib/role";
import { useIdentity, useStore } from "../../lib/state";
import { useUrlParam } from "../../lib/useUrlParam";

const NOT_IN_RELEASE =
  "This Loom release can read and release legal holds but not place them; a later release turns placement on.";
const STALE = "What this change lets run changed since the preview. Review the new counts and confirm again.";
const REASON_MAX = 500;
const DOCUMENTS_PAGE = 100;

/** A person's name without its kind. */
function person(actor: string): string {
  return actor.replace(/^(human|process):/, "") || "—";
}

const plural = (n: number, noun: string) => `${n.toLocaleString()} ${noun}${n === 1 ? "" : "s"}`;

/** The page's words for a failed read, by the server's code. */
function readFailure(err: unknown, all: boolean): string {
  if (err instanceof ApiError && err.code === "HOLDS_UNREADABLE") {
    return all
      ? "Loom couldn't read the organization's legal holds. Try again in a minute."
      : "Loom couldn't read this namespace's legal holds. Try again in a minute.";
  }
  if (
    err instanceof ApiError &&
    err.code === "AUTH_INSUFFICIENT" &&
    err.detail.reason === "classification_unavailable"
  ) {
    return "Loom couldn't check which namespaces are restricted, so it can't list holds across the organization. Try again, or pick one namespace.";
  }
  return errorLine(err, { read: true });
}

/**
 * Legal holds: the namespace's holds (or, for an org admin, every namespace's it may read),
 * a hold's panel with what it covers, and its release. A hold is addressed by its
 * namespace and id (`?hold=H-7&hold_ns=eng`): hold numbers restart in each namespace.
 */
export function LegalHolds() {
  const hold = useUrlParam("hold");
  const holdNs = useUrlParam("hold_ns");
  const all = useUrlParam("all") === "1";
  const identity = useIdentity();
  if (hold) return <HoldPanel holdId={hold} namespace={holdNs || identity.namespace} all={all} />;
  return <HoldList all={all} />;
}

function HoldList({ all }: { all: boolean }) {
  const identity = useIdentity();
  const whoami = useStore((s) => s.whoami);
  const navigate = useStore((s) => s.navigate);
  const orgAdmin = hasOrgAdminClaim(whoami);
  const wide = all && orgAdmin;
  const [released, setReleased] = useState(false);
  const [page, setPage] = useState<LegalHoldList | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [loading, setLoading] = useState(true);
  const [more, setMore] = useState(false);
  const [placing, setPlacing] = useState(false);
  const scope = { org: identity.org, namespace: identity.namespace };
  const body = { namespaces: wide ? ["*"] : [], include_released: released };
  // A collection by its title, as the hold panel names it; read only when the rows name places.
  const collections = useSharedCollections(wide ? identity.org : null);
  const mine = useStore((s) => s.myNamespaces);
  const placeOf = (namespace: string) => collectionTitleOf(namespace, collections, mine);

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      setLoading(true);
      listLegalHolds(scope, body, { signal })
        .then((r) => {
          // The menus' **Place legal hold…** reads this answer, not one of its own.
          rememberPlacement(identity.org, [identity.namespace], r.placement);
          if (live()) setPage(r);
        })
        .catch((e) => live() && setError(e))
        .finally(() => live() && setLoading(false));
    },
    [identity.org, identity.namespace, wide, released, reload],
  );

  const showMore = async () => {
    if (!page?.next_cursor) return;
    setMore(true);
    try {
      const next = await listLegalHolds(scope, { ...body, cursor: page.next_cursor });
      setPage({ ...next, holds: [...page.holds, ...next.holds] });
    } catch (e) {
      setError(e);
    } finally {
      setMore(false);
    }
  };
  const setScope = (v: string) => navigate("admin:legal_holds", { query: v === "all" ? { all: "1" } : {} });
  const placeable = page !== null && page.placement !== "not_in_release";
  const refresh = () => setReload((n) => n + 1);

  return (
    <PageContainer>
      <PageHeader
        title="Legal holds"
        description="A legal hold keeps documents from being deleted or moved while a matter is open."
        actions={
          placeable && (
            <Button type="primary" htmlType="button" iconLeft="plus" onClick={() => setPlacing(true)}>
              New legal hold…
            </Button>
          )
        }
      >
        <span className="hidden sm:contents">
          <ScopeBadge kind={wide ? "org" : "namespace"} value={wide ? identity.org : identity.namespace} />
        </span>
      </PageHeader>
      <div className="mb-3 flex flex-wrap items-center gap-3">
        {orgAdmin && (
          <ButtonGroup
            aria-label="Which holds"
            selected={wide ? "all" : "this"}
            onClick={setScope}
            options={[
              { value: "this", label: "This namespace" },
              { value: "all", label: "All namespaces" },
            ]}
          />
        )}
        <Switch checked={released} onCheckedChange={setReleased} label="Show released" />
      </div>
      {wide && page?.partial && (
        <p className="mb-3 text-sm text-text-muted">
          Restricted namespaces and collections you aren't a member of are not listed.
        </p>
      )}
      {error ? (
        <div className="space-y-2">
          <Alert role="alert" state="danger" text={readFailure(error, wide)} />
          <div className="flex gap-2">
            <Button type="secondary" htmlType="button" onClick={refresh}>
              Try again
            </Button>
            {wide && (
              <Button type="secondary" htmlType="button" onClick={() => setScope("this")}>
                This namespace
              </Button>
            )}
          </div>
        </div>
      ) : page?.holds.length === 0 ? (
        <ListState
          kind="empty"
          icon="lock"
          title="No legal holds"
          description={
            page.placement === "not_in_release"
              ? NOT_IN_RELEASE
              : "A legal hold keeps documents from being deleted while a matter is open."
          }
          action={placeable ? { label: "New legal hold…", onClick: () => setPlacing(true) } : undefined}
        />
      ) : (
        <>
          <Table
            aria-label="Legal holds"
            // A reload keeps the rows it replaces on screen: busy until its answer.
            aria-busy={loading || undefined}
            noDataMessage={page === null ? <TableSkeleton label="Loading legal holds" /> : undefined}
            size="sm"
            headers={[
              { label: "Hold", width: "90px" },
              ...(wide ? [{ label: "Namespace" }] : []),
              { label: "Matter" },
              { label: "Coverage" },
              { label: "Placed" },
              { label: "Waiting deletions" },
              { label: "Waiting erasures" },
            ]}
            rows={(page?.holds ?? []).map((h) => ({
              id: `${h.namespace}/${h.hold_id}`,
              items: [
                {
                  label: (
                    <Button
                      type="empty"
                      htmlType="button"
                      aria-label={`Open legal hold ${h.hold_id} in ${placeOf(h.namespace)}`}
                      onClick={() => navigate("admin:legal_holds", holdLink(h, { all: wide }))}
                    >
                      {h.hold_id}
                      {h.state === "released" ? " (released)" : ""}
                    </Button>
                  ),
                },
                ...(wide ? [{ label: placeOf(h.namespace) }] : []),
                { label: <span title={h.reason}>{h.reason}</span> },
                { label: `Covers ${plural(h.documents, "document")}` },
                {
                  label: h.placed_at ? (
                    <span>
                      <ListTime time={h.placed_at} quiet /> by {person(h.placed_by)}
                    </span>
                  ) : (
                    "—"
                  ),
                },
                { label: <WaitingCount hold={h} /> },
                { label: erasuresCell(h.waiting_erasures) },
              ],
            }))}
          />
          {page?.next_cursor && (
            <BusyButton type="secondary" htmlType="button" busy={more} onClick={() => void showMore()}>
              Show more
            </BusyButton>
          )}
        </>
      )}
      {placing && (
        <PlaceLegalHoldDialog
          org={identity.org}
          namespace={identity.namespace}
          onClose={() => setPlacing(false)}
          onPlaced={(placed) => {
            setPlacing(false);
            navigate("admin:legal_holds", holdLink(placed));
          }}
        />
      )}
    </PageContainer>
  );
}

/** What the open dialog does: release the hold, or remove one target from it. */
type Release = { kind: "release" } | { kind: "remove"; target: HoldTarget };

function HoldPanel({ holdId, namespace, all }: { holdId: string; namespace: string; all: boolean }) {
  const identity = useIdentity();
  const navigate = useStore((s) => s.navigate);
  const openHeld = useOpenHeld(namespace);
  const [hold, setHold] = useState<LegalHold | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [reload, setReload] = useState(0);
  const [documents, setDocuments] = useState<HeldDocument[] | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [docError, setDocError] = useState<unknown>(null);
  const [releasing, setReleasing] = useState<Release | null>(null);
  const [editing, setEditing] = useState(false);
  const [adding, setAdding] = useState(false);
  const scope = { org: identity.org, namespace };
  const collections = useSharedCollections(identity.org);
  const mine = useStore((s) => s.myNamespaces);
  // A collection by its title, as the other admin pages name it; any other namespace by name.
  const place = collectionTitleOf(hold?.namespace ?? namespace, collections, mine);
  // **Add targets…** shows where a hold can be placed: never on a release that places none.
  const { placement, ask: askPlacement } = usePlacement(scope, true);
  useEffect(askPlacement, [askPlacement]);

  useAbortableEffect(
    (signal, live) => {
      setError(null);
      setDocError(null);
      // One read: the answer with the first page of documents carries the whole hold.
      getLegalHold(scope, { hold_id: holdId, documents: true, limit: DOCUMENTS_PAGE }, { signal })
        .then((r) => {
          if (!live()) return;
          setHold(r.hold);
          setDocuments(r.documents);
          setCursor(r.next_cursor);
        })
        .catch((e) => live() && setError(e));
    },
    [identity.org, namespace, holdId, reload],
  );
  const refresh = () => setReload((n) => n + 1);
  const moreDocuments = async () => {
    if (!cursor) return;
    try {
      const r = await getLegalHold(scope, { hold_id: holdId, documents: true, limit: DOCUMENTS_PAGE, cursor });
      setDocuments((d) => [...(d ?? []), ...r.documents]);
      setCursor(r.next_cursor);
    } catch (e) {
      setDocError(e);
    }
  };
  const back = () => navigate("admin:legal_holds", { query: all ? { all: "1" } : {} });
  const header = (
    <PageHeader
      title={hold ? `${hold.hold_id} · ${place} · ${hold.reason || "—"}` : `${holdId} · ${place}`}
      actions={
        <Button type="secondary" htmlType="button" iconLeft="arrow-left" onClick={back}>
          All holds
        </Button>
      }
    />
  );
  if (error) {
    const missing = error instanceof ApiError && error.code === "RESOURCE_NOT_FOUND";
    return (
      <PageContainer>
        {header}
        <Alert
          role="alert"
          state="danger"
          text={missing ? `This legal hold doesn't exist in ${place}.` : readFailure(error, false)}
        />
        {!missing && (
          <Button type="secondary" htmlType="button" onClick={refresh}>
            Try again
          </Button>
        )}
      </PageContainer>
    );
  }
  if (!hold) {
    return (
      <PageContainer>
        {header}
        <TableSkeleton label="Loading the legal hold" />
      </PageContainer>
    );
  }
  const active = hold.state === "active";
  const covered = new Map(hold.coverage.map((c) => [c.target, c.documents]));
  const waiting = waitingDeletions(hold.deferred_deletions);
  return (
    <PageContainer>
      {header}
      <div className="mb-3 flex flex-wrap items-center gap-x-1.5 gap-y-1 text-sm text-text-muted">
        <Badge text={active ? "Active" : "Released"} state={active ? "warning" : "neutral"} size="sm" />
        <span>
          Placed by {person(hold.placed_by)} {hold.placed_at && <ListTime time={hold.placed_at} />}
        </span>
        {hold.released_at && (
          <span>
            · Released by {person(hold.released_by)} <ListTime time={hold.released_at} />
          </span>
        )}
        <span>· Covers {plural(hold.documents, "document")}</span>
      </div>
      <SectionHeading label="Matter" />
      <div className="mb-4 flex flex-wrap items-center gap-2">
        <span>{hold.reason || "—"}</span>
        {active && (
          <Button type="secondary" htmlType="button" onClick={() => setEditing(true)}>
            Edit matter…
          </Button>
        )}
      </div>
      <SectionHeading label="Targets" />
      <ul className="mb-4 space-y-2">
        {hold.targets.map((t) => (
          <li key={`${t.kind}:${t.value}`} className="flex flex-wrap items-center gap-2">
            <Badge text={t.kind === "source" ? "Source" : "Document"} state="neutral" size="sm" />
            {t.kind === "document" && t.title ? (
              <span className="flex flex-col">
                <span>{t.title}</span>
                <code className="font-mono text-xs text-text-muted">{t.value}</code>
              </span>
            ) : (
              <code className="font-mono text-xs">{t.value}</code>
            )}
            {t.source_state === "retired" && <Badge text="Retired" state="neutral" size="sm" />}
            <span className="text-xs text-text-muted">
              {plural(covered.get(`${t.kind}:${t.value}`) ?? 0, "document")}
            </span>
            {active && hold.targets.length > 1 && (
              <Button
                type="empty"
                htmlType="button"
                aria-label={`Remove ${t.kind} ${t.value} from ${hold.hold_id}`}
                onClick={() => setReleasing({ kind: "remove", target: t })}
              >
                Remove…
              </Button>
            )}
          </li>
        ))}
      </ul>
      {active && canPlace(placement) && (
        <div className="-mt-2 mb-4">
          <Button type="secondary" htmlType="button" iconLeft="plus" onClick={() => setAdding(true)}>
            Add targets…
          </Button>
        </div>
      )}
      <SectionHeading label="Documents" />
      {docError ? (
        <Alert role="alert" state="danger" text={readFailure(docError, false)} />
      ) : documents === null ? (
        <TableSkeleton label="Loading the held documents" />
      ) : documents.length === 0 ? (
        <p className="mb-4 text-sm text-text-muted">No document is covered right now.</p>
      ) : (
        <ul className="mb-4 space-y-1">
          {documents.map((d) => (
            <li key={d.source_uri} className="text-sm">
              <Button type="empty" htmlType="button" onClick={() => openHeld(d.source_uri)}>
                {d.title || d.source_uri}
              </Button>{" "}
              {d.item_time && <ListTime time={d.item_time} quiet />}
              {d.deferred_cause && (
                <span className="text-xs text-text-muted"> · Waits to be deleted: {causeWords(d.deferred_cause)}</span>
              )}
              {d.waiting_erasure && (
                <span className="text-xs text-text-muted"> · Waits to be erased: {d.waiting_erasure}</span>
              )}
            </li>
          ))}
          {cursor && (
            <li>
              <Button type="secondary" htmlType="button" onClick={() => void moreDocuments()}>
                Show more
              </Button>
            </li>
          )}
        </ul>
      )}
      {waiting.total > 0 && (
        <>
          <SectionHeading label="Waiting deletions" />
          <p className="mb-2 text-sm">
            {plural(waiting.total, "document")} {waiting.total === 1 ? "waits" : "wait"} to be deleted (
            {waiting.byCause}).
          </p>
          <WaitingDocuments org={identity.org} hold={hold} also="Also under" />
        </>
      )}
      {!!hold.waiting_erasures?.length && (
        <>
          <SectionHeading label="Waiting erasures" />
          <p className="mb-2 text-sm">Each finishes for these documents when no hold keeps them.</p>
          <ul className="mb-4 space-y-1">
            {hold.waiting_erasures.map((e) => (
              <li key={e.erasure_id} className="text-sm">
                <PageLink view="admin:activity" query={{ tab: "erasures" }} namespace={identity.namespace}>
                  {e.reference || e.erasure_id}
                </PageLink>{" "}
                <span className="text-text-muted">
                  · {plural(e.documents, "document")}
                  {e.turns ? ` · ${plural(e.turns, "turn")}` : ""}
                </span>
              </li>
            ))}
          </ul>
        </>
      )}
      {active && (
        <Button type="danger" htmlType="button" onClick={() => setReleasing({ kind: "release" })}>
          Release…
        </Button>
      )}
      {releasing && (
        <ReleaseDialog
          org={identity.org}
          hold={hold}
          place={place}
          change={releasing}
          onClose={() => setReleasing(null)}
          onDone={() => {
            setReleasing(null);
            refresh();
          }}
        />
      )}
      {adding && (
        <PlaceLegalHoldDialog
          org={identity.org}
          namespace={hold.namespace}
          addTo={hold}
          onClose={() => setAdding(false)}
          onPlaced={() => {
            setAdding(false);
            refresh();
          }}
        />
      )}
      {editing && (
        <MatterDialog
          org={identity.org}
          hold={hold}
          onClose={() => setEditing(false)}
          onDone={() => {
            setEditing(false);
            refresh();
          }}
        />
      )}
    </PageContainer>
  );
}

/** A list row's waiting erasures, "PRIV-4411 (1)" each; "—" when none or unread. */
function erasuresCell(erasures: WaitingErasure[] | null | undefined): string {
  if (!erasures?.length) return "—";
  return erasures.map((e) => `${e.reference || e.erasure_id.slice(0, 8)} (${e.documents})`).join(", ");
}

/** A list row's waiting deletions: the total, by cause in its tooltip; "—" when none or
 *  unread. */
function WaitingCount({ hold }: { hold: LegalHold }) {
  const { total, byCause } = waitingDeletions(hold.deferred_deletions);
  return total ? <span title={byCause}>{total.toLocaleString()}</span> : <>—</>;
}

/** Open a held document in the Library of the hold's namespace. */
function useOpenHeld(namespace: string): (uri: string) => void {
  const identity = useIdentity();
  const navigate = useStore((s) => s.navigate);
  const openDocument = useStore((s) => s.openDocument);
  return (uri) =>
    namespace === identity.namespace ? openDocument(uri) : navigate("knowledge", { query: { doc: uri }, namespace });
}

/**
 * The documents whose deletion waits on legal holds: those of the hold, or with
 * `ifRemoved` those removing these targets lets go. Each row names its cause and, by
 * `also`, the other holds that keep it. Its own loading and failure, so a dialog around it
 * stays usable.
 */
function WaitingDocuments({
  org,
  hold,
  ifRemoved,
  also,
}: {
  org: string;
  hold: LegalHold;
  ifRemoved?: HoldTargetInput[];
  also: "Also under" | "Stays under";
}) {
  const open = useOpenHeld(hold.namespace);
  const [rows, setRows] = useState<HeldDocument[] | null>(null);
  const [cursor, setCursor] = useState<string | null>(null);
  const [error, setError] = useState<unknown>(null);
  const [more, setMore] = useState(false);
  const scope = { org, namespace: hold.namespace };
  const body = {
    hold_id: hold.hold_id,
    documents: true,
    waiting_only: true,
    ...(ifRemoved?.length ? { if_removed: ifRemoved } : {}),
    limit: DOCUMENTS_PAGE,
  };
  const removed = JSON.stringify(ifRemoved ?? []);
  useAbortableEffect(
    (signal, live) => {
      setError(null);
      getLegalHold(scope, body, { signal })
        .then((r) => {
          if (!live()) return;
          setRows(r.documents);
          setCursor(r.next_cursor);
        })
        .catch((e) => live() && setError(e));
    },
    [org, hold.namespace, hold.hold_id, removed],
  );
  const showMore = async () => {
    if (!cursor) return;
    setMore(true);
    try {
      const r = await getLegalHold(scope, { ...body, cursor });
      setRows((d) => [...(d ?? []), ...r.documents]);
      setCursor(r.next_cursor);
    } catch (e) {
      setError(e);
    } finally {
      setMore(false);
    }
  };
  if (error) return <Alert role="alert" state="danger" text={readFailure(error, false)} />;
  if (rows === null) return <TableSkeleton label="Loading the waiting documents" />;
  if (rows.length === 0) return <p className="mb-4 text-sm text-text-muted">No deletion waits right now.</p>;
  return (
    <ul className="mb-4 space-y-1">
      {rows.map((d) => (
        <li key={d.source_uri} className="text-sm">
          <Button type="empty" htmlType="button" onClick={() => open(d.source_uri)}>
            {d.title || d.source_uri}
          </Button>{" "}
          {d.item_time && <ListTime time={d.item_time} quiet />}
          <span className="text-xs text-text-muted">
            {d.deferred_cause && ` · ${causeWords(d.deferred_cause)}`}
            {d.also_held_by?.length ? ` · ${also} ${d.also_held_by.join(", ")}` : ""}
          </span>
        </li>
      ))}
      {cursor && (
        <li>
          <BusyButton type="secondary" htmlType="button" busy={more} onClick={() => void showMore()}>
            Show more
          </BusyButton>
        </li>
      )}
    </ul>
  );
}

/** The change a dialog sends: a release, or an update removing one target. */
function send(
  org: string,
  hold: LegalHold,
  change: Release,
  extra: { dry_run?: boolean; confirm?: string; preview_sha256?: string },
) {
  const scope = { org, namespace: hold.namespace };
  if (change.kind === "release") return releaseLegalHold(scope, { hold_id: hold.hold_id, ...extra });
  return updateLegalHold(scope, {
    hold_id: hold.hold_id,
    remove_targets: [{ kind: change.target.kind, value: change.target.value }],
    ...extra,
  });
}

/**
 * A release, or the removal of one target: a dry run first, then, when nothing would run,
 * the change sent as it is; when something would run, the hold id typed and the dry run's
 * hash sent with it. `place` names the hold's namespace (a collection by its title).
 */
export function ReleaseDialog({
  org,
  hold,
  place,
  change,
  onClose,
  onDone,
}: {
  org: string;
  hold: LegalHold;
  place: string;
  change: Release;
  onClose: () => void;
  onDone: () => void;
}) {
  const [preview, setPreview] = useState<WouldRun | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [stale, setStale] = useState(false);
  const [typed, setTyped] = useState("");
  const [busy, setBusy] = useState(false);
  const [reload, setReload] = useState(0);
  const [showing, setShowing] = useState(false);
  const inFlight = useRef(false);
  const mounted = useMounted();
  const id = useId();
  const removal = change.kind === "remove";

  useAbortableEffect(
    (_signal, live) => {
      send(org, hold, change, { dry_run: true })
        .then((r) => live() && setPreview(r.would_run))
        .catch((e) => live() && setError(errorLine(e, { read: true })));
    },
    [org, hold.namespace, hold.hold_id, reload],
  );

  const needsConfirm = preview !== null && !nothingRuns(preview);
  // A refusal's counts carry no hash: confirming waits for the dry run that brings one.
  const confirmable = preview !== null && (!needsConfirm || preview.preview_sha256 !== "");
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (inFlight.current || preview === null || !confirmable) return;
    if (needsConfirm && typed.trim().toUpperCase() !== hold.hold_id) return;
    inFlight.current = true;
    setBusy(true);
    setError(null);
    try {
      const extra = needsConfirm ? { confirm: hold.hold_id, preview_sha256: preview.preview_sha256 } : {};
      await send(org, hold, change, extra);
      toast(removal ? `Removed the target from ${hold.hold_id}` : `Released ${hold.hold_id}`, "ok");
      if (mounted.current) onDone();
    } catch (err) {
      if (!mounted.current) return;
      const refusal = err instanceof ApiError ? err : null;
      if (refusal?.detail.reason === "preview_stale" || refusal?.code === "CONFIRM_REQUIRED") {
        // The refusal's fresh counts at once; a new dry run for the hash it does not carry.
        const fresh = refusal.detail.would_run as WouldRun | undefined;
        setStale(refusal.detail.reason === "preview_stale");
        setTyped("");
        setPreview(fresh ? { ...fresh, preview_sha256: "" } : null);
        setReload((n) => n + 1);
      } else setError(errorLine(err));
    } finally {
      inFlight.current = false;
      if (mounted.current) setBusy(false);
    }
  };

  const title = removal
    ? `Remove ${change.target.kind} ${change.target.value} from ${hold.hold_id} · ${place}?`
    : `Release legal hold ${hold.hold_id} · ${place} · ${hold.reason}?`;
  return (
    <Modal open onOpenChange={(open) => !open && !busy && onClose()} title={title} className="w-full max-w-[560px]">
      <form noValidate className="space-y-4" onSubmit={(e) => void submit(e)}>
        {stale && <Alert state="warning" text={STALE} />}
        {preview === null ? (
          error ? null : (
            <TableSkeleton label="Reading what the change lets run" />
          )
        ) : (
          <div className="space-y-2 text-sm">
            <p>{letGoSentence(preview, hold.hold_id)}</p>
            <p>{runSentences(preview, removal).join(" ")}</p>
            {needsConfirm && (
              <details onToggle={(e) => setShowing(e.currentTarget.open)}>
                <Summary>Show the documents</Summary>
                {/* Read when opened: most releases are confirmed without the list. */}
                {showing && (
                  <div className="mt-2 max-h-60 overflow-y-auto">
                    <WaitingDocuments
                      org={org}
                      hold={hold}
                      ifRemoved={removal ? [{ kind: change.target.kind, value: change.target.value }] : undefined}
                      also="Stays under"
                    />
                  </div>
                )}
              </details>
            )}
          </div>
        )}
        {needsConfirm && (
          <TextField
            id={`${id}confirm`}
            label={`Type ${hold.hold_id} to confirm`}
            value={typed}
            onChange={setTyped}
            readOnly={busy}
          />
        )}
        {error && <Alert role="alert" state="danger" text={error} />}
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={onClose} disabled={busy}>
            Cancel
          </Button>
          <BusyButton
            type="danger"
            htmlType="submit"
            busy={busy}
            disabled={!confirmable || (needsConfirm && typed.trim().toUpperCase() !== hold.hold_id)}
          >
            {needsConfirm
              ? removal
                ? "Remove and delete"
                : "Release and delete"
              : removal
                ? "Remove target"
                : "Release"}
          </BusyButton>
        </ModalFooter>
      </form>
    </Modal>
  );
}

function MatterDialog({
  org,
  hold,
  onClose,
  onDone,
}: {
  org: string;
  hold: LegalHold;
  onClose: () => void;
  onDone: () => void;
}) {
  const [reason, setReason] = useState(hold.reason);
  const [busy, setBusy] = useState(false);
  const [line, setLine] = useState<string | null>(null);
  const mounted = useMounted();
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (busy || !reason.trim()) return;
    setBusy(true);
    setLine(null);
    try {
      await updateLegalHold({ org, namespace: hold.namespace }, { hold_id: hold.hold_id, reason: reason.trim() });
      if (mounted.current) onDone();
    } catch (err) {
      if (mounted.current) setLine(errorLine(err));
    } finally {
      if (mounted.current) setBusy(false);
    }
  };
  return (
    <Modal open onOpenChange={(open) => !open && !busy && onClose()} title={`Edit the matter of ${hold.hold_id}`}>
      <form noValidate className="space-y-4" onSubmit={(e) => void submit(e)}>
        <TextAreaField
          label="Matter or reason"
          value={reason}
          onChange={setReason}
          readOnly={busy}
          maxLength={REASON_MAX}
          rows={2}
        />
        {line && <Alert role="alert" state="danger" text={line} />}
        <ModalFooter>
          <Button type="secondary" htmlType="button" onClick={onClose} disabled={busy}>
            Cancel
          </Button>
          <BusyButton type="primary" htmlType="submit" busy={busy} disabled={!reason.trim()}>
            Save
          </BusyButton>
        </ModalFooter>
      </form>
    </Modal>
  );
}
