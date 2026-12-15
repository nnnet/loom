import {
  memo,
  startTransition,
  useCallback,
  useDeferredValue,
  useEffect,
  useMemo,
  useRef,
  useState,
  type Ref,
} from "react";
import { Button } from "@clickhouse/click-ui/Button";
import { ButtonGroup } from "@clickhouse/click-ui/ButtonGroup";
import { Checkbox } from "@clickhouse/click-ui/Checkbox";
import { Icon } from "@clickhouse/click-ui/Icon";
import { SearchField } from "@clickhouse/click-ui/SearchField";
import { Table, type TableRowType } from "@clickhouse/click-ui/Table";
import { Tabs } from "@clickhouse/click-ui/Tabs";
import { autoResolveReasonText, listAuditLog, type AuditEntry } from "../../api";
import { ErasuresPanel } from "./Erasures";
import { ExposurePanel } from "./Exposure";
import { setViewParam, useStore, useIdentity } from "../../lib/state";
import { useUrlParam } from "../../lib/useUrlParam";
import { sharedHealth } from "../../lib/sharedReads";
import { hasOrgAdminClaim } from "../../lib/role";
import { NO_NAMESPACE_PICKED, useNamespaceRoleRead } from "../../lib/namespaceRole";
import { callReason } from "../../lib/callReason";
import { Alert } from "../../components/ui/Alert";
import { Chip } from "../../components/ui/Chip";
import { focusInMain, ListState } from "../../components/ui/ListState";
import { ListTime } from "../../components/ui/ListTime";
import { ListToolbar, ListToolbarSearch } from "../../components/ui/ListToolbar";
import { BusyButton } from "../../components/ui/BusyButton";
import { CopyButton } from "../../components/CopyButton";
import { PageLink } from "../../components/PageLink";
import { healthProblems, useProblemsNoticeShows } from "../../components/ProblemsBanner";
import { toastError } from "../../components/Toast";
import { IconButton } from "../../components/IconButton";
import { ScopeBadge } from "../../components/ScopeBadge";
import { TableSkeleton } from "../../components/Skeleton";
import { useAbortableEffect } from "../../lib/hooks";
import { isRecord } from "../../lib/guards";
import { PageContainer } from "../../layout/PageContainer";
import { PHONE_QUERY, useMedia } from "../../lib/useMedia";
import { PageHeader, TabTrigger } from "../../components/ui";
import * as words from "../../lib/auditWords";
import { REQUEST_LINK } from "../../lib/runsWords";

// Events recorded by the control plane that don't represent a user
// or agent action — operator observability that pollutes the user-
// facing activity feed if shown by default. The toggle below exposes
// them for operators who want them.
const SYSTEM_EVENT_TYPES = new Set<string>(["budget.violated", "ratelimit.exceeded", "worker.failed"]);

/** A row's `subject` is JSON text (an already-parsed object is taken as is). Anything that
 *  is not an object once parsed (garbage, "null", an array) reads as an empty subject. */
function subjectRecord(raw: unknown): Record<string, unknown> {
  let v = raw;
  if (typeof raw === "string") {
    try {
      v = JSON.parse(raw);
    } catch {
      return {};
    }
  }
  return isRecord(v) ? v : {};
}

/**
 * Format the audit row into one human-readable line.
 *
 * The raw `subject` blob is the event's subject: for an audited op without
 * its own `audit_subject`, its input with text values hashed
 * (`audit.input_subject`) — useful for debugging but unreadable in a feed.
 * This formatter pulls 1-3 load-bearing fields per event type and
 * synthesizes a sentence.
 *
 * Unknown event types fall through to a generic, readable fallback.
 */
export function summarize(event_type: string, subject: Record<string, unknown>, actor = ""): string {
  // A hashed text value is `{sha256, chars}`: it reads as no value, never "[object Object]".
  const s = (k: string) => {
    const v = subject[k];
    return typeof v === "string" || typeof v === "number" || typeof v === "boolean" ? String(v) : "";
  };
  const slack = slackAudit(event_type, subject, actor);
  if (slack) return slack.summary;

  switch (event_type) {
    case "namespace.register": {
      const ns = s("namespace");
      const vis = s("visibility") || "private";
      return `Created namespace ${ns} (${vis})`;
    }
    case "namespace.join": {
      const ns = s("namespace");
      const role = s("role");
      const status = s("status");
      const requested = s("requested_role");
      if (status === "pending" && requested) {
        return `Requested ${requested} on ${ns} (joined as ${role || "viewer"})`;
      }
      return role ? `Joined ${ns} as ${role}` : `Joined ${ns}`;
    }
    case "namespace.leave":
      return `Left ${s("namespace")}`;
    case "namespace.cancel_request": {
      const ns = s("namespace");
      const cleared = s("cleared_role");
      return cleared ? `Withdrew ${cleared} request on ${ns}` : `Withdrew pending request on ${ns}`;
    }
    case "namespace.delete":
      return `Deleted namespace ${s("namespace")}`;
    case "namespace.snapshot":
      return `Snapshotted ${s("namespace")}`;
    case "namespace.restore":
      return `Restored ${s("target_namespace") || s("namespace")} from snapshot`;
    case "memory.set":
    case "memory.pin": {
      const key = s("memory_key");
      return key ? `Saved memory "${key}"` : `Saved a memory`;
    }
    case "memory.delete": {
      const key = s("memory_key");
      const reason = s("reason");
      return reason ? `Deleted "${key}" — ${reason}` : `Deleted memory "${key}"`;
    }
    case "memory.clear":
      return `Cleared memories matching filter`;
    case "memory.redact":
      return `Redacted memory "${s("memory_key")}"`;
    case "memory.bulk_set": {
      const n = subject["count"] ?? subject["items"];
      return n != null ? `Bulk-saved ${n} memories` : `Bulk-saved memories`;
    }
    case "memory.promote":
      return `Promoted "${s("memory_key")}" to ${s("target_status") || "active"}`;
    case "memory.demote":
      return `Demoted "${s("memory_key")}" back to private`;
    case "memory.cross_promote":
      return `Cross-promoted "${s("memory_key")}" to ${s("target_namespace") || s("namespace")}`;
    case "memory.copy_rule.run": {
      // Only a record that says it wrote is a run. A reader without the rule's source
      // namespace gets the record without that namespace's counts.
      const did = subject["dry_run"] === false ? "Ran" : "Previewed";
      const withheld = subject["source_counts"] === "withheld" ? ". Source counts withheld" : "";
      return `${did} copy rule ${s("rule_id")}${withheld}`;
    }
    case "memory.outcome": {
      const key = s("memory_key");
      const outcome = s("outcome") || s("result");
      return outcome ? `Recorded outcome for "${key}": ${outcome}` : `Recorded outcome for "${key}"`;
    }
    case "memory.touch":
      return `Touched "${s("memory_key")}"`;
    case "memory.auto_supersede": {
      // A retirement the re-read after the write could not confirm is not counted as done.
      const entries = Array.isArray(subject["retired"]) ? (subject["retired"] as unknown[]) : [];
      const unsure = entries.filter((e) => isRecord(e) && e["unconfirmed"] === "true").length;
      const done = Number(subject["count"] ?? 0) - unsure;
      const many = (k: number) => (k === 1 ? "1 memory" : `${k} memories`);
      const text = autoResolveReasonText(s("reason"));
      const why = text ? ` (${text.charAt(0).toLowerCase() + text.slice(1)})` : "";
      if (done <= 0) return `Loom may have retired ${many(unsure)} automatically${why}`;
      const more = unsure ? `, and may have retired ${unsure} more` : "";
      return `Loom retired ${many(done)} automatically${why}${more}`;
    }
    case "memory.auto_supersede_refused": {
      // Rows of higher standing than the row that would have replaced them: still live.
      const kept = Number(subject["count"] ?? 0);
      const rows = kept === 1 ? "1 memory" : `${kept} memories`;
      return `Loom kept ${rows} that a lower-standing source would have replaced, and flagged ${kept === 1 ? "it" : "them"} for review`;
    }
    case "memory.unsupersede":
      return `Restored "${s("memory_key")}" after it was retired`;
    case "memory.restates_flagged": {
      // Rows of other keys that still state the value a write replaced: flagged for review.
      const flagged = Number(subject["count"] ?? 0);
      const rows = flagged === 1 ? "1 memory that restates" : `${flagged} memories that restate`;
      return `Flagged ${rows} the replaced value of "${s("memory_key")}"`;
    }
    case "knowledge.upsert":
      return `Uploaded document ${s("source_uri") || s("title")}`;
    case "knowledge.add":
      return `Added document ${s("source_uri") || s("title")}`;
    case "knowledge.delete":
      return `Deleted document ${s("source_uri")}`;
    case "knowledge.bulk_delete": {
      const n =
        subject["count"] ??
        (Array.isArray(subject["source_uris"]) ? (subject["source_uris"] as unknown[]).length : null);
      return n != null ? `Bulk-deleted ${n} documents` : `Bulk-deleted documents`;
    }
    case "conflicts.resolve":
      return `Resolved conflict — kept ${s("kept_memory_key") || s("winner")}`;
    case "grants.create":
      return `Granted ${s("role")} on ${s("namespace")} to ${s("subject")}`;
    case "grants.revoke":
      return `Revoked access for ${s("subject")} on ${s("namespace")}`;
    case "grants.approve": {
      const decision = s("decision");
      const subject = s("subject");
      const role = s("role");
      const ns = s("namespace");
      if (decision === "approve") {
        return role ? `Approved ${subject} as ${role} on ${ns}` : `Approved ${subject} on ${ns}`;
      }
      return `Rejected ${subject}'s request on ${ns}`;
    }
    case "blacklist.add":
      return "Added a guardrail pattern";
    case "blacklist.remove":
      return "Removed a guardrail pattern";
    case "blacklist.sweep":
      return "Swept memories matching a guardrail pattern";
    case "code.scip_ingest": {
      // One audited call is one part of an upload; a worker applies the whole batch later.
      const seq = Number(s("seq"));
      const total = Number(s("total_parts"));
      const part = s("seq") && total > 0 ? `part ${seq + 1} of ${total} of ` : "";
      const ns = s("namespace");
      return `Received ${part}exact cross-file calls${ns ? ` for ${ns}` : ""}`;
    }
    case "erasure.request":
      return `Erasure request for ${s("subject_id") || s("user_id")}`;
    case "claim_release":
      return `Released namespace ${s("namespace")} for re-claim`;
    case "auth.signup":
      return `Signed up as ${s("namespace")}`;
    case "auth.login":
      return `Signed in`;
    case "budget.violated": {
      // The operation stays in Details; the row says what happened.
      const over = Number(s("elapsed_ms")) - Number(s("budget_ms"));
      return over > 0 ? `Budget exceeded (${Math.round(over)}ms over)` : "Budget exceeded";
    }
    case "ratelimit.exceeded":
      return "Rate limit hit";
    case "worker.failed":
      return "A background job failed";
    default: {
      const hint = s("memory_key") || s("namespace") || s("source_uri") || s("subject");
      const label = eventLabel(event_type);
      return hint ? `${label} — ${hint}` : label;
    }
  }
}

/** A slack source's attested add or channels added, as its label and summary line; null
 *  for any other row. "confirmed … were told" words the statement as one: Loom records
 *  what the person said, not that the members were told. */
export function slackAudit(
  event_type: string,
  subject: Record<string, unknown>,
  actor: string,
): { label: string; summary: string } | null {
  if (subject["members_notified"] !== true) return null;
  const name = typeof subject["name"] === "string" ? subject["name"] : "";
  const who = actor || "someone";
  const count = (k: string) => (Array.isArray(subject[k]) ? (subject[k] as unknown[]).length : 0);
  const channels = (n: number) => (n === 1 ? "1 channel" : `${n} channels`);
  if (event_type === "knowledge.source.add" && subject["kind"] === "slack" && subject["dry_run"] !== true)
    return {
      label: "Slack source added",
      summary: `Added Slack source ${name}; ${who} confirmed the members of ${channels(count("items"))} were told`,
    };
  if (event_type === "knowledge.source.update" && count("added") > 0) {
    const n = count("added");
    return {
      label: "Slack channels added",
      summary: `Added ${n === 1 ? "1 Slack channel" : `${n} Slack channels`} to ${name}; ${who} confirmed their members were told`,
    };
  }
  return null;
}

/** The words an event type's group reads as, where the dashboard calls it something else. */
const GROUP_NOUN: Record<string, string> = {
  knowledge: "Library",
  grants: "Access",
  blacklist: "Guardrail",
  code: "Repository",
};

/** A plain label for an event type the summary has no sentence for: "memory.restore" reads
 *  "Memory restore", "knowledge.restore" "Library restore"; a type with no group is "Other event". */
export function eventLabel(eventType: string): string {
  const dot = eventType.indexOf(".");
  if (dot <= 0) return "Other event";
  const group = eventType.slice(0, dot);
  const noun = GROUP_NOUN[group] ?? group.charAt(0).toUpperCase() + group.slice(1).replace(/_/g, " ");
  // "code.repo.add" reads "Repository add", not "Repository repo add".
  const method = eventType.slice(dot + 1).replace(/^repo\./, "");
  return `${noun} ${method.replace(/[_.]/g, " ")}`;
}

const DAY_MS = 24 * 3600_000;
// The six fields an Audit log row reads: the namespace is an org-wide reader's column and
// the request id is in a row's Details. `row_hash` is never asked for: nothing renders it.
const ACTIVITY_FIELDS = ["ts", "event_type", "actor", "subject", "namespace", "request_id"];
/** The problem `/v1/health` lists while the server counts audit rows it could not write. */
const AUDIT_WRITES_DROPPED = "audit_writes_dropped";

const FIRST_SCREEN_ROWS = 12;

type ActivityTab = "events" | "erasures" | "exposure";
// One name per tab, for its trigger and the document title.
const ACTIVITY_TABS: Record<ActivityTab, string> = { events: "Events", erasures: "Erasures", exposure: "Exposure" };
const activityTab = (v: string | null): ActivityTab | null =>
  v !== null && Object.hasOwn(ACTIVITY_TABS, v) ? (v as ActivityTab) : null;

/** The period the address names: 30 or 90 days, and 7 for anything else. */
function periodOf(raw: string | null): words.AuditPeriodDays {
  return raw === "30" ? 30 : raw === "90" ? 90 : 7;
}

/** The filters a read sends beside its scope; an older page sends the first page's. */
interface SentFilters {
  since: string;
  actor?: string[];
  event_type?: string;
}

export function Audit() {
  const identity = useIdentity();
  // `?tab=erasures` opens a tab, as a legal hold's waiting erasure links to it.
  const askedTab = useUrlParam("tab");
  const [tab, setTab] = useState<ActivityTab>(() => activityTab(askedTab) ?? "events");
  useEffect(() => {
    const asked = activityTab(askedTab);
    if (asked) setTab(asked);
  }, [askedTab]);
  const whoami = useStore((s) => s.whoami);
  const [rows, setRows] = useState<AuditEntry[] | null>(null);
  const [error, setError] = useState<unknown>(null);
  // Bumped by Retry after a failed first read.
  const [reload, setReload] = useState(0);
  // The next, older page's cursor; null once the last page is shown.
  const [older, setOlder] = useState<string | null>(null);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [showSystem, setShowSystem] = useState(false);
  const phone = useMedia(PHONE_QUERY);
  const [onlyMe, setOnlyMe] = useState(false);
  // Free-text filter over the rows already loaded: it matches the actor (email / agent
  // name), the row's summary and the event type, and asks the server nothing. The server
  // filters by exact values only (the period, an actor, an event type), and the typical
  // audit question is partial-match: "who touched anything for alice@" / "any redaction
  // events recently".
  const [filterQuery, setFilterQuery] = useState("");
  // The period, one actor and one event type live in the address, so a reload and a copied
  // link keep them. A change is written into the current history entry and the page drawn
  // again from it.
  const [, setMoves] = useState(0);
  const period = periodOf(useUrlParam("period"));
  const actorChip = useUrlParam("actor") || "";
  const eventChip = useUrlParam("event") || "";
  const setAddress = useCallback((key: "period" | "actor" | "event", value: string | null) => {
    setViewParam(key, value);
    setMoves((n) => n + 1);
  }, []);
  // An answer to a read that sent `actor` named it in `ignored_args`: a server a release
  // behind served every actor.
  const [actorIgnored, setActorIgnored] = useState(false);

  // Whether the server counts audit rows it could not write: one read of the health answer
  // the app already holds, never polled. The banner's notice points the way while it draws
  // that problem.
  const [writesDropped, setWritesDropped] = useState(false);
  useEffect(() => {
    let live = true;
    sharedHealth()
      .then((h) => {
        if (live && h) setWritesDropped(healthProblems(h).some((p) => p.code === AUDIT_WRITES_DROPPED));
      })
      .catch(() => {
        /* no notice: the read is best effort, as the banner's is */
      });
    return () => {
      live = false;
    };
  }, []);
  const noticeShows = useProblemsNoticeShows(AUDIT_WRITES_DROPPED);

  // Org-wide for platform/org admin (they want the full audit trail
  // without per-tab navigation); per-namespace for everyone else.
  // namespace=undefined → handler self-scopes via resolve_org_scope, which
  // widens to the whole org only at ORG_ADMIN.
  const isPlatformAdmin = hasOrgAdminClaim(whoami);
  // Exposure is this namespace's, so it shows for every role: a role that cannot read it sees
  // what it needs in the tab, and nothing is read for it.
  const roleRead = useNamespaceRoleRead(identity.namespace);
  const exposureReason = identity.namespace
    ? callReason("memory.exposure_summary", roleRead, whoami, identity.namespace)
    : NO_NAMESPACE_PICKED;
  const scope = isPlatformAdmin ? { org: identity.org } : { org: identity.org, namespace: identity.namespace };

  const me = whoami?.subject || "";
  // The actors a read asks for: the chip's, else both spellings of the caller while "Only
  // my actions" is ticked (the bare subject an op's row holds, and the `human:` or
  // `process:` spelling of a memory write's row), else none.
  const actors = actorChip
    ? [actorChip]
    : onlyMe && me
      ? [me, `${whoami?.is_service_account === true ? "process:" : "human:"}${me}`]
      : [];
  // One string: the list is a new array at every render and would start a read at each.
  const actorKey = actors.join("\n");

  // One string per first read: its scope, its filters and Retry's count. When it changes,
  // the rows, cursor, error and note of the read before it leave in the same render, so
  // nothing is drawn under filters it was not read with.
  const readKey = [identity.org, identity.namespace, isPlatformAdmin, reload, period, eventChip, actorKey].join("\n");
  const [readFor, setReadFor] = useState(readKey);
  if (readFor !== readKey) {
    setReadFor(readKey);
    setRows(null);
    setError(null);
    setOlder(null);
    setActorIgnored(false);
  }
  // What the first page asked for; older pages ask for the same.
  const asked = useRef<SentFilters>({ since: "" });
  // Bumped by every first read: an older page asked for under another scope or filter is
  // dropped.
  const scopeGen = useRef(0);
  const olderCtl = useRef<AbortController | null>(null);
  // Where focus goes once an older page lands (the first new row's index).
  const focusAfterLoad = useRef<number | null>(null);
  const eventsTable = useRef<HTMLTableElement>(null);
  useEffect(() => () => olderCtl.current?.abort(), []);
  useAbortableEffect(
    (signal, live) => {
      scopeGen.current += 1;
      olderCtl.current?.abort();
      focusAfterLoad.current = null;
      setLoadingOlder(false);
      const sent: SentFilters = {
        since: new Date(Date.now() - period * DAY_MS).toISOString(),
        ...(actors.length > 0 ? { actor: actors } : {}),
        ...(eventChip ? { event_type: eventChip } : {}),
      };
      asked.current = sent;
      listAuditLog(scope, { ...sent, limit: 100, signal, fields: ACTIVITY_FIELDS })
        .then((r) => {
          if (!live()) return;
          setRows(r.rows || []);
          setOlder(r.next_cursor ?? null);
          if (sent.actor && r.ignored_args?.includes("actor")) setActorIgnored(true);
        })
        .catch((e) => {
          if (live()) setError(e);
        });
    },
    // The key that clears the rows starts the read: one list decides both.
    [readKey],
  );

  // 100 more, older than the last row shown; the rows already shown stay.
  const loadOlder = async () => {
    if (!older) return;
    const gen = scopeGen.current;
    const ctl = new AbortController();
    olderCtl.current = ctl;
    focusAfterLoad.current = visibleRows.length;
    setLoadingOlder(true);
    const sent = asked.current;
    try {
      const r = await listAuditLog(scope, {
        ...sent,
        limit: 100,
        cursor: older,
        fields: ACTIVITY_FIELDS,
        signal: ctl.signal,
      });
      if (gen !== scopeGen.current) return;
      setRows((prev) => [...(prev ?? []), ...(r.rows || [])]);
      setOlder(r.next_cursor ?? null);
      // Replicas of two builds can answer the pages of one list.
      if (sent.actor && r.ignored_args?.includes("actor")) setActorIgnored(true);
    } catch (e) {
      if (gen === scopeGen.current) toastError("Loading older events failed", e, { read: true });
    } finally {
      if (gen === scopeGen.current) setLoadingOlder(false);
    }
  };

  // The button keeps focus while the page reads; the last page removes it, so focus, if it
  // fell to the page, goes to the first row that page added — or, when it added none that
  // are shown (all system events), the last row shown, else the table. Only the render
  // where a load ends moves focus: another render in between (the deferred rows'
  // transition) must not spend it.
  const wasLoadingOlder = useRef(false);
  useEffect(() => {
    const ended = wasLoadingOlder.current && !loadingOlder;
    wasLoadingOlder.current = loadingOlder;
    const at = focusAfterLoad.current;
    if (!ended || at === null) return;
    focusAfterLoad.current = null;
    if (older || document.activeElement !== document.body) return;
    const shown = eventsTable.current?.querySelectorAll<HTMLElement>("tbody tr") ?? [];
    const target = shown[at] ?? shown[shown.length - 1] ?? eventsTable.current;
    if (target) {
      target.tabIndex = -1;
      target.focus();
    }
  });

  // The rows filter by the text a render behind the box, so a keystroke paints the box
  // before the table renders again (memoised, it renders only when its rows change).
  const listQuery = useDeferredValue(filterQuery).trim();
  const q = listQuery.toLowerCase();
  // First screen first, the rest in a transition (277 ms of long tasks at 4x for a
  // hundred rows).
  const [firstScreenOnly, setFirstScreenOnly] = useState(true);
  useEffect(() => {
    if (!firstScreenOnly || rows === null) return;
    const raf = requestAnimationFrame(() => {
      startTransition(() => setFirstScreenOnly(false));
    });
    return () => cancelAnimationFrame(raf);
  }, [firstScreenOnly, rows]);
  // The loaded rows the system-events checkbox lets through, then those the text matches.
  // The actor filter is not applied here: the server applies it.
  const loadedRows = useMemo(
    () => (rows || []).filter((r) => showSystem || !SYSTEM_EVENT_TYPES.has(r.event_type)),
    [rows, showSystem],
  );
  const visibleRows = useMemo(
    () =>
      q
        ? loadedRows.filter((r) =>
            `${r.actor} ${summarize(r.event_type, subjectRecord(r.subject), r.actor)} ${r.event_type}`
              .toLowerCase()
              .includes(q),
          )
        : loadedRows,
    [loadedRows, q],
  );
  const tableRows = useMemo(
    () => (firstScreenOnly ? visibleRows.slice(0, FIRST_SCREEN_ROWS) : visibleRows),
    [firstScreenOnly, visibleRows],
  );
  const hiddenSystemCount = (rows || []).length - loadedRows.length;

  // "Only this actor" and "Only this event type" leave with their row when the list reads
  // again: focus goes to the Remove button of the chip the press made, once it is drawn.
  const filtersBox = useRef<HTMLDivElement>(null);
  const focusChip = useRef<"actor" | "event" | null>(null);
  const onlyActor = useCallback(
    (actor: string) => {
      focusChip.current = "actor";
      setOnlyMe(false);
      setAddress("actor", actor);
    },
    [setAddress],
  );
  const onlyEvent = useCallback(
    (eventType: string) => {
      focusChip.current = "event";
      setAddress("event", eventType);
    },
    [setAddress],
  );
  useEffect(() => {
    const made = focusChip.current;
    if (made === null) return;
    focusChip.current = null;
    // Chip takes no ref: its Remove button is found by its name among the filters.
    const name = made === "actor" ? words.removeActorChip(actorChip) : words.removeEventChip(eventLabel(eventChip));
    const buttons = filtersBox.current?.querySelectorAll<HTMLElement>("button") ?? [];
    Array.from(buttons)
      .find((b) => b.getAttribute("aria-label") === name)
      ?.focus();
  }, [actorChip, eventChip]);
  const dropChip = (key: "actor" | "event") => {
    setAddress(key, null);
    // The button pressed leaves with its chip: focus goes to the toolbar's search field.
    focusInMain(document.querySelector<HTMLElement>("main search input"));
  };
  // Every filter but the period, which bounds the read and is no narrowing of it.
  const clearFilters = () => {
    setFilterQuery("");
    setOnlyMe(false);
    setAddress("actor", null);
    setAddress("event", null);
    setShowSystem(true);
  };

  const periodName = words.periodLabel(period);
  const eventChipName = eventChip ? eventLabel(eventChip) : "";
  // An event chip, or an actor filter the server applied: no rows under one is no match,
  // not an empty log.
  const narrowed = !!eventChip || (actors.length > 0 && !actorIgnored);

  // The filters in force sit in the bar with the search, in every state: a filter the
  // server refused can be removed from the error state. The count of hidden system events
  // rides beside its checkbox, whose label stays the same.
  const filters = (
    <>
      {actorChip && (
        <span className="flex max-w-60 shrink-0">
          <Chip
            label={words.actorChip(actorChip)}
            onRemove={() => dropChip("actor")}
            removeLabel={words.removeActorChip(actorChip)}
          />
        </span>
      )}
      {eventChip && (
        <span className="flex max-w-60 shrink-0">
          <Chip
            label={words.eventChip(eventChipName)}
            onRemove={() => dropChip("event")}
            removeLabel={words.removeEventChip(eventChipName)}
          />
        </span>
      )}
      <span className="flex shrink-0">
        <ButtonGroup
          aria-label={words.PERIOD_GROUP}
          options={words.AUDIT_PERIODS}
          selected={String(period)}
          // The default period is no key in the address.
          onClick={(value) => setAddress("period", value === words.AUDIT_PERIODS[0].value ? null : value)}
        />
      </span>
      {me && (
        <span className="flex shrink-0">
          <Checkbox
            label="Only my actions"
            // The chip and the checkbox exclude each other, and the chip wins.
            checked={onlyMe && !actorChip}
            onCheckedChange={(c) => {
              setOnlyMe(c === true);
              if (c === true && actorChip) setAddress("actor", null);
            }}
          />
        </span>
      )}
      <span className="flex shrink-0 items-center gap-1.5">
        <Checkbox
          label="Include system events"
          checked={showSystem}
          onCheckedChange={(c) => setShowSystem(c === true)}
        />
        {hiddenSystemCount > 0 && !showSystem && (
          <span className="text-xs text-text-muted tabular">{hiddenSystemCount} hidden</span>
        )}
      </span>
    </>
  );

  return (
    <PageContainer>
      <div className="mb-6">
        <PageHeader title="Audit log" tab={ACTIVITY_TABS[tab]}>
          <ScopeBadge kind="namespace" value={identity.namespace} />
        </PageHeader>
        <div className="text-sm text-text-muted max-w-[72ch]">
          Who did what and when: every delete, promotion, conflict resolution, erasure and redaction.{" "}
          <span className="inline-flex align-middle">
            <IconButton
              icon="info-in-circle"
              size="xs"
              label="About the audit log"
              tooltip="Each row is content-hashed, and hourly checkpoints chain each closed window's row count and digest to the previous one, so edits and deletions are detectable."
            />
          </span>
        </div>
      </div>

      <Tabs value={tab} onValueChange={(v) => setTab(v as ActivityTab)}>
        <Tabs.TriggersList className="mb-5" aria-label="Audit log">
          <TabTrigger value="events" icon="history">
            {ACTIVITY_TABS.events}
          </TabTrigger>
          <TabTrigger value="erasures" icon="trash">
            {ACTIVITY_TABS.erasures}
          </TabTrigger>
          <TabTrigger value="exposure" icon="eye">
            {ACTIVITY_TABS.exposure}
          </TabTrigger>
        </Tabs.TriggersList>
        <Tabs.Content value="events">
          {writesDropped && (
            <Alert
              state="warning"
              size="small"
              role="status"
              className="mb-3"
              text={
                <>
                  <strong>{words.LOG_MAY_BE_INCOMPLETE}</strong>
                  {words.EVENTS_NOT_WRITTEN}
                  {noticeShows && words.SEE_PROBLEM_NOTICE}
                </>
              }
            />
          )}
          <ListToolbar
            label="Filter audit events"
            count={
              !error && rows !== null
                ? listQuery
                  ? words.matchCount(visibleRows.length, loadedRows.length)
                  : // With older events still to load, the count is of those loaded: "100+ events".
                    `${visibleRows.length}${older ? "+" : ""} ${visibleRows.length === 1 && !older ? "event" : "events"}`
                : undefined
            }
          >
            <ListToolbarSearch>
              <SearchField
                value={filterQuery}
                onChange={(value) => setFilterQuery(value)}
                placeholder={words.FILTER_PLACEHOLDER}
                aria-label="Filter audit events"
              />
            </ListToolbarSearch>
            {/* The filters scroll sideways in their own box, so the bar keeps its one row at
                any width; its 4 px padding (outside the bar's layout, by the negative
                margin) is the focus ring's room. */}
            {!phone && (
              <div ref={filtersBox} className="-m-1 flex min-w-0 items-center gap-4 overflow-x-auto p-1">
                {filters}
              </div>
            )}
          </ListToolbar>
          {/* On a phone the filters take a row of their own under the bar. */}
          {phone && (
            <div ref={filtersBox} className="mb-3 flex flex-wrap items-center gap-x-4 gap-y-2">
              {filters}
            </div>
          )}
          {actorIgnored && (
            <Alert state="warning" size="small" role="status" className="mb-3" text={words.ACTOR_FILTER_IGNORED} />
          )}

          {!!error && (
            <ListState kind="error" things="audit events" error={error} onRetry={() => setReload((n) => n + 1)} />
          )}
          {!error && rows === null && (
            <EventsTable
              rows={[]}
              loading
              orgWide={isPlatformAdmin}
              actor={actorChip}
              event={eventChip}
              onActor={onlyActor}
              onEvent={onlyEvent}
            />
          )}
          {rows !== null &&
            rows.length === 0 &&
            (narrowed ? (
              <ListState kind="filtered" things="events" onClear={clearFilters} />
            ) : (
              <ListState
                kind="empty"
                icon="history"
                title={words.noEventsIn(periodName)}
                description="Memory deletes, promotions, conflict resolutions, erasures and redactions all land here once activity begins. Each row is content-hashed, and hourly checkpoints chain each closed window's row count and digest to the previous one."
              />
            ))}
          {rows !== null && rows.length > 0 && visibleRows.length === 0 && (
            <ListState
              kind="filtered"
              // The filter covers the events loaded so far; older ones may still match.
              things={older ? "loaded events" : "events"}
              filter={listQuery || undefined}
              onClear={clearFilters}
            />
          )}
          {rows !== null && visibleRows.length > 0 && (
            <EventsTable
              tableRef={eventsTable}
              rows={tableRows}
              orgWide={isPlatformAdmin}
              actor={actorChip}
              event={eventChip}
              onActor={onlyActor}
              onEvent={onlyEvent}
            />
          )}
          {rows !== null && older && (
            <div className="mt-4 flex flex-col items-center gap-2">
              {/* Not drawn over no rows: the state above says that no loaded event matches. */}
              {loadedRows.length > 0 && (
                <p className="m-0 text-center text-xs text-text-muted">
                  {words.newestOf(loadedRows.length, periodName)}
                </p>
              )}
              <BusyButton type="secondary" htmlType="button" busy={loadingOlder} onClick={loadOlder}>
                Load more
              </BusyButton>
            </div>
          )}
        </Tabs.Content>
        <Tabs.Content value="erasures">
          <ErasuresPanel />
        </Tabs.Content>
        <Tabs.Content value="exposure">
          {exposureReason ? <p className="m-0 text-sm text-text-muted">{exposureReason}</p> : <ExposurePanel />}
        </Tabs.Content>
      </Tabs>
    </PageContainer>
  );
}

const EVENT_HEADERS = [{ label: "Event" }, { label: "By", width: "220px" }, { label: "When", width: "120px" }];
// An org-wide reader's rows come from every namespace of the org, so each says its own.
const ORG_EVENT_HEADERS = [
  { label: "Event" },
  { label: words.NAMESPACE, width: "120px" },
  { label: "By", width: "220px" },
  { label: "When", width: "120px" },
];

/** What a row's Details needs of the filters: the actor and the event type in force, and
 *  how to set one. The callbacks are stable, so the memoised table keeps its rows while
 *  the search box is typed in. */
interface RowFilters {
  actor: string;
  event: string;
  onActor: (actor: string) => void;
  onEvent: (eventType: string) => void;
}

/** The events, one row each: what happened, who did it and when, and for an org-wide
 *  reader in which namespace. The first read is the table's header over a skeleton. */
const EventsTable = memo(function EventsTable({
  rows,
  loading = false,
  tableRef,
  orgWide,
  actor,
  event,
  onActor,
  onEvent,
}: {
  rows: AuditEntry[];
  loading?: boolean;
  tableRef?: Ref<HTMLTableElement>;
  orgWide: boolean;
} & RowFilters) {
  const filters = { actor, event, onActor, onEvent };
  return (
    <Table
      ref={tableRef}
      aria-label="Audit events"
      aria-busy={loading || undefined}
      noDataMessage={loading ? <TableSkeleton label="Loading audit events" /> : undefined}
      size="sm"
      headers={orgWide ? ORG_EVENT_HEADERS : EVENT_HEADERS}
      rows={rows.map((row, i) => eventRow(row, i, orgWide, filters))}
    />
  );
});

function eventRow(row: AuditEntry, i: number, orgWide: boolean, filters: RowFilters): TableRowType {
  const items: TableRowType["items"] = [
    { label: <AuditEvent row={row} filters={filters} />, overflowMode: "wrap" },
    {
      // The column says this is the ACTOR. Subjects and namespaces share a naming space
      // (a user `san` and a namespace `san`), so a bare name on a namespace-scoped row
      // could read as "activity from namespace san"; Click UI prints the column's name
      // beside the cell on a phone too.
      label: (
        <span className="inline-flex min-w-0 items-center gap-1 text-xs text-text-muted">
          <Icon name="user" size="xs" aria-hidden="true" className="shrink-0" />
          <span className="truncate">{row.actor || "—"}</span>
        </span>
      ),
    },
    {
      label: <ListTime time={row.ts} quiet className="text-xs text-text-muted" />,
    },
  ];
  if (orgWide)
    items.splice(1, 0, {
      // A long name breaks inside the column's fixed width, so it is read whole.
      label: <span className="break-all font-mono text-xs text-text-muted">{row.namespace || "—"}</span>,
      overflowMode: "wrap",
    });
  return { id: `${row.ts}-${i}`, items };
}

/** One event's summary; behind "Details" its type, its request id, its parsed subject and
 *  the two filters a row can set. */
function AuditEvent({ row, filters }: { row: AuditEntry; filters: RowFilters }) {
  const [expanded, setExpanded] = useState(false);
  // Parsed once, so the summary and the "Details" expansion read the same structured data.
  const parsed = subjectRecord(row.subject);
  const summary = summarize(row.event_type, parsed, row.actor);
  const label = slackAudit(row.event_type, parsed, row.actor)?.label;
  const hasSubject = Object.keys(parsed).length > 0;
  // The op refuses an empty actor, and a filter already in force is not offered again.
  const offerActor = !!row.actor && row.actor !== filters.actor;
  const offerEvent = !!row.event_type && row.event_type !== filters.event;
  // A link moves inside the page's namespace: a row of another one, or of none, names a
  // request the Runs page would read here, where it served nothing.
  const { namespace } = useIdentity();

  return (
    <div className="min-w-0">
      <div className="text-sm text-text">{summary}</div>
      <Button
        type="empty"
        htmlType="button"
        iconLeft={expanded ? "chevron-down" : "chevron-right"}
        onClick={() => setExpanded((v) => !v)}
        aria-expanded={expanded}
      >
        Details
      </Button>
      {expanded && (
        <div className="mt-2 max-w-full p-2 text-xs text-text-muted bg-surface-2 rounded overflow-x-auto leading-relaxed">
          <div>
            Event type <span className="font-mono">{row.event_type}</span>
            {label && ` (${label})`}
          </div>
          {row.request_id && (
            <div className="mt-1 flex flex-wrap items-center gap-2">
              <span>
                {words.REQUEST} <span className="break-all font-mono">{row.request_id}</span>
              </span>
              <CopyButton
                text={row.request_id}
                label={words.COPY}
                ariaLabel={words.COPY_REQUEST_ID}
                className="shrink-0"
              />
              {!!namespace && row.namespace === namespace && (
                <PageLink view="runs" query={{ request: row.request_id }} namespace={namespace} mono={false}>
                  {REQUEST_LINK}
                </PageLink>
              )}
            </div>
          )}
          {hasSubject && <pre className="mt-1 font-mono">{JSON.stringify(parsed, null, 2)}</pre>}
          {(offerActor || offerEvent) && (
            <div className="mt-2 flex flex-wrap gap-2">
              {offerActor && (
                <Button type="secondary" htmlType="button" onClick={() => filters.onActor(row.actor)}>
                  {words.ONLY_THIS_ACTOR}
                </Button>
              )}
              {offerEvent && (
                <Button type="secondary" htmlType="button" onClick={() => filters.onEvent(row.event_type)}>
                  {words.ONLY_THIS_EVENT_TYPE}
                </Button>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
