import { useEffect, useId, useRef, useState } from "react";
import { Badge } from "@clickhouse/click-ui/Badge";
import { Icon, type IconName } from "@clickhouse/click-ui/Icon";
import { IconButton } from "../components/IconButton";
import { Tip } from "../components/ui/Tooltip";
import { useStore, viewHref, type AdminBadges, type View } from "../lib/state";
import { countNewAgents, storedToken, type MyNamespaceEntry, type WhoAmI } from "../api";
import { memoryReadLimits } from "../lib/readScope";
import { runsBadgeLabel } from "../api/runsNeedYou";
import { readSession, useAfterPaint, writeSession } from "../lib/afterPaint";
import {
  sharedBudgetStatus,
  sharedHasAutoResolved,
  sharedReviewCount,
  sharedReviewDraftCounts,
  sharedUpstreamProbe,
} from "../lib/sharedReads";
import { canAdministerOrgs, hasOrgAdminClaim, hasPlatformAdminClaim, isNamespaceAdmin } from "../lib/role";
import { useNamespaceRoleRead, type NamespaceRoleRead } from "../lib/namespaceRole";
import { canCall } from "../lib/canCall";
import { DOCS_URL } from "../lib/docsLinks";
import { isMemoryNamespace } from "../lib/namespace";
import { LoomBrand } from "./LoomBrand";
import { useRunsBadge } from "./useRunsBadge";

// How long a remembered badge answer is shown before the idle refresh replaces it — one
// poll interval.
const BADGE_SESSION_TTL_MS = 60_000;
// The agents badge, and the Review queue's upstream dot, read every fifth minute tick
const AGENTS_EVERY_N_TICKS = 5;
// The Review queue's dot: upstream notes wait. Never a count: one upstream change can flag
// hundreds of memories, which would drown the count of decisions.
export const UPSTREAM_DOT = "upstream changes waiting";

export interface NavItem {
  id: View;
  label: string;
  icon: IconName;
  /** What the page is scoped by — the namespace picked in the header, the whole org
   *  (Repositories, Tasks), or the whole deployment (Deployment settings). Read out in the
   *  item's tooltip so a namespace switch never surprises. */
  scope?: "namespace" | "org" | "deployment";
  /** The tooltip's scope read-out, where the scope alone does not say it. */
  hint?: string;
  badge?: number;
  // Tone steers the dot's color so a warning (over-cap) reads
  // differently from a neutral count (review queue). Number >= 999
  // collapses to a dot rather than a numeric label.
  badgeTone?: "default" | "warn";
  /** The badge's accessible name, where the count alone does not say what it counts. */
  badgeLabel?: string;
  /** A dot beside the label, its accessible name: something waits that has no count. */
  dot?: string;
}

// The phone's More dialog uses the same destinations so route labels stay in sync.
interface NavGroup {
  label: string;
  items: NavItem[];
}

export const RAIL_GROUPS: NavGroup[] = [
  {
    label: "Context",
    items: [
      { id: "memories", label: "Memories", icon: "clock", scope: "namespace" },
      // Every role reads review work, so the page is a rail entry; `railGroups` lists it by role.
      { id: "admin:review_queue", label: "Review queue", icon: "flash", scope: "namespace" },
      {
        id: "knowledge",
        label: "Library",
        icon: "document",
        scope: "namespace",
        hint: "in the namespace picked above, or a collection you read",
      },
      {
        id: "skills",
        label: "Skills",
        icon: "puzzle-piece",
        scope: "namespace",
        hint: "in the namespace picked above and the others you read",
      },
      { id: "profile", label: "Profile", icon: "cards", scope: "namespace" },
    ],
  },
  {
    label: "Agent activity",
    items: [
      { id: "sessions", label: "Conversations", icon: "chat", scope: "namespace" },
      {
        id: "runs",
        label: "Runs",
        icon: "list-numbered",
        scope: "namespace",
        hint: "your runs in every namespace you read; History lists the namespace picked above",
      },
      { id: "tasks", label: "Tasks", icon: "email", scope: "org" },
    ],
  },
  {
    label: "Sources",
    items: [{ id: "code", label: "Repositories", icon: "code", scope: "org" }],
  },
];
export const MAIN: NavItem[] = RAIL_GROUPS.flatMap((g) => g.items);
export const SETTINGS_ITEM: NavItem = { id: "setup", label: "Settings", icon: "gear", scope: "namespace" };

/** How the rail lists Review queue: not at all, as an entry, or as an entry with its count. */
export type ReviewEntry = "hidden" | "listed" | "counted";

/** Review queue's place in the rail for a caller. A namespace that holds no memory has no
 *  entry, and neither has a role still being read, so the rail never shows an entry it then
 *  takes away. A known role reads the count. A role that settled unknown (the membership
 *  read failed, or it holds no active grant here) keeps the entry, so the page stays
 *  reachable, and reads no count: an unknown role makes no request. */
export function reviewEntry(
  whoami: WhoAmI | null,
  read: NamespaceRoleRead,
  namespace: string,
  mine: MyNamespaceEntry[] | null,
): ReviewEntry {
  if (!whoami || read.loading || !isMemoryNamespace(namespace, mine)) return "hidden";
  return read.role ? "counted" : "listed";
}

/** The rail's groups for a caller: `RAIL_GROUPS` with Review queue left out, listed, or
 *  listed with its badge. The badge counts the review items waiting: open conflicts,
 *  pending proposals, skill drafts and document drafts. A count that is not known adds nothing. Runs
 *  counts the viewer's runs that need them (`runsNeedYou`). The sidebar and the phone's More
 *  sheet both list these. */
export function railGroups(
  entry: ReviewEntry,
  badges: AdminBadges | null,
  runsNeedYou: number | null = null,
): NavGroup[] {
  if (entry === "listed" && !runsNeedYou) return RAIL_GROUPS;
  const conflicts = badges?.conflicts;
  return RAIL_GROUPS.map((g) => ({
    label: g.label,
    items: g.items.flatMap((item): NavItem[] => {
      if (item.id === "runs" && runsNeedYou)
        return [{ ...item, badge: runsNeedYou, badgeLabel: runsBadgeLabel(runsNeedYou) }];
      if (item.id !== "admin:review_queue" || entry === "listed") return [item];
      if (entry === "hidden") return [];
      // Open conflicts warn; otherwise the entry keeps the Auto-resolved tab's icon.
      const icon = conflicts ? "warning" : item.icon;
      const drafts = (badges?.skillDrafts ?? 0) + (badges?.documentDrafts ?? 0);
      return [
        {
          ...item,
          icon,
          badge: (conflicts ?? 0) + (badges?.proposals ?? 0) + drafts,
          ...(badges?.upstreamFlagged ? { dot: UPSTREAM_DOT } : {}),
        },
      ];
    }),
  }));
}

/** A rail entry that leaves the dashboard: its page opens in a new tab. */
export type NavLink = Omit<NavItem, "id"> & { href: string };
export const DOCS_LINK: NavLink = { label: "Documentation", icon: "book", href: DOCS_URL };

// Admin drawer items.
//
// Badges are layered on at render time by `adminItems` so the
// labels can come straight from the const while count / warning
// state stays reactive.
// The drawer reads as three workflows — Review (decide something), Observe (see what
// happened), Access (who may) — rather than a flat list. ADMIN_GROUPS is the rendering
// order; ADMIN_BASE stays the flat list adminItems and the tests read. Guardrails (the
// blacklist) is in the drawer so it is reachable from somewhere other than Settings.
export const ADMIN_GROUPS: NavGroup[] = [
  {
    label: "Review",
    items: [
      { id: "admin:guardrails", label: "Guardrails", icon: "line-in-circle", scope: "namespace" },
      // Policies: history rules over what an agent may do next — forbid /
      // require an action based on the caller's own recent trace.
      { id: "admin:policies", label: "Policies", icon: "secure", scope: "namespace" },
      // Legal holds: the documents a namespace admin preserves for a matter.
      { id: "admin:legal_holds", label: "Legal holds", icon: "lock", scope: "namespace" },
      // Regression suites: the cases a change to the namespace's memory keys and document
      // addresses must not break. The entry opens the picked namespace's suites, and
      // `adminItems` lists it for a memory namespace alone. A shared collection's suites
      // open from the collection's menu in the Library.
      { id: "admin:suites", label: "Regression suites", icon: "double-check", scope: "namespace" },
    ],
  },
  {
    label: "Observe",
    items: [
      { id: "admin:health", label: "Health", icon: "activity", scope: "namespace" },
      { id: "admin:activity", label: "Audit log", icon: "history", scope: "namespace" },
      // Flow (route id "sharing" — stable deep links): a READ-ONLY observability
      // view — where memories flow (writes/recalls, cross-namespace reach,
      // per-tool producer/consumer activity, memberships).
      { id: "sharing", label: "Flow", icon: "share-network", scope: "namespace" },
      { id: "admin:usage", label: "Usage", icon: "dollar", scope: "namespace" },
      { id: "admin:agents", label: "Agents", icon: "plug", scope: "namespace" },
    ],
  },
];
export const ADMIN_BASE: NavItem[] = ADMIN_GROUPS.flatMap((g) => g.items);

/** A view that lives in the admin drawer: the `admin:` ids and the routes
 * filed there under a stable non-prefixed id (Flow). The drawer opens on a deep link to
 *  any of them. Review queue keeps its `admin:` id and address and is a rail entry. */
export function isDrawerView(v: View): boolean {
  if (v === "admin:review_queue") return false;
  return (
    v.startsWith("admin:") ||
    ADMIN_BASE.some((i) => i.id === v) ||
    [...ADMIN_OPERATOR_ONLY, ...ADMIN_PLATFORM_ONLY].some((i) => i.id === v)
  );
}

// Operator-only items — shown only when the caller's JWT carries
// PLATFORM_ADMIN / ORG_ADMIN. The Users view is the most-load-bearing
// of these (you can't manage who has access without seeing the list).
export const ADMIN_OPERATOR_ONLY: NavItem[] = [{ id: "admin:users", label: "Users", icon: "users", scope: "org" }];
// The deployment's orgs: the org ops serve a platform admin with auth on alone.
const ORGS_ITEM: NavItem = { id: "admin:orgs", label: "Orgs", icon: "building", scope: "deployment" };
/** Platform-admin-only items: the deployment's orgs; its own settings, which apply to every
 *  org and which `/v1/admin/settings.*` serves to a platform admin alone; and its instance
 *  transfers, which move whole orgs. */
export const ADMIN_PLATFORM_ONLY: NavItem[] = [
  ORGS_ITEM,
  { id: "admin:settings", label: "Deployment settings", icon: "settings", scope: "deployment" },
  { id: "admin:transfers", label: "Instance transfers", icon: "share-network", scope: "deployment" },
];
/** The drawer's Access group: the operator entries shown to platform / org admins. */
const ACCESS_GROUP: NavGroup = { label: "Access", items: ADMIN_OPERATOR_ONLY };
const DEPLOYMENT_GROUP: NavGroup = { label: "Deployment", items: ADMIN_PLATFORM_ONLY };

/** The operator entries the caller's claims open: Users for an org or platform admin,
 *  the Deployment pages for a platform admin, Orgs only with auth on. */
export function operatorItems(whoami: WhoAmI | null): NavItem[] {
  const platform = ADMIN_PLATFORM_ONLY.filter((i) => i !== ORGS_ITEM || canAdministerOrgs(whoami));
  return [...(hasOrgAdminClaim(whoami) ? ADMIN_OPERATOR_ONLY : []), ...(hasPlatformAdminClaim(whoami) ? platform : [])];
}

/** The drawer items a caller may see, in their groups — Users in the Access group only for
 *  platform / org admins, the Deployment group only for platform admins. */
export function groupAdminItems(visible: NavItem[]): NavGroup[] {
  const byId = new Map(visible.map((i) => [i.id, i] as const));
  const out: NavGroup[] = [];
  for (const g of [...ADMIN_GROUPS, ACCESS_GROUP, DEPLOYMENT_GROUP]) {
    const items = g.items.map((i) => byId.get(i.id)).filter((i): i is NavItem => !!i);
    if (items.length > 0) out.push({ label: g.label, items });
  }
  return out;
}

/** The Admin entries a caller sees, in the drawer's order, with their badges. None unless
 *  the caller admins the namespace (an admin grant from list_mine, or an admin claim), so a
 *  viewer never sees an entry with a 403 behind it. The operator entries follow the
 *  caller's claims. The sidebar and the phone's More sheet both list these. */
export function adminItems(
  whoami: WhoAmI | null,
  mine: MyNamespaceEntry[] | null,
  namespace: string,
  badges: AdminBadges | null,
): NavItem[] {
  if (!isNamespaceAdmin(whoami, mine, namespace)) return [];
  const memory = isMemoryNamespace(namespace, mine);
  // Over cap on Usage is a warning dot; Agents counts the clients new in the last 24 h.
  return (
    [...ADMIN_BASE, ...operatorItems(whoami)]
      // A suite covers memory keys and document addresses, and the entry opens the picked
      // namespace's: a code index or a tracker namespace has no entry for it.
      .filter((item) => memory || item.id !== "admin:suites")
      .map((item): NavItem => {
        if (item.id === "admin:usage" && badges?.overCap) return { ...item, badge: 999, badgeTone: "warn" };
        if (item.id === "admin:agents" && badges?.newAgents) return { ...item, badge: badges.newAgents };
        return item;
      })
  );
}

export function Sidebar() {
  const view = useStore((s) => s.view);
  const setView = useStore((s) => s.setView);
  const identity = useStore((s) => s.identity);
  const collapsed = useStore((s) => s.sidebarCollapsed);
  const toggleSidebar = useStore((s) => s.toggleSidebar);
  const [adminOpen, setAdminOpen] = useState(isDrawerView(view));
  const adminDrawerId = useId();
  useEffect(() => {
    if (isDrawerView(view)) setAdminOpen(true);
  }, [view]);
  // Lean notification surface: badge admin items that have actionable state right now. The
  // answer is kept in the store, where the phone's More sheet reads it too.
  const badges = useStore((s) => s.adminBadges);
  // A Review queue decision reads the badges again for the namespace shown now, and drops
  // an answer still in flight from before it.
  const decisions = useStore((s) => s.reviewDecisions);
  const decisionsCounted = useRef(decisions);
  const agentsTick = useRef(0);

  const whoami = useStore((s) => s.whoami);
  const myNamespaces = useStore((s) => s.myNamespaces);
  // The drawer may stay fail-open (a transient list_mine failure must not hide an admin's
  // controls, and deep links still resolve), but the polls need a POSITIVE signal: a role
  // known from a claim or an active grant on this namespace. `isNamespaceAdmin` is true
  // when list_mine failed ("unknown"), and a token-only principal on a jwt-only namespace
  // has no user row, so its list_mine is empty or fails; polling on "unknown" would fire
  // conflicts.list + cost.budget_status every minute into AUTH_INSUFFICIENT. Unknown does
  // not poll.
  const namespaceHere = identity?.namespace ?? "";
  const roleRead = useNamespaceRoleRead(namespaceHere);
  const roleHere = roleRead.role;
  // The badges count conflicts, proposals, budget and agents of the memory plane; a code
  // index or a tracker namespace has none, so no role is polled for them there.
  const review = reviewEntry(whoami, roleRead, namespaceHere, roleRead.rows);
  const pollsBadges = review === "counted";
  // Drafts, agents and health require the whole namespace. The server can scope
  // conflicts and retirements to a pinned user. The sidebar has no IDs to supply.
  const { readScope, pinned } = memoryReadLimits(storedToken(), whoami);
  const wholeNamespace = !readScope;
  const canCountRows = wholeNamespace || (readScope === "own_user" && pinned);

  // How many of the viewer's runs need them, across the namespaces they read.
  useRunsBadge();
  const runsNeedYou = useStore((s) => s.runsNeedYou);
  const rail = railGroups(review, badges, runsNeedYou);
  const visibleAdmin = adminItems(whoami, myNamespaces, namespaceHere, badges);

  // Fetch the conflict and proposal counts + recent auto-resolutions + budget + agents activity
  // on identity change and refresh every 60s. All are fail-quiet — a missing backend op
  // just leaves its badge hidden. Only for a known role on this namespace: a token-only
  // principal would draw AUTH_INSUFFICIENT 403s on every page load. A viewer and a writer
  // read the review count alone; the other reads badge the drawer, which an admin alone
  // sees. Each call also passes `canCall` so the rule lives in one place. The reads leave
  // AFTER the page's first paint, on idle — a badge number is not what the person is
  // waiting for — and the last answer is remembered for the session, so a full reload
  // shows the badges at once from it and refreshes them behind.
  const badgeKey = identity ? `badges:${identity.org}/${identity.namespace}` : "";
  // A badge belongs to one namespace: on a switch, show the new namespace's remembered
  // answer or nothing — never the previous namespace's numbers — and make its first read
  // ask agents.connected, so no tick carries the old count into the new cache key.
  useEffect(() => {
    agentsTick.current = 0;
    useStore.setState({
      adminBadges: wholeNamespace && badgeKey ? readSession<AdminBadges>(badgeKey, BADGE_SESSION_TTL_MS) : null,
    });
  }, [badgeKey, wholeNamespace]);
  useAfterPaint(() => {
    if (!identity || !pollsBadges) return;
    let cancelled = false;
    const fetch_ = async () => {
      const tasks: Promise<void>[] = [];
      const next: AdminBadges = { conflicts: null, autoResolved: false, overCap: false, newAgents: 0 };
      // The first read after a decision counts again, where a minute's poll takes what is held.
      const fresh = decisionsCounted.current !== decisions;
      if (canCountRows && canCall("conflicts.list", roleHere, whoami)) {
        tasks.push(
          // The badge asks for the numbers, not 100 rows with their values (33 MB per tick
          // on a large namespace). The same read counts the pending proposals. A decision drops
          // only its own replica's cache, so the first read after one counts fresh. Shared
          // with the Review queue page, whose fresh count it takes.
          sharedReviewCount({ org: identity.org, namespace: identity.namespace }, fresh)
            .then((r) => {
              next.conflicts = r.total ?? 0;
              next.proposals = r.proposals;
            })
            .catch(() => {
              /* hide */
            }),
        );
      }
      const skills = canCall("skill.decide", roleHere, whoami);
      const documents = canCall("knowledge.draft_decide", roleHere, whoami);
      if (wholeNamespace && (skills || documents)) {
        tasks.push(
          sharedReviewDraftCounts({ org: identity.org, namespace: identity.namespace }, { skills, documents }, fresh)
            .then(({ skillDrafts, documentDrafts }) => {
              next.skillDrafts = skillDrafts;
              next.documentDrafts = documentDrafts;
            })
            .catch(() => {
              /* hide */
            }),
        );
      }
      // The three reads below are an admin's, as its drawer is: a viewer's token reaches
      // them too, and a viewer has no entry that would show their answers.
      const drawer = roleHere === "admin";
      // The Review queue shows the Auto-resolved tab only to a role that reaches both.
      if (
        drawer &&
        canCountRows &&
        canCall("memory.auto_retirements", roleHere, whoami) &&
        canCall("audit.list", roleHere, whoami)
      ) {
        tasks.push(
          // Whether the Auto-resolved tab has a row (`hasAutoResolved` says what it reads).
          // Shared with the Review queue page, which asks the same question.
          sharedHasAutoResolved({ org: identity.org, namespace: identity.namespace })
            .then((found) => {
              next.autoResolved = found;
            })
            .catch(() => {
              /* hide */
            }),
        );
      }
      if (drawer && canCall("cost.budget_status", roleHere, whoami)) {
        tasks.push(
          sharedBudgetStatus({ org: identity.org, namespace: identity.namespace })
            .then((s) => {
              next.overCap = !!s.over_cap;
            })
            .catch(() => {
              /* hide */
            }),
        );
      }
      // The agents badge is a number that changes a few times a day. It asks the server
      // for the count (one aggregate, no rows) and only every fifth tick — five minutes —
      // where every other badge keeps the minute. 16,528 row listings in seven days for
      // it.
      if (
        drawer &&
        wholeNamespace &&
        canCall("agents.connected", roleHere, whoami) &&
        agentsTick.current % AGENTS_EVERY_N_TICKS === 0
      ) {
        tasks.push(
          // namespace in the body: a scoped token is refused without one
          countNewAgents({ org: identity.org, namespace: identity.namespace, window_hours: 24 })
            .then((count) => {
              next.newAgents = count;
            })
            .catch(() => {
              /* hide */
            }),
        );
      } else {
        next.newAgents = useStore.getState().adminBadges?.newAgents ?? 0;
      }
      // Whether upstream notes wait, for every role that reads the queue, on the agents
      // badge's ticks. A count cut at 0, or none, keeps the dot as it was.
      next.upstreamFlagged = useStore.getState().adminBadges?.upstreamFlagged;
      if (
        wholeNamespace &&
        canCall("memory.health", roleHere, whoami) &&
        agentsTick.current % AGENTS_EVERY_N_TICKS === 0
      ) {
        tasks.push(
          // Shared with the Review queue page, whose Upstream changes tab asks the same.
          sharedUpstreamProbe({ org: identity.org, namespace: identity.namespace })
            .then((p) => {
              if (p.flagged !== null && (p.flagged > 0 || !p.lowerBound)) next.upstreamFlagged = p.flagged > 0;
            })
            .catch(() => {
              /* keep */
            }),
        );
      }
      agentsTick.current += 1;
      // One answer once every read settles: a failed read hides its badge.
      await Promise.allSettled(tasks);
      if (cancelled) return;
      // Counted once a count is shown: a read cut off by a re-run or refused leaves the next one fresh.
      if (next.conflicts !== null) decisionsCounted.current = decisions;
      useStore.setState({ adminBadges: next });
      if (wholeNamespace) writeSession(badgeKey, next);
    };
    void fetch_();
    // 60 s and only while the tab is visible (hidden tabs read nothing).
    let missed = false;
    const tick = (): void => {
      if (document.hidden) {
        missed = true;
        return;
      }
      void fetch_();
    };
    const onVisible = (): void => {
      if (!document.hidden && missed) {
        missed = false;
        void fetch_();
      }
    };
    const id = setInterval(tick, 60_000);
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      cancelled = true;
      clearInterval(id);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [identity, pollsBadges, roleHere, whoami, badgeKey, decisions, wholeNamespace, canCountRows]);

  return (
    <aside
      className={`hidden md:flex shrink-0 border-r border-border flex-col ${collapsed ? "w-[60px]" : "w-[244px]"}`}
    >
      {/* Brand + collapse — brand is an anchor: cmd-click opens Memories in a new tab. The
          toggle is one button in both states, so it keeps the focus when pressed. */}
      <div
        className={`workspace-rail-brand flex items-center justify-between ${collapsed ? "flex-col gap-2 px-2 py-3" : "min-h-14 px-4"}`}
      >
        <a
          href={viewHref("memories")}
          onClick={(e) => {
            if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
            e.preventDefault();
            setView("memories");
          }}
          className="rounded-sm no-underline hover:no-underline"
          aria-label="Loom — go to Memories"
        >
          <LoomBrand compact={collapsed} />
        </a>
        <IconButton
          icon={collapsed ? "slide-in" : "slide-out"}
          size="sm"
          label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          aria-expanded={!collapsed}
          onClick={toggleSidebar}
        />
      </div>

      {/* Main nav — anchors so cmd-click opens in a new tab. Padded, not margined, so the
          scroll box leaves room for the first and last items' focus ring. */}
      <nav className="flex-1 px-3 pt-3 pb-2 overflow-y-auto" aria-label="Sections">
        {rail.map((g, gi) => (
          <div
            key={g.label}
            className={`${NAV_LIST} ${gi === 0 ? "" : collapsed ? "pt-2 mt-2 border-t border-border" : "pt-4"}`}
          >
            {!collapsed && <GroupLabel>{g.label}</GroupLabel>}
            {g.items.map((item) => (
              <NavBtn
                key={item.id}
                item={item}
                active={view === item.id || (item.id === "memories" && (view === "recall" || view === "copy-rules"))}
                collapsed={collapsed}
                onActivate={() => setView(item.id)}
              />
            ))}
          </div>
        ))}

        {!collapsed && visibleAdmin.length > 0 && (
          <div className="pt-4">
            <button
              type="button"
              onClick={() => setAdminOpen((v) => !v)}
              className={`${NAV_ITEM} w-full justify-between`}
              aria-expanded={adminOpen}
              aria-controls={adminOpen ? adminDrawerId : undefined}
            >
              <span className={`flex items-center ${NAV_GAP}`}>
                <span className={NAV_ICON}>
                  <Icon name="secure" size="sm" aria-hidden="true" />
                </span>
                Admin
              </span>
              <Icon
                name="chevron-down"
                size="sm"
                aria-hidden="true"
                className={`transition-transform ${adminOpen ? "rotate-180" : ""}`}
              />
            </button>

            {adminOpen && (
              <div id={adminDrawerId} className="ml-1 pl-3 border-l border-border mt-0.5">
                {groupAdminItems(visibleAdmin).map((g, gi) => (
                  <div key={g.label} className={`${NAV_LIST} ${gi > 0 ? "pt-2" : ""}`}>
                    <GroupLabel>{g.label}</GroupLabel>
                    {g.items.map((item) => (
                      <NavBtn
                        key={item.id}
                        item={item}
                        active={view === item.id}
                        collapsed={false}
                        onActivate={() => setView(item.id)}
                      />
                    ))}
                  </div>
                ))}
              </div>
            )}
          </div>
        )}

        {/* Collapsed rail: admin items get a thin separator + icons so
            they don't disappear when the user collapses the sidebar.
            No dropdown — every icon is one click, tooltip on hover. */}
        {collapsed && visibleAdmin.length > 0 && (
          <div className={`pt-3 mt-2 border-t border-border ${NAV_LIST}`}>
            {visibleAdmin.map((item) => (
              <NavBtn
                key={item.id}
                item={item}
                active={view === item.id}
                collapsed={true}
                onActivate={() => setView(item.id)}
              />
            ))}
          </div>
        )}
      </nav>

      <nav aria-label="Workspace" className={`border-t border-border ${NAV_LIST} ${collapsed ? "p-2" : "p-3"}`}>
        <NavBtn item={DOCS_LINK} collapsed={collapsed} />
        <NavBtn
          item={SETTINGS_ITEM}
          active={view === "setup" || view === "connected-accounts"}
          collapsed={collapsed}
          onActivate={() => setView("setup")}
        />
      </nav>
    </aside>
  );
}

// Click UI's SidebarNavigationItem renders a div with onClick (no href, no cmd-click), so
// the rail keeps its anchors and draws them with that component's own variables: 400
// 14 px, 4.5 / 12 / 16 px padding, a 16 px muted icon 12 px from the label, 4 px corners,
// the hover and selected fills. Click UI gives the item no focus ring; Loom's is added.
const NAV_LIST = "flex flex-col gap-(--click-sidebar-navigation-item-global-gap)";
const NAV_GAP = "gap-(--click-sidebar-navigation-item-default-space-gap)";
const NAV_ITEM = [
  "workspace-nav-item relative flex items-center min-w-0 rounded-(--click-sidebar-navigation-item-radii-all)",
  "min-h-9 py-(--click-sidebar-navigation-item-default-space-y) px-3 pointer-coarse:min-h-11",
  NAV_GAP,
  "[font:var(--click-sidebar-navigation-item-typography-default)]",
  "no-underline hover:no-underline",
].join(" ");
const NAV_ICON = "inline-flex shrink-0 text-(--click-sidebar-main-navigation-item-color-icon-default)";
const NAV_TITLE =
  "pl-3 pb-1 select-none [font:var(--click-sidebar-navigation-title-typography-default)] text-text-muted";

function GroupLabel({ children }: { children: string }) {
  return <div className={NAV_TITLE}>{children}</div>;
}

/** The scope read-out for an item's tooltip / title. */
export function scopeHint(item: NavItem | NavLink): string {
  if (item.hint) return item.hint;
  if (item.scope === "org") return "across every namespace";
  if (item.scope === "deployment") return "for every org on this Loom";
  if (item.scope === "namespace") return "in the namespace picked above";
  return "";
}

/** A view's rail entry, or with `href` one that leaves the dashboard in a new tab. */
function NavBtn({
  item,
  active = false,
  onActivate,
  collapsed,
}: {
  item: NavItem | NavLink;
  active?: boolean;
  onActivate?: () => void;
  collapsed: boolean;
}) {
  const hint = scopeHint(item);
  const hintId = useId();
  const external = "href" in item;
  // Anchor (not button) so cmd/ctrl-click opens the view in a new tab,
  // middle-click works, and "Copy link" gives a usable URL.
  const anchor = (
    <a
      href={external ? item.href : viewHref(item.id)}
      target={external ? "_blank" : undefined}
      rel={external ? "noreferrer" : undefined}
      onClick={(e) => {
        if (external || e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
        e.preventDefault();
        onActivate?.();
      }}
      className={`${NAV_ITEM} ${collapsed ? "justify-center px-2!" : "justify-between"}`}
      aria-label={collapsed ? `${collapsedName(item)}${external ? " (opens in a new tab)" : ""}` : undefined}
      aria-current={active ? "page" : undefined}
      aria-describedby={hint ? hintId : undefined}
    >
      {/* The scope hint is the link's description, not part of its name. */}
      {hint && (
        <span id={hintId} hidden>
          {hint}
        </span>
      )}
      <span className={`flex items-center min-w-0 ${NAV_GAP}`}>
        <span className={NAV_ICON}>
          <Icon name={item.icon} size="sm" aria-hidden="true" />
        </span>
        {!collapsed && (
          <span className="truncate">
            {item.label}
            {external && (
              <>
                {" "}
                <span className="sr-only">(opens in a new tab)</span>
              </>
            )}
          </span>
        )}
      </span>
      {external && !collapsed && <Icon name="popout" size="xs" aria-hidden="true" className={NAV_ICON} />}
      {item.badge != null && item.badge > 0 && (
        <NavBadge count={item.badge} tone={item.badgeTone ?? "default"} collapsed={collapsed} label={item.badgeLabel} />
      )}
      {item.dot && <NavDot label={item.dot} collapsed={collapsed} />}
    </a>
  );
  return (
    // The tip only says the label the collapsed item's name already starts with.
    <Tip content={item.label} side="right" disabled={!collapsed} describes={false}>
      {anchor}
    </Tip>
  );
}

/** A collapsed item's name: its label, and its badge's count or name, which the name would
 *  otherwise hide. */
function collapsedName(item: NavItem | NavLink): string {
  const dot = item.dot ? `, ${item.dot}` : "";
  if (!item.badge) return `${item.label}${dot}`;
  if (item.badgeLabel) return `${item.label}, ${item.badgeLabel}${dot}`;
  return item.badge >= 999 ? `${item.label}, attention required${dot}` : `${item.label}, ${item.badge}${dot}`;
}

/** A nav entry's dot: something waits that has no count. */
export function NavDot({ label, collapsed }: { label: string; collapsed: boolean }) {
  return (
    <span
      role="img"
      aria-label={label}
      className={`shrink-0 w-2 h-2 rounded-full bg-accent ${collapsed ? "absolute -bottom-0.5 -right-0.5" : ""}`}
    />
  );
}

/** A nav entry's count (Click UI's small solid badge), or a dot at 999+ for "attention".
 *  With `label`, the count is an image of that name ("2 runs need you"). */
export function NavBadge({
  count,
  tone,
  collapsed,
  label,
}: {
  count: number;
  tone: "default" | "warn";
  collapsed: boolean;
  label?: string;
}) {
  const pin = collapsed ? "absolute -top-0.5 -right-0.5" : "";
  if (count >= 999) {
    return (
      <span
        role="img"
        aria-label="Attention required"
        className={`shrink-0 w-2 h-2 rounded-full ${tone === "warn" ? "bg-warn" : "bg-accent"} ${pin}`}
      />
    );
  }
  const badge = (
    <Badge
      text={String(count)}
      type="solid"
      size="sm"
      state={tone === "warn" ? "warning" : "neutral"}
      className={label ? "tabular" : `shrink-0 tabular ${pin}`}
    />
  );
  if (!label) return badge;
  return (
    <span role="img" aria-label={label} className={`inline-flex shrink-0 ${pin}`}>
      {badge}
    </span>
  );
}
