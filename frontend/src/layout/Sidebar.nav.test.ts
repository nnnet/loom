import { describe, expect, it } from "vitest";
import type { MyNamespaceEntry } from "../api";
import {
  ADMIN_BASE,
  ADMIN_GROUPS,
  MAIN,
  RAIL_GROUPS,
  SETTINGS_ITEM,
  adminItems,
  groupAdminItems,
  isDrawerView,
  operatorItems,
  railGroups,
  reviewEntry,
  scopeHint,
} from "./Sidebar";
import { mobileMoreItems } from "./MobileMore";
import type { NamespaceRole, NamespaceRoleRead } from "../lib/namespaceRole";
import { ALL_VIEWS, viewHref, type AdminBadges } from "../lib/state";
import { must } from "../test/must";

const admin = { authenticated: true, subject: "op@example.com", org: "dev", roles: ["PLATFORM_ADMIN"] };
const writer = { authenticated: true, subject: "w@example.com", org: "dev", roles: ["WRITER"] };
const NS = "team-a";
const row = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: NS,
  role,
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

describe("Flow in the admin drawer", () => {
  it("is an admin drawer item, not a rail item, under the same label and id", () => {
    expect(MAIN.map((m) => m.id)).not.toContain("sharing");
    const flow = ADMIN_BASE.find((m) => m.id === "sharing");
    expect(flow?.label).toBe("Flow");
  });

  it("opens the drawer on a deep link, like an admin: view", () => {
    expect(isDrawerView("sharing")).toBe(true);
    expect(isDrawerView("admin:activity")).toBe(true);
    expect(isDrawerView("runs")).toBe(false);
  });

  it("sits in the phone sheet's Observe group for admins and is absent for a writer", () => {
    const forAdmin = mobileMoreItems(admin, [row("admin")], NS, null, "counted");
    const adminGroup = forAdmin.find((g) => g.group === "Observe");
    expect(adminGroup?.items.map((i) => i.id)).toContain("sharing");
    expect(forAdmin.find((g) => g.group === "Main")?.items.map((i) => i.id) ?? []).not.toContain("sharing");
    const forWriter = mobileMoreItems(writer, [row("writer")], NS, null, "counted").flatMap((g) =>
      g.items.map((i) => i.id),
    );
    expect(forWriter).not.toContain("sharing");
  });
});

describe("the rail reads as groups", () => {
  it("groups destinations by context, activity and sources", () => {
    expect(RAIL_GROUPS.map((g) => g.label)).toEqual(["Context", "Agent activity", "Sources"]);
    expect(RAIL_GROUPS[0].items.map((i) => i.id)).toEqual([
      "memories",
      "admin:review_queue",
      "knowledge",
      "skills",
      "profile",
    ]);
    expect(RAIL_GROUPS[1].items.map((i) => i.id)).toEqual(["sessions", "runs", "tasks"]);
    expect(RAIL_GROUPS[2].items.map((i) => i.id)).toEqual(["code"]);
    expect(SETTINGS_ITEM).toMatchObject({ id: "setup", label: "Settings" });
  });

  it("Recall, Copy rules, Namespaces in your org, Graph and Flow are not rail destinations but stay resolvable views", () => {
    const rail = MAIN.map((m) => m.id);
    for (const v of ["recall", "copy-rules", "browse", "graph", "sharing"] as const) {
      expect(rail, v).not.toContain(v);
      expect(ALL_VIEWS, v).toContain(v);
    }
  });

  it("every rail item says what scopes it", () => {
    for (const m of [...MAIN, SETTINGS_ITEM]) expect(scopeHint(m), m.id).not.toBe("");
    const tasks = must(
      MAIN.find((m) => m.id === "tasks"),
      "tasks nav item",
    );
    const memories = must(
      MAIN.find((m) => m.id === "memories"),
      "memories nav item",
    );
    expect(scopeHint(tasks)).toMatch(/every namespace/);
    expect(scopeHint(memories)).toMatch(/picked above/);
  });

  it("the phone sheet inherits the groups and closes with Settings", () => {
    for (const role of ["writer", "viewer"] as const) {
      const groups = mobileMoreItems(writer, [row(role)], NS, null, "counted").map((g) => g.group);
      expect(groups, role).toEqual(["Context", "Agent activity", "Sources", "Workspace"]);
    }
    const forAdmin = mobileMoreItems(admin, [row("admin")], NS, null, "counted").map((g) => g.group);
    expect(forAdmin).toEqual([
      "Context",
      "Agent activity",
      "Sources",
      "Review",
      "Observe",
      "Access",
      "Deployment",
      "Workspace",
    ]);
  });
});

describe("the admin drawer reads as workflows", () => {
  it("is Review / Observe, with Guardrails now in the drawer", () => {
    expect(ADMIN_GROUPS.map((g) => g.label)).toEqual(["Review", "Observe"]);
    expect(ADMIN_GROUPS[0].items.map((i) => i.id)).toEqual([
      "admin:guardrails",
      "admin:policies",
      "admin:legal_holds",
      "admin:suites",
    ]);
    expect(ADMIN_GROUPS[1].items.map((i) => i.id)).toEqual([
      "admin:health",
      "admin:activity",
      "sharing",
      "admin:usage",
      "admin:agents",
    ]);
    expect(ADMIN_BASE.map((i) => i.id)).toContain("admin:guardrails");
  });

  it("groups what the caller may see; Access holds Users only when visible", () => {
    const groups = groupAdminItems(ADMIN_BASE);
    expect(groups.map((g) => g.label)).toEqual(["Review", "Observe"]);
    expect(groups[0].items.map((i) => i.id)).toEqual([
      "admin:guardrails",
      "admin:policies",
      "admin:legal_holds",
      "admin:suites",
    ]);
    const withUsers = groupAdminItems([...ADMIN_BASE, { id: "admin:users", label: "Users", icon: ADMIN_BASE[0].icon }]);
    expect(withUsers.map((g) => g.label)).toEqual(["Review", "Observe", "Access"]);
    expect(withUsers[2].items.map((i) => i.id)).toEqual(["admin:users"]);
    expect(groupAdminItems([])).toEqual([]);
  });
});

// Fails if Regression suites leaves the Review group, is listed on a namespace that holds
// no memory (its suites cover memory keys), or is shown to a role below admin.
describe("Regression suites in the admin drawer", () => {
  const review = (mine: MyNamespaceEntry[]) =>
    groupAdminItems(adminItems(writer, mine, NS, null))
      .find((g) => g.label === "Review")
      ?.items.map((i) => i.id);

  it("closes the Review group for an admin of a memory namespace", () => {
    expect(review([row("admin")])).toEqual(["admin:guardrails", "admin:policies", "admin:legal_holds", "admin:suites"]);
    expect(ADMIN_BASE.find((i) => i.id === "admin:suites")).toMatchObject({
      label: "Regression suites",
      scope: "namespace",
    });
    expect(isDrawerView("admin:suites")).toBe(true);
  });

  it("is not listed on a code index or a tracker namespace, nor below admin", () => {
    for (const kind of ["code", "qa"] as const)
      expect(review([{ ...row("admin"), kind }])).toEqual(["admin:guardrails", "admin:policies", "admin:legal_holds"]);
    expect(adminItems(writer, [row("writer")], NS, null)).toEqual([]);
  });
});

// Fails if a role that reads review work has no rail entry, if the entry shows before the
// role is read or on a namespace that holds no memory, if a count is layered on for a role
// that is not known, or if the Admin drawer still lists the page.
describe("Review queue in the rail", () => {
  const viewer = { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] };
  const read = (role: NamespaceRole | null, rows: MyNamespaceEntry[] | null, loading = false): NamespaceRoleRead => ({
    role,
    loading,
    rows,
  });
  const badges = (over: Partial<AdminBadges>): AdminBadges => ({
    conflicts: null,
    overCap: false,
    newAgents: 0,
    ...over,
  });
  const entryOf = (groups: ReturnType<typeof railGroups>) =>
    groups.flatMap((g) => g.items).find((i) => i.id === "admin:review_queue");

  it("a viewer of a memory namespace sees Review queue in the rail", () => {
    for (const role of ["viewer", "writer", "admin"] as const)
      expect(reviewEntry(viewer, read(role, [row(role)]), NS, [row(role)]), role).toBe("counted");
    // An admin claim reads admin with no membership row.
    expect(reviewEntry(admin, read("admin", null), NS, null)).toBe("counted");
    const groups = railGroups("counted", null);
    expect(groups.map((g) => g.label)).toEqual(["Context", "Agent activity", "Sources"]);
    expect(groups[0].items.map((i) => i.id).slice(0, 2)).toEqual(["memories", "admin:review_queue"]);
    expect(entryOf(groups)).toMatchObject({ label: "Review queue", scope: "namespace" });
  });

  it("a role still loading shows no entry", () => {
    expect(reviewEntry(null, read(null, null), NS, null)).toBe("hidden");
    expect(reviewEntry(viewer, read(null, null, true), NS, null)).toBe("hidden");
    const groups = railGroups("hidden", badges({ conflicts: 2 }));
    expect(entryOf(groups)).toBeUndefined();
    expect(groups[0].items.map((i) => i.id)).toEqual(["memories", "knowledge", "skills", "profile"]);
  });

  it("a role that could not be read shows the entry with no badge", () => {
    // A failed membership read, and a read that holds no grant on the namespace.
    expect(reviewEntry(viewer, read(null, null), NS, null)).toBe("listed");
    expect(reviewEntry(viewer, read(null, []), NS, [])).toBe("listed");
    const entry = entryOf(railGroups("listed", badges({ conflicts: 2, proposals: 1, skillDrafts: 4 })));
    expect(entry).toMatchObject({ label: "Review queue", icon: "flash" });
    expect(entry?.badge).toBeUndefined();
  });

  it("a code or tracker namespace has no entry", () => {
    for (const kind of ["code", "qa"] as const) {
      const rows = [{ ...row("admin"), kind }];
      expect(reviewEntry(viewer, read("admin", rows), NS, rows), kind).toBe("hidden");
    }
    expect(reviewEntry(viewer, read(null, null), "", null)).toBe("hidden");
  });

  it("the Admin drawer lists no Review queue", () => {
    const items = adminItems(admin, [row("admin")], NS, badges({ conflicts: 2, proposals: 1 }));
    expect(items.map((i) => i.id)).not.toContain("admin:review_queue");
    expect(groupAdminItems(items).flatMap((g) => g.items.map((i) => i.id))).not.toContain("admin:review_queue");
    expect(ADMIN_BASE.map((i) => i.id)).not.toContain("admin:review_queue");
  });

  it("opening Review queue does not open the Admin drawer", () => {
    expect(isDrawerView("admin:review_queue")).toBe(false);
    const others = ALL_VIEWS.filter((v) => v.startsWith("admin:") && v !== "admin:review_queue");
    expect(others.length).toBeGreaterThan(0);
    for (const v of others) expect(isDrawerView(v), v).toBe(true);
  });

  it("the entry opens the page with no tab", () => {
    const entry = must(entryOf(railGroups("counted", badges({ conflicts: 2 }))), "the Review queue entry");
    expect(viewHref(entry.id)).toBe("/admin/review_queue");
    expect(entry).not.toHaveProperty("query");
  });

  it("the badge is the sum of what the role can read", () => {
    const counted = (b: AdminBadges | null) => must(entryOf(railGroups("counted", b)), "the Review queue entry");
    // A viewer and a writer read conflicts and proposals; an administrator the skill drafts too.
    expect(counted(badges({ conflicts: 2, proposals: 3 }))).toMatchObject({ badge: 5, icon: "warning" });
    expect(counted(badges({ conflicts: 2, proposals: 3, skillDrafts: 4 }))).toMatchObject({ badge: 9 });
    // A writer's document drafts join it.
    expect(counted(badges({ conflicts: 0, proposals: 0, documentDrafts: 2 }))).toMatchObject({ badge: 2 });
    // A count that is not known adds nothing, and with no open conflict the icon does not warn.
    expect(counted(badges({ conflicts: null, proposals: 1, skillDrafts: null }))).toMatchObject({
      badge: 1,
      icon: "flash",
    });
    expect(counted(null)).toMatchObject({ badge: 0, icon: "flash" });
  });
});

describe("operator entries", () => {
  const who = (roles: string[]) => ({ authenticated: true, roles }) as never;
  it("open Users to an org admin and the Deployment pages to a platform admin alone", () => {
    expect(operatorItems(who(["org_admin"])).map((i) => i.id)).toEqual(["admin:users"]);
    expect(operatorItems(who(["platform_admin"])).map((i) => i.id)).toEqual([
      "admin:users",
      "admin:orgs",
      "admin:settings",
      "admin:transfers",
    ]);
    expect(operatorItems(who(["admin"]))).toEqual([]);
  });
  it("leave out Orgs with auth off, where the server refuses the org ops", () => {
    const off = { authenticated: false } as never;
    expect(operatorItems(off).map((i) => i.id)).toEqual(["admin:users", "admin:settings", "admin:transfers"]);
    expect(isDrawerView("admin:orgs")).toBe(true);
  });
  it("file Deployment settings under Deployment, for every org", () => {
    const groups = groupAdminItems(operatorItems(who(["platform_admin"])));
    expect(groups.map((g) => g.label)).toEqual(["Access", "Deployment"]);
    expect(scopeHint(must(groups[1]?.items[1], "the settings entry"))).toBe("for every org on this Loom");
    expect(isDrawerView("admin:settings")).toBe(true);
  });
});
