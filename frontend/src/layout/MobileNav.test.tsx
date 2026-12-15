import { render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it } from "vitest";
import type { MyNamespaceEntry } from "../api";
import { DOCS_URL } from "../lib/docsLinks";
import { useStore, viewHref, type View } from "../lib/state";
import { useNewDialogs } from "../lib/newDialogs";
import { MAIN, ADMIN_BASE, ADMIN_OPERATOR_ONLY } from "./Sidebar";
import { MobileNav } from "./MobileNav";
import { PRIMARY_IDS } from "./mobileTabs";
import { mobileMoreItems } from "./MobileMore";

// The phone's "More" sheet is generated from the sidebar's nav arrays, so every route the
// sidebar offers is reachable on a phone under the same label.

const admin = { authenticated: true, subject: "op@example.com", org: "dev", roles: ["PLATFORM_ADMIN"] };
const writer = { authenticated: true, subject: "w@example.com", org: "dev", roles: ["WRITER"] };
const NS = "team-a";
const identity = { org: "dev", namespace: NS, agent: "loom-ui" };
const row = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: NS,
  role,
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});

beforeEach(() => {
  useStore.setState({ view: "memories", whoami: null, identity, myNamespaces: null });
});

describe("mobileMoreItems", () => {
  it("lists every sidebar route: MAIN, the admin drawer and Setup", () => {
    const ids = mobileMoreItems(admin, null, NS, null, "counted").flatMap((g) => g.items.map((i) => i.id));
    const expected: View[] = [
      ...MAIN.map((m) => m.id),
      ...ADMIN_BASE.map((m) => m.id),
      ...ADMIN_OPERATOR_ONLY.map((m) => m.id),
      "setup",
    ];
    for (const id of expected) {
      if (PRIMARY_IDS.includes(id)) continue;
      expect(ids, `sidebar route ${id} is missing from the phone nav`).toContain(id);
    }
  });

  it("uses the sidebar's labels verbatim", () => {
    const labels = new Map(
      mobileMoreItems(admin, null, NS, null, "counted").flatMap((g) => g.items.map((i) => [i.id, i.label] as const)),
    );
    for (const m of [...MAIN, ...ADMIN_BASE]) {
      if (PRIMARY_IDS.includes(m.id)) continue;
      expect(labels.get(m.id)).toBe(m.label);
    }
    expect(labels.get("code")).toBe("Repositories");
  });

  it("shows operator-only entries to platform admins only", () => {
    const ids = (w: typeof writer) =>
      mobileMoreItems(w, [row("admin")], NS, null, "counted").flatMap((g) => g.items.map((i) => i.id));
    expect(ids(admin)).toContain("admin:users");
    expect(ids(writer)).toContain("admin:health");
    expect(ids(writer)).not.toContain("admin:users");
  });

  it("a viewer without an admin claim sees no ADMIN group (jwt-only namespace, the audit's case)", async () => {
    const viewer = { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] };
    const jwtOnly = [row("jwt")];
    expect(mobileMoreItems(viewer, jwtOnly, NS, null, "counted").map((g) => g.group)).not.toContain("Admin");
    useStore.setState({ whoami: viewer, myNamespaces: jwtOnly });
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    expect(within(sheet).queryByText("Admin")).not.toBeInTheDocument();
    for (const m of ADMIN_BASE) expect(within(sheet).queryByRole("link", { name: m.label })).not.toBeInTheDocument();
    expect(within(sheet).getByRole("link", { name: "Profile" })).toBeInTheDocument();
  });

  it("follows the sidebar's 8540 gate: no Admin group for a writer or viewer of the namespace", () => {
    const groups = (role: MyNamespaceEntry["role"]) =>
      mobileMoreItems(writer, [row(role)], NS, null, "counted").map((g) => g.group);
    expect(groups("admin")).toEqual(["Context", "Agent activity", "Sources", "Review", "Observe", "Workspace"]);
    for (const role of ["writer", "viewer"] as const)
      expect(groups(role), role).toEqual(["Context", "Agent activity", "Sources", "Workspace"]);
  });

  // Fails if the sheet keeps the Review queue among its Admin groups or in a group of its
  // own, so that it lists the page twice or away from where the rail has it.
  it("the sheet's Admin groups hold no Review queue and there is no separate Review group", () => {
    const badges = { conflicts: 1, proposals: 1, overCap: false, newAgents: 0 };
    const where = (role: MyNamespaceEntry["role"]) =>
      mobileMoreItems(writer, [row(role)], NS, badges, "counted")
        .filter((g) => g.items.some((i) => i.id === "admin:review_queue"))
        .map((g) => g.group);
    for (const role of ["admin", "writer", "viewer"] as const) expect(where(role), role).toEqual(["Context"]);
    const forAdmin = mobileMoreItems(writer, [row("admin")], NS, badges, "counted");
    expect(forAdmin.find((g) => g.group === "Review")?.items.map((i) => i.id)).toEqual([
      "admin:guardrails",
      "admin:policies",
      "admin:legal_holds",
      "admin:suites",
    ]);
    // A role still being read has no entry anywhere in the sheet.
    const loading = mobileMoreItems(writer, null, NS, badges, "hidden").flatMap((g) => g.items.map((i) => i.id));
    expect(loading).not.toContain("admin:review_queue");
  });
});

describe("MobileNav", () => {
  it("opens a More sheet with a link for every sidebar route", async () => {
    useStore.setState({ whoami: admin });
    render(<MobileNav />);
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "More" }));
    const sheet = await screen.findByRole("dialog", { name: "More" });
    for (const m of [...MAIN, ...ADMIN_BASE, ...ADMIN_OPERATOR_ONLY]) {
      if (PRIMARY_IDS.includes(m.id)) continue;
      const link = within(sheet).getByRole("link", { name: m.label });
      expect(link).toHaveAttribute("href", viewHref(m.id));
    }
    expect(within(sheet).getByRole("link", { name: "Settings" })).toHaveAttribute("href", viewHref("setup"));
    const docs = within(sheet).getByRole("link", { name: "Documentation (opens in a new tab)" });
    expect(docs).toHaveAttribute("href", DOCS_URL);
    expect(docs).toHaveAttribute("target", "_blank");
  });

  // Fails if the sheet's entry differs from the rail's: another group, another address, a
  // count the rail does not show, or a count drawn for a role that is not known.
  it("the More sheet lists the same entry and count label", async () => {
    const viewer = { authenticated: true, subject: "v@example.com", org: "dev", roles: ["VIEWER"] };
    useStore.setState({
      whoami: viewer,
      myNamespaces: [row("viewer")],
      adminBadges: { conflicts: 2, proposals: 1, overCap: false, newAgents: 0 },
    });
    try {
      const { unmount } = render(<MobileNav />);
      const user = userEvent.setup();
      await user.click(screen.getByRole("button", { name: "More" }));
      const context = within(await screen.findByRole("dialog", { name: "More" })).getByRole("navigation", {
        name: "Context",
      });
      const entry = within(context).getByRole("link", { name: /Review queue/ });
      expect(entry).toHaveAttribute("href", viewHref("admin:review_queue"));
      expect(entry).toHaveTextContent("3");
      await user.click(entry);
      expect(useStore.getState().view).toBe("admin:review_queue");
      unmount();

      // No grant on the namespace: the entry stays, with no count.
      useStore.setState({ view: "memories", myNamespaces: [] });
      render(<MobileNav />);
      await user.click(screen.getByRole("button", { name: "More" }));
      const unread = within(await screen.findByRole("dialog", { name: "More" })).getByRole("link", {
        name: "Review queue",
      });
      expect(unread).not.toHaveTextContent(/\d/);
    } finally {
      useStore.setState({ adminBadges: null });
    }
  });

  it("navigates and closes when a sheet link is tapped", async () => {
    useStore.setState({ whoami: writer, myNamespaces: [row("writer")] });
    render(<MobileNav />);
    const user = userEvent.setup();
    await user.click(screen.getByRole("button", { name: "More" }));
    await user.click(await screen.findByRole("link", { name: "Repositories" }));
    expect(useStore.getState().view).toBe("code");
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
  });

  it("marks the current primary tab", () => {
    useStore.setState({ view: "knowledge" });
    render(<MobileNav />);
    expect(screen.getByRole("link", { name: "Library" })).toHaveAttribute("aria-current", "page");
    expect(screen.getByRole("link", { name: "Memories" })).not.toHaveAttribute("aria-current");
  });

  // Fails if a route of the Memories section leaves no tab current, or marks More.
  it.each(["recall", "copy-rules"] as const)("keeps Memories current on its %s tab", (view) => {
    useStore.setState({ view });
    render(<MobileNav />);
    expect(screen.getByRole("link", { name: "Memories" })).toHaveAttribute("aria-current", "page");
    expect(screen.getByRole("button", { name: "More" })).not.toHaveAttribute("aria-current");
  });
});

describe("the tabs", () => {
  it("are Memories, Library, Runs and More: the assistant opens from the top bar", () => {
    render(<MobileNav />);
    const nav = screen.getByRole("navigation", { name: "Sections" });
    expect([...nav.children].map((e) => e.textContent?.trim())).toEqual(["Memories", "Library", "Runs", "More"]);
    expect(nav.querySelector('[data-focus-key="assistant-launcher"]')).toBeNull();
  });

  // Fails when a phone, where Runs is a tab and not in the sidebar, never says a run needs
  // its person.
  it("the Runs tab counts the viewer's runs that need them, by name", () => {
    useStore.setState({ runsNeedYou: 2 });
    try {
      const { unmount } = render(<MobileNav />);
      const runs = screen.getByRole("link", { name: /^Runs/ });
      expect(within(runs).getByRole("img", { name: "2 runs need you" })).toHaveTextContent("2");
      unmount();
      useStore.setState({ runsNeedYou: 0 });
      render(<MobileNav />);
      expect(screen.getByRole("link", { name: "Runs" })).not.toHaveTextContent(/\d/);
    } finally {
      useStore.setState({ runsNeedYou: null });
    }
  });
});

describe("the More sheet's New", () => {
  const openSheet = async () => {
    render(<MobileNav />);
    await userEvent.setup().click(screen.getByRole("button", { name: "More" }));
    return screen.findByRole("region", { name: "New" });
  };

  it("opens the header's Add memory and Add document dialogs, closing the sheet", async () => {
    useStore.setState({ whoami: writer, myNamespaces: [row("writer")] });
    useNewDialogs.setState({ memory: false, document: false });
    const group = await openSheet();
    expect(within(group).getByRole("button", { name: "New document" })).not.toHaveAttribute("aria-disabled");
    await userEvent.setup().click(within(group).getByRole("button", { name: "New memory" }));
    expect(useNewDialogs.getState().memory).toBe(true);
    expect(screen.queryByRole("dialog", { name: "More" })).toBeNull();
  });

  it("is unavailable with the reason for a read-only role", async () => {
    useStore.setState({ whoami: writer, myNamespaces: [row("viewer")] });
    useNewDialogs.setState({ memory: false, document: false });
    const group = await openSheet();
    const memory = within(group).getByRole("button", { name: "New memory" });
    await waitFor(() => expect(memory).toHaveAttribute("aria-disabled", "true"));
    expect(within(group).getByRole("button", { name: "New document" })).toHaveAttribute("aria-disabled", "true");
    expect(group).toHaveTextContent(/writer/i);
    await userEvent.setup().click(memory);
    expect(useNewDialogs.getState().memory).toBe(false);
  });

  it("offers no Document while the Library shows a collection", async () => {
    useStore.setState({ whoami: writer, myNamespaces: [row("writer")], libraryElsewhere: true });
    try {
      const group = await openSheet();
      expect(within(group).getByRole("button", { name: "New memory" })).toBeInTheDocument();
      expect(within(group).queryByRole("button", { name: "New document" })).toBeNull();
    } finally {
      useStore.setState({ libraryElsewhere: false });
    }
  });
});
