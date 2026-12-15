import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { MemoryDetail, MyNamespaceEntry, WhoAmI } from "../api";
import { ApiError } from "../lib/errors";
import { versionLabel, versionPhrase } from "../lib/pastTimeWords";
import { useStore } from "../lib/state";
import { resetNamespaceRoleCache } from "../lib/namespaceRole";
import { axeViolations } from "../test/axe";
import { MemoryInspector } from "./MemoryInspector";

// The drawer's lifecycle actions write through the row's own identity, and each is
// offered only to a role the server lets call it.

const LIVE: MemoryDetail = {
  found: true,
  memory_id: "m-live",
  session_id: "sess-7",
  value: "oat milk, no sugar",
  memory_type: "preference",
  confidence: 0.8,
  version: 3,
  pinned: false,
  created_at: "2026-09-18T09:00:00Z",
  updated_at: "2026-09-18T09:00:00Z",
  tags: ["coffee"],
  status: "active",
  agent: "claude-desktop",
  user_id: "alice",
};

vi.mock("./Toast", () => ({
  toast: vi.fn(),
  toastError: vi.fn(),
  toastWithId: vi.fn(),
  ToastViewport: () => null,
}));
vi.mock("./ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true), ConfirmViewport: () => null }));

vi.mock("../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../api")>();
  return {
    ...actual,
    getMemory: vi.fn(async () => LIVE),
    setMemory: vi.fn(),
    deleteMemory: vi.fn(async () => ({ tombstoned: true, version: 4 })),
    verifyMemory: vi.fn(),
    memoryHistory: vi.fn(async () => ({ rows: [] })),
    memoryRelated: vi.fn(async () => ({ results: [] })),
    memoryLineage: vi.fn(async () => ({ steps: [] })),
    getProvenance: vi.fn(async () => ({ found: false })),
    conflictKeys: vi.fn(async (): Promise<string[]> => []),
    listMine: vi.fn(async () => []),
  };
});
// The cases of a held edit are read only when an administrator opens them.
vi.mock("../api/suiteResults", () => ({
  readSuiteResults: vi.fn(async () => ({ covered: false })),
  getSuiteAt: vi.fn(),
}));
vi.mock("../api/memoryLifecycle", () => ({
  lockMemory: vi.fn(async () => ({ locked: true })),
  unlockMemory: vi.fn(async () => ({ unlocked: true, reason: "" })),
  rejectMemory: vi.fn(async () => ({ rejected: true })),
  shareMemory: vi.fn(async () => ({ shared_memory_key: "coffee_pref" })),
  unshareMemory: vi.fn(async () => ({ demoted: true })),
  redactMemoryVersion: vi.fn(async () => ({ redacted: true, refused_head: false })),
  recordMemoryOutcome: vi.fn(async () => ({ recorded: true, quarantined: false })),
  memoryEvidence: vi.fn(async () => ({
    found: true,
    truncated: false,
    items: [
      {
        evidence_id: "e1",
        scope: "cited",
        role: "user",
        observed_at: null,
        content: "I take my coffee with oat milk",
        span: "oat milk",
      },
    ],
  })),
  memoryBacklinks: vi.fn(async () => ({
    found: true,
    digests: [],
    links_in: [{ memory_key: "morning_routine", relation: "mentions", created_at: "" }],
    links_out: [],
  })),
}));
import * as api from "../api";
import * as lc from "../api/memoryLifecycle";
import { readSuiteResults } from "../api/suiteResults";
import { confirmAction } from "./ConfirmDialog";
import { toast, toastError, toastWithId } from "./Toast";

const grant = (role: MyNamespaceEntry["role"]): MyNamespaceEntry => ({
  namespace: "team",
  role,
  status: "active",
  visibility: "private",
  description: "",
  joined_at: null,
  is_new: false,
});
const person: WhoAmI = {
  authenticated: true,
  subject: "o@example.com",
  org: "dev",
  roles: ["USER"],
  namespaces: ["team"],
};
const identity = { org: "dev", namespace: "team", agent: "loom-ui" };
const row = { ...identity, agent: "claude-desktop", user_id: "alice", session_id: "sess-7" };

async function open(role: MyNamespaceEntry["role"], detail: MemoryDetail = LIVE, memoryKey = "coffee_pref") {
  vi.mocked(api.getMemory).mockResolvedValue(detail);
  useStore.setState({ authed: true, whoami: person, myNamespaces: [grant(role)], identity });
  render(<MemoryInspector identity={identity} memoryKey={memoryKey} onClose={() => {}} onChanged={() => {}} />);
  await screen.findByText("oat milk, no sugar");
}

const W = "Needs writer on team. An admin of it can grant that.";
const A = "Needs admin on team. An admin of it can grant that.";

async function menu() {
  await userEvent.click(screen.getByRole("button", { name: "More actions" }));
  return screen.findByRole("menu", { name: "More actions" });
}

beforeEach(() => {
  vi.clearAllMocks();
  resetNamespaceRoleCache();
  sessionStorage.clear();
});
afterEach(() => {
  cleanup();
  useStore.setState({ whoami: null, myNamespaces: null, identity: null });
});

describe("MemoryInspector lifecycle actions", () => {
  it.each([{ agent: "other-agent" }, { user_id: "other-user" }, { session_id: "-" }])(
    "hides a namesake returned by a writer-checked lookup (%j)",
    async (otherWriter) => {
      vi.mocked(api.getMemory).mockResolvedValue({ ...LIVE, ...otherWriter });
      render(
        <MemoryInspector identity={row} memoryKey="coffee_pref" verifyWriter onClose={() => {}} onChanged={() => {}} />,
      );
      expect(await screen.findByText(/Memory not found/)).toBeInTheDocument();
      expect(screen.queryByText("oat milk, no sugar")).toBeNull();
      expect(api.getMemory).toHaveBeenCalledWith(row, "coffee_pref", { include_recall_breakdown: true });
    },
  );

  it("shows the selected row when the lookup returns its writer", async () => {
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    render(
      <MemoryInspector identity={row} memoryKey="coffee_pref" verifyWriter onClose={() => {}} onChanged={() => {}} />,
    );
    expect(await screen.findByText("oat milk, no sugar")).toBeInTheDocument();
  });

  it("shows a viewer each lifecycle action unavailable, with the role it needs, and sends nothing", async () => {
    await open("viewer");
    const list = await menu();
    for (const [name, reason] of [
      ["Pin", W],
      ["Lock…", W],
      ["Mark as wrong…", W],
      ["Share with every agent", A],
      ["Stop sharing", A],
      ["This helped", W],
      ["This misled", W],
      ["Rename", W],
    ]) {
      const item = within(list).getByRole("menuitem", { name });
      expect(item).toHaveAttribute("aria-disabled", "true");
      expect(item).toHaveAccessibleDescription(reason);
    }
    // Each reason is said once, below the items.
    expect(within(list).getAllByText(W)).toHaveLength(1);
    await userEvent.click(within(list).getByRole("menuitem", { name: "Share with every agent" }));
    await userEvent.click(within(list).getByRole("menuitem", { name: "This helped" }));
    expect(confirmAction).not.toHaveBeenCalled();
    expect(lc.shareMemory).not.toHaveBeenCalled();
    expect(lc.recordMemoryOutcome).not.toHaveBeenCalled();
    expect(await axeViolations(list)).toEqual([]);
    cleanup();

    await open("viewer", { ...LIVE, lock_mode: "read_only" });
    const unlock = within(await menu()).getByRole("menuitem", { name: "Unlock" });
    expect(unlock).toHaveAccessibleDescription(A);
  });

  it("shows a viewer Edit, Delete, its expiry and tags, Verify and Copy to unavailable, and sends nothing", async () => {
    await open("viewer");
    for (const name of ["Edit", "Delete", "Change"]) {
      const button = screen.getByRole("button", { name });
      expect(button).toHaveAttribute("aria-disabled", "true");
      expect(button).toHaveAccessibleDescription(W);
      await userEvent.click(button);
    }
    // Change opens no menu; Edit opens no editor.
    expect(screen.queryByRole("menuitem", { name: "1 hour" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull();
    // A tag stays, with no remove; the field to add one is disabled and says why.
    expect(screen.queryByRole("button", { name: "Remove coffee" })).toBeNull();
    const add = screen.getByLabelText("Add a tag");
    expect(add).toBeDisabled();
    expect(add).toHaveAccessibleDescription(W);
    const list = await menu();
    const verify = within(list).getByRole("menuitem", { name: "Verify" });
    expect(verify).toHaveAttribute("aria-disabled", "true");
    expect(verify).toHaveAccessibleDescription(W);
    await userEvent.click(verify);
    expect(api.verifyMemory).not.toHaveBeenCalled();
    // Copy to is checked against the token's flat claim: this one claims no writer.
    const copy = within(list).getByRole("menuitem", { name: "Copy to…" });
    expect(copy).toHaveAttribute("aria-disabled", "true");
    expect(copy).toHaveAccessibleDescription("Copying needs a token with a writer claim or above.");
    await userEvent.click(copy);
    expect(screen.queryByRole("dialog", { name: /Copy/ })).toBeNull();
    expect(api.setMemory).not.toHaveBeenCalled();
    expect(api.deleteMemory).not.toHaveBeenCalled();
    expect(confirmAction).not.toHaveBeenCalled();
  });

  it("leaves Copy to open to a viewer here whose token claims writer: it writes another namespace", async () => {
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    useStore.setState({
      authed: true,
      whoami: { ...person, roles: ["WRITER"] },
      myNamespaces: [grant("viewer")],
      identity,
    });
    render(<MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />);
    await screen.findByText("oat milk, no sugar");
    expect(within(await menu()).getByRole("menuitem", { name: "Copy to…" })).not.toHaveAttribute("aria-disabled");
  });

  it("closes an open expiry menu when the role falls short, and keeps it shut when it is back", async () => {
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Change" }));
    expect(await screen.findByRole("menuitem", { name: "1 hour" })).toBeInTheDocument();
    act(() => useStore.setState({ myNamespaces: [grant("viewer")] }));
    await waitFor(() => expect(screen.queryByRole("menuitem", { name: "1 hour" })).toBeNull());
    act(() => useStore.setState({ myNamespaces: [grant("writer")] }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Change" })).not.toHaveAttribute("aria-disabled"));
    expect(screen.queryByRole("menuitem", { name: "1 hour" })).toBeNull();
  });

  it("closes an open edit when the role falls short, and sends nothing", async () => {
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    expect(await screen.findByRole("button", { name: "Save new version" })).toBeInTheDocument();
    act(() => useStore.setState({ myNamespaces: [grant("viewer")] }));
    await waitFor(() => expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull());
    expect(api.setMemory).not.toHaveBeenCalled();
  });

  it("leaves a repository member's edit and delete to the server, whatever the role", async () => {
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    useStore.setState({ authed: true, whoami: person, myNamespaces: [{ ...grant("viewer"), kind: "code" }], identity });
    render(<MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />);
    await screen.findByText("oat milk, no sugar");
    for (const name of ["Edit", "Delete"])
      expect(screen.getByRole("button", { name })).not.toHaveAttribute("aria-disabled");
  });

  it("forgets a click on an unavailable Change: the menu stays shut once the role can change it", async () => {
    await open("viewer");
    const change = screen.getByRole("button", { name: "Change" });
    expect(change).toHaveAttribute("data-unavailable", "empty");
    await userEvent.click(change);
    act(() => useStore.setState({ myNamespaces: [grant("writer")] }));
    await waitFor(() => expect(change).not.toHaveAttribute("aria-disabled"));
    expect(screen.getByRole("button", { name: "Change" })).toBe(change);
    expect(screen.queryByRole("menuitem", { name: "1 hour" })).toBeNull();
  });

  it("writes an expiry and an edit to the row it shows, not under the drawer's identity", async () => {
    vi.mocked(api.setMemory).mockResolvedValue({ version: 4, pinned: false });
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Change" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: "1 hour" }));
    await waitFor(() =>
      expect(api.setMemory).toHaveBeenCalledWith(
        row,
        "coffee_pref",
        LIVE.value,
        expect.objectContaining({ ttlSeconds: 3600 }),
      ),
    );
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(await screen.findByRole("button", { name: "Save new version" }));
    await waitFor(() => expect(api.setMemory).toHaveBeenCalledTimes(2));
    expect(vi.mocked(api.setMemory).mock.calls[1][0]).toEqual(row);
  });

  it("deletes the row it shows, and says so when nothing was deleted", async () => {
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(api.deleteMemory).toHaveBeenCalledWith(row, "coffee_pref"));
    cleanup();

    vi.mocked(api.deleteMemory).mockResolvedValueOnce({ tombstoned: false, version: 0 });
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Delete" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("This memory is no longer live", "info"));
  });

  it("offers no write a lock refuses", async () => {
    await open("writer", { ...LIVE, lock_mode: "read_only" });
    expect(screen.queryByRole("button", { name: "Edit" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Delete" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Change" })).toBeNull();
    // No lock gates tags: a tag added here is written to the row.
    vi.mocked(api.setMemory).mockResolvedValue({ version: 4, pinned: false });
    await userEvent.type(screen.getByLabelText("Add a tag"), "ops{Enter}");
    await waitFor(() =>
      expect(api.setMemory).toHaveBeenCalledWith(
        row,
        "coffee_pref",
        LIVE.value,
        expect.objectContaining({ tags: ["coffee", "ops"] }),
      ),
    );
    const items = within(await menu())
      .getAllByRole("menuitem")
      .map((i) => i.textContent);
    expect(items).not.toContain("Rename");
    cleanup();

    await open("writer", { ...LIVE, lock_mode: "no_delete" });
    expect(screen.getByRole("button", { name: "Edit" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Delete" })).toBeNull();
  });

  it("lets an admin alone share, and offers no share of a profile or a high memory", async () => {
    await open("writer");
    const list = await menu();
    for (const name of ["Share with every agent", "Stop sharing"])
      expect(within(list).getByRole("menuitem", { name })).toHaveAccessibleDescription(A);
    expect(within(list).getByRole("menuitem", { name: "Lock…" })).not.toHaveAttribute("aria-disabled");
    cleanup();

    await open("admin", { ...LIVE, sensitivity: "high" });
    const items = within(await menu())
      .getAllByRole("menuitem")
      .map((i) => i.textContent);
    expect(items).not.toContain("Share with every agent");
    expect(items).toContain("Stop sharing");
  });

  it("says an outcome was not recorded", async () => {
    vi.mocked(lc.recordMemoryOutcome).mockResolvedValueOnce({ recorded: false, quarantined: false });
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "This helped" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Couldn't record that", "error"));
  });

  // The dashboard has no keyboard shortcuts: Edit, Delete, Pin and Save are buttons, and
  // Escape cancels an edit.
  it("takes no e, d, p or Ctrl/⌘ Enter; Escape cancels the edit", async () => {
    await open("writer");
    screen.getByRole("dialog").focus();
    await userEvent.keyboard("edp");
    await new Promise((r) => setTimeout(r, 20));
    expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull();
    expect(confirmAction).not.toHaveBeenCalled();
    expect(api.deleteMemory).not.toHaveBeenCalled();
    expect(api.setMemory).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await screen.findByRole("button", { name: "Save new version" });
    await userEvent.keyboard("{Control>}{Enter}{/Control}{Meta>}{Enter}{/Meta}");
    expect(api.setMemory).not.toHaveBeenCalled();
    await userEvent.keyboard("{Escape}");
    await waitFor(() => expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull());
    expect(screen.getByRole("dialog")).toBeInTheDocument();
  });

  it("says a lock is gone when the unlock finds none", async () => {
    vi.mocked(lc.unlockMemory).mockResolvedValueOnce({ unlocked: false, reason: "not_locked" });
    await open("admin", { ...LIVE, lock_mode: "read_only" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Unlock" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("This memory carried no lock", "info"));
  });

  // The attestation is of what the drawer shows: the call names that row and its hash.
  it("verifies the row it shows with the hash of the value it shows", async () => {
    const attested = {
      found: true,
      changed: true,
      verified_by: "human:o@example.com",
      verified_at: "2026-09-18T10:00:00Z",
      verification: "human" as const,
      content_sha256: "abc",
    };
    vi.mocked(api.verifyMemory).mockResolvedValue(attested);
    await open("writer", { ...LIVE, content_sha256: "abc" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Verify" }));
    await waitFor(() =>
      expect(api.verifyMemory).toHaveBeenCalledWith(row, "coffee_pref", { revoke: false, ifMatchSha256: "abc" }),
    );
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Verified as human:o@example.com", "ok"));

    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Remove verification" }));
    await waitFor(() =>
      expect(api.verifyMemory).toHaveBeenLastCalledWith(row, "coffee_pref", { revoke: true, ifMatchSha256: "abc" }),
    );
  });

  it.each(["meeting", "chat", "document", "recorded"] as const)(
    "offers a %s decision with review actions Confirm in Verify's place",
    async (origin) => {
      const decision: MemoryDetail = {
        ...LIVE,
        memory_type: "decision",
        origin,
        content_sha256: "abc",
        review_actions: ["confirm"],
        review_refusals: {},
        review_refusal_text: {},
      };
      await open("writer", decision);
      expect(screen.getByRole("button", { name: "Confirm" })).toBeInTheDocument();
      expect(within(await menu()).queryByRole("menuitem", { name: "Verify" })).toBeNull();
      cleanup();
      await open("writer", { ...decision, review_actions: ["withdraw"] });
      expect(screen.getByRole("button", { name: "Withdraw my confirmation" })).toBeInTheDocument();
      expect(within(await menu()).queryByRole("menuitem", { name: "Verify" })).toBeNull();
    },
  );

  it("keeps Verify on a decision a server a release behind serves without review actions", async () => {
    await open("writer", { ...LIVE, memory_type: "decision", origin: "meeting" });
    expect(screen.queryByRole("button", { name: "Confirm" })).toBeNull();
    expect(within(await menu()).getByRole("menuitem", { name: "Verify" })).toBeInTheDocument();
  });

  it("offers Still true on an out-of-date decision only where Confirm is not offered", async () => {
    const outOfDate: MemoryDetail = {
      ...LIVE,
      memory_type: "decision",
      origin: "meeting",
      content_sha256: "abc",
      events: [{ ref: "#4127", kind: "pr", state: "merged", at: "2026-12-09T15:00:00Z", cue: "waiting", marks: true }],
      review_actions: ["confirm"],
      review_refusals: {},
      review_refusal_text: {},
    };
    await open("writer", outOfDate);
    const events = screen.getByRole("region", { name: "Out of date" });
    expect(within(events).queryByRole("button", { name: "Still true" })).toBeNull();
    cleanup();
    await open("writer", { ...outOfDate, review_actions: ["withdraw"] });
    const again = screen.getByRole("region", { name: "Out of date" });
    expect(within(again).getByRole("button", { name: "Still true" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Withdraw my confirmation" })).toBeInTheDocument();
  });

  it("reads the memory again when a verify is refused because the content changed", async () => {
    const refused = new ApiError({ status: 409, code: "PRECONDITION_FAILED", detail: { current_sha256: "def" } });
    vi.mocked(api.verifyMemory).mockRejectedValueOnce(refused);
    await open("writer", { ...LIVE, content_sha256: "abc" });
    vi.mocked(api.getMemory).mockResolvedValue({ ...LIVE, value: "oat milk, one sugar", content_sha256: "ghi" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Verify" }));
    await waitFor(() =>
      expect(toastWithId).toHaveBeenCalledWith(
        "This memory changed since it was opened. Check the current content, then try again.",
        "info",
        refused,
      ),
    );
    expect(await screen.findByText("oat milk, one sugar")).toBeInTheDocument();
    expect(toastError).not.toHaveBeenCalled();
    // The next try attests the text now shown, never the hash the refusal returned unread.
    vi.mocked(api.verifyMemory).mockResolvedValueOnce({
      found: true,
      changed: true,
      verified_by: "human:o@example.com",
      verified_at: "2026-09-18T10:00:00Z",
      verification: "human",
      content_sha256: "ghi",
    });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Verify" }));
    await waitFor(() =>
      expect(api.verifyMemory).toHaveBeenLastCalledWith(row, "coffee_pref", { revoke: false, ifMatchSha256: "ghi" }),
    );
    await waitFor(() => expect(toast).toHaveBeenCalledWith("Verified as human:o@example.com", "ok"));
    expect(toastError).not.toHaveBeenCalled();
    cleanup();

    const down = new ApiError({ status: 503, code: "ADMISSION_CONTENDED" });
    vi.mocked(api.verifyMemory).mockRejectedValueOnce(down);
    await open("writer", { ...LIVE, content_sha256: "abc" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Verify" }));
    await waitFor(() => expect(toastError).toHaveBeenCalledWith("Verify failed", down));
  });

  it("says a memory is gone when the verify finds no row", async () => {
    vi.mocked(api.verifyMemory).mockResolvedValueOnce({
      found: false,
      changed: false,
      verified_by: "",
      verified_at: null,
      verification: "none",
      content_sha256: "",
    });
    await open("writer", { ...LIVE, content_sha256: "abc" });
    vi.mocked(api.getMemory).mockResolvedValue({ ...LIVE, found: false });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Verify" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith("This memory is no longer live", "info"));
    expect(await screen.findByText("Memory not found. It may have been deleted.")).toBeInTheDocument();
    expect(toast).not.toHaveBeenCalledWith(expect.stringContaining("Verified as"), "ok");
  });

  it("says why a share was refused", async () => {
    vi.mocked(lc.shareMemory).mockRejectedValueOnce(new Error("a shared memory already holds this key"));
    await open("admin");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Share with every agent" }));
    await waitFor(() =>
      expect(toastError).toHaveBeenCalledWith(
        "Share failed",
        expect.objectContaining({ message: "a shared memory already holds this key" }),
      ),
    );
  });

  it("names the lock holder and when it lapses in the lock's tip", async () => {
    await open("writer", {
      ...LIVE,
      lock_mode: "no_delete",
      lock_reason: "legal hold",
      locked_by: "counsel@example.com",
      lock_until: "2030-01-01T00:00:00Z",
    });
    await userEvent.hover(within(screen.getByRole("contentinfo")).getByText("No delete"));
    expect(await screen.findAllByText(/legal hold · by counsel@example.com · until /)).not.toHaveLength(0);
  });

  it("locks with a mode and a reason", async () => {
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Lock…" }));
    const dialog = await screen.findByRole("dialog", { name: "Lock memory" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "No delete" }));
    await userEvent.type(within(dialog).getByLabelText("Reason"), "legal hold");
    await userEvent.click(within(dialog).getByRole("button", { name: "Lock" }));
    await waitFor(() => expect(lc.lockMemory).toHaveBeenCalledWith(row, "coffee_pref", "no_delete", "legal hold"));
  });

  it("closes an open edit when a read only lock lands, and says so", async () => {
    await open("writer");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    expect(await screen.findByRole("button", { name: "Save new version" })).toBeInTheDocument();
    vi.mocked(api.getMemory).mockResolvedValue({ ...LIVE, lock_mode: "read_only" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Lock…" }));
    const dialog = await screen.findByRole("dialog", { name: "Lock memory" });
    await userEvent.type(within(dialog).getByLabelText("Reason"), "legal hold");
    await userEvent.click(within(dialog).getByRole("button", { name: "Lock" }));
    await waitFor(() => expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull());
    expect(api.setMemory).not.toHaveBeenCalled();
    expect(toast).toHaveBeenCalledWith("Locked read only: the open edit was closed", "info");
  });

  it("closes an open rename when a read only lock lands, and names it", async () => {
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Rename" }));
    expect(await screen.findByTestId("rename-form")).toBeInTheDocument();
    vi.mocked(api.getMemory).mockResolvedValue({ ...LIVE, lock_mode: "read_only" });
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Lock…" }));
    const dialog = await screen.findByRole("dialog", { name: "Lock memory" });
    await userEvent.type(within(dialog).getByLabelText("Reason"), "legal hold");
    await userEvent.click(within(dialog).getByRole("button", { name: "Lock" }));
    await waitFor(() => expect(screen.queryByTestId("rename-form")).toBeNull());
    expect(toast).toHaveBeenCalledWith("Locked read only: the open rename was closed", "info");
  });

  it("carries no open edit to an unlocked next key, and a late save leaves its editor alone", async () => {
    let finish: (v: { version: number; pinned: boolean }) => void = () => {};
    vi.mocked(api.setMemory).mockImplementationOnce(() => new Promise((r) => (finish = r)));
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const view = render(
      <MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(await screen.findByRole("button", { name: "Save new version" }));
    const other = { ...LIVE, memory_id: "m-other", value: "black" };
    vi.mocked(api.getMemory).mockImplementation(async (_id, key) => (key === "morning_routine" ? other : LIVE));
    view.rerender(
      <MemoryInspector identity={identity} memoryKey="morning_routine" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("black");
    // The editor did not follow the drawer to the next key.
    expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    const readsBefore = vi.mocked(api.getMemory).mock.calls.length;
    await act(async () => finish({ version: 4, pinned: false }));
    // The late answer neither closes the next key's editor nor reads the key left again.
    expect(screen.getByRole("button", { name: "Save new version" })).toBeInTheDocument();
    expect(
      vi
        .mocked(api.getMemory)
        .mock.calls.slice(readsBefore)
        .map((c) => c[1]),
    ).not.toContain("coffee_pref");
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.getByText("black")).toBeInTheDocument();
    expect(api.setMemory).toHaveBeenCalledTimes(1);
  });

  it("a late save closes no Edit opened again on the same key after a round trip", async () => {
    let finish: (v: { version: number; pinned: boolean }) => void = () => {};
    vi.mocked(api.setMemory).mockImplementationOnce(() => new Promise((r) => (finish = r)));
    const other = { ...LIVE, memory_id: "m-other", value: "black" };
    vi.mocked(api.getMemory).mockImplementation(async (_id, key) => (key === "morning_routine" ? other : LIVE));
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const drawer = (key: string) => (
      <MemoryInspector identity={identity} memoryKey={key} onClose={() => {}} onChanged={() => {}} />
    );
    const view = render(drawer("coffee_pref"));
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await userEvent.click(await screen.findByRole("button", { name: "Save new version" }));
    view.rerender(drawer("morning_routine"));
    await screen.findByText("black");
    view.rerender(drawer("coffee_pref"));
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await act(async () => finish({ version: 4, pinned: false }));
    // The first visit's save does not close this visit's editor.
    expect(screen.getByRole("button", { name: "Save new version" })).toBeInTheDocument();
  });

  it("closes an open reason dialog when the drawer moves", async () => {
    vi.mocked(api.getMemory).mockImplementation(async (_id, key) =>
      key === "morning_routine" ? { ...LIVE, memory_id: "m-other", value: "black" } : LIVE,
    );
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const view = render(
      <MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Lock…" }));
    await screen.findByRole("dialog", { name: "Lock memory" });
    view.rerender(
      <MemoryInspector identity={identity} memoryKey="morning_routine" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("black");
    expect(screen.queryByRole("dialog", { name: "Lock memory" })).toBeNull();
  });

  it("offers no Edit while a rename is open", async () => {
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Rename" }));
    await screen.findByTestId("rename-form");
    expect(screen.queryByRole("button", { name: "Edit" })).toBeNull();
  });

  it("drops an open edit when the drawer moves to another key, without a lock toast", async () => {
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const view = render(
      <MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    expect(await screen.findByRole("button", { name: "Save new version" })).toBeInTheDocument();
    // The next key is locked read only from the start: nothing landed while it was open.
    vi.mocked(api.getMemory).mockResolvedValue({
      ...LIVE,
      memory_id: "m-other",
      value: "black",
      lock_mode: "read_only",
    });
    view.rerender(
      <MemoryInspector identity={identity} memoryKey="morning_routine" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("black");
    expect(screen.queryByRole("button", { name: "Save new version" })).toBeNull();
    expect(toast).not.toHaveBeenCalledWith(expect.stringMatching(/^Locked read only/), "info");
  });

  it("holds the reason dialog open while its call runs", async () => {
    let finish: (v: { locked: boolean }) => void = () => {};
    vi.mocked(lc.lockMemory).mockImplementationOnce(() => new Promise((resolve) => (finish = resolve)));
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Lock…" }));
    const dialog = await screen.findByRole("dialog", { name: "Lock memory" });
    await userEvent.type(within(dialog).getByLabelText("Reason"), "legal hold");
    await userEvent.click(within(dialog).getByRole("button", { name: "Lock" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    await userEvent.keyboard("{Escape}");
    expect(screen.getByRole("dialog", { name: "Lock memory" })).toBeInTheDocument();
    finish({ locked: true });
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Lock memory" })).toBeNull());
  });

  it("shows the lock and lets an admin, not a writer, lift it", async () => {
    const locked = { ...LIVE, lock_mode: "read_only", lock_reason: "legal hold" };
    await open("writer", locked);
    expect(screen.getByRole("contentinfo")).toHaveTextContent("Read only");
    const list = await menu();
    const items = within(list)
      .getAllByRole("menuitem")
      .map((i) => i.textContent);
    expect(within(list).getByRole("menuitem", { name: "Unlock" })).toHaveAccessibleDescription(A);
    await userEvent.click(within(list).getByRole("menuitem", { name: "Unlock" }));
    expect(lc.unlockMemory).not.toHaveBeenCalled();
    expect(items).not.toContain("Lock…");
    // A locked memory is not retired from the drawer.
    expect(items).not.toContain("Mark as wrong…");
    cleanup();

    await open("admin", locked);
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Unlock" }));
    await waitFor(() => expect(lc.unlockMemory).toHaveBeenCalledWith(row, "coffee_pref"));
  });

  it("marks a memory as wrong with the reason", async () => {
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Mark as wrong…" }));
    const dialog = await screen.findByRole("dialog", { name: "Mark as wrong" });
    await userEvent.type(within(dialog).getByLabelText("Reason"), "she switched to soy");
    await userEvent.click(within(dialog).getByRole("button", { name: "Mark as wrong" }));
    await waitFor(() => expect(lc.rejectMemory).toHaveBeenCalledWith(row, "coffee_pref", "she switched to soy"));
  });

  it.each([
    ["is not the namespace-wide row", { agent: "bot", session_id: "s1" }],
    ["is labelled medium", { agent: "-", user_id: "-", session_id: "-", sensitivity: "medium" }],
    ["is not active", { agent: "-", user_id: "-", session_id: "-", status: "rejected" }],
  ])("offers no share for a definition that %s", async (_why, over) => {
    await open("admin", { ...LIVE, ...over, memory_type: "definition" }, "definition/arr");
    expect(within(await menu()).queryByRole("menuitem", { name: "Share with every agent" })).toBeNull();
  });

  it("offers no share for a definition outside a definition/ key", async () => {
    const shared = { agent: "-", user_id: "-", session_id: "-" };
    await open("admin", { ...LIVE, ...shared, memory_type: "definition" }, "arr_note");
    expect(within(await menu()).queryByRole("menuitem", { name: "Share with every agent" })).toBeNull();
  });

  it("offers no share for another type under a definition/ key", async () => {
    const shared = { agent: "-", user_id: "-", session_id: "-" };
    await open("admin", { ...LIVE, ...shared, memory_type: "semantic" }, "definition/arr");
    expect(within(await menu()).queryByRole("menuitem", { name: "Share with every agent" })).toBeNull();
  });

  it("shares a definition with the hash of the text it shows", async () => {
    const shared = { agent: "-", user_id: "-", session_id: "-" };
    await open("admin", { ...LIVE, ...shared, memory_type: "definition", content_sha256: "abc123" }, "definition/arr");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Share with every agent" }));
    await waitFor(() =>
      expect(lc.shareMemory).toHaveBeenCalledWith(
        expect.objectContaining({ agent: "-", user_id: "-", session_id: "-" }),
        "definition/arr",
        "abc123",
      ),
    );
  });

  it("shares with every agent and stops sharing, for an admin, each after a confirmation", async () => {
    await open("admin");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Share with every agent" }));
    // Only a definition names the text it approves.
    await waitFor(() => expect(lc.shareMemory).toHaveBeenCalledWith(row, "coffee_pref", undefined));
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Stop sharing" }));
    await waitFor(() => expect(lc.unshareMemory).toHaveBeenCalledWith(identity, "coffee_pref"));
    expect(confirmAction).toHaveBeenCalledTimes(2);
    expect(vi.mocked(confirmAction).mock.calls[1][0]).toMatchObject({ title: "Stop sharing coffee_pref in team?" });
  });

  it("shares nothing when the confirmation is declined", async () => {
    vi.mocked(confirmAction).mockResolvedValueOnce(false);
    await open("admin");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "Share with every agent" }));
    await waitFor(() => expect(confirmAction).toHaveBeenCalled());
    expect(lc.shareMemory).not.toHaveBeenCalled();
  });

  it("reads the evidence of the memory it moved to, under that memory's own identity", async () => {
    const other = { ...LIVE, memory_id: "m-other", value: "black", agent: "cursor", user_id: "bob", session_id: "s9" };
    vi.mocked(api.getMemory).mockImplementation(async (_id, key) => (key === "coffee_pref" ? LIVE : other));
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("viewer")], identity });
    const { rerender } = render(
      <MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("oat milk, no sugar");
    await userEvent.click(screen.getByRole("button", { name: /Evidence/ }));
    await waitFor(() => expect(lc.memoryEvidence).toHaveBeenCalledWith(row, "coffee_pref"));
    rerender(<MemoryInspector identity={identity} memoryKey="tea_pref" onClose={() => {}} onChanged={() => {}} />);
    await screen.findByText("black");
    await waitFor(() => expect(lc.memoryEvidence).toHaveBeenCalledTimes(2));
    expect(lc.memoryEvidence).toHaveBeenLastCalledWith(
      { ...identity, agent: "cursor", user_id: "bob", session_id: "s9" },
      "tea_pref",
    );
  });

  it("reads the evidence and the links only when their sections open", async () => {
    await open("viewer");
    expect(lc.memoryEvidence).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: /Evidence/ }));
    expect(await screen.findByText("oat milk")).toBeInTheDocument();
    // Under the row's own identity: an extracted row carries its agent, user and session.
    expect(lc.memoryEvidence).toHaveBeenCalledWith(row, "coffee_pref");
    await userEvent.click(screen.getByRole("button", { name: /Links/ }));
    expect(await screen.findByRole("button", { name: "morning_routine" })).toBeInTheDocument();
    expect(screen.getByText("mentions from")).toBeInTheDocument();
  });

  /** Two versions of one memory: the current one and an older one that holds a card number. */
  const version = (version_text: string, value: string, written_at: string) => ({
    memory_id: "m1",
    version: Number(version_text),
    version_text,
    value,
    created_at: "2026-09-18T09:00:00Z",
    written_at,
    confidence: 0.8,
    pinned: false,
  });
  const CARD_WRITTEN = "2026-09-18T09:00:00Z";
  const CARD_VERSIONS = [
    version("1790000000000000002", "oat milk", "2026-09-19T09:00:00Z"),
    version("1790000000000000001", "card 4111 1111", CARD_WRITTEN),
  ];
  /** The older version as a sentence names it: its recorded time, in the runner's zone. */
  const CARD_PHRASE = versionPhrase(versionLabel({ written_at: CARD_WRITTEN }, false));
  const REDACT = "Redact this version";

  /** The redact confirmation of the older version, opened by an admin. */
  async function openRedact(): Promise<HTMLElement> {
    vi.mocked(api.memoryHistory).mockResolvedValue({ rows: CARD_VERSIONS } as never);
    await open("admin");
    await userEvent.click(screen.getByRole("button", { name: /History/ }));
    await userEvent.click(await screen.findByText(/card 4111/));
    await userEvent.click(await screen.findByRole("button", { name: REDACT }));
    return screen.findByRole("dialog", { name: REDACT });
  }
  async function confirmRedact(dialog: HTMLElement) {
    await userEvent.type(within(dialog).getByLabelText("Reason"), "card number");
    await userEvent.click(within(dialog).getByRole("button", { name: "Redact" }));
  }

  it("redacts a past version by its exact version and the reason, for an admin", async () => {
    const dialog = await openRedact();
    await confirmRedact(dialog);
    await waitFor(() =>
      expect(lc.redactMemoryVersion).toHaveBeenCalledWith("dev", "m1", "1790000000000000001", "card number"),
    );
    await waitFor(() => expect(screen.queryByRole("dialog", { name: REDACT })).toBeNull());
  });

  it("the confirmation says what is removed with the version", async () => {
    const dialog = await openRedact();
    expect(dialog).toHaveTextContent(
      `The value of ${CARD_PHRASE} of coffee_pref is scrubbed for good; the version and its audit row stay. ` +
        "Decision records and cached answers made from this version are removed with it.",
    );
    expect(await axeViolations(dialog)).toEqual([]);
    expect(lc.redactMemoryVersion).not.toHaveBeenCalled();
  });

  it("the redact toast names what went with the version", async () => {
    vi.mocked(lc.redactMemoryVersion).mockResolvedValueOnce({
      redacted: true,
      refused_head: false,
      records_deleted: 2,
      cache_rows_deleted: 0,
      precedent_rows_deleted: 1,
    });
    await confirmRedact(await openRedact());
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith(
        `Redacted ${CARD_PHRASE}. Also removed: 2 decision records, 1 precedent.`,
        "ok",
      ),
    );
  });

  it("the redact toast is one sentence when nothing else was removed", async () => {
    // An answer with no counts, as a server that counts none gives.
    await confirmRedact(await openRedact());
    await waitFor(() => expect(toast).toHaveBeenCalledWith(`Redacted ${CARD_PHRASE}.`, "ok"));
  });

  it("keeps the redact dialog open with the reason when the version is live", async () => {
    vi.mocked(lc.redactMemoryVersion).mockResolvedValueOnce({ redacted: false, refused_head: true });
    const dialog = await openRedact();
    await confirmRedact(dialog);
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent("live version");
    expect(alert).toHaveTextContent(/Nothing was redacted\.$/);
  });

  it("a version that is no longer recorded keeps the dialog open", async () => {
    // The same answer for a version that is gone and for a caller without admin on its
    // namespace: the sentence confirms neither.
    vi.mocked(lc.redactMemoryVersion).mockResolvedValueOnce({ redacted: false, refused_head: false });
    const dialog = await openRedact();
    await confirmRedact(dialog);
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(
      "This version is no longer recorded. Nothing was redacted.",
    );
    expect(within(dialog).getByLabelText("Reason")).toHaveValue("card number");
    expect(toast).not.toHaveBeenCalled();
  });

  it("records a writer's verdict on the memory", async () => {
    await open("writer");
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "This misled" }));
    // By id: the op resolves a key in the `-` session only, and this row has its own.
    await waitFor(() => expect(lc.recordMemoryOutcome).toHaveBeenCalledWith(identity, "m-live", "negative"));
  });

  it("reads the memory again when a bad outcome rejects it", async () => {
    vi.mocked(lc.recordMemoryOutcome).mockResolvedValueOnce({ recorded: true, quarantined: true });
    await open("writer");
    const reads = vi.mocked(api.getMemory).mock.calls.length;
    await userEvent.click(within(await menu()).getByRole("menuitem", { name: "This misled" }));
    await waitFor(() => expect(vi.mocked(api.getMemory).mock.calls.length).toBe(reads + 1));
    expect(vi.mocked(api.getMemory).mock.calls.at(-1)?.[2]).toEqual({ include_recall_breakdown: true });
  });
});

describe("MemoryInspector edit held by a required suite", () => {
  const SHA = "3c".repeat(32);
  // What `memory.set` answers for text a required suite holds no satisfied checks for.
  const held = () =>
    new ApiError({
      status: 409,
      code: "CHECKS_REQUIRED",
      message: `'coffee_pref' is held by required regression suite 'coffee-facts' (revision 2, failed).`,
      detail: {
        held: [
          {
            memory_key: "coffee_pref",
            suite: "coffee-facts",
            revision: 2,
            state: "failed",
            passed: 3,
            failed: 2,
            unavailable: 0,
            content_sha256: SHA,
          },
        ],
        held_total: 1,
      },
    });

  // Opens Edit, types `text` over the value and saves.
  async function saveEdit(text: string) {
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    const field = await screen.findByLabelText("Memory value");
    await userEvent.clear(field);
    await userEvent.type(field, text);
    await userEvent.click(screen.getByRole("button", { name: "Save new version" }));
    return field;
  }

  it("an edit a suite holds keeps the text and shows the suite, the state and the hash", async () => {
    vi.mocked(api.setMemory).mockRejectedValueOnce(held());
    await open("writer");
    const field = await saveEdit("oat milk, one sugar");
    const notice = await screen.findByRole("alert");
    expect(notice).toHaveTextContent("Held by a required regression suite");
    expect(notice).toHaveTextContent("coffee_pref");
    expect(notice).toHaveTextContent("Suite coffee-facts, revision 2");
    expect(notice).toHaveTextContent("2 failed");
    expect(notice).toHaveTextContent(SHA);
    expect(within(notice).getByRole("button", { name: "Copy hash" })).toBeInTheDocument();
    // A writer is told who acts, and is offered no page it cannot read.
    expect(notice).toHaveTextContent(
      "An administrator of the namespace records passing results for this hash. Then save again.",
    );
    expect(within(notice).queryByRole("link")).toBeNull();
    // The cases are an administrator's read: a writer gets no button for them.
    expect(screen.queryByRole("button", { name: /^Show the cases/ })).toBeNull();
    // The editor is still open on the typed text, with the notice between it and its buttons.
    expect(field).toHaveValue("oat milk, one sugar");
    const save = screen.getByRole("button", { name: "Save new version" });
    expect(field.compareDocumentPosition(notice) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    expect(notice.compareDocumentPosition(save) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // The notice stands in for the toast.
    expect(toastError).not.toHaveBeenCalled();
    expect(toast).not.toHaveBeenCalled();
    expect(notice.parentElement && (await axeViolations(notice.parentElement))).toEqual([]);
  });

  it("offers an administrator the suite's page", async () => {
    vi.mocked(api.setMemory).mockRejectedValueOnce(held());
    await open("admin");
    await saveEdit("oat milk, one sugar");
    const notice = await screen.findByRole("alert");
    expect(notice).toHaveTextContent("Record passing results for this hash from a runner");
    expect(within(notice).getByRole("link", { name: "Open suite coffee-facts" })).toBeInTheDocument();
    // The cases of the held text open under the notice, read for the key and the hash the
    // refusal named, and not before they are asked for.
    const cases = screen.getByRole("button", { name: "Show the cases of coffee-facts" });
    expect(notice).not.toContainElement(cases);
    expect(readSuiteResults).not.toHaveBeenCalled();
    await userEvent.click(cases);
    expect(await screen.findByText("No regression suite covers this key.")).toBeInTheDocument();
    const [scope, target, hash] = vi.mocked(readSuiteResults).mock.calls[0];
    expect(scope).toMatchObject({ org: "dev", namespace: "team" });
    expect([target, hash]).toEqual([{ memoryKey: "coffee_pref" }, SHA]);
    cleanup();

    // A memory read in another namespace than the page's: the Regression suites page would
    // open on the page's namespace, so the notice offers no link to it.
    vi.mocked(api.setMemory).mockRejectedValueOnce(held());
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("admin")] });
    useStore.setState({ identity: { ...identity, namespace: "elsewhere" } });
    render(<MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />);
    await screen.findByText("oat milk, no sugar");
    await saveEdit("oat milk, one sugar");
    expect(within(await screen.findByRole("alert")).queryByRole("link")).toBeNull();
    expect(screen.queryByRole("button", { name: /^Show the cases/ })).toBeNull();
  });

  it("the notice stays until the form closes", async () => {
    vi.mocked(api.setMemory).mockRejectedValueOnce(held());
    await open("writer");
    const field = await saveEdit("oat milk, one sugar");
    await screen.findByRole("alert");
    // Typing keeps it: the hash on screen is the one to hand over.
    await userEvent.type(field, " please");
    expect(screen.getByRole("alert")).toHaveTextContent(SHA);
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("alert")).toBeNull();
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await screen.findByRole("button", { name: "Save new version" });
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("a save that fails otherwise after a hold clears the notice and toasts", async () => {
    vi.mocked(api.setMemory).mockRejectedValueOnce(held()).mockRejectedValueOnce(new Error("network down"));
    await open("writer");
    const field = await saveEdit("oat milk, one sugar");
    await screen.findByRole("alert");
    await userEvent.click(screen.getByRole("button", { name: "Save new version" }));
    await waitFor(() =>
      expect(toastError).toHaveBeenCalledWith("Save failed", expect.objectContaining({ message: "network down" })),
    );
    expect(screen.queryByRole("alert")).toBeNull();
    expect(field).toHaveValue("oat milk, one sugar");
  });

  it("a held edit is dropped when the drawer moves to another key", async () => {
    vi.mocked(api.setMemory).mockRejectedValueOnce(held());
    const other = { ...LIVE, memory_id: "m-other", value: "black" };
    vi.mocked(api.getMemory).mockImplementation(async (_id, key) => (key === "morning_routine" ? other : LIVE));
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const drawer = (key: string) => (
      <MemoryInspector identity={identity} memoryKey={key} onClose={() => {}} onChanged={() => {}} />
    );
    const view = render(drawer("coffee_pref"));
    await screen.findByText("oat milk, no sugar");
    await saveEdit("oat milk, one sugar");
    await screen.findByRole("alert");
    view.rerender(drawer("morning_routine"));
    await screen.findByText("black");
    expect(screen.queryByRole("alert")).toBeNull();
    // The next key's editor opens with no notice of the key left.
    let refuse: (e: Error) => void = () => {};
    vi.mocked(api.setMemory).mockImplementationOnce(() => new Promise((_resolve, reject) => (refuse = reject)));
    await saveEdit("black, no sugar");
    expect(screen.queryByRole("alert")).toBeNull();
    // A hold that answers after its form closed has no form to stand beside: it is toasted.
    await userEvent.click(screen.getByRole("button", { name: "Cancel" }));
    await act(async () => refuse(held()));
    expect(toastError).toHaveBeenCalledWith("Save failed", expect.objectContaining({ code: "CHECKS_REQUIRED" }));
    await userEvent.click(screen.getByRole("button", { name: "Edit" }));
    await screen.findByRole("button", { name: "Save new version" });
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("a hold that answers after the drawer closed is toasted", async () => {
    let refuse: (e: Error) => void = () => {};
    vi.mocked(api.setMemory).mockImplementationOnce(() => new Promise((_resolve, reject) => (refuse = reject)));
    vi.mocked(api.getMemory).mockResolvedValue(LIVE);
    useStore.setState({ authed: true, whoami: person, myNamespaces: [grant("writer")], identity });
    const view = render(
      <MemoryInspector identity={identity} memoryKey="coffee_pref" onClose={() => {}} onChanged={() => {}} />,
    );
    await screen.findByText("oat milk, no sugar");
    await saveEdit("oat milk, one sugar");
    // Closed with the editor open: no drawer is left to draw a notice in.
    view.unmount();
    await act(async () => refuse(held()));
    expect(toastError).toHaveBeenCalledWith("Save failed", expect.objectContaining({ code: "CHECKS_REQUIRED" }));
  });
});
