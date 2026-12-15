/** A namespace admin can forget every memory one agent holds there; the agent's name is
 *  typed again first, and anyone else sees it unavailable, with the role it needs. */
import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useStore } from "../../lib/state";
import { Agents } from "./Agents";
import { toast } from "../../components/Toast";

const clearAgentMemories = vi.fn(async (_id: unknown, _agent: string, _signal?: AbortSignal) => ({
  rows_affected: { "loom.memory": 7, "loom.memory_embeddings": 7 },
  total: 14,
  locked_skipped: 1,
}));
vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listConnectedAgents: vi.fn(async () => ({
      rows: [
        {
          agent: "claude-code",
          ops: 3,
          namespaces_touched: 1,
          primary_namespace: "team",
          cost_usd: 0,
          last_seen: new Date().toISOString(),
        },
        { agent: "-", ops: 1, namespaces_touched: 1, primary_namespace: "team", cost_usd: 0, last_seen: "" },
      ],
    })),
    clearAgentMemories: (id: unknown, agent: string, signal?: AbortSignal) => clearAgentMemories(id, agent, signal),
    // The agent's keys, which the dialog counts what rests on.
    listMemories: vi.fn(async () => ({ entries: [{ memory_key: "a" }, { memory_key: "b" }], total: 2 })),
  };
});
// Each of those keys has 6 memories resting on it.
vi.mock("../../api/upstream", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/upstream")>()),
  countDependents: vi.fn(async () => 6),
}));

function signIn(role: "admin" | "writer") {
  useStore.setState({
    identity: { org: "acme", namespace: "team", agent: "loom-ui" },
    whoami: { authenticated: true, subject: "alice", org: "acme", roles: ["writer"] },
    myNamespaces: [{ namespace: "team", role, status: "active" } as never],
  });
}

beforeEach(() => clearAgentMemories.mockClear());
afterEach(() => {
  cleanup();
  useStore.setState({ identity: null, whoami: null, myNamespaces: null });
});

describe("Agents: forget an agent's memories", () => {
  it("shows a writer Forget unavailable in the row menu, with the role it needs", async () => {
    signIn("writer");
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    const item = await screen.findByRole("menuitem", { name: /Forget its memories in team/ });
    expect(item).toHaveAttribute("aria-disabled", "true");
    expect(item).toHaveAccessibleDescription("Needs admin on team. An admin of it can grant that.");
    await userEvent.click(item);
    expect(screen.queryByRole("dialog", { name: "Forget memories" })).toBeNull();
  });

  it("closes an open Forget when the role falls below admin, and forgets nothing", async () => {
    signIn("admin");
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    expect(await screen.findByRole("dialog", { name: "Forget memories" })).toBeInTheDocument();
    act(() => signIn("writer"));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Forget memories" })).toBeNull());
    expect(clearAgentMemories).not.toHaveBeenCalled();
  });

  it("clears the agent's memories once its name is typed", async () => {
    signIn("admin");
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    const dialog = await screen.findByRole("dialog", { name: "Forget memories" });
    const submit = within(dialog).getByRole("button", { name: "Forget memories" });
    expect(submit).toBeDisabled();
    await userEvent.type(within(dialog).getByLabelText("Type claude-code to confirm"), "claude-code");
    await userEvent.click(submit);
    await waitFor(() =>
      expect(clearAgentMemories).toHaveBeenCalledWith(
        expect.objectContaining({ org: "acme", namespace: "team" }),
        "claude-code",
        expect.any(AbortSignal),
      ),
    );
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Forget memories" })).toBeNull());
    expect(toast).toHaveBeenCalledWith("Forgot 7 memories of claude-code; 1 locked kept", "ok");
  });

  it("says how many memories rest on the rows it retires", async () => {
    signIn("admin");
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    const dialog = await screen.findByRole("dialog", { name: "Forget memories" });
    expect(await within(dialog).findByText("12 memories rest on rows this retires.")).toBeInTheDocument();
  });

  it("holds the dialog open while the clear runs", async () => {
    signIn("admin");
    let finish: (v: Awaited<ReturnType<typeof clearAgentMemories>>) => void = () => {};
    clearAgentMemories.mockImplementationOnce(() => new Promise((resolve) => (finish = resolve)));
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    const dialog = await screen.findByRole("dialog", { name: "Forget memories" });
    await userEvent.type(within(dialog).getByLabelText("Type claude-code to confirm"), "claude-code");
    await userEvent.click(within(dialog).getByRole("button", { name: "Forget memories" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    await userEvent.keyboard("{Escape}");
    expect(screen.getByRole("dialog", { name: "Forget memories" })).toBeInTheDocument();
    finish({ rows_affected: { "loom.memory": 1, "loom.memory_embeddings": 1 }, total: 2, locked_skipped: 0 });
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Forget memories" })).toBeNull());
  });

  it("keeps the dialog open with the reason when the clear is refused", async () => {
    signIn("admin");
    clearAgentMemories.mockRejectedValueOnce(new Error("not admin"));
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    const dialog = await screen.findByRole("dialog", { name: "Forget memories" });
    await userEvent.type(within(dialog).getByLabelText("Type claude-code to confirm"), "claude-code");
    await userEvent.click(within(dialog).getByRole("button", { name: "Forget memories" }));
    expect(await within(dialog).findByRole("alert")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Forget memories" })).toBeEnabled();
  });

  it("keeps the confirm off for a name typed wrong, and offers no forget for the `-` agent", async () => {
    signIn("admin");
    render(<Agents />);
    await userEvent.click(await screen.findByRole("button", { name: "Actions for claude-code" }));
    await userEvent.click(await screen.findByRole("menuitem", { name: /Forget its memories in team/ }));
    const dialog = await screen.findByRole("dialog", { name: "Forget memories" });
    await userEvent.type(within(dialog).getByLabelText("Type claude-code to confirm"), "claude-cod");
    expect(within(dialog).getByRole("button", { name: "Forget memories" })).toBeDisabled();
    expect(screen.queryByRole("button", { name: "Actions for -" })).toBeNull();
  });
});
