import { act, cleanup, fireEvent, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as api from "../../api";
import type { ErasureListRow, ErasureStatus, WhoAmI } from "../../api";
import { useStore } from "../../lib/state";
import { ErasuresPanel } from "./Erasures";

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return {
    ...actual,
    listErasures: vi.fn(async () => ({ rows: [] })),
    requestErasure: vi.fn(async () => ({
      erasure_id: "e2",
      status: "completed",
      steps: [],
      residue_count: 0,
      failure_reason: "",
    })),
    getErasureStatus: vi.fn(),
    listCollections: vi.fn(async () => ({ collections: [], next_cursor: null })),
    exportErasureScope: vi.fn(async () => exportOf()),
  };
});
vi.mock("../../components/ConfirmDialog", () => ({ confirmAction: vi.fn(async () => true) }));
vi.mock("../../components/Toast", () => ({ toast: vi.fn(), toastError: vi.fn(), ToastViewport: () => null }));
import { toast } from "../../components/Toast";
import { confirmAction } from "../../components/ConfirmDialog";
import { ApiError } from "../../lib/errors";
import { NO_NAMESPACE_PICKED } from "../../lib/namespaceRole";
import { invalidateSharedCollections } from "../../lib/collectionPlaces";

function exportOf(...cut: string[]) {
  const section = (name: string) => ({ rows: [], count: 0, truncated: cut.includes(name) });
  return {
    exported_at: "",
    counts: {},
    memory: section("memory"),
    knowledge: section("knowledge"),
    conversations: section("conversations"),
    conversation_threads: section("conversation_threads"),
    agent_events: section("agent_events"),
    audit_log: section("audit_log"),
  };
}

const ROW: ErasureListRow = {
  erasure_id: "e1",
  scope_type: "namespace",
  scope_value: "ns1",
  requester: "alice",
  status: "completed",
  requested_at: "2000-01-01 00:00:00",
  completed_at: "2000-01-01 00:00:05",
  failure_reason: "",
  steps_completed_count: 9,
  reversals_count: 0,
};

const USER_ROW: ErasureListRow = { ...ROW, scope_type: "user_id", scope_value: "dana" };
const UNREAD_HEADING = "Collections no one can read now, in this organization";

/** A user erasure's status with `left` over it: its sources-without-reader fields. */
function userStatus(left: Partial<ErasureStatus> = {}): ErasureStatus {
  return {
    found: true,
    erasure_id: "e1",
    scope_type: "user_id",
    scope_value: "dana",
    requester: "alice",
    status: "completed",
    current_step: 99,
    requested_at: "2000-01-01 00:00:00",
    completed_at: "2000-01-01 00:00:05",
    failure_reason: null,
    residue_count: 0,
    residue: {},
    verified_at: "2000-01-01 00:00:09",
    ...left,
  };
}

/** The details dialog of the one listed erasure, once its status is drawn. */
async function openDetails(row: ErasureListRow, status: ErasureStatus) {
  invalidateSharedCollections();
  vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [row] });
  vi.mocked(api.getErasureStatus).mockResolvedValueOnce(status);
  render(<ErasuresPanel />);
  fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of/ }));
  const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
  await within(dialog).findByText("Left behind");
  return dialog;
}

function signIn(roles: string[], grant: "admin" | "writer" = "writer") {
  const whoami: WhoAmI = { authenticated: true, subject: "alice", org: "dev", roles };
  useStore.setState({
    identity: { org: "dev", namespace: "ns1", agent: "loom-ui" },
    whoami,
    myNamespaces: [{ namespace: "ns1", role: grant, status: "active" } as never],
  });
}

beforeEach(() => signIn(["writer"]));
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.restoreAllMocks();
});

describe("ErasuresPanel", () => {
  it("shows a caller who is not admin Erase and Export unavailable, with what each needs", async () => {
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    const erase = screen.getByRole("button", { name: "Erase data" });
    expect(erase).toHaveAttribute("aria-disabled", "true");
    expect(erase).toHaveAccessibleDescription("Needs admin on ns1. An admin of it can grant that.");
    const exp = screen.getByRole("button", { name: "Export data" });
    expect(exp).toHaveAttribute("aria-disabled", "true");
    expect(exp).toHaveAccessibleDescription("Exporting data needs a token with an admin claim.");
    await userEvent.click(erase);
    await userEvent.click(exp);
    expect(screen.queryByRole("dialog")).toBeNull();
  });

  it("closes an open Erase when the role falls below admin, and erases nothing", async () => {
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    expect(await screen.findByRole("dialog", { name: "Erase data" })).toBeInTheDocument();
    act(() => signIn(["writer"], "writer"));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("erases the current namespace for its admin, after a confirmation, and reloads the list", async () => {
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    // A namespace admin is not an org admin: the namespace is the only scope.
    expect(within(dialog).queryByRole("radiogroup")).toBeNull();
    expect(within(dialog).queryByRole("checkbox")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "namespace", scope_value: "ns1" },
        "alice",
        expect.anything(),
      ),
    );
    await waitFor(() => expect(api.listErasures).toHaveBeenCalledTimes(2));
    expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull();
  });

  it("tells an admin by grant whose token claims less than writer what erasing needs", async () => {
    // erasure.request is authorized for the org at WRITER before the handler reads the grant.
    signIn(["viewer"], "admin");
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("says the access is still loading before whoami is read, on Erase and Export", async () => {
    useStore.setState({ whoami: null });
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    for (const name of ["Erase data", "Export data"])
      expect(screen.getByRole("button", { name })).toHaveAccessibleDescription("Your access is still loading.");
  });

  it("names both what a caller lacks when it is neither admin here nor holds a writer claim", async () => {
    signIn(["viewer"], "writer");
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs admin on ns1 and a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("tells a token scoped per namespace that erasing needs a writer claim, the server's own refusal", async () => {
    useStore.setState({
      whoami: { authenticated: true, subject: "alice", org: "dev", roles: [], namespaces: ["ns1"] },
      myNamespaces: [],
    });
    render(<ErasuresPanel />);
    expect(await screen.findByText("No erasures yet")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(
      "Erasing data needs a token with a writer claim or above.",
    );
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("offers an admin by grant the erase of the namespace, and its export unavailable", async () => {
    // Export is authorized for the org, where only a claim reaches; erase reads the grant.
    signIn(["writer"], "admin");
    render(<ErasuresPanel />);
    expect(await screen.findByRole("button", { name: "Erase data" })).not.toHaveAttribute("aria-disabled");
    expect(screen.getByRole("button", { name: "Export data" })).toHaveAccessibleDescription(
      "Exporting data needs a token with an admin claim.",
    );
  });

  it("lets an org admin erase one user, and refuses a user id that names no one", async () => {
    signIn(["org_admin"]);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user, across the org" }));
    const field = within(dialog).getByLabelText("User id");
    await userEvent.type(field, "-");
    expect(within(dialog).getByText("Name one user")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Erase" })).toBeDisabled();
    await userEvent.clear(field);
    await userEvent.type(field, "bob");
    // Every erasure deletes: no option asks for less.
    expect(within(dialog).queryByRole("checkbox")).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        expect.anything(),
      ),
    );
  });

  it("with no namespace picked tells only a token that may erase to pick one", async () => {
    for (const [roles, reason] of [
      [["viewer"], "Erasing data needs a token with a writer claim or above."],
      [["writer"], NO_NAMESPACE_PICKED],
    ] as const) {
      signIn([...roles]);
      useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } });
      render(<ErasuresPanel />);
      expect(await screen.findByRole("button", { name: "Erase data" })).toHaveAccessibleDescription(reason);
      cleanup();
    }
  });

  it("with no namespace picked says an org admin's erasure spans the org, and erases that user", async () => {
    signIn(["org_admin"]);
    useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    // One user is the only scope: no choice, but the scope is said.
    expect(within(dialog).queryByRole("radiogroup")).toBeNull();
    expect(within(dialog).getByText("One user, across the org")).toBeInTheDocument();
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    expect(confirmAction).toHaveBeenCalledWith(
      expect.objectContaining({
        title: "Erase everything for user bob across the org?",
        message: "Every row is deleted, in every table and external backend. Nothing can be restored.",
      }),
    );
    await waitFor(() =>
      expect(api.requestErasure).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        expect.anything(),
      ),
    );
  });

  it("shows an open Erase the one scope left when the namespace empties", async () => {
    signIn(["org_admin"]);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    expect(within(await screen.findByRole("dialog", { name: "Erase data" })).getByRole("radiogroup")).toBeVisible();
    // A Back to the address with no namespace picked.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await waitFor(() => expect(within(dialog).queryByRole("radiogroup")).toBeNull());
    expect(within(dialog).getByText("One user, across the org")).toBeInTheDocument();
    expect(within(dialog).getByLabelText("User id")).toBeInTheDocument();
    expect(within(dialog).queryByText("Namespace")).toBeNull();
  });

  it("shows a running erasure's own scope when the namespace empties, and names it in the refusal", async () => {
    signIn(["org_admin"]);
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // A Back to the address with no namespace picked, while the namespace's erasure runs:
    // the same dialog, still busy, still showing the scope it sent.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBe(dialog);
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled();
    expect(within(dialog).getByText("This namespace")).toBeInTheDocument();
    expect(within(dialog).getByText("ns1")).toBeInTheDocument();
    expect(within(dialog).queryByLabelText("User id")).toBeNull();
    act(() => refuse(new ApiError({ status: 409, message: "erasure refused", requestId: "r-2" })));
    // Idle, it shows the scope still offered, and the refusal says which scope it was for.
    const alert = await within(dialog).findByRole("alert");
    expect(alert).toHaveTextContent(/^Couldn't erase namespace ns1: .*erasure refused/);
    expect(within(dialog).getByText("One user, across the org")).toBeInTheDocument();
    expect(within(dialog).queryByText("ns1")).toBeNull();
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("keeps a namespace admin's running erasure open when the gate closes, and shows its refusal", async () => {
    signIn(["writer"], "admin");
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // A Back to no namespace leaves this token no scope: Erase's gate now has a reason.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    // (Behind the open dialog, so hidden to the accessibility tree.)
    expect(screen.getByRole("button", { name: "Erase data", hidden: true })).toHaveAttribute("aria-disabled", "true");
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBe(dialog);
    expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled();
    expect(within(dialog).getByText("ns1")).toBeInTheDocument();
    act(() => refuse(new ApiError({ status: 409, message: "erasure refused", requestId: "r-3" })));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't erase namespace ns1: /);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("keeps a refusal that lands below the gate in its dialog, with Erase disabled", async () => {
    signIn(["org_admin"]);
    let refuse: (e: unknown) => void = () => undefined;
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((_, reject) => (refuse = reject)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    // whoami drops org_admin while the request runs: no scope is left to erase.
    act(() => signIn(["writer"]));
    act(() => refuse(new ApiError({ status: 403, message: "not org admin", requestId: "r-4" })));
    expect(await within(dialog).findByRole("alert")).toHaveTextContent(/^Couldn't erase user bob across the org: /);
    const erase = within(dialog).getByRole("button", { name: "Erase" });
    expect(erase).toBeDisabled();
    await userEvent.click(erase);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("dismisses an open confirm when the gate closes its dialog, and erases nothing", async () => {
    signIn(["writer"], "admin");
    let asked: AbortSignal | undefined;
    vi.mocked(confirmAction).mockImplementationOnce(
      (opts) =>
        new Promise((resolve) => {
          asked = opts.signal;
          opts.signal?.addEventListener("abort", () => resolve(false));
        }),
    );
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(confirmAction).toHaveBeenCalledTimes(1));
    // A Back while the confirm is open: the gate closes the dialog, which dismisses it.
    act(() => useStore.setState({ identity: { org: "dev", namespace: "", agent: "loom-ui" } }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(asked?.aborted).toBe(true);
    await act(() => new Promise((r) => setTimeout(r, 0)));
    expect(api.requestErasure).not.toHaveBeenCalled();
  });

  it("holds a running erasure's scope and user, and starts no second one", async () => {
    signIn(["org_admin"]);
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise(() => undefined));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    for (const radio of within(dialog).getAllByRole("radio")) expect(radio).toBeDisabled();
    expect(within(dialog).getByLabelText("User id")).toBeDisabled();
    expect(within(dialog).getByLabelText("User id")).toHaveValue("bob");
    const erase = within(dialog).getByRole("button", { name: "Erase" });
    expect(erase).toBeDisabled();
    await userEvent.click(erase);
    expect(api.requestErasure).toHaveBeenCalledTimes(1);
  });

  it("exports the scope as a JSON file and says which sections were cut", async () => {
    signIn(["admin"]);
    const createUrl = vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:x");
    vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => {});
    vi.mocked(api.exportErasureScope).mockResolvedValueOnce(exportOf("memory", "conversation_threads"));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Export data" }));
    const dialog = await screen.findByRole("dialog", { name: "Export data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Download" }));
    await waitFor(() =>
      expect(api.exportErasureScope).toHaveBeenCalledWith(
        "dev",
        { scope_type: "namespace", scope_value: "ns1" },
        "alice",
        10_000,
        expect.anything(),
      ),
    );
    expect(createUrl).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith("The export stopped at its limit in memory, conversation threads", "info");
  });

  it("exports one user's data for an org admin", async () => {
    signIn(["org_admin"]);
    vi.spyOn(URL, "createObjectURL").mockReturnValue("blob:x");
    vi.spyOn(URL, "revokeObjectURL").mockImplementation(() => {});
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Export data" }));
    const dialog = await screen.findByRole("dialog", { name: "Export data" });
    await userEvent.click(within(dialog).getByRole("radio", { name: "One user, across the org" }));
    await userEvent.type(within(dialog).getByLabelText("User id"), "bob");
    await userEvent.click(within(dialog).getByRole("button", { name: "Download" }));
    await waitFor(() =>
      expect(api.exportErasureScope).toHaveBeenCalledWith(
        "dev",
        { scope_type: "user_id", scope_value: "bob" },
        "alice",
        10_000,
        expect.anything(),
      ),
    );
    expect(toast).not.toHaveBeenCalled();
  });

  it("holds the dialog open while the erasure runs", async () => {
    signIn(["writer"], "admin");
    let finish: (v: Awaited<ReturnType<typeof api.requestErasure>>) => void = () => {};
    vi.mocked(api.requestErasure).mockImplementationOnce(() => new Promise((resolve) => (finish = resolve)));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(within(dialog).getByRole("button", { name: "Cancel" })).toBeDisabled());
    await userEvent.keyboard("{Escape}");
    expect(screen.getByRole("dialog", { name: "Erase data" })).toBeInTheDocument();
    finish({ erasure_id: "e2", status: "completed", steps: [], residue_count: 0, failure_reason: "" });
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
  });

  it.each([
    ["a network failure", new TypeError("Failed to fetch")],
    ["a Loom 5xx", new ApiError({ status: 500, code: "INTERNAL", message: "boom" })],
  ])("closes the erase dialog after %s, the saga perhaps registered", async (_name, err) => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockRejectedValueOnce(err);
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "The erasure may still be running; it shows below as in progress until it ends",
      "info",
    );
  });

  it.each([
    ["completed", "", "Erasure completed", "ok"],
    ["failed", "memory.tombstone: TIMEOUT", "Erasure failed: memory.tombstone: TIMEOUT", "error"],
    // The request's run stepped aside for another run of the saga that is still working.
    ["in_progress", "", "The erasure may still be running; it shows below as in progress until it ends", "info"],
  ] as const)("toasts an erasure answered %s", async (status, reason, text, kind) => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockResolvedValueOnce({
      erasure_id: "e2",
      status,
      steps: [],
      residue_count: 0,
      failure_reason: reason,
    });
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    const dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(text, kind);
  });

  it("keeps a refused erase in its dialog, and closes on no answer, the saga perhaps still running", async () => {
    signIn(["writer"], "admin");
    vi.mocked(api.requestErasure).mockRejectedValueOnce(new ApiError({ status: 403, message: "not admin" }));
    render(<ErasuresPanel />);
    await userEvent.click(await screen.findByRole("button", { name: "Erase data" }));
    let dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    expect(await within(dialog).findByRole("alert")).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: "Erase" })).toBeEnabled();
    await userEvent.click(within(dialog).getByRole("button", { name: "Cancel" }));

    vi.mocked(api.requestErasure).mockRejectedValueOnce(new ApiError({ status: 504, message: "Gateway Timeout" }));
    await userEvent.click(screen.getByRole("button", { name: "Erase data" }));
    dialog = await screen.findByRole("dialog", { name: "Erase data" });
    await userEvent.click(within(dialog).getByRole("button", { name: "Erase" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: "Erase data" })).toBeNull());
    expect(toast).toHaveBeenCalledWith(
      "The erasure may still be running; it shows below as in progress until it ends",
      "info",
    );
  });

  it("says a running saga was not checked yet", async () => {
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      found: true,
      erasure_id: "e1",
      scope_type: "namespace",
      scope_value: "ns1",
      requester: "alice",
      status: "in_progress",
      current_step: 2,
      requested_at: "2000-01-01 00:00:00",
      completed_at: null,
      failure_reason: null,
      residue_count: 0,
      residue: {},
      verified_at: null,
    });
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace=ns1 requested/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("Not checked yet")).toBeInTheDocument();
  });

  it("shows a saga's status and what it left behind", async () => {
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
      found: true,
      erasure_id: "e1",
      scope_type: "namespace",
      scope_value: "ns1",
      requester: "alice",
      status: "failed",
      current_step: 3,
      requested_at: "2000-01-01 00:00:00",
      completed_at: null,
      failure_reason: "residue in loom.memory",
      residue_count: 2,
      residue: { "loom.memory": 2, "loom.chunks": 0 },
      verified_at: "2000-01-01 00:00:09",
    });
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace=ns1/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("residue in loom.memory")).toBeInTheDocument();
    expect(within(dialog).getByText("loom.memory: 2")).toBeInTheDocument();
    expect(within(dialog).queryByText(/loom.chunks/)).toBeNull();
    expect(api.getErasureStatus).toHaveBeenCalledWith("e1", expect.anything());
  });

  it.each(["failed", "completed"] as const)(
    "shows unavailable counts for a terminal %s receipt without evidence",
    async (status) => {
      vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [ROW] });
      vi.mocked(api.getErasureStatus).mockResolvedValueOnce({
        found: true,
        erasure_id: "e1",
        scope_type: "namespace",
        scope_value: "ns1",
        requester: "alice",
        status,
        current_step: 3,
        requested_at: "2000-01-01 00:00:00",
        completed_at: "2000-01-01 00:00:09",
        failure_reason: status === "failed" ? "ERASURE_FAILED" : null,
        residue_count: 0,
        residue: {},
        verified_at: null,
      });
      render(<ErasuresPanel />);
      fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of namespace=ns1/ }));
      const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
      expect(await within(dialog).findByText("Counts unavailable")).toBeInTheDocument();
      expect(within(dialog).queryByText("Nothing")).toBeNull();
      expect(within(dialog).queryByText("Verified")).toBeNull();
      expect(within(dialog).queryByText("Not checked yet")).toBeNull();
    },
  );

  it("names each source under the present-state heading", async () => {
    const dialog = await openDetails(
      USER_ROW,
      userStatus({
        sources_without_reader: [
          { namespace: "col-plans", name: "design-decks", kind: "gdrive" },
          { namespace: "col-plans", name: "tickets", kind: "mcp" },
        ],
        sources_without_reader_truncated: true,
      }),
    );
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    const lines = within(section)
      .getAllByRole("listitem")
      .map((li) => li.textContent);
    expect(lines).toEqual(["col-plans: design-decks (Google Drive)", "col-plans: tickets (worker source)"]);
    expect(within(section).getByText("More sources than are listed here.")).toBeInTheDocument();
    expect(
      within(section).getByText(
        "Nothing was retired: each source keeps syncing. Erase the collection, or ask a platform administrator to grant a reader.",
      ),
    ).toBeInTheDocument();
  });

  it("links a collection only for a viewer who reaches it", async () => {
    vi.mocked(api.listCollections).mockResolvedValueOnce({
      collections: [{ namespace: "col-plans", parent: "", personal: false, role: "viewer", title: "Plans" }],
      next_cursor: null,
    });
    const navigate = vi.fn();
    const real = useStore.getState().navigate;
    useStore.setState({ navigate });
    try {
      const dialog = await openDetails(
        USER_ROW,
        userStatus({
          sources_without_reader: [
            { namespace: "col-plans", name: "design-decks", kind: "gdrive" },
            { namespace: "col-hidden", name: "wiki", kind: "notion" },
          ],
        }),
      );
      const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
      await userEvent.click(await within(section).findByRole("button", { name: "Plans" }));
      expect(navigate).toHaveBeenCalledWith("knowledge", { query: { collection: "col-plans" } });
      // The other is a name the viewer cannot open: text, never a link.
      expect(within(section).getByText(/col-hidden/)).toBeInTheDocument();
      expect(within(section).getAllByRole("button")).toHaveLength(1);
      expect(within(section).queryByText("More sources than are listed here.")).toBeNull();
    } finally {
      useStore.setState({ navigate: real });
    }
  });

  it("says the list could not be read", async () => {
    const dialog = await openDetails(USER_ROW, userStatus({ sources_without_reader: null }));
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    expect(within(section).getByText("Could not be read. Open the details again in a moment.")).toBeInTheDocument();
    expect(within(section).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it("says the rest were not examined when no examined source is without a reader", async () => {
    // More sources than one read examines: an empty list is not "none" for the whole org.
    const dialog = await openDetails(
      USER_ROW,
      userStatus({ sources_without_reader: [], sources_without_reader_truncated: true }),
    );
    const section = within(dialog).getByRole("region", { name: UNREAD_HEADING });
    expect(
      within(section).getByText("None of the first 1,000 sources is in such a collection. The rest were not examined."),
    ).toBeInTheDocument();
    expect(within(section).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it.each([
    ["an empty list", USER_ROW, userStatus({ sources_without_reader: [], sources_without_reader_truncated: false })],
    ["an older server", USER_ROW, userStatus()],
    [
      "another scope",
      ROW,
      userStatus({
        scope_type: "namespace",
        scope_value: "ns1",
        sources_without_reader: [{ namespace: "col-plans", name: "design-decks", kind: "gdrive" }],
      }),
    ],
  ])("shows no section for %s", async (_case, row, status) => {
    const dialog = await openDetails(row, status);
    expect(within(dialog).queryByText(UNREAD_HEADING)).toBeNull();
    expect(within(dialog).queryByText(/Nothing was retired/)).toBeNull();
    expect(api.listCollections).not.toHaveBeenCalled();
  });

  it("badges an erasure a legal hold keeps documents of, and links the hold from what it left", async () => {
    const waiting = [{ hold_id: "H-7", namespace: "ns1", documents: 1, turns: 0 }];
    const navigate = vi.fn();
    useStore.setState({ navigate } as never);
    const dialog = await openDetails(
      { ...ROW, held_skipped: 1, waiting_on_holds: waiting },
      userStatus({ scope_type: "namespace", scope_value: "ns1", held_skipped: 1, waiting_on_holds: waiting }),
    );
    expect(screen.getAllByText("1 on legal hold").length).toBeGreaterThanOrEqual(2);
    expect(within(dialog).getByText(/Nothing outside legal holds/)).toBeInTheDocument();
    expect(within(dialog).getByText(/1 document waits on/)).toBeInTheDocument();
    fireEvent.click(within(dialog).getByRole("button", { name: "Open legal hold H-7 in ns1" }));
    expect(navigate).toHaveBeenCalledWith("admin:legal_holds", { query: { hold: "H-7", hold_ns: "ns1" } });
  });

  it("says what it counts when the scope reaches namespaces whose holds the caller can't read", async () => {
    invalidateSharedCollections();
    vi.mocked(api.listErasures).mockResolvedValueOnce({ rows: [USER_ROW] });
    vi.mocked(api.getErasureStatus).mockResolvedValueOnce(userStatus({ holds_partial: true }));
    render(<ErasuresPanel />);
    fireEvent.click(await screen.findByRole("button", { name: /Details of the erasure of/ }));
    const dialog = await screen.findByRole("dialog", { name: "Erasure details" });
    expect(await within(dialog).findByText("Left behind, in namespaces you can read")).toBeInTheDocument();
    expect(within(dialog).getByText("Nothing")).toBeInTheDocument();
    expect(screen.queryByText(/on legal hold/)).toBeNull();
  });
});
