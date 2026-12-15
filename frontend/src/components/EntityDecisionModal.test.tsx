import { cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ClusterView, DecideAnswer, DecisionView } from "../api/entity";
import { ApiError } from "../lib/errors";
import * as E from "../lib/entityIdentity";
import { EntityDecisionModal } from "./EntityDecisionModal";

vi.mock("../api/entity", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/entity")>()),
  entityDecide: vi.fn(),
}));
const toast = vi.hoisted(() => vi.fn());
vi.mock("./Toast", () => ({ toast, toastError: vi.fn(), ToastViewport: () => null }));
vi.mock("./entityDecisions", async (importOriginal) => ({
  ...(await importOriginal<typeof import("./entityDecisions")>()),
  openDecision: vi.fn(),
}));
import { entityDecide } from "../api/entity";
import { openDecision, type BatchDecision } from "./entityDecisions";

const scope = { org: "acme", namespace: "team" };
const AT = "2026-03-02 10:00:00";
const hid = { decision_id: "h0", by: "ana@x", at: AT };
const cluster = (names: string[], hidden: string[] = []): ClusterView => ({
  display_name: names.find((n) => !hidden.includes(n)) ?? names[0],
  members: names.map((name) => ({ name, hidden: hidden.includes(name) ? hid : null })),
  members_total: names.length,
});
const inForce = (over: Partial<DecisionView> = {}): DecisionView => ({
  decision_id: "h0",
  decision: "not_entity",
  names: ["todo"],
  actor: "ana@x",
  decided_at: AT,
  reason: "noise",
  ...over,
});
const preview = (over: Partial<DecideAnswer> = {}): DecideAnswer => ({
  dry_run: true,
  applied: false,
  cluster_before: cluster(["todo", "to-do"]),
  cluster_after: cluster(["todo", "to-do"], ["todo"]),
  facts_by_name: { todo: { triples: 3, rows: 2 }, "to-do": { triples: 7, rows: 5 } },
  facts_no_longer_current: [],
  facts_no_longer_current_total: 0,
  ...over,
});

const dialog = (name: string) => screen.findByRole("dialog", { name });
// The host that shows the dialog is mounted.
const live = () => true;

describe("the entity decision dialog", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });
  afterEach(cleanup);

  it("names each count not finished in time, never prints it as 0, and Preview again runs the same dry run", async () => {
    vi.mocked(entityDecide).mockResolvedValue(
      preview({
        facts_by_name: null,
        facts_no_longer_current_total: null,
        type_conflict: null,
        preview_incomplete: ["facts_by_name", "facts_no_longer_current", "type_conflict"],
      }),
    );
    render(
      <EntityDecisionModal
        live={live}
        request={{ scope, input: { decision: "not_entity", entity: "todo" } }}
        onClose={vi.fn()}
      />,
    );
    const d = await dialog(E.TITLE.not_entity);
    expect(await within(d).findByText(E.notCounted("facts_by_name"))).toBeInTheDocument();
    expect(within(d).getByText(E.notCounted("facts_no_longer_current"))).toBeInTheDocument();
    expect(within(d).getByText(E.notCounted("type_conflict"))).toBeInTheDocument();
    expect(within(d).queryByText(/\b0 facts\b/)).toBeNull();
    // The dry run goes with no reason.
    expect(entityDecide).toHaveBeenCalledWith(scope, {
      decision: "not_entity",
      entity: "todo",
      reason: undefined,
      dry_run: true,
    });
    await userEvent.click(within(d).getByRole("button", { name: E.PREVIEW_AGAIN }));
    await waitFor(() => expect(entityDecide).toHaveBeenCalledTimes(2));
    expect(vi.mocked(entityDecide).mock.calls[1][1]).toEqual(vi.mocked(entityDecide).mock.calls[0][1]);
    // An unfinished count leaves Confirm on once a reason is typed.
    await userEvent.type(within(d).getByRole("textbox", { name: E.REASON }), "noise");
    await waitFor(() => expect(within(d).getByRole("button", { name: E.CONFIRM })).toBeEnabled());
  });

  it("offers no Confirm for a decision already in force or a revoke already made", async () => {
    vi.mocked(entityDecide).mockResolvedValueOnce(preview({ decision: inForce() }));
    render(
      <EntityDecisionModal
        live={live}
        request={{ scope, input: { decision: "not_entity", entity: "todo" } }}
        onClose={vi.fn()}
      />,
    );
    let d = await dialog(E.TITLE.not_entity);
    expect(await within(d).findByText(E.alreadyInForce(inForce()))).toBeInTheDocument();
    expect(within(d).queryByRole("button", { name: E.CONFIRM })).toBeNull();
    cleanup();

    const revoked = inForce({ revoked_at: AT, revoked_by: "<erased>" });
    vi.mocked(entityDecide).mockResolvedValueOnce({ dry_run: true, applied: false, decision: revoked });
    render(
      <EntityDecisionModal
        live={live}
        request={{ scope, input: { decision: "revoke", decision_id: "h0" } }}
        onClose={vi.fn()}
      />,
    );
    d = await dialog(E.TITLE.revoke);
    expect(await within(d).findByText(`Already revoked on ${E.day(AT)} by a removed account`)).toBeInTheDocument();
    expect(within(d).queryByRole("button", { name: E.CONFIRM })).toBeNull();
  });

  it("says each refusal by its kind", async () => {
    const cases: [ApiError, string, boolean][] = [
      [new ApiError({ status: 403, code: "AUTH_INSUFFICIENT" }), E.ONLY_ADMIN, false],
      [
        new ApiError({ status: 503, code: "BACKEND_UNAVAILABLE", detail: { reason: "identity_unavailable" } }),
        E.UNAVAILABLE_NOTHING_RECORDED,
        true,
      ],
      [
        new ApiError({ status: 409, code: "CONFLICT", detail: { reason: "cluster_too_large" } }),
        E.CLUSTER_TOO_LARGE,
        false,
      ],
      [
        new ApiError({ status: 422, code: "VALIDATION", detail: { reason: "identifiers_differ" } }),
        E.IDENTIFIERS_DIFFER,
        false,
      ],
    ];
    for (const [error, line, retry] of cases) {
      vi.mocked(entityDecide).mockRejectedValueOnce(error);
      render(
        <EntityDecisionModal
          live={live}
          request={{ scope, input: { decision: "same", entity: "k8s", other: "kubernetes" } }}
          onClose={vi.fn()}
        />,
      );
      const d = await dialog(E.TITLE.same);
      expect(await within(d).findByRole("alert")).toHaveTextContent(line);
      expect(!!within(d).queryByRole("button", { name: E.TRY_AGAIN })).toBe(retry);
      cleanup();
    }
  });

  it("says a commit that applied nothing, with no Revoke…, and tells no surface", async () => {
    vi.mocked(entityDecide).mockImplementation(async (_s, input) =>
      input.dry_run === false ? { dry_run: false, applied: false, decision_id: "h0", decision: inForce() } : preview(),
    );
    const onDone = vi.fn();
    const onClose = vi.fn();
    render(
      <EntityDecisionModal
        live={live}
        request={{ scope, input: { decision: "not_entity", entity: "todo" }, onDone }}
        onClose={onClose}
      />,
    );
    const d = await dialog(E.TITLE.not_entity);
    await userEvent.type(within(d).getByRole("textbox", { name: E.REASON }), "noise");
    await userEvent.click(await within(d).findByRole("button", { name: E.CONFIRM }));
    await waitFor(() => expect(onClose).toHaveBeenCalled());
    expect(toast).toHaveBeenCalledWith(E.alreadyInForce(inForce()), "ok");
    expect(onDone).not.toHaveBeenCalled();
  });

  it("in a batch, skips a name already hidden, counts what each name hides, and revokes only what it made", async () => {
    // `todo` is hidden already; `to-do` and `tbd` are not. `tbd` is hidden by someone else
    // between the dry run and the commit.
    vi.mocked(entityDecide).mockImplementation(async (_s, input) => {
      if (input.entity === "todo") return preview({ decision: inForce() });
      if (input.dry_run !== false)
        return input.entity === "to-do"
          ? preview({
              cluster_before: cluster(["todo", "to-do"], ["todo"]),
              cluster_after: cluster(["todo", "to-do"], ["todo", "to-do"]),
            })
          : preview({
              cluster_before: cluster(["tbd"]),
              cluster_after: cluster(["tbd"], ["tbd"]),
              facts_by_name: { tbd: { triples: 1, rows: 1 } },
            });
      return input.entity === "to-do"
        ? {
            dry_run: false,
            applied: true,
            decision_id: "d2",
            decision: inForce({ decision_id: "d2", names: ["to-do"] }),
          }
        : {
            dry_run: false,
            applied: false,
            decision_id: "h9",
            decision: inForce({ decision_id: "h9", names: ["tbd"] }),
          };
    });
    const onDone = vi.fn();
    render(
      <EntityDecisionModal
        live={live}
        request={{
          scope,
          batch: "not_entity",
          items: ["todo", "to-do", "tbd"].map((n) => ({ label: n, input: { decision: "not_entity", entity: n } })),
          onDone,
        }}
        onClose={vi.fn()}
      />,
    );
    const d = await dialog(E.BATCH_TITLE.not_entity);
    // Each line counts the name it hides, not the whole cluster.
    expect(await within(d).findByText(E.factCounts(7, 5))).toBeInTheDocument();
    expect(within(d).getByText(E.factCounts(1, 1))).toBeInTheDocument();
    expect(within(d).getByText(E.alreadyInForce(inForce()))).toBeInTheDocument();
    expect(within(d).getByRole("checkbox", { name: "todo" })).not.toBeChecked();
    await userEvent.type(within(d).getByRole("textbox", { name: E.REASON }), "noise");
    await userEvent.click(within(d).getByRole("button", { name: E.CONFIRM }));
    await waitFor(() => expect(onDone).toHaveBeenCalled());
    const commits = vi
      .mocked(entityDecide)
      .mock.calls.filter(([, i]) => i.dry_run === false)
      .map(([, i]) => i.entity);
    expect(commits).toEqual(["to-do", "tbd"]);
    const line = E.batchDone("not_entity", 1, 2);
    expect(onDone).toHaveBeenCalledWith(
      [expect.objectContaining({ input: { decision: "not_entity", entity: "to-do" } })],
      line,
    );
    expect(toast).toHaveBeenCalledWith(line, "ok", {
      action: expect.objectContaining({ label: E.revokeAll(1) }),
    });
    expect(await within(d).findByText(E.refusedLine("tbd", E.alreadyInForce(inForce())))).toBeInTheDocument();
  });

  // Fails if the batch toast's Revoke all undoes the batch without telling the surface that made
  // it, or tells it once its host is gone.
  it("tells the surface of a batch when its toast's Revoke all undoes it, while its host is mounted", async () => {
    vi.mocked(entityDecide).mockImplementation(async (_s, input) => {
      const decision = inForce({ decision_id: "d1" });
      const commit = input.dry_run === false;
      if (input.decision === "revoke") return { dry_run: !commit, applied: commit, decision };
      return commit ? { dry_run: false, applied: true, decision_id: "d1", decision } : preview();
    });
    const onDone = vi.fn();
    let mounted = true;
    const confirm = async (title: string) => {
      const d = await dialog(title);
      await userEvent.type(within(d).getByRole("textbox", { name: E.REASON }), "noise");
      await userEvent.click(within(d).getByRole("button", { name: E.CONFIRM }));
    };
    render(
      <EntityDecisionModal
        live={() => mounted}
        request={{
          scope,
          batch: "not_entity",
          items: [{ label: "todo", input: { decision: "not_entity", entity: "todo" } }],
          onDone,
        }}
        onClose={vi.fn()}
      />,
    );
    await confirm(E.BATCH_TITLE.not_entity);
    await waitFor(() => expect(onDone).toHaveBeenCalledTimes(1));
    cleanup();

    toast.mock.calls.at(-1)?.[2].action.run();
    const revoke = vi.mocked(openDecision).mock.calls[0][0] as BatchDecision;
    render(<EntityDecisionModal live={live} request={revoke} onClose={vi.fn()} />);
    await confirm(E.BATCH_TITLE.revoke);
    await waitFor(() => expect(onDone).toHaveBeenCalledTimes(2));
    expect(onDone).toHaveBeenLastCalledWith(
      [expect.objectContaining({ input: { decision: "revoke", decision_id: "d1" } })],
      E.batchDone("revoke", 1, 1),
    );

    // Once the host is gone, the host that opens the revoke hears it instead.
    mounted = false;
    toast.mock.calls[0][2].action.run();
    expect(vi.mocked(openDecision).mock.calls.at(-1)?.[0].onDone).toBeUndefined();
  });
});
