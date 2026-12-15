import { act, cleanup, render, screen, waitFor, within } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { DecisionView, HistoryInput } from "../api/entity";
import { ApiError } from "../lib/errors";
import * as E from "../lib/entityIdentity";
import { useStore } from "../lib/state";
import { EntityIdentityPanel } from "./EntityIdentityPanel";

const getTaxonomy = vi.hoisted(() => vi.fn());
vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  getTaxonomy: (...a: unknown[]) => getTaxonomy(...a),
}));
vi.mock("../api/entity", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/entity")>()),
  entityHistory: vi.fn(),
  entityDecide: vi.fn(),
  readIdentityPass: vi.fn(),
}));
const toast = vi.hoisted(() => vi.fn());
vi.mock("../components/Toast", () => ({ toast, toastError: vi.fn(), ToastViewport: () => null }));
import { entityDecide, entityHistory, readIdentityPass } from "../api/entity";
import { openDecision } from "../components/entityDecisions";

const scope = { org: "acme", namespace: "team" };
const AT = "2026-03-02 10:00:00";
const active: DecisionView = {
  decision_id: "d1",
  decision: "different",
  names: ["memorycard.tsx", "memory-card.tsx"],
  actor: "ana@x",
  decided_at: AT,
  reason: "two files",
};
const revoked: DecisionView = {
  ...active,
  decision_id: "d2",
  names: ["todo"],
  decision: "not_entity",
  revoked_by: "<erased>",
  revoked_at: AT,
};
const join = {
  mention: "payment.py",
  canonical: "payments.py",
  strategy: "edit",
  strategy_label: "spelling variant",
  confidence: 0.91,
  confidence_band: "medium" as const,
};
const separated = {
  decision_id: "s1",
  mention: "k8s",
  former_canonical: "kubernetes",
  gate_reason: "digit_runs",
  separated_at: AT,
  joinable: true,
};

let joinsAnswered = 0;
function answer(input: HistoryInput) {
  if (input.only === "decisions") return { decisions: [active, revoked] };
  if (input.only === "automatic_joins") return { decisions: [], automatic_joins: joinsAnswered++ ? [] : [join] };
  if (input.only === "upgrade_separated")
    return {
      decisions: [],
      upgrade_separated: [separated],
      upgrade_separated_counts: { digit_runs: 1, file_paths: 3 },
    };
  if (input.only === "matches")
    return {
      decisions: [],
      matches: [{ name: "src/payments.py", display_name: "src/payments.py", degree: 2, members: [], members_total: 1 }],
    };
  return {
    decisions: [],
    entity: {
      name: "todo",
      display_name: "todo",
      members: [{ name: "todo" }, { name: "to-do", source: "automatic" }],
      members_total: 2,
    },
  };
}

function signIn(role: "admin" | "viewer") {
  useStore.setState({
    whoami: { authenticated: true, subject: "a@x", org: "acme", roles: ["writer"], namespaces: ["team"] },
    myNamespaces: [{ namespace: "team", role, status: "active" } as never],
    identity: { ...scope, agent: "loom-ui" },
  });
}

const region = (name: string) => screen.findByRole("region", { name });

describe("Settings → Structure → Entity identity", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    joinsAnswered = 0;
    signIn("admin");
    getTaxonomy.mockResolvedValue({
      tags: [],
      entities: [{ value: "todo", count: 4 }],
      memory_types: [],
      communities: [],
    });
    vi.mocked(entityHistory).mockImplementation(async (_s, input) => answer(input) as never);
    vi.mocked(readIdentityPass).mockResolvedValue({ pass_state: "swept", swept_at: new Date().toISOString() });
    vi.mocked(entityDecide).mockImplementation(async (_s, input) =>
      input.dry_run === false
        ? {
            dry_run: false,
            applied: true,
            decision_id: "d9",
            decision: { ...active, decision_id: "d9", names: [input.entity ?? "", input.other ?? ""] },
          }
        : { dry_run: true, applied: false, decision: null },
    );
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ whoami: null, myNamespaces: null, identity: null });
  });

  it("lists the most-written names with their memory counts, and a ticked one's members join the batch", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const names = await region(E.NAMES);
    expect(await within(names).findByText("4 memories")).toBeInTheDocument();
    await userEvent.click(within(names).getByRole("checkbox", { name: "todo" }));
    // Ticking reads the members as opening does, and ticks them with the row.
    await waitFor(() => expect(entityHistory).toHaveBeenCalledWith(scope, expect.objectContaining({ entity: "todo" })));
    expect(await within(names).findByRole("checkbox", { name: "to-do" })).toBeChecked();
    await userEvent.click(within(names).getByRole("button", { name: E.NOT_AN_ENTITY }));
    const dialog = await screen.findByRole("dialog", { name: E.BATCH_TITLE.not_entity });
    expect(within(dialog).getByRole("checkbox", { name: "todo" })).toBeChecked();
    expect(within(dialog).getByRole("checkbox", { name: "to-do" })).toBeChecked();
    await waitFor(() =>
      expect(entityDecide).toHaveBeenCalledWith(scope, { decision: "not_entity", entity: "to-do", dry_run: true }),
    );
  });

  // Fails if the batch toast's Revoke all leaves the names it showed again marked hidden.
  it("shows the names of a batch again when its toast's Revoke all undoes it", async () => {
    // A not_entity on a name is decision `h:<name>`; its revoke names it back.
    vi.mocked(entityDecide).mockImplementation(async (_s, input) => {
      const name = input.entity ?? input.decision_id?.slice(2) ?? "";
      const decision = { ...revoked, decision_id: `h:${name}`, names: [name], revoked_at: null };
      return input.dry_run === false
        ? { dry_run: false, applied: true, decision_id: decision.decision_id, decision }
        : { dry_run: true, applied: false, decision: null };
    });
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const names = await region(E.NAMES);
    const confirm = async (title: string) => {
      const dialog = await screen.findByRole("dialog", { name: title });
      await userEvent.type(within(dialog).getByRole("textbox", { name: E.REASON }), "noise");
      await userEvent.click(within(dialog).getByRole("button", { name: E.CONFIRM }));
    };
    await userEvent.click(await within(names).findByRole("checkbox", { name: "todo" }));
    const member = await within(names).findByRole("checkbox", { name: "to-do" });
    await waitFor(() => expect(member).toBeChecked());
    await userEvent.click(within(names).getByRole("button", { name: E.NOT_AN_ENTITY }));
    await confirm(E.BATCH_TITLE.not_entity);
    await waitFor(() => expect(within(names).getByRole("checkbox", { name: "to-do" })).toBeDisabled());

    act(() => toast.mock.calls.at(-1)?.[2].action.run());
    await confirm(E.BATCH_TITLE.revoke);
    await waitFor(() => expect(within(names).getByRole("checkbox", { name: "to-do" })).toBeEnabled());
  });

  it("counts a most-written name's members past the 50 read, and the batch says how many it leaves out", async () => {
    vi.mocked(entityHistory).mockImplementation(async (_s, input) =>
      input.entity === "todo"
        ? ({
            decisions: [],
            entity: {
              name: "todo",
              display_name: "todo",
              members: [{ name: "todo" }, { name: "to-do", source: "automatic" }],
              members_total: 62,
            },
          } as never)
        : (answer(input) as never),
    );
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const names = await region(E.NAMES);
    await userEvent.click(await within(names).findByRole("checkbox", { name: "todo" }));
    expect(await within(names).findByText(E.andMore(62, 2))).toBeInTheDocument();
    await userEvent.click(within(names).getByRole("button", { name: E.NOT_AN_ENTITY }));
    const dialog = await screen.findByRole("dialog", { name: E.BATCH_TITLE.not_entity });
    expect(within(dialog).getByText(E.notListed(60))).toBeInTheDocument();
  });

  it("after Show more, a filter change reads the first page with no cursor and drops the late answer", async () => {
    const late: { resolve: (v: unknown) => void } = { resolve: () => undefined };
    const other = { ...join, mention: "payment.rs", canonical: "payments.rs" };
    const stale = { ...join, mention: "stale.py", canonical: "stales.py" };
    vi.mocked(entityHistory).mockImplementation(async (_s, input) => {
      if (input.only !== "automatic_joins") return answer(input) as never;
      if (input.cursor) return new Promise((r) => (late.resolve = r)) as never;
      return (
        input.exclude_decided
          ? { decisions: [], automatic_joins: [join], next_cursor: "c1" }
          : { decisions: [], automatic_joins: [other] }
      ) as never;
    });
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.AUTOMATIC_JOINS);
    await userEvent.click(await within(list).findByRole("button", { name: E.SHOW_MORE }));
    expect(entityHistory).toHaveBeenCalledWith(scope, expect.objectContaining({ cursor: "c1" }), expect.anything());
    await userEvent.click(within(list).getByRole("checkbox", { name: E.HIDE_DECIDED }));
    expect(await within(list).findByText(E.joinedTo(other))).toBeInTheDocument();
    expect(entityHistory).toHaveBeenLastCalledWith(
      scope,
      expect.objectContaining({ only: "automatic_joins", exclude_decided: false, cursor: undefined }),
      expect.anything(),
    );
    late.resolve({ decisions: [], automatic_joins: [stale] });
    await new Promise((r) => setTimeout(r, 20));
    expect(within(list).queryByText(E.joinedTo(stale))).toBeNull();
    expect(within(list).queryByText(E.joinedTo(join))).toBeNull();
  });

  it("says when none of the decisions read is of the kind chosen", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.DECISIONS);
    await within(list).findByText("memorycard.tsx and memory-card.tsx are not the same");
    await userEvent.click(within(list).getByLabelText(E.KIND_FILTER));
    const options = (await screen.findAllByRole("dialog")).at(-1) as HTMLElement;
    await userEvent.click(await within(options).findByText(E.KIND_LABEL.same));
    expect(await within(list).findByText(E.NONE_OF_KIND)).toBeInTheDocument();
  });

  it("finds a name from 2 characters, and counts its co-mentions", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const names = await region(E.NAMES);
    await userEvent.type(within(names).getByLabelText(E.FIND_NAME), "p");
    await new Promise((r) => setTimeout(r, E.PREFIX_WAIT_MS + 50));
    expect(entityHistory).not.toHaveBeenCalledWith(scope, expect.objectContaining({ only: "matches" }));
    await userEvent.type(within(names).getByLabelText(E.FIND_NAME), "ay");
    expect(await within(names).findByText("2 co-mentions")).toBeInTheDocument();
    expect(entityHistory).toHaveBeenCalledWith(scope, { prefix: "pay", only: "matches" }, expect.anything());
  });

  // Fails if a revoke the panel hosts for a surface that is gone leaves its lists as they were.
  it("reads its lists again after a toast's Revoke… whose surface is gone", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.DECISIONS);
    await within(list).findByText("memorycard.tsx and memory-card.tsx are not the same");
    const undone = { ...active, revoked_by: "ana@x", revoked_at: AT };
    vi.mocked(entityHistory).mockImplementation(
      async (_s, input) => (input.only === "decisions" ? { decisions: [undone, revoked] } : answer(input)) as never,
    );
    // Such a toast's Revoke… brings no surface to tell.
    act(() => openDecision({ scope, input: { decision: "revoke", decision_id: "d1" } }));
    const dialog = await screen.findByRole("dialog", { name: E.TITLE.revoke });
    await waitFor(() => expect(entityDecide).toHaveBeenCalled());
    await userEvent.type(within(dialog).getByRole("textbox", { name: E.REASON }), "wrong");
    await userEvent.click(within(dialog).getByRole("button", { name: E.CONFIRM }));
    expect(await within(list).findByText(E.revokedLine(undone))).toBeInTheDocument();
  });

  it("lists decisions, a revoked one with who revoked it and no Revoke…", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.DECISIONS);
    expect(await within(list).findByText("memorycard.tsx and memory-card.tsx are not the same")).toBeInTheDocument();
    expect(within(list).getByText(E.revokedLine(revoked))).toBeInTheDocument();
    expect(within(list).getAllByRole("button", { name: /^Revoke: / })).toHaveLength(1);
  });

  it("takes a decided join out of the list under Hide decided and reads the list again", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.AUTOMATIC_JOINS);
    await userEvent.click(await within(list).findByRole("button", { name: E.notTheSamePair(join) }));
    expect(entityHistory).toHaveBeenCalledWith(
      scope,
      expect.objectContaining({ only: "automatic_joins", exclude_decided: true }),
      expect.anything(),
    );
    const dialog = await screen.findByRole("dialog", { name: E.TITLE.different });
    await waitFor(() =>
      expect(entityDecide).toHaveBeenCalledWith(
        scope,
        expect.objectContaining({ decision: "different", dry_run: true }),
      ),
    );
    await userEvent.type(within(dialog).getByRole("textbox", { name: E.REASON }), "two modules");
    await userEvent.click(within(dialog).getByRole("button", { name: E.CONFIRM }));
    expect(await within(list).findByText(E.NO_JOINS)).toBeInTheDocument();
    expect(entityDecide).toHaveBeenCalledWith(scope, {
      decision: "different",
      entity: "payment.py",
      other: "payments.py",
      reason: "two modules",
      dry_run: false,
    });
    await waitFor(() => expect(joinsAnswered).toBe(2));
  });

  it("lists the upgrade's separations with the reasons' counts until 90 days after the pass", async () => {
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.SEPARATED);
    expect(await within(list).findByText("k8s and kubernetes")).toBeInTheDocument();
    expect(within(list).getByText(/^Listed until /)).toBeInTheDocument();
    expect(within(list).getByRole("button", { name: E.sameEntityAsName("k8s") })).toBeInTheDocument();
    expect(entityHistory).toHaveBeenCalledWith(
      scope,
      expect.objectContaining({ only: "upgrade_separated", exclude_restored: true }),
      expect.anything(),
    );
  });

  it("leaves the upgrade's list out where the pass never ran, and says when the pass could not be read", async () => {
    vi.mocked(readIdentityPass).mockResolvedValueOnce({ pass_state: "not_needed" });
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    await region(E.AUTOMATIC_JOINS);
    await waitFor(() => expect(readIdentityPass).toHaveBeenCalled());
    expect(screen.queryByRole("region", { name: E.SEPARATED })).toBeNull();
    cleanup();
    vi.mocked(readIdentityPass).mockResolvedValueOnce(null);
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    const list = await region(E.SEPARATED);
    expect(within(list).getByText(E.PASS_UNREAD)).toBeInTheDocument();
    expect(within(list).getByRole("button", { name: E.RETRY })).toBeInTheDocument();
  });

  it("offers a viewer every list with the decision controls unavailable", async () => {
    signIn("viewer");
    render(<EntityIdentityPanel readReason={null} decideReason="Needs admin on team." />);
    const list = await region(E.AUTOMATIC_JOINS);
    expect(await within(list).findByRole("button", { name: E.notTheSamePair(join) })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
  });

  it("waits for the rollout when a server does not know the op", async () => {
    vi.mocked(entityHistory).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP" }));
    render(<EntityIdentityPanel readReason={null} decideReason={null} />);
    expect(await screen.findByText(E.ROLLOUT)).toBeInTheDocument();
  });
});
