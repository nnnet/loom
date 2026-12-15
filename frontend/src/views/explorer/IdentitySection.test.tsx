import { cleanup, render, screen, waitFor, within } from "../../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { HistoryAnswer } from "../../api/entity";
import { ApiError } from "../../lib/errors";
import * as E from "../../lib/entityIdentity";
import { useStore } from "../../lib/state";
import { DecisionHost } from "../../components/entityDecisions";
import { IdentitySection } from "./IdentitySection";

vi.mock("../../api/entity", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/entity")>()),
  entityHistory: vi.fn(),
  entityDecide: vi.fn(),
}));
const toast = vi.hoisted(() => vi.fn());
vi.mock("../../components/Toast", () => ({ toast, toastError: vi.fn(), ToastViewport: () => null }));
import { entityDecide, entityHistory } from "../../api/entity";

const scope = { org: "acme", namespace: "team" };
const AT = "2026-03-02 10:00:00";
const read: HistoryAnswer = {
  entity: {
    name: "memorycard.tsx",
    display_name: "memorycard.tsx",
    known: true,
    members: [
      { name: "memorycard.tsx" },
      {
        name: "memory-card.tsx",
        source: "automatic",
        strategy_label: "spelling variant",
        confidence_band: "high",
        confidence: 0.98,
      },
      { name: "MemoryCard.tsx", source: "person", decision_id: "same1" },
    ],
    members_total: 3,
  },
  decisions: [
    {
      decision_id: "same1",
      decision: "same",
      names: ["MemoryCard.tsx", "memorycard.tsx"],
      actor: "ana@x",
      decided_at: AT,
      reason: "one file",
    },
  ],
  upgrade_separated: [
    {
      decision_id: "s1",
      mention: "memorycard.tsx",
      former_canonical: "memorycard2.tsx",
      gate_reason: "digit_runs",
      separated_at: new Date().toISOString(),
      joinable: false,
    },
  ],
};

function signIn(role: "admin" | "viewer") {
  useStore.setState({
    whoami: { authenticated: true, subject: "a@x", org: "acme", roles: ["writer"], namespaces: ["team"] },
    myNamespaces: [{ namespace: "team", role, status: "active" } as never],
    identity: { ...scope, agent: "loom-ui" },
  });
}

const show = (onDecided = vi.fn()) =>
  render(
    <>
      <IdentitySection scope={scope} entity="memorycard.tsx" asOf="" version={0} onDecided={onDecided} />
      <DecisionHost />
    </>,
  );

describe("the Graph Inspector's Identity section", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    signIn("admin");
    vi.mocked(entityHistory).mockResolvedValue(read);
  });
  afterEach(() => {
    cleanup();
    useStore.setState({ whoami: null, myNamespaces: null, identity: null });
  });

  it("lists each other name with how it joined, and the decisions that name the node", async () => {
    show();
    const names = await screen.findByRole("list", { name: E.OTHER_NAMES });
    expect(within(names).getByText(E.AUTOMATIC)).toBeInTheDocument();
    expect(within(names).getByText("spelling variant · high confidence")).toBeInTheDocument();
    expect(within(names).getByText(E.DECIDED)).toBeInTheDocument();
    // An automatic alias offers Not the same; one a person joined offers Revoke… in its place.
    expect(within(names).getByRole("button", { name: E.notTheSameName("memory-card.tsx") })).toBeInTheDocument();
    expect(within(names).getByRole("button", { name: /^Revoke: / })).toBeInTheDocument();
    expect(
      screen.getByText("Separated from memorycard2.tsx by the upgrade (different digit runs)"),
    ).toBeInTheDocument();
    expect(screen.getByText(E.NOT_JOINABLE)).toBeInTheDocument();
    const decisions = screen.getByRole("region", { name: E.DECISIONS_ON_NAME });
    expect(within(decisions).getByText("Same entity as MemoryCard.tsx")).toBeInTheDocument();
  });

  it("runs Not the same through a dry run, a reason and Confirm, then tells the Graph", async () => {
    vi.mocked(entityDecide).mockImplementation(async (_s, input) =>
      input.dry_run === false
        ? { dry_run: false, applied: true, decision_id: "d9" }
        : {
            dry_run: true,
            applied: false,
            warnings: ["identifier_mismatch"],
            facts_no_longer_current: [
              { subject: "memorycard.tsx", relation: "owned_by", losing_value: "web", winning_value: "ui" },
            ],
          },
    );
    const onDecided = vi.fn();
    show(onDecided);
    await userEvent.click(await screen.findByRole("button", { name: E.notTheSameName("memory-card.tsx") }));
    const dialog = await screen.findByRole("dialog", { name: E.TITLE.different });
    expect(
      await within(dialog).findByText(
        E.stopsCurrent({ losing_value: "web", relation: "owned_by", winning_value: "ui" }),
      ),
    ).toBeInTheDocument();
    const confirm = within(dialog).getByRole("button", { name: E.CONFIRM });
    await userEvent.type(within(dialog).getByRole("textbox", { name: E.REASON }), "two files");
    // The identifier warning holds Confirm until it is acknowledged; the commit sends it.
    expect(confirm).toBeDisabled();
    await userEvent.click(within(dialog).getByRole("checkbox", { name: E.ONE_THING }));
    await userEvent.click(confirm);
    await waitFor(() => expect(onDecided).toHaveBeenCalled());
    expect(entityDecide).toHaveBeenLastCalledWith(scope, {
      decision: "different",
      entity: "memory-card.tsx",
      other: "memorycard.tsx",
      allow_identifier_mismatch: true,
      reason: "two files",
      dry_run: false,
    });
    expect(toast).toHaveBeenCalledWith("Recorded: memory-card.tsx is not the same as memorycard.tsx.", "ok", {
      action: expect.objectContaining({ label: E.REVOKE }),
    });
  });

  it("marks every name of the node not an entity but one a decision already hides", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      ...read,
      entity: {
        ...read.entity!,
        members: [
          ...(read.entity?.members ?? []),
          { name: "memcard.tsx", hidden: { decision_id: "h1", by: "ana@x", at: AT } },
        ],
        members_total: 4,
      },
    });
    vi.mocked(entityDecide).mockResolvedValue({ dry_run: true, applied: false });
    show();
    await userEvent.click(await screen.findByRole("button", { name: E.notAnEntityName("memorycard.tsx") }));
    const dialog = await screen.findByRole("dialog", { name: E.BATCH_TITLE.not_entity });
    expect(
      within(dialog)
        .getAllByRole("checkbox")
        .map((c) => c.getAttribute("aria-label")),
    ).toEqual(["memorycard.tsx", "memory-card.tsx", "MemoryCard.tsx"]);
    // A hidden name is listed, not unlisted: nothing reads as left out.
    expect(within(dialog).queryByText(/more members are not listed/)).toBeNull();
  });

  // Fails if a node whose every name is hidden opens a batch that lists no name.
  it("opens the node's own dialog when every listed name is hidden already", async () => {
    const held = { decision_id: "h1", by: "ana@x", at: AT };
    vi.mocked(entityHistory).mockResolvedValue({
      ...read,
      entity: { ...read.entity!, hidden: held, members: [{ name: "memorycard.tsx", hidden: held }], members_total: 1 },
    });
    vi.mocked(entityDecide).mockResolvedValue({ dry_run: true, applied: false });
    show();
    await userEvent.click(await screen.findByRole("button", { name: E.notAnEntityName("memorycard.tsx") }));
    await screen.findByRole("dialog", { name: E.TITLE.not_entity });
    expect(entityDecide).toHaveBeenCalledWith(scope, expect.objectContaining({ entity: "memorycard.tsx" }));
  });

  it("focuses the row of the decision just made once, then leaves the focus to the reader", async () => {
    const onFocused = vi.fn();
    render(
      <IdentitySection
        scope={scope}
        entity="memorycard.tsx"
        asOf=""
        version={0}
        focusDecision="same1"
        onFocused={onFocused}
        onDecided={vi.fn()}
      />,
    );
    const decisions = await screen.findByRole("region", { name: E.DECISIONS_ON_NAME });
    const row = within(decisions).getByRole("button", { name: E.revokeName(read.decisions[0]) });
    await waitFor(() => expect(row).toHaveFocus());
    expect(onFocused).toHaveBeenCalledTimes(1);
  });

  it("says who holds a refused decision and offers its Revoke…", async () => {
    vi.mocked(entityDecide).mockRejectedValue(
      new ApiError({
        status: 409,
        code: "PRECONDITION_FAILED",
        detail: {
          reason: "conflicting_decision",
          blocking_decisions: [
            {
              decision_id: "b1",
              decision: "same",
              names: ["memory-card.tsx", "memorycard.tsx"],
              actor: "ana@x",
              decided_at: AT,
              reason: "one",
            },
          ],
        },
      }),
    );
    show();
    await userEvent.click(await screen.findByRole("button", { name: E.notTheSameName("memory-card.tsx") }));
    const dialog = await screen.findByRole("dialog", { name: E.TITLE.different });
    expect(
      await within(dialog).findByText(/recorded these as the same entity on .*: 'one'\. Revoke that first\./),
    ).toBeInTheDocument();
    expect(within(dialog).getByRole("button", { name: E.REVOKE })).toBeInTheDocument();
  });

  it("is read-only to a viewer, with each control's reason", async () => {
    signIn("viewer");
    show();
    expect(await screen.findByRole("button", { name: E.notTheSameName("memory-card.tsx") })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    expect(screen.getByRole("button", { name: E.sameEntityAsName("memorycard.tsx") })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
  });

  it("keeps the controls off while the identity is unread, and waits for the rollout on UNKNOWN_OP", async () => {
    vi.mocked(entityHistory).mockResolvedValueOnce({
      ...read,
      entity: { ...read.entity!, known: null, members: null },
      degraded: ["entity.history: identity_unavailable (timeout)"],
    });
    show();
    // The line, and the reason of each control it keeps off.
    expect((await screen.findAllByText(E.UNREAD)).length).toBeGreaterThan(1);
    expect(screen.getByRole("button", { name: E.notAnEntityName("memorycard.tsx") })).toHaveAttribute(
      "aria-disabled",
      "true",
    );
    cleanup();
    vi.mocked(entityHistory).mockRejectedValueOnce(new ApiError({ status: 404, code: "UNKNOWN_OP" }));
    show();
    expect(await screen.findByText(E.ROLLOUT)).toBeInTheDocument();
  });
});
