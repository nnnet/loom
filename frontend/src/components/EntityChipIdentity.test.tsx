import { cleanup, render, screen, waitFor } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import * as E from "../lib/entityIdentity";
import { useStore } from "../lib/state";
import { EntityChipIdentity } from "./EntityChipIdentity";

vi.mock("../api/entity", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/entity")>()),
  entityHistory: vi.fn(),
}));
import { entityHistory } from "../api/entity";

const scope = { org: "acme", namespace: "team" };
const chip = () =>
  render(<EntityChipIdentity entity="memory-card.tsx" scope={scope} elsewhere={false} onLeave={(go) => go()} />);

describe("the entity chip's identity", () => {
  beforeEach(() => {
    useStore.setState({
      whoami: { authenticated: true, subject: "a@x", org: "acme", roles: ["writer"], namespaces: ["team"] },
      myNamespaces: [{ namespace: "team", role: "admin", status: "active" } as never],
      identity: { ...scope, agent: "loom-ui" },
    });
  });
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("names the alias an automatic join made, with Not the same and Open identity", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      decisions: [],
      entity: {
        name: "memory-card.tsx",
        display_name: "memorycard.tsx",
        members: [
          { name: "memorycard.tsx" },
          { name: "memory-card.tsx", source: "automatic", strategy_label: "spelling variant" },
        ],
      },
    });
    chip();
    expect(await screen.findByText("Same entity as memorycard.tsx (automatic, spelling variant)")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: E.notTheSameName("memorycard.tsx") })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: E.OPEN_IDENTITY })).toHaveAttribute(
      "href",
      "/graph?namespace=team&seed=memory-card.tsx&panel=identity",
    );
  });

  it("offers Revoke… for a name a person joined, saying who decided", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      decisions: [
        {
          decision_id: "d1",
          decision: "same",
          names: ["memory-card.tsx", "memorycard.tsx"],
          actor: "<erased>",
          decided_at: "",
        },
      ],
      entity: {
        name: "memory-card.tsx",
        display_name: "memorycard.tsx",
        members: [{ name: "memorycard.tsx" }, { name: "memory-card.tsx", source: "person", decision_id: "d1" }],
      },
    });
    chip();
    expect(await screen.findByText("Same entity as memorycard.tsx (decided by a removed account)")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /^Revoke: / })).toBeInTheDocument();
  });

  it("names no one when the decision that joined the alias is older than the decisions read", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      decisions: [],
      entity: {
        name: "memory-card.tsx",
        display_name: "memorycard.tsx",
        members: [{ name: "memorycard.tsx" }, { name: "memory-card.tsx", source: "person", decision_id: "d1" }],
      },
    });
    chip();
    expect(await screen.findByText("Same entity as memorycard.tsx (decided)")).toBeInTheDocument();
  });

  it("leaves the alias out when the read fails, and keeps Open identity", async () => {
    vi.mocked(entityHistory).mockRejectedValue(new Error("down"));
    chip();
    await waitFor(() => expect(entityHistory).toHaveBeenCalled());
    expect(screen.queryByText(/^Same entity as/)).toBeNull();
    expect(screen.getByRole("link", { name: E.OPEN_IDENTITY })).toBeInTheDocument();
  });
});
