import { afterEach, describe, expect, it, vi } from "vitest";

// The dashboard renders only the code results, so its code reads ask for no lessons.
const post = vi.hoisted(() => vi.fn());
vi.mock("../api", async (importOriginal) => ({ ...(await importOriginal<typeof import("../api")>()), post }));
import { codeCallees, codeCallers, codeDiagram, codeSearch, codeSymbol, heldNamespaceNote } from "./code";

const id = { org: "acme", namespace: "code-repo" };

afterEach(() => vi.clearAllMocks());

describe("code client", () => {
  it("asks search, callers and callees for no lessons", async () => {
    post.mockResolvedValue({});
    await codeSearch(id, "q");
    await codeCallers(id, "f");
    await codeCallees(id, "f");
    expect(post.mock.calls.map(([op, body]) => [op, body.include_lessons])).toEqual([
      ["/v1/code.search", false],
      ["/v1/code.callers", false],
      ["/v1/code.callees", false],
    ]);
  });

  it("asks code.symbol for no lead block, which the dashboard does not show", async () => {
    post.mockResolvedValue({});
    await codeSymbol(id, "f");
    expect(post.mock.calls.map(([op, body]) => [op, body.lead])).toEqual([["/v1/code.symbol", false]]);
  });

  it("asks code.diagram for the subject alone, leaving the caps to the server", async () => {
    post.mockResolvedValue({});
    await codeDiagram(id, { kind: "calls", symbol_id: "s" });
    await codeDiagram(id, { kind: "calls", name: "f" });
    await codeDiagram(id, { kind: "change", pr_number: 12 });
    expect(post.mock.calls.map(([op, body]) => [op, body])).toEqual([
      ["/v1/code.diagram", { ...id, kind: "calls", symbol_id: "s" }],
      ["/v1/code.diagram", { ...id, kind: "calls", name: "f" }],
      ["/v1/code.diagram", { ...id, kind: "change", pr_number: 12 }],
    ]);
  });

  it("says how to finish a removal whose namespace a legal hold kept", () => {
    expect(heldNamespaceNote({})).toBe("");
    expect(heldNamespaceNote({ namespace_under_legal_hold: true })).toBe(
      " · its namespace stays because a legal hold was placed on it during the removal; release the hold, then delete the namespace",
    );
  });
});
