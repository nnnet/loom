import { describe, expect, it } from "vitest";
import type { AutomaticJoin, DecisionView, UpgradeSeparated } from "../api/entity";
import { ApiError } from "./errors";
import * as E from "./entityIdentity";
import { shortDay } from "./format";

const AT = "2026-03-02 10:00:00";
const day = shortDay(AT);
const decision = (over: Partial<DecisionView> = {}): DecisionView => ({
  decision_id: "d1",
  decision: "different",
  names: ["memorycard.tsx", "memory-card.tsx"],
  actor: "ana@x",
  decided_at: AT,
  reason: "two files",
  ...over,
});

describe("entity identity words", () => {
  it("says each gate reason in words, digit runs first, and an unknown one as sent", () => {
    expect(E.GATE_ORDER[0]).toBe("digit_runs");
    expect(E.GATE_ORDER.map(E.gateReason)).toEqual([
      "different digit runs",
      "two file paths",
      "two web addresses",
      "two error names",
      "two different identifiers",
    ]);
    expect(E.gateReason("some_new_reason")).toBe("some new reason");
    expect(E.reasonOption("file_paths", 1200)).toBe(`two file paths (${(1200).toLocaleString()})`);
    expect(E.reasonOption("urls", undefined)).toBe("two web addresses (0)");
  });

  it("counts a graph degree as co-mentions and a taxonomy row as memories, never rows", () => {
    expect(E.coMentions(1)).toBe("1 co-mention");
    expect(E.coMentions(3)).toBe("3 co-mentions");
    expect(E.CO_MENTIONS_TIP).toBe("times this name appears beside another name");
    expect(E.memoriesNaming(1)).toBe("1 memory");
    expect(E.memoriesNaming(2)).toBe("2 memories");
    expect(E.MEMORIES_TIP).toBe("live memories naming this name or a name joined to it");
  });

  it("words a decision from either of its names, and from outside", () => {
    const d = decision();
    expect(E.decisionWords(d, "memorycard.tsx")).toBe("Not the same as memory-card.tsx");
    expect(E.decisionWords(d, "memory-card.tsx")).toBe("Not the same as memorycard.tsx");
    expect(E.decisionWords(d)).toBe("memorycard.tsx and memory-card.tsx are not the same");
    expect(E.decisionWords({ ...d, decision: "same" }, "memory-card.tsx")).toBe("Same entity as memorycard.tsx");
    expect(E.decisionWords({ ...d, decision: "same" })).toBe("memorycard.tsx and memory-card.tsx are the same entity");
    expect(E.decisionWords({ decision: "not_entity", names: ["todo"] }, "todo")).toBe("Not an entity");
    expect(E.decisionWords({ decision: "not_entity", names: ["todo"] })).toBe("'todo' is not an entity");
    expect(E.revokeName(d)).toBe("Revoke: memorycard.tsx and memory-card.tsx are not the same");
  });

  it("names a removed account and drops an emptied reason with its punctuation", () => {
    expect(E.decidedLine(decision())).toBe(`Ana@x on ${day}: two files`);
    // The server names a person `human:<subject>`, a service account `process:sa:<name>`.
    expect(E.decidedLine(decision({ actor: "human:ana@x" }))).toBe(`Ana@x on ${day}: two files`);
    expect(E.revokedLine({ revoked_by: "human:bo@x", revoked_at: AT, revoke_reason: "" })).toBe(
      `Revoked by bo@x on ${day}`,
    );
    expect(E.who("process:sa:importer-1a2b3c4d")).toBe("Importer bot");
    expect(E.decidedLine(decision({ actor: "<erased>", reason: "" }))).toBe(`A removed account on ${day}`);
    expect(E.revokedLine({ revoked_by: "<erased>", revoked_at: AT, revoke_reason: "" })).toBe(
      `Revoked by a removed account on ${day}`,
    );
    expect(E.revokedLine({ revoked_by: "bo@x", revoked_at: AT, revoke_reason: "wrong" })).toBe(
      `Revoked by bo@x on ${day}: wrong`,
    );
  });

  it("says how an alias joined", () => {
    expect(E.automaticDetail({ strategy_label: "spelling variant", confidence_band: "high" })).toBe(
      "spelling variant · high confidence",
    );
    expect(E.confidenceTip(0.9312)).toBe("confidence 0.93");
    expect(E.confidenceTip(null)).toBe("");
    expect(E.sameAsLine("k8s", { automatic: "spelling variant" })).toBe(
      "Same entity as k8s (automatic, spelling variant)",
    );
    expect(E.sameAsLine("k8s", { decidedBy: "<erased>" })).toBe("Same entity as k8s (decided by a removed account)");
    // A decision older than the ones read names no one.
    expect(E.sameAsLine("k8s", { decidedBy: null })).toBe("Same entity as k8s (decided)");
  });

  it("puts a person decision in place of Not the same on an automatic join", () => {
    const pd = { decision_id: "d", actor: "ana@x", decided_at: AT };
    expect(E.joinDecidedLine({ ...pd, decision: "different" })).toBe("Marked not the same by ana@x");
    expect(E.joinDecidedLine({ ...pd, decision: "same" })).toBe("Confirmed the same by ana@x");
    expect(E.joinDecidedLine({ ...pd, decision: "not_entity" })).toBe("Marked not an entity by ana@x");
  });

  it("words the upgrade's separations from the name shown, and keeps them listed 90 days", () => {
    const s = { mention: "k8s", former_canonical: "kubernetes", gate_reason: "digit_runs" };
    expect(E.separatedLine(s, "k8s")).toBe("Separated from kubernetes by the upgrade (different digit runs)");
    expect(E.separatedLine(s, "kubernetes")).toBe("Separated from k8s by the upgrade (different digit runs)");
    expect(E.restoredLine({ decision_id: "d", decision: "same", actor: "<erased>", decided_at: AT })).toBe(
      `Restored by a removed account on ${day}`,
    );
    const now = Date.parse("2026-06-01T00:00:00Z");
    expect(E.stillListed("2026-05-01 00:00:00", now)).toBe(true);
    expect(E.stillListed("2026-02-01 00:00:00", now)).toBe(false);
    expect(E.stillListed(null, now)).toBe(true);
    expect(E.listedUntil("2026-01-01 00:00:00")).toBe(`Listed until ${shortDay("2026-04-01 00:00:00")}`);
  });

  it("says what the Graph search matched through and who hid a name", () => {
    expect(E.matchedThrough({ asked: "k8s", members_used: ["k8s"], members_total: 1 })).toBeNull();
    expect(E.matchedThrough({ asked: "k8s", members_used: ["k8s", "kubernetes"], members_total: 2 })).toBe(
      "Matched through kubernetes",
    );
    expect(E.matchedThrough({ asked: "a", members_used: ["a", "b", "c"], members_total: 13 })).toBe(
      "Matched through b, c and 10 more",
    );
    expect(E.hiddenNotice("todo", "ana@x", AT)).toBe(`'todo' is marked not an entity by ana@x on ${day}`);
    expect(E.hiddenNotice("todo", null, null)).toBe("'todo' is marked not an entity");
    expect(E.hiddenTogether(["todo", "to-do"])).toBe("'todo' and 'to-do' are marked not an entity");
    expect(E.revokeAll(2)).toBe("Revoke all 2…");
  });

  it("words the dialog's preview and refusals", () => {
    expect(E.appliesTo("team-a")).toBe("The decision applies to every date and only to team-a.");
    expect(E.alreadyInForce({ decided_at: AT, actor: "ana@x" })).toBe(`Already in force since ${day} by ana@x`);
    expect(E.alreadyRevoked({ revoked_at: AT, revoked_by: "<erased>" })).toBe(
      `Already revoked on ${day} by a removed account`,
    );
    expect(E.factCounts(1, 1)).toBe("1 fact, 1 memory");
    expect(E.factCounts(2, 3)).toBe("2 facts, 3 memories");
    expect(E.stopsCurrent({ losing_value: "acme", relation: "works_at", winning_value: "globex" })).toBe(
      "acme stops being current for works_at; globex wins",
    );
    expect(E.rowsNotSeparated(4)).toBe("4 facts written before this release stay joined in search's entity filter");
    expect(E.typeConflict({ person: ["ana"], org: ["ana inc"] })).toBe(
      "The names have different entity types: person (ana); org (ana inc)",
    );
    expect(E.unknownName("paymnts", ["payments"])).toBe(
      "No memory names 'paymnts' yet. Nearest stored names: payments",
    );
    expect(E.notListed(12)).toBe("12 more members are not listed; mark them from the Names list.");
    expect(E.staysVisible(["to-do"])).toBe("'to-do' stays visible.");
    expect(E.andMore(62)).toBe("and 12 more");
    // Each count the server did not finish is named, the type check too.
    expect(E.notCounted("facts_by_name")).toBe("Not counted in time: facts per name");
    expect(E.notCounted("type_conflict")).toBe("Not counted in time: entity types");
  });

  it("says who holds a refused decision, by its kind, with no quoted reason from a removed account", () => {
    const b = { names: ["todo", "to-do"], actor: "ana@x", decided_at: AT, reason: "noise" };
    expect(E.blockingLine({ ...b, decision: "different" })).toBe(
      `Ana@x marked these not the same on ${day}: 'noise'. Revoke that first.`,
    );
    expect(E.blockingLine({ ...b, decision: "same" })).toBe(
      `Ana@x recorded these as the same entity on ${day}: 'noise'. Revoke that first.`,
    );
    expect(E.blockingLine({ ...b, decision: "not_entity", actor: "<erased>" })).toBe(
      `A removed account marked 'todo' not an entity on ${day}. Revoke that first.`,
    );
  });

  it("says what a commit did", () => {
    expect(
      E.doneLine({ decision: "same", entity: "k8s", other: "kubernetes" }, { dry_run: false, applied: true }),
    ).toBe("Recorded: k8s and kubernetes are the same entity.");
    expect(E.doneLine({ decision: "different", entity: "a", other: "b" }, { dry_run: false, applied: true })).toBe(
      "Recorded: a is not the same as b.",
    );
    const after = {
      display_name: "to-do",
      members: [{ name: "todo", hidden: { decision_id: "d", by: "a", at: AT } }, { name: "to-do" }],
      members_total: 2,
    };
    expect(
      E.doneLine({ decision: "not_entity", entity: "todo" }, { dry_run: false, applied: true, cluster_after: after }),
    ).toBe("'todo' is hidden; 'to-do' still shows.");
    expect(
      E.doneLine({ decision: "revoke", decision_id: "d1" }, { dry_run: false, applied: true, decision: decision() }),
    ).toBe("Revoked: memorycard.tsx and memory-card.tsx are not the same.");
    expect(E.batchDone("not_entity", 3, 4)).toBe("3 of 4 names marked not an entity.");
    expect(E.batchDone("revoke", 2, 2)).toBe("2 of 2 decisions revoked.");
  });

  it("reads the rollout and an unread identity from the answer", () => {
    expect(E.rollingOut(new ApiError({ status: 404, code: "UNKNOWN_OP" }))).toBe(true);
    expect(E.rollingOut(new ApiError({ status: 503, code: "SCHEMA_PENDING" }))).toBe(true);
    expect(E.rollingOut(new ApiError({ status: 503, code: "UNAVAILABLE" }))).toBe(false);
    expect(E.identityUnread(["entity.history: identity_unavailable (timeout)"])).toBe(true);
    expect(E.identityCapped(["facts.traverse: identity_capped"])).toBe(true);
    expect(E.identityUnread(["facts.traverse: identity_capped"])).toBe(false);
    expect(E.identityUnread(undefined)).toBe(false);
  });

  it("never says Merge", () => {
    const words = Object.values(E as Record<string, unknown>).flatMap((v) =>
      typeof v === "string" ? [v] : v && typeof v === "object" ? Object.values(v).map(String) : [],
    );
    expect(words.filter((w) => /merge/i.test(w))).toEqual([]);
  });
});

describe("mergeReRead", () => {
  const j = (mention: string, confidence: number): AutomaticJoin => ({
    mention,
    canonical: "x",
    strategy: "s",
    strategy_label: "spelling variant",
    confidence,
    confidence_band: "high",
  });
  const names = (rows: AutomaticJoin[]) => rows.map((r) => r.mention);

  it("replaces the rows up to the answer's last position and keeps the ones after it", () => {
    const shown = [j("a", 0.1), j("b", 0.2), j("c", 0.3), j("d", 0.4)];
    const out = E.mergeReRead(shown, "held", [j("a", 0.1), j("c", 0.3)], "fresh", E.joinOrder);
    expect(names(out.rows)).toEqual(["a", "c", "d"]);
    expect(out.cursor).toBe("held");
  });

  it("takes the answer's cursor when the answer reaches every row shown", () => {
    const out = E.mergeReRead(
      [j("a", 0.1), j("b", 0.2)],
      "held",
      [j("a", 0.1), j("b", 0.2), j("c", 0.3)],
      "fresh",
      E.joinOrder,
    );
    expect(names(out.rows)).toEqual(["a", "b", "c"]);
    expect(out.cursor).toBe("fresh");
  });

  it("lets an answer with no next page replace the whole list", () => {
    const out = E.mergeReRead([j("a", 0.1), j("b", 0.2), j("z", 0.9)], "held", [j("b", 0.2)], null, E.joinOrder);
    expect(names(out.rows)).toEqual(["b"]);
    expect(out.cursor).toBeNull();
  });

  it("orders the upgrade's separations by the name a search matches, as the server pages them", () => {
    const s = (decision_id: string, mention: string, former_canonical: string): UpgradeSeparated => ({
      decision_id,
      mention,
      former_canonical,
      gate_reason: "digit_runs",
      separated_at: AT,
      joinable: true,
    });
    const a = s("1", "aaa", "x-v1");
    const b = s("2", "b-v1", "c");
    const both = s("3", "y-v1", "a-v1");
    const ids = (rows: UpgradeSeparated[]) => rows.map((r) => r.decision_id);
    const order = (prefix: string, rows: UpgradeSeparated[]) => ids([...rows].sort(E.separatedOrder(prefix)));
    expect(order("", [b, a])).toEqual(["1", "2"]);
    // Under a search, by the name it matches (a part between separators counts), the smaller
    // one when both do.
    expect(order("v1", [a, b, both])).toEqual(["3", "2", "1"]);
    // A first-page re-read under the search keeps the row listed after its last one.
    const merged = E.mergeReRead([b, a], "held", [b], "fresh", E.separatedOrder("v1"));
    expect(ids(merged.rows)).toEqual(["2", "1"]);
  });

  it("orders decisions by name, then id", () => {
    const a = decision({ decision_id: "2", names: ["a"] });
    const b = decision({ decision_id: "1", names: ["b"] });
    const a1 = decision({ decision_id: "1", names: ["a"] });
    expect([b, a, a1].sort(E.decisionOrder).map((d) => `${d.names[0]}${d.decision_id}`)).toEqual(["a1", "a2", "b1"]);
  });
});
