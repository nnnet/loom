import { describe, expect, it } from "vitest";
import { holdBadge, holdList, leftBehindLabel, waitsOn } from "./erasureHolds";

const wait = (hold_id: string, documents: number, namespace = "eng") => ({ hold_id, namespace, documents, turns: 0 });

describe("erasure hold words", () => {
  it("names one hold, and sums the documents of several", () => {
    expect(holdBadge([wait("H-7", 1)])).toEqual({
      text: "1 on legal hold",
      tip: "1 document on legal hold H-7 is not erased yet. It is erased when the hold is released.",
    });
    expect(holdBadge([wait("H-7", 2), wait("H-9", 1)])).toEqual({
      text: "3 on legal hold",
      tip: "3 documents on legal holds H-7 and H-9 are not erased yet. They are erased when the holds are released.",
    });
  });

  it("names the namespace of each hold when the waits span several", () => {
    expect(holdBadge([wait("H-1", 1, "eng"), wait("H-1", 1, "ops")])?.tip).toContain("H-1 in eng and H-1 in ops");
  });

  it("has no badge when nothing waits", () => {
    expect(holdBadge(undefined)).toBeNull();
    expect(holdBadge([])).toBeNull();
  });

  it("lists, labels and counts", () => {
    expect(holdList(["H-1", "H-2", "H-3"])).toBe("H-1, H-2 and H-3");
    expect(leftBehindLabel(true)).toBe("Left behind, in namespaces you can read");
    expect(leftBehindLabel(undefined)).toBe("Left behind");
    expect(waitsOn(wait("H-7", 2))).toBe("2 documents wait on");
  });
});
