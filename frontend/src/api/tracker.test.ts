import { describe, expect, it } from "vitest";
import { heldNamespacesNotice } from "./tracker";

describe("tracker source removal", () => {
  it("names the namespaces a legal hold kept and how to finish their removal", () => {
    expect(heldNamespacesNotice([])).toBe("");
    expect(heldNamespacesNotice(["eng-tracker-a"])).toBe(
      "1 namespace stays under legal hold: eng-tracker-a. Release the hold, then delete it.",
    );
    expect(heldNamespacesNotice(["eng-tracker-a", "eng-tracker-b"])).toBe(
      "2 namespaces stay under legal hold: eng-tracker-a, eng-tracker-b. Release the holds, then delete them.",
    );
  });
});
