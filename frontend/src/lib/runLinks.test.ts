import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { openRun, runQuery } from "./runLinks";
import { useStore } from "./state";

// A run's detail opens from any page by its address on the Runs page; the run's namespace
// rides the address only when it is not the page's.

describe("runQuery", () => {
  it("names the run's namespace only when it is not the page's", () => {
    expect(runQuery("ns", "cc-1", "ns")).toEqual({ run: "cc-1" });
    expect(runQuery("other", "cc-1", "ns")).toEqual({ run: "cc-1", run_namespace: "other" });
    expect(runQuery("", "cc-1", "ns")).toEqual({ run: "cc-1" });
  });
});

describe("openRun", () => {
  beforeEach(() => {
    window.history.replaceState(null, "", "/repositories?namespace=ns");
    useStore.setState({ identity: { org: "dev", namespace: "ns", agent: "loom-ui" }, view: "code" });
  });
  afterEach(() => useStore.setState({ identity: null }));

  // Fails when opening a run replaces the place left, so Back cannot return to it, or reads
  // the run in the page's namespace.
  it("navigates to the run's detail, and Back names the place left", () => {
    const before = window.history.length;
    openRun("other", "cc-1", "the review brief");
    expect(useStore.getState().view).toBe("runs");
    expect(window.location.pathname + window.location.search).toBe("/runs?namespace=ns&run=cc-1&run_namespace=other");
    expect(window.history.length).toBe(before + 1);
    expect((window.history.state as Record<string, unknown>).loomBack).toBe("the review brief");
  });
});
