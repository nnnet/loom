import { beforeEach, describe, expect, it } from "vitest";
import { graphSeedHref, identityHref, onGraphLinkClick, openGraphAt } from "./graphLink";
import { ALL_VIEWS, useStore } from "./state";
import { MAIN } from "../layout/Sidebar";

// The Graph left the sidebar and is reached from an entity on something already open; the
// route stays resolvable for deep links.

describe("graph as a drill-down", () => {
  beforeEach(() => {
    history.replaceState(null, "", "/memories?stray=1");
    useStore.setState({ view: "memories" });
  });

  it("is not a sidebar destination but still a resolvable view", () => {
    expect(MAIN.map((m) => m.id)).not.toContain("graph");
    expect(ALL_VIEWS).toContain("graph");
  });

  it("builds the seed walk href, lower-cased and encoded", () => {
    expect(graphSeedHref("ClickHouse Cloud")).toBe("/graph?seed=clickhouse+cloud");
    expect(graphSeedHref("  ")).toBe("/graph");
  });

  it("builds the address of a name's Identity section", () => {
    expect(identityHref("K8s")).toBe("/graph?seed=k8s&panel=identity");
  });

  it("opens the Explorer on the entity in place, carrying only the seed", () => {
    openGraphAt("Alice");
    expect(useStore.getState().view).toBe("graph");
    expect(window.location.pathname).toBe("/graph");
    const q = new URLSearchParams(window.location.search);
    expect(q.get("seed")).toBe("alice");
    expect(q.get("stray")).toBeNull();
  });

  it("is a new history entry, so Back returns to the page it was opened from", () => {
    const before = history.length;
    openGraphAt("Redis", { from: "memory api/cache", focusKey: "entity:redis" });
    expect(history.length).toBe(before + 1);
    expect(history.state).toMatchObject({ loomBack: "memory api/cache" });
    expect(useStore.getState().navNote).toBe("Graph, walked from redis");
  });

  it("a modified click leaves the anchor to the browser", () => {
    let prevented = false;
    const handler = onGraphLinkClick("alice");
    handler({
      metaKey: true,
      ctrlKey: false,
      shiftKey: false,
      button: 0,
      preventDefault: () => {
        prevented = true;
      },
    });
    expect(prevented).toBe(false);
    expect(useStore.getState().view).toBe("memories");
    handler({
      metaKey: false,
      ctrlKey: false,
      shiftKey: false,
      button: 0,
      preventDefault: () => {
        prevented = true;
      },
    });
    expect(prevented).toBe(true);
    expect(useStore.getState().view).toBe("graph");
  });
});
