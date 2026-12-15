import { renderHook } from "../test/rtl";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { readPlace } from "./place";
import { closeEntryThread } from "../views/conversationsEntry";
import {
  navigationHref,
  pathnameView,
  pathToView,
  savePick,
  setViewParam,
  useIdentity,
  useStore,
  viewHref,
  viewToPath,
  type View,
} from "./state";

function setLocation(pathAndQuery: string): void {
  window.history.replaceState(null, "", pathAndQuery);
}

describe("navigationHref keeps only the query keys the target view owns", () => {
  beforeEach(() => {
    setLocation("/graph?seed=alpha&repo=loom&stray=1");
  });

  it("Graph keeps ?seed=, Repositories keeps ?repo=", () => {
    expect(navigationHref("graph")).toBe("/graph?seed=alpha");
    expect(navigationHref("code")).toBe("/repositories?repo=loom");
  });

  it("a view that owns no key gets a bare URL", () => {
    expect(navigationHref("memories")).toBe("/memories");
    expect(navigationHref("admin:health")).toBe("/admin/health");
    expect(navigationHref("browse")).toBe("/spaces");
  });

  it("carries nothing when the owned key is absent", () => {
    setLocation("/memories");
    expect(navigationHref("graph")).toBe("/graph");
    expect(navigationHref("code")).toBe("/repositories");
  });

  it("Graph keeps a ?path= deep link, other views drop it", () => {
    setLocation("/graph?path=a-%3Eb");
    expect(navigationHref("graph")).toBe("/graph?path=a-%3Eb");
    expect(navigationHref("memories")).toBe("/memories");
  });

  it("Graph keeps the Identity section a link opens, other views drop it", () => {
    setLocation("/graph?seed=k8s&panel=identity");
    expect(navigationHref("graph")).toBe("/graph?seed=k8s&panel=identity");
    expect(navigationHref("memories")).toBe("/memories");
  });

  it("re-encodes the value it keeps", () => {
    setLocation("/graph?seed=a%20b");
    expect(navigationHref("graph")).toBe("/graph?seed=a+b");
  });

  it("the Review queue keeps its tab and its key across a navigation to it", () => {
    setLocation("/admin/review_queue?tab=proposals&key=deploy_window&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=proposals&key=deploy_window");
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload of an open report lands on the list (boot rebuilds the address from
  // the view's own keys), or the report rides into another page's address.
  it("keeps the report key on the review queue's address", () => {
    setLocation("/admin/review_queue?tab=reports&report=rep-1&key=refund-window&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=reports&key=refund-window&report=rep-1");
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload of an open correction lands on the list, the link another view
  // makes to a correction drops it, or the correction rides into another page's address.
  it("keeps the correction key on the review queue's address", () => {
    setLocation("/admin/review_queue?tab=corrections&correction=cor-1&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=corrections&correction=cor-1");
    expect(navigationHref("admin:review_queue", { tab: "corrections", correction: "cor-2" })).toBe(
      "/admin/review_queue?tab=corrections&correction=cor-2",
    );
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload of a link to one item under stewardship loses the item (boot
  // rebuilds the address from the view's own keys), or the item rides into another page.
  it("keeps the stewardship item's keys on the review queue's address", () => {
    setLocation(
      "/admin/review_queue?tab=stewardship&target_kind=memory&target_key=refund-window&target_agent=billing&seed=alpha",
    );
    const kept = new URLSearchParams(navigationHref("admin:review_queue").split("?")[1]);
    expect(Object.fromEntries(kept)).toEqual({
      tab: "stewardship",
      target_kind: "memory",
      target_key: "refund-window",
      target_agent: "billing",
    });
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload of a link to one disputed name loses the name (boot rebuilds the
  // address from the view's own keys), the link another view makes to it drops it, or the
  // name rides into another page's address.
  it("the review queue keeps term in its address", () => {
    setLocation("/admin/review_queue?tab=definitions&term=active+user&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=definitions&term=active+user");
    expect(navigationHref("admin:review_queue", { tab: "definitions", term: "churn" })).toBe(
      "/admin/review_queue?tab=definitions&term=churn",
    );
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload of the Schema checks tab loses the states it is filtered to (boot
  // rebuilds the address from the view's own keys), a link to the filtered tab drops them,
  // or they ride into another page's address.
  it("the review queue keeps check_state in its address", () => {
    setLocation("/admin/review_queue?tab=schema_checks&check_state=drift%2Cunable&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe(
      "/admin/review_queue?tab=schema_checks&check_state=drift%2Cunable",
    );
    expect(navigationHref("admin:review_queue", { tab: "schema_checks", check_state: "missing" })).toBe(
      "/admin/review_queue?tab=schema_checks&check_state=missing",
    );
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails when a reload or Back leaves the Upstream changes tab's one-upstream view for the
  // spread across upstreams, or the upstream rides into another page's address.
  it("the review queue keeps the upstream shown alone in its address", () => {
    setLocation("/admin/review_queue?tab=upstream&upstream=assumption%2Fpg&seed=alpha");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=upstream&upstream=assumption%2Fpg");
    expect(navigationHref("memories")).toBe("/memories");
  });

  // Fails if a reload of an open suite lands on the list, or the suite's name rides into
  // another page's address.
  it("Regression suites lives at /admin/suites and keeps its open suite", () => {
    setLocation("/admin/suites?suite=finance&tab=proposals");
    expect(pathnameView()).toBe("admin:suites");
    expect(navigationHref("admin:suites")).toBe("/admin/suites?suite=finance");
    expect(navigationHref("admin:review_queue")).toBe("/admin/review_queue?tab=proposals");
  });

  // Fails if a reload or a copied link of a past revision lands on the current one, or a
  // key of another page rides into the suite's address.
  it("Regression suites owns ?revision=: boot keeps it beside the suite", () => {
    setLocation("/admin/suites?suite=finance&revision=2&run=r");
    useStore.getState().bootView("admin:suites");
    expect(window.location.pathname + window.location.search).toBe("/admin/suites?suite=finance&revision=2");
  });

  // Fails if a reload, a copied link or a navigation on the page drops the collection whose
  // suites it reads, or the key rides into the Library's address, which names its own
  // collection under another key.
  it("Regression suites keeps the collection it reads, and the Library does not take it", () => {
    setLocation("/admin/suites?suites_of=col-handbook&suite=finance&collection=col-other");
    expect(navigationHref("admin:suites")).toBe("/admin/suites?suite=finance&suites_of=col-handbook");
    expect(navigationHref("admin:suites", { suites_of: "col-handbook" })).toBe("/admin/suites?suites_of=col-handbook");
    expect(navigationHref("knowledge")).toBe("/library?collection=col-other");
    useStore.getState().bootView("admin:suites");
    expect(window.location.pathname + window.location.search).toBe(
      "/admin/suites?suite=finance&suites_of=col-handbook",
    );
  });

  it("shortens links to the default Settings tab", () => {
    setLocation("/?view=setup&tab=tokens");
    expect(pathnameView()).toBe("setup");
    expect(navigationHref("setup")).toBe("/settings");
  });
});

describe("view ↔ path", () => {
  it("round-trips every view", () => {
    const views: View[] = ["memories", "graph", "code", "browse", "setup", "admin:review_queue", "admin:users"];
    for (const v of views) expect(pathToView(viewToPath(v))).toBe(v);
  });

  it("a page's path reads like its label, and only that path resolves", () => {
    expect(viewHref("knowledge")).toBe("/library");
    expect(viewHref("sessions")).toBe("/conversations");
    expect(viewHref("sharing")).toBe("/flow");
    expect(viewHref("setup")).toBe("/settings");
    // Settings owns `?tab=`; a navigation to it keeps the open tab and nothing else.
    window.history.replaceState(null, "", "/settings?tab=memory&repo=x");
    expect(navigationHref("setup")).toBe("/settings?tab=memory");
    window.history.replaceState(null, "", "/settings");
    for (const old of ["knowledge", "sessions", "sharing", "setup", "discover", "browse", "code"]) {
      expect(pathToView(old), `old path /${old}`).toBeNull();
    }
  });

  it("maps browse to /spaces and admin views to a slash", () => {
    expect(viewHref("browse")).toBe("/spaces");
    expect(viewHref("admin:health")).toBe("/admin/health");
  });

  it("Repositories lives at /repositories", () => {
    expect(viewHref("code")).toBe("/repositories");
    expect(pathToView("repositories")).toBe("code");
  });

  it("rejects unknown and empty paths", () => {
    expect(pathToView("")).toBeNull();
    expect(pathToView("nope")).toBeNull();
  });
});

describe("the dashboard lives at the server root", () => {
  it("reads the view from the root path, and the bare root has none", () => {
    for (const [path, view] of [
      ["/", null],
      ["/memories", "memories"],
      ["/memories/", "memories"],
      ["/admin/review_queue", "admin:review_queue"],
      ["/repositories", "code"],
      ["/nope", null],
    ] as const) {
      setLocation(path);
      expect(pathnameView(), path).toBe(view);
    }
  });

  it("links every view at the root", () => {
    for (const v of ["memories", "graph", "admin:health"] as View[]) {
      expect(viewHref(v)).toBe(`/${viewToPath(v)}`);
    }
  });
});

describe("navigating actions mirror the view into the URL", () => {
  beforeEach(() => {
    setLocation("/recall");
  });

  it("a tag search lands on /memories as one new history entry", () => {
    const before = window.history.length;
    useStore.getState().searchByTag("infra");
    expect(useStore.getState().view).toBe("memories");
    expect(window.location.pathname).toBe("/memories");
    expect(window.history.length).toBe(before + 1);
  });

  it("opening a conversation thread lands on /conversations", () => {
    useStore.getState().openConversationThread("t-1");
    expect(useStore.getState().view).toBe("sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1" });
    expect(window.location.pathname).toBe("/conversations");
  });

  it("editing a profile section lands on /profile, and clearing the request pushes nothing", () => {
    useStore.getState().requestEditProfile("role");
    expect(window.location.pathname).toBe("/profile");
    const after = window.history.length;
    useStore.getState().requestEditProfile(null);
    expect(window.location.pathname).toBe("/profile");
    expect(window.history.length).toBe(after);
  });

  it("drops query keys the target view does not own", () => {
    setLocation("/graph?seed=alpha");
    useStore.getState().searchByTag("infra");
    expect(window.location.pathname + window.location.search).toBe("/memories");
  });
});

describe("useIdentity", () => {
  it("returns the identity App's gate has set", () => {
    const identity = { org: "acme", namespace: "personal-me", agent: "ui" };
    useStore.setState({ identity });
    const { result, unmount } = renderHook(() => useIdentity());
    expect(result.current).toBe(identity);
    unmount();
    useStore.setState({ identity: null });
  });

  it("throws a named error when rendered without an identity", () => {
    useStore.setState({ identity: null });
    // React reports the render error on console.error before rethrowing it.
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    expect(() => renderHook(() => useIdentity())).toThrow(/useIdentity: no identity/);
    consoleError.mockRestore();
  });
});

describe("the object a page shows is in its URL", () => {
  const identity = { org: "acme", namespace: "team", agent: "loom-ui" };
  beforeEach(() => {
    useStore.setState({ identity, view: "memories", inspectedMemoryKey: null, inspectedAgent: "" });
  });

  it("Memories, Library and Conversations own ?memory=, ?doc= and ?thread=", () => {
    setLocation("/memories?memory=a%2Fb&doc=x&thread=t");
    expect(navigationHref("memories")).toBe("/memories?namespace=team&memory=a%2Fb");
    expect(navigationHref("knowledge")).toBe("/library?namespace=team&doc=x");
    expect(navigationHref("sessions")).toBe("/conversations?namespace=team&thread=t");
    expect(navigationHref("graph")).toBe("/graph?namespace=team");
  });

  // Fails when Runs does not own the key: boot rewrites the address it arrived at with the
  // keys its view owns, so a link's run would be gone before the page reads it.
  it("Runs owns ?run=: boot keeps it in the address, and no other view carries it", () => {
    setLocation("/runs?run=run-7&memory=k");
    expect(navigationHref("runs")).toBe("/runs?namespace=team&run=run-7");
    expect(navigationHref("memories")).toBe("/memories?namespace=team&memory=k");
    useStore.getState().bootView("runs");
    expect(window.location.pathname + window.location.search).toBe("/runs?namespace=team&run=run-7");
  });

  // Fails when Runs does not own the keys (boot would drop a link's request, or read a
  // document's key as a memory's), or a switch leaves them: a request id and a served key
  // are one namespace's.
  it("Runs owns ?request= and ?served_kind=: boot keeps them, no other view carries them, and a namespace switch drops them", () => {
    setLocation("/runs?request=req-7&served_key=docs%3A%2F%2Fa&served_kind=document");
    expect(navigationHref("memories")).toBe("/memories?namespace=team");
    useStore.getState().bootView("runs");
    expect(window.location.pathname + window.location.search).toBe(
      "/runs?namespace=team&served_key=docs%3A%2F%2Fa&served_kind=document&request=req-7",
    );
    useStore.getState().setIdentity({ ...identity, namespace: "other" });
    expect(window.location.pathname + window.location.search).toBe("/runs?namespace=other");
  });

  // Fails when the Audit log does not own the keys: boot would drop the filters a reload or
  // a copied link names, and the page would open on seven days of every actor.
  it("the Audit log owns ?period=, ?actor= and ?event=: boot keeps them, and no other view carries them", () => {
    setLocation("/admin/activity?period=30&actor=alice&event=memory.set&run=r");
    useStore.getState().bootView("admin:activity");
    expect(window.location.pathname + window.location.search).toBe(
      "/admin/activity?namespace=team&period=30&actor=alice&event=memory.set",
    );
    expect(navigationHref("runs")).toBe("/runs?namespace=team");
  });

  // Fails when Repositories does not own the key: boot would drop the tab or the session a
  // link or a reload names, and the repository would open on Health, the timeline not at all.
  it("Repositories owns ?repo=, ?tab= and a session's keys: boot keeps them, and no other view carries them", () => {
    setLocation("/repositories?repo=code-app&tab=agent-use&session=s&compare=t&hours=48&run=r");
    useStore.getState().bootView("code");
    expect(window.location.pathname + window.location.search).toBe(
      "/repositories?namespace=team&repo=code-app&tab=agent-use&session=s&compare=t&hours=48",
    );
    expect(navigationHref("runs")).toBe("/runs?namespace=team");
  });

  // Fails when boot drops the two times: a reload of a read of the past would show today.
  it("boot keeps the times of a read of the past, and a navigation starts on today", () => {
    setLocation("/memories?known_as_of=2030-03-01T10%3A00%3A00Z&as_of=2030-02-25&other=1");
    useStore.getState().bootView("memories");
    expect(window.location.pathname + window.location.search).toBe(
      "/memories?namespace=team&known_as_of=2030-03-01T10%3A00%3A00Z&as_of=2030-02-25",
    );
    expect(navigationHref("knowledge")).toBe("/library?namespace=team");
  });

  it("inspecting on Memories writes ?memory= into the entry, without a new one; closing drops it", () => {
    setLocation("/memories");
    const before = window.history.length;
    useStore.getState().inspect("api/rate-limit", { agent: "claude-code" });
    expect(window.location.search).toBe("?memory=api%2Frate-limit");
    expect(window.history.length).toBe(before);
    useStore.getState().inspect(null);
    expect(window.location.search).toBe("");
  });

  it("a row opened with its user and session keeps them; the next open by key or agent clears them", () => {
    useStore.getState().inspect("billing/invoices", { agent: "claude-code", userId: "ada", sessionId: "-" });
    expect(useStore.getState().inspectedOwner).toEqual({ user_id: "ada", session_id: "-" });
    useStore.getState().inspect("api/rate-limit", { agent: "claude-code" });
    expect(useStore.getState().inspectedOwner).toBeNull();
    useStore.getState().inspect("billing/invoices", { agent: "claude-code", userId: "ada" });
    useStore.getState().inspect("api/rate-limit");
    expect(useStore.getState().inspectedOwner).toBeNull();
  });

  it("a deep link opens what it names on boot: the memory, the document, the thread", () => {
    setLocation("/memories?memory=api%2Frate-limit");
    useStore.getState().bootView("memories");
    // No remembered writer: every agent's row, as Runs opens a key it knows by name.
    expect(useStore.getState()).toMatchObject({ inspectedMemoryKey: "api/rate-limit", inspectedAgent: "*" });
    expect(window.location.search).toBe("?namespace=team&memory=api%2Frate-limit");
    setLocation("/library?doc=docs%2Fa.md");
    useStore.getState().bootView("knowledge");
    expect(useStore.getState().pendingDocSourceUri).toBe("docs/a.md");
    setLocation("/conversations?thread=t-1");
    useStore.getState().bootView("sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1" });
  });

  it("a reload keeps the writer agent the memory was opened as", () => {
    setLocation("/memories");
    useStore.getState().inspect("api/rate-limit", { agent: "claude-code" });
    useStore.setState({ inspectedMemoryKey: null, inspectedAgent: "" });
    useStore.getState().bootView("memories");
    expect(useStore.getState().inspectedAgent).toBe("claude-code");
  });

  // A tag clicked in the drawer, or the sidebar's Memories link, closes the drawer and drops
  // ?memory=, so a reload does not reopen what the reader closed.
  it("navigating to Memories closes the open memory in the URL too", () => {
    setLocation("/memories");
    useStore.getState().inspect("api/rate-limit", { agent: "claude-code" });
    useStore.getState().navigate("memories");
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
    expect(window.location.search).toBe("?namespace=team");
    useStore.getState().inspect("api/rate-limit", { agent: "claude-code" });
    useStore.getState().searchByTag("api");
    expect(window.location.search).toBe("?namespace=team");
  });

  // A memory belongs to its namespace: switching namespace, from any picker, closes it.
  it("switching namespace closes the open memory", () => {
    useStore.setState({ inspectedMemoryKey: "api/rate-limit" });
    useStore.getState().setIdentity({ ...identity, namespace: "other" });
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
    useStore.setState({ inspectedMemoryKey: "api/rate-limit" });
    useStore.getState().setIdentity({ ...identity, namespace: "other", agent: "x" });
    expect(useStore.getState().inspectedMemoryKey).toBe("api/rate-limit");
  });

  // An old link's `?section=insights` is no key of Memories: a navigation there leaves it out
  // (the assistant's panel opens on the audit card instead, lib/assistantDock.ts).
  it("navigating to Memories leaves an old section key out of the URL", () => {
    setLocation("/memories?section=insights");
    useStore.getState().navigate("memories");
    expect(window.location.search).toBe("?namespace=team");
  });

  it("opening a document or a thread from elsewhere pushes its URL", () => {
    setLocation("/memories");
    useStore.getState().openDocument("docs/a.md");
    expect(window.location.pathname + window.location.search).toBe("/library?namespace=team&doc=docs%2Fa.md");
    useStore.getState().openConversationThread("t-1");
    expect(window.location.pathname + window.location.search).toBe("/conversations?namespace=team&thread=t-1");
  });
});

/** One step through the history, then what App's popstate handler does for a view change. */
async function step(direction: "back" | "forward", view: View): Promise<void> {
  await new Promise((resolve) => {
    window.addEventListener("popstate", resolve, { once: true });
    history[direction]();
  });
  useStore.getState().arriveFromHistory(view, readPlace(history.state));
}

// A memory read in another namespace opens its source conversation there: the entry names
// the thread and its namespace, and the page keeps the namespace its header shows.
describe("a thread opened in another namespace", () => {
  const identity = { org: "acme", namespace: "team", agent: "loom-ui" };
  const address = () => window.location.pathname + window.location.search;
  beforeEach(() => {
    history.replaceState({ loomNamespace: "team" }, "", "/memories?namespace=team");
    useStore.setState({ identity, deniedNamespace: null, view: "memories", pendingConversationThread: null });
  });

  it("names the thread and its namespace in the address, and the page keeps its own", () => {
    useStore.getState().openConversationThread("t-1", "other");
    expect(address()).toBe("/conversations?namespace=other&thread=t-1");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1", namespace: "other" });
    expect(useStore.getState().identity?.namespace).toBe("team");
  });

  it("reopens in that namespace after Back and Forward, the page still on its own", async () => {
    useStore.getState().openConversationThread("t-1", "other");
    // Conversations took the thread.
    useStore.getState().clearPendingConversationThread();
    await step("back", "memories");
    expect(address()).toBe("/memories?namespace=team");
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1", namespace: "other" });
    expect(address()).toBe("/conversations?namespace=other&thread=t-1");
    expect(useStore.getState().identity?.namespace).toBe("team");
    // And again: the entry stays the thread's.
    useStore.getState().clearPendingConversationThread();
    await step("back", "memories");
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1", namespace: "other" });
    expect(address()).toBe("/conversations?namespace=other&thread=t-1");
  });

  it("reopens under a third namespace the page moved to, read in the thread's", async () => {
    useStore.getState().openConversationThread("t-1", "other");
    useStore.getState().clearPendingConversationThread();
    await step("back", "memories");
    useStore.getState().setIdentity({ ...identity, namespace: "third" });
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1", namespace: "other" });
    expect(address()).toBe("/conversations?namespace=other&thread=t-1");
    expect(useStore.getState().identity?.namespace).toBe("third");
  });

  it("a namespace switch on its entry drops the thread for good", async () => {
    useStore.getState().openConversationThread("t-1", "other");
    useStore.getState().setIdentity({ ...identity, namespace: "third" });
    expect(address()).toBe("/conversations?namespace=third");
    expect(useStore.getState().pendingConversationThread).toBeNull();
    await step("back", "memories");
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toBeNull();
    expect(address()).toBe("/conversations?namespace=third");
  });

  it("the entry becomes the page's once the thread is closed on it", async () => {
    useStore.getState().openConversationThread("t-1", "other");
    useStore.getState().clearPendingConversationThread();
    // Conversations closes the replay: the thread leaves the address.
    closeEntryThread();
    expect(address()).toBe("/conversations?namespace=team");
    expect(history.state).toMatchObject({ loomNamespace: "team", loomThread: null });
    // A thread of the page's own opened on the entry is not read in the other namespace.
    setViewParam("thread", "t-2");
    await step("back", "memories");
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-2" });
    expect(address()).toBe("/conversations?namespace=team&thread=t-2");
  });

  it("an entry another namespace made for its own thread still reopens nothing", () => {
    history.replaceState({ loomNamespace: "other" }, "", "/conversations?namespace=other&thread=t-1");
    useStore.getState().arriveFromHistory("sessions", null);
    expect(useStore.getState().pendingConversationThread).toBeNull();
    expect(address()).toBe("/conversations?namespace=team");
  });

  it("a thread of the page's own namespace is a plain entry", async () => {
    useStore.getState().openConversationThread("t-1", "team");
    expect(address()).toBe("/conversations?namespace=team&thread=t-1");
    useStore.getState().clearPendingConversationThread();
    await step("back", "memories");
    await step("forward", "sessions");
    expect(useStore.getState().pendingConversationThread).toEqual({ threadId: "t-1" });
  });
});

describe("a navigation leaves a place for Back to restore", () => {
  const identity = { org: "acme", namespace: "team", agent: "loom-ui" };
  beforeEach(() => {
    document.body.innerHTML = '<main id="main"><button data-focus-key="memory:k">k</button></main>';
    setLocation("/memories?memory=k");
    useStore.setState({ identity, view: "memories", inspectedMemoryKey: "k", inspectedAgent: "bot" });
  });

  it("the entry being left remembers the open memory and the focused key; the new one counts", () => {
    const main = document.getElementById("main")!;
    Object.defineProperty(main, "scrollTop", { value: 420, configurable: true });
    document.querySelector<HTMLElement>("[data-focus-key]")!.focus();
    let left: unknown = null;
    const push = history.pushState.bind(history);
    const spy = vi.spyOn(history, "pushState").mockImplementation((d, u, url) => {
      left = history.state;
      push(d, u, url);
    });
    const seq = useStore.getState().navSeq;
    useStore.getState().navigate("graph", { query: { seed: "x" }, back: "memory k", note: "Graph, walked from x" });
    spy.mockRestore();
    expect(left).toMatchObject({
      loomPlace: { scrollTop: 420, focusKey: "memory:k", inspected: "k", inspectedAgent: "bot", inspectedOwner: null },
    });
    expect(history.state).toMatchObject({ loomBack: "memory k" });
    expect(window.location.pathname + window.location.search).toBe("/graph?namespace=team&seed=x");
    expect(useStore.getState()).toMatchObject({
      view: "graph",
      inspectedMemoryKey: null,
      navSeq: seq + 1,
      navNote: "Graph, walked from x",
    });
  });

  it("Back reopens the memory the entry remembers, and is not a navigation", () => {
    useStore.setState({
      view: "graph",
      inspectedMemoryKey: null,
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
    });
    history.replaceState({ loomNamespace: "team" }, "", "/memories");
    const seq = useStore.getState().navSeq;
    useStore.getState().arriveFromHistory("memories", {
      scrollTop: 420,
      focusKey: null,
      inspected: "k",
      inspectedAgent: "bot",
      inspectedOwner: null,
    });
    expect(useStore.getState()).toMatchObject({
      view: "memories",
      inspectedMemoryKey: "k",
      inspectedAgent: "bot",
      navSeq: seq,
    });
  });

  it("Back to an entry made in another namespace reopens nothing it names", () => {
    useStore.setState({
      view: "graph",
      inspectedMemoryKey: null,
      pendingConversationThread: null,
      identity: { org: "dev", namespace: "other", agent: "loom-ui" },
    });
    history.replaceState({ loomNamespace: "team" }, "", "/memories?memory=k");
    useStore.getState().arriveFromHistory("memories", {
      scrollTop: 0,
      focusKey: null,
      inspected: "k",
      inspectedAgent: "bot",
      inspectedOwner: null,
    });
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
    // An address boot rewrites (the old /sessions path) keeps the entry's namespace.
    history.replaceState({ loomNamespace: "team" }, "", "/sessions?thread=t");
    useStore.getState().arriveFromHistory("sessions", null);
    expect(useStore.getState().pendingConversationThread).toBeNull();
    // A reload of such an entry opens nothing either.
    useStore.getState().bootView("sessions");
    expect(useStore.getState().pendingConversationThread).toBeNull();
  });

  it("a namespace switch takes the open memory, thread and document out of the URL", () => {
    useStore.setState({ view: "memories", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState(null, "", "/memories?memory=k");
    useStore.getState().inspect("k", { agent: "bot" });
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    expect(window.location.search).toBe("?namespace=other");
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
    useStore.getState().bootView("memories");
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
  });

  it("a switch on an entry Back reached forgets the memory that entry remembered", () => {
    useStore.setState({ view: "memories", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState({ loomNamespace: "team" }, "", "/memories");
    useStore.getState().inspect("k", { agent: "bot" });
    useStore.getState().navigate("graph");
    // Back to the Memories entry: it remembers "k".
    history.replaceState(
      {
        loomNamespace: "team",
        loomPlace: { scrollTop: 0, focusKey: null, inspected: "k", inspectedAgent: "bot", inspectedOwner: null },
      },
      "",
      "/memories?memory=k",
    );
    useStore.getState().arriveFromHistory("memories", readPlace(history.state));
    expect(useStore.getState().inspectedMemoryKey).toBe("k");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    // Forward and Back again: the entry reopens nothing of "team" under "other".
    useStore.getState().arriveFromHistory("memories", readPlace(history.state));
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
  });

  it("a switch takes a task out of the URL, from any picker", () => {
    useStore.setState({ view: "tasks", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState(null, "", "/tasks?task=t-1");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    expect(window.location.search).toBe("?namespace=other");
  });

  // Fails when another namespace's page keeps the report of the namespace left: an id that
  // is not this namespace's would read as a report that does not exist.
  it("a switch takes a report out of the URL", () => {
    useStore.setState({
      view: "admin:review_queue",
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
    });
    history.replaceState(null, "", "/admin/review_queue?tab=reports&report=rep-1");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    expect(new URLSearchParams(window.location.search).get("report")).toBeNull();
    expect(new URLSearchParams(window.location.search).get("namespace")).toBe("other");
  });

  // Fails when another namespace's page keeps the item of the namespace left: the tab
  // would say of the other namespace's item that it is not under stewardship any more.
  it("a switch takes a stewardship item out of the URL", () => {
    useStore.setState({
      view: "admin:review_queue",
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
    });
    history.replaceState(
      null,
      "",
      "/admin/review_queue?tab=stewardship&target_kind=memory&target_key=refund-window&target_agent=billing",
    );
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    const left = new URLSearchParams(window.location.search);
    for (const key of ["target_kind", "target_key", "target_agent"]) expect(left.get(key)).toBeNull();
    expect(left.get("namespace")).toBe("other");
  });

  // Fails when another namespace's Definitions tab stays filtered to a name of the
  // namespace left: it would say of the other namespace that no definitions of it differ.
  it("a switch takes a disputed name out of the URL", () => {
    useStore.setState({
      view: "admin:review_queue",
      identity: { org: "dev", namespace: "team", agent: "loom-ui" },
    });
    history.replaceState(null, "", "/admin/review_queue?tab=definitions&term=active+user");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    const left = new URLSearchParams(window.location.search);
    expect(left.get("term")).toBeNull();
    expect(left.get("tab")).toBe("definitions");
    expect(left.get("namespace")).toBe("other");
  });

  // Fails when the Library of another namespace opens its Sources section because the
  // namespace left had it open: the key says which section one namespace's page shows.
  it("a namespace switch drops the sources key", () => {
    useStore.setState({ view: "knowledge", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState(null, "", "/library?sources=open");
    // The Library owns the key: a navigation to it keeps it, and one elsewhere drops it.
    const carried = (href: string) => new URL(href, window.location.origin).searchParams.get("sources");
    expect(carried(navigationHref("knowledge"))).toBe("open");
    expect(carried(navigationHref("knowledge", { sources: "open" }))).toBe("open");
    expect(carried(navigationHref("memories"))).toBeNull();
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    expect(window.location.search).toBe("?namespace=other");
  });

  // Fails when the Sources section of another namespace says how a connection in the
  // namespace left ended: the word stays in the address while no Sources list is drawn
  // (All documents, a namespace the link's reader cannot open) and the next list reads it.
  it("a namespace switch drops how a worker account's connection ended", () => {
    useStore.setState({ view: "knowledge", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState(null, "", "/library?place=all&worker_account=connected");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    const left = new URLSearchParams(window.location.search);
    expect(left.get("worker_account")).toBeNull();
    expect(left.get("namespace")).toBe("other");
  });

  it("a switch takes a run out of the URL, and Back to another namespace's entry does too", () => {
    useStore.setState({ view: "runs", identity: { org: "dev", namespace: "team", agent: "loom-ui" } });
    history.replaceState(null, "", "/runs?run=run-7");
    useStore.getState().setIdentity({ org: "dev", namespace: "other", agent: "loom-ui" });
    expect(window.location.search).toBe("?namespace=other");
    // An entry made in "team", reached again under "other": its run is not this namespace's.
    history.replaceState({ loomNamespace: "team" }, "", "/runs?namespace=team&run=run-7");
    useStore.getState().arriveFromHistory("runs", null);
    expect(window.location.search).toBe("?namespace=other");
  });

  it("boot's namespace correction keeps a deep link's memory open", () => {
    // A link opened from outside: no namespace on the entry.
    history.replaceState(null, "", "/memories?memory=k");
    useStore.setState({ identity: null, inspectedMemoryKey: null });
    useStore.getState().bootIdentity({ org: "dev", namespace: "first-claim", agent: "loom-ui" });
    useStore.getState().bootView("memories");
    useStore.getState().bootIdentity({ org: "dev", namespace: "joined", agent: "loom-ui" });
    useStore.getState().bootView("memories");
    expect(window.location.search).toBe("?namespace=joined&memory=k");
    expect(useStore.getState().inspectedMemoryKey).toBe("k");
  });

  it("a reload with the drawer open reopens it once boot settles on the entry's namespace", () => {
    history.replaceState(
      { loomNamespace: "joined", loomInspect: { key: "k", agent: "bot" } },
      "",
      "/memories?memory=k",
    );
    useStore.setState({ identity: null, inspectedMemoryKey: null });
    useStore.getState().bootIdentity({ org: "dev", namespace: "first-claim", agent: "loom-ui" });
    useStore.getState().bootView("memories");
    expect(useStore.getState().inspectedMemoryKey).toBeNull();
    useStore.getState().bootIdentity({ org: "dev", namespace: "joined", agent: "loom-ui" });
    useStore.getState().bootView("memories");
    expect(useStore.getState()).toMatchObject({ inspectedMemoryKey: "k", inspectedAgent: "bot" });
  });
});

describe("savePick: a pick only platform reach opens stays in the browser", () => {
  const row = (namespace: string, status = "active", role = "writer") => ({ namespace, role, status, kind: "memory" });
  const as = (roles: string[]) => ({
    authenticated: true,
    subject: "ada",
    org: "dev",
    namespaces: ["own", "outlived"],
    roles,
  });
  // list_mine answers `listed` (or fails); each me/set-default-namespace body is recorded.
  const serve = (listed: unknown[] | "failing") => {
    const posted: string[] = [];
    let reads = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = String(input);
        if (url.includes("namespace.list_mine")) {
          reads++;
          if (listed === "failing") return new Response("{}", { status: 500 });
        }
        if (url.includes("me/set-default-namespace")) posted.push(JSON.parse(String(init?.body)).namespace);
        return new Response(JSON.stringify({ rows: listed }), { headers: { "Content-Type": "application/json" } });
      }),
    );
    return { posted, reads: () => reads };
  };
  const settle = () => new Promise((r) => setTimeout(r, 0));
  const here = { org: "dev", namespace: "own", agent: "loom-ui" };
  afterEach(() => {
    vi.unstubAllGlobals();
    localStorage.clear();
    useStore.setState({ whoami: null, identity: null, myNamespaces: null });
  });

  it("saves an account's pick server-side at once when it holds no platform admin role", async () => {
    const seen = serve([]);
    useStore.setState({ whoami: as(["ADMIN"]) as never, identity: here });
    savePick("unlisted");
    await settle();
    expect([localStorage.getItem("loom_namespace_v1"), seen.posted, seen.reads()]).toEqual([
      "unlisted",
      ["unlisted"],
      0,
    ]);
  });

  it("saves a platform admin's pick server-side only where a fresh list_mine has an active row for it", async () => {
    // "own" is a live claim (a token row); "outlived" a claim whose grant went, so list_mine omits it.
    const seen = serve([row("own", "active", "jwt"), row("joined"), row("waiting", "pending")]);
    useStore.setState({
      whoami: as(["PLATFORM_ADMIN"]) as never,
      identity: here,
      // Read at boot: the grant on "left" has since been left or revoked.
      myNamespaces: [row("left")] as never,
    });
    for (const ns of ["own", "joined", "waiting", "unlisted", "left", "outlived"]) {
      savePick(ns);
      await settle();
      expect(localStorage.getItem("loom_namespace_v1")).toBe(ns);
    }
    expect(seen.posted).toEqual(["own", "joined"]);
    // A later pick before list_mine answers: the earlier one is not posted.
    savePick("joined");
    savePick("unlisted");
    await settle();
    expect(seen.posted).toEqual(["own", "joined"]);
  });

  it("keeps the pick in this browser alone and asks nothing in auth-off mode, whose whoami holds the role", async () => {
    const seen = serve([row("own", "active", "jwt")]);
    window.__LOOM_AUTH_DISABLED = true;
    vi.resetModules(); // api.ts reads the flag as it loads
    try {
      const fresh = await import("./state");
      fresh.useStore.setState({ whoami: as(["PLATFORM_ADMIN"]) as never, identity: here });
      fresh.savePick("own");
      await settle();
      expect([localStorage.getItem("loom_namespace_v1"), seen.posted, seen.reads()]).toEqual(["own", [], 0]);
    } finally {
      delete window.__LOOM_AUTH_DISABLED;
      vi.resetModules();
    }
  });

  it("keeps a platform admin's pick in the browser when list_mine fails", async () => {
    const seen = serve("failing");
    useStore.setState({ whoami: as(["PLATFORM_ADMIN"]) as never, identity: here });
    savePick("own");
    await settle();
    expect([localStorage.getItem("loom_namespace_v1"), seen.posted, seen.reads()]).toEqual(["own", [], 1]);
  });
});

describe("losing the platform admin role", () => {
  it("drops only the reached rows, keeping a grant list_mine later named on the same namespace", () => {
    const own = { namespace: "own", role: "admin", status: "active" } as never;
    const grant = { namespace: "group-b", role: "writer", status: "active" } as never;
    const reached = { namespace: "group-b", role: "jwt", kind: "memory" } as never;
    const who = { authenticated: true, subject: "ada", org: "dev", namespaces: ["own"] };
    useStore.setState({ whoami: { ...who, roles: ["PLATFORM_ADMIN"] }, myNamespaces: [own], reachedNamespaces: [] });
    useStore.getState().addReachedNamespace(reached);
    // A grant arrived since: list_mine now names group-b, so its own row stands.
    useStore.getState().setMyNamespaces([own, grant]);
    useStore.getState().setWhoami({ ...who, roles: ["ADMIN"] });
    expect(useStore.getState()).toMatchObject({ myNamespaces: [own, grant], reachedNamespaces: [] });
    useStore.setState({ whoami: null, myNamespaces: null });
  });
});
