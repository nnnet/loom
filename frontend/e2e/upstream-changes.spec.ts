import { expect, test, type Page } from "@playwright/test";
import { violations } from "./axe";
import {
  installApi,
  memoryDetail,
  mineAs,
  NAMESPACE,
  posted,
  type UpstreamChangeFixture,
  upstreamChange,
} from "./fixtures";

// The Review queue's Upstream changes tab against a mocked API: when the tab shows, what a
// settle does to the list and the focus, a re-list that started before a settle, one
// upstream's 100 rows settled together, the paging across upstreams, superseded and expired
// upstreams, a removal, a viewer's view, and an Edit from one group that settles the row's
// other note too.

const TAB = "/admin/review_queue?tab=upstream";
const KIND = "upstream_changed";
const LOADING = "Loading upstream changes";
/** The tab's polite live region, which announces a settle's progress and result. */
const LIVE = "p[aria-live='polite']";

interface Entry {
  kind: string;
  target_key: string;
  ref: string;
  agent: string;
  user_id: string;
  session_id: string;
  upstream: UpstreamChangeFixture;
  upstream_changed_rows: number;
  upstream_dependents_flagged: number;
}

/** The row at `key` resting on the upstream `over` describes (by default `assumption/pg`,
 *  revised), which flags `flagged` rows for the reader. */
function entry(key: string, over: Partial<UpstreamChangeFixture> = {}, flagged = 1): Entry {
  return {
    kind: KIND,
    target_key: key,
    ref: `m-${key}`,
    agent: "planner",
    user_id: "-",
    session_id: "-",
    upstream: upstreamChange(key, over),
    upstream_changed_rows: 1,
    upstream_dependents_flagged: flagged,
  };
}

/** `entries` of `rows` rows at `<prefix><i>`, all on the upstream `over` describes. */
const entries = (prefix: string, rows: number, over: Partial<UpstreamChangeFixture>, flagged: number) =>
  Array.from({ length: rows }, (_, i) => entry(`${prefix}${String(i).padStart(3, "0")}`, over, flagged));

/** namespace.worklist's answer: `rows`, of `total` notes on `groups` changed upstreams. */
const worklist = (rows: Entry[], total = rows.length, groups = new Set(rows.map((e) => e.upstream.key)).size) => ({
  kinds: [{ kind: KIND, total, capped: false, groups_total: groups }],
  entries: rows,
});

/** memory.link's answer: the edge the call names, settled on the listed row at its key. */
function linked(call: Record<string, unknown>, rows: Entry[]) {
  const e = rows.find((r) => r.target_key === call.from_key && r.upstream.key === call.to_key);
  const settled = e && {
    upstream_key: e.upstream.key,
    relation: e.upstream.relation,
    change: e.upstream.change,
    changed_at: e.upstream.changed_at,
    rows: [{ memory_id: e.ref, agent: e.agent, user_id: e.user_id, session_id: e.session_id }],
  };
  return {
    linked: true,
    from_key: call.from_key,
    to_key: call.to_key,
    relation: call.relation,
    ...(call.successor_key ? { repointed_to: call.successor_key } : {}),
    notes_settled: settled ? [settled] : [],
  };
}

/** memory.health's upstream counts, as the tab's probe reads them. */
const counted = (flagged: number | null, lowerBound: boolean, edges: boolean | null) => ({
  upstream_flagged: flagged,
  upstream_flagged_lower_bound: lowerBound,
  upstream_edges: edges,
});

/** Notes wait (the probe), each read of the tab's list answers `list(n, body)` with n
 *  counting those reads from 1, and memory.link settles what `rows` lists. The bodies of
 *  both are recorded. Another kind's worklist read (the badge's draft count) falls through
 *  to the fixture. */
async function serveTab(
  page: Page,
  list: (n: number, body: Record<string, unknown>) => unknown,
  rows: Entry[],
): Promise<{ reads: Record<string, unknown>[]; links: Record<string, unknown>[] }> {
  const reads: Record<string, unknown>[] = [];
  const links: Record<string, unknown>[] = [];
  await page.route("**/v1/memory.health", (r) => r.fulfill({ json: { staleness: counted(2, false, true) } }));
  await page.route("**/v1/namespace.worklist", async (r) => {
    const body = posted(r);
    if (!(Array.isArray(body.kinds) && body.kinds.includes(KIND))) return r.fallback();
    reads.push(body);
    await r.fulfill({ json: await list(reads.length, body) });
  });
  await page.route("**/v1/memory.link", (r) => {
    const body = posted(r);
    links.push(body);
    return r.fulfill({ json: linked(body, rows) });
  });
  return { reads, links };
}

const panelOf = (page: Page) => page.getByRole("tabpanel", { name: /Upstream changes/ });

// The tab shows while notes wait (a count above 0, a count cut short, a null count) and
// whenever the address names it; it is hidden when none waits.
const PROBES: [string, ReturnType<typeof counted>, string, boolean][] = [
  ["notes wait", counted(3, false, true), "", true],
  ["the count was cut short", counted(0, true, true), "", true],
  ["the count is null", counted(null, false, null), "", true],
  ["the address names it", counted(0, false, false), "?tab=upstream", true],
  ["none waits", counted(0, false, true), "", false],
];
for (const [when, staleness, query, shown] of PROBES) {
  test(`the Upstream changes tab ${shown ? "shows" : "is hidden"} when ${when}`, async ({ page }) => {
    await installApi(page);
    await page.route("**/v1/memory.health", (r) => r.fulfill({ json: { staleness } }));
    const probed = page.waitForResponse("**/v1/memory.health");
    await page.goto(`/admin/review_queue${query}`);
    await probed;
    const tab = page.getByRole("tab", { name: /Upstream changes/ });
    if (!shown) {
      await page.waitForLoadState("networkidle");
      await expect(page.getByRole("tab", { name: /Conflicts/ })).toBeVisible();
      await expect(tab).toHaveCount(0);
      return;
    }
    await expect(tab).toBeVisible();
    // Named by the address, it opens even with nothing to settle, and says so.
    if (query) await expect(panelOf(page).getByText("Nothing here rests on a change any more")).toBeVisible();
  });
}

test("a settle removes its row at once and puts the focus on the next row's Open; a re-list that started before a settle does not bring its row back", async ({
  page,
}) => {
  await installApi(page);
  const before = [entry("decisions/db", {}, 2), entry("decisions/cache", {}, 2)];
  // Flagged since, and carried only by the re-list after the settle: its row shows once that
  // re-list has landed.
  const later = entry("decisions/plan", { key: "assumption/region", memory_id: "up-region" });
  let releaseFirst = () => {};
  const first = new Promise<void>((r) => (releaseFirst = r));
  let releaseRelist = () => {};
  const relisted = new Promise<void>((r) => (releaseRelist = r));
  const { reads, links } = await serveTab(
    page,
    async (n) => {
      // The first read and the re-list are each held, so what shows while they run can be
      // read. Every read answers as a replica that has seen no settle.
      await (n === 1 ? first : relisted);
      return worklist(n === 1 ? before : [...before, later]);
    },
    before,
  );
  await page.goto(TAB);
  const panel = panelOf(page);
  await expect(panel.getByRole("status", { name: LOADING })).toBeVisible();
  releaseFirst();
  await expect(panel.getByText("Memories that rest on a memory that changed.")).toBeVisible();
  await expect(
    panel.getByRole("heading", { name: "assumption/pg was revised on 12 Dec by bob; 2 memories rest on it" }),
  ).toBeVisible();

  // One row with no other writer's row at its key settles at once, with no confirm.
  await panel
    .getByRole("button", { name: "Still holds after this change: decisions/db, upstream assumption/pg" })
    .click();
  await expect(panel.getByRole("button", { name: "Open decisions/db" })).toHaveCount(0);
  await expect(panel.getByRole("button", { name: "Open decisions/cache" })).toBeFocused();
  await expect(
    panel.getByRole("heading", { name: "assumption/pg was revised on 12 Dec by bob; 1 memory rests on it" }),
  ).toBeVisible();
  await expect(panel.locator(LIVE)).toHaveText("1 re-affirmed");
  expect(links).toHaveLength(1);
  expect(links[0]).toMatchObject({
    org: "dev",
    namespace: NAMESPACE,
    from_key: "decisions/db",
    to_key: "assumption/pg",
    relation: "depends_on",
    reaffirm: true,
  });
  expect(links[0]).not.toHaveProperty("successor_key");

  // The re-list runs in the background: while it is held the list stays, with no skeleton,
  // and keeps the focus.
  await expect.poll(() => reads.length).toBe(2);
  await expect(panel.getByRole("status", { name: LOADING })).toHaveCount(0);
  await expect(panel.getByRole("button", { name: "Open decisions/cache" })).toBeFocused();
  // The last row is settled after the re-list started; its group leaves, and the empty line
  // takes the focus.
  await panel
    .getByRole("button", { name: "Still holds after this change: decisions/cache, upstream assumption/pg" })
    .click();
  await expect(panel.getByText("Nothing here rests on a change any more")).toBeFocused();
  expect(links.map((l) => l.from_key)).toEqual(["decisions/db", "decisions/cache"]);

  // The re-list answers with both settled rows; neither comes back, and the row flagged since
  // shows.
  releaseRelist();
  await expect(panel.getByRole("button", { name: "Open decisions/plan" })).toBeVisible();
  await expect(panel.getByRole("button", { name: "Open decisions/db" })).toHaveCount(0);
  await expect(panel.getByRole("button", { name: "Open decisions/cache" })).toHaveCount(0);
});

test("a viewer lists the changes, compares, opens the upstream at the two compared versions and opens a row, and has no live settle button", async ({
  page,
}) => {
  await installApi(page, { viewer: true, mine: mineAs("viewer") });
  const rows = [entry("decisions/db")];
  const { links } = await serveTab(page, () => worklist(rows), rows);
  // The upstream's two versions for Compare, and the row for Open.
  await page.route("**/v1/memory.get", (r) => {
    const body = posted(r);
    const key = String(body.memory_key);
    if (key !== "assumption/pg") return r.fulfill({ json: memoryDetail(key) });
    const value = body.version === "100" ? "Writers take a row lock per event." : "Writers take an advisory lock.";
    return r.fulfill({ json: memoryDetail(key, { memory_id: "up-pg", value }) });
  });
  // The upstream's History: the current version, one between, and the one the row stood behind.
  const version = (n: number, day: string, value: string) => ({
    memory_id: "up-pg",
    version: n,
    version_text: String(n),
    value,
    content_sha256: `s${n}`,
    created_at: "2026-12-03T09:00:00Z",
    written_at: `2026-12-${day}T09:00:00Z`,
    tombstoned_at: null,
    redacted_at: null,
    source_trace: "",
    status: "active",
    conflict_with: [],
    tags: [],
  });
  await page.route("**/v1/memory.history", (r) =>
    r.fulfill({
      json: {
        rows: [
          version(200, "12", "Writers take an advisory lock."),
          version(150, "07", "Writers take a table lock."),
          version(100, "03", "Writers take a row lock per event."),
        ],
      },
    }),
  );
  await page.goto(TAB);
  const panel = panelOf(page);
  const still = panel.getByRole("button", {
    name: "Still holds after this change: decisions/db, upstream assumption/pg",
  });
  await expect(still).toHaveAttribute("aria-disabled", "true");
  await expect(panel.getByRole("button", { name: "Edit decisions/db" })).toHaveAttribute("aria-disabled", "true");
  expect(await violations(page)).toEqual([]);
  await still.click({ force: true });

  await panel.getByRole("button", { name: "Compare assumption/pg" }).click();
  const compared = panel.getByTestId("revision-compare");
  await expect(compared.getByTestId("revision-compare-header").first()).toContainText("the text of 3 Dec by alice");
  await expect(compared.getByTestId("revision-compare-header").last()).toContainText("the text of 12 Dec by bob");
  await expect(compared.getByText("Writers take a row lock per event.")).toBeVisible();
  await expect(compared.getByText("Writers take an advisory lock.")).toBeVisible();

  // Open upstream opens the upstream's History with the step's two versions ticked: the
  // current one and the one the row stood behind, not the one between.
  await panel.getByRole("button", { name: "Open upstream assumption/pg" }).click();
  const upstream = page.getByRole("dialog", { name: "assumption/pg" });
  const ticks = upstream.getByRole("checkbox", { name: /^Compare / });
  await expect(ticks).toHaveCount(3);
  await expect(ticks.nth(0)).toBeChecked();
  await expect(ticks.nth(1)).not.toBeChecked();
  await expect(ticks.nth(2)).toBeChecked();
  await expect(upstream.getByTestId("revision-compare")).toContainText("Writers take a row lock per event.");
  await upstream.getByRole("button", { name: "Close inspector" }).click();

  await panel.getByRole("button", { name: "Open decisions/db" }).click();
  await expect(page.getByRole("dialog", { name: "decisions/db" })).toContainText(
    "We stay on Postgres for the event store.",
  );
  expect(links).toEqual([]);
});

test("120 rows on one upstream show 100 in one group; its step settles them together with its progress, and the re-list shows the other 20", async ({
  page,
}) => {
  await installApi(page);
  const listed = entries("decisions/d", 100, {}, 120);
  const rest = entries("decisions/e", 20, {}, 20);
  const { reads } = await serveTab(page, (n) => (n === 1 ? worklist(listed, 120) : worklist(rest)), listed);
  // Registered later, so it answers first: the first 8 settles answer at once and the rest
  // wait, so the progress can be read in the middle of the run.
  const links: string[] = [];
  let release = () => {};
  const held = new Promise<void>((r) => (release = r));
  await page.route("**/v1/memory.link", async (r) => {
    const call = posted(r);
    links.push(String(call.from_key));
    if (links.length > 8) await held;
    await r.fulfill({ json: linked(call, listed) });
  });
  await page.goto(TAB);
  const panel = panelOf(page);
  const group = panel.getByRole("region", {
    name: "assumption/pg was revised on 12 Dec by bob; 120 memories rest on it",
  });
  await expect(group.getByText("Stood behind the text of 3 Dec by alice · 100 memories")).toBeVisible();
  await expect(group.getByRole("button", { name: /^Open decisions\// })).toHaveCount(100);
  // The page already holds as many of its rows as a page can.
  await expect(panel.getByRole("button", { name: /^Show only this upstream/ })).toHaveCount(0);

  await group
    .getByRole("button", { name: "Still holds after this change, for these 100 memories, upstream assumption/pg" })
    .click();
  const confirm = page.getByRole("dialog", { name: "Still holds after this change?" });
  await expect(confirm).toContainText("Do these 100 memories still hold?");
  await confirm.getByRole("button", { name: "Still holds", exact: true }).click();
  await expect(panel.locator(LIVE)).toHaveText("8 of 100 re-affirmed");
  release();
  await expect(panel.locator(LIVE)).toHaveText("100 re-affirmed");
  expect(new Set(links).size).toBe(100);

  const remaining = panel.getByRole("region", {
    name: "assumption/pg was revised on 12 Dec by bob; 20 memories rest on it",
  });
  await expect(remaining.getByRole("button", { name: /^Open decisions\// })).toHaveCount(20);
  await expect(remaining.getByRole("button", { name: "Open decisions/e000" })).toBeVisible();
  expect(reads).toHaveLength(2);
});

test("three changed upstreams all show; Show only this upstream lists one alone, and Back to all upstreams returns to the three", async ({
  page,
}) => {
  await installApi(page);
  const a = { key: "assumption/a", memory_id: "up-a" };
  const b = { key: "assumption/b", memory_id: "up-b", changed_at: "2026-12-11 14:05:00" };
  const c = { key: "assumption/c", memory_id: "up-c", changed_at: "2026-12-10 14:05:00" };
  // A page of 100 spread across the three as the server spreads it: all of c's 5 and b's
  // 40, and 55 of a's 150.
  const all = [...entries("plans/a", 55, a, 150), ...entries("plans/b", 40, b, 40), ...entries("plans/c", 5, c, 5)];
  const onlyA = entries("plans/a", 100, a, 150);
  const { reads } = await serveTab(
    page,
    (_n, body) => (body.upstream_key === "assumption/a" ? worklist(onlyA, 150) : worklist(all, 195)),
    [],
  );
  await page.goto(TAB);
  const panel = panelOf(page);
  const groups = panel.getByRole("region", { name: /rests? on it$/ });
  await expect(panel.getByText("3 of 3 changed upstreams, newest change first")).toBeVisible();
  await expect(groups).toHaveCount(3);
  // Only a's group shows fewer of its rows than a page holds.
  const showOnly = panel.getByRole("button", { name: /^Show only this upstream/ });
  await expect(showOnly).toHaveCount(1);
  await expect(showOnly).toHaveText("Show only this upstream (100 of 150)");

  await showOnly.click();
  await expect(panel.getByText("assumption/a: 100 of 150 memories")).toBeVisible();
  await expect(groups).toHaveCount(1);
  await expect(groups.getByRole("button", { name: /^Open plans\/a/ })).toHaveCount(100);
  expect(reads.at(-1)).toMatchObject({ upstream_key: "assumption/a" });
  expect(new URL(page.url()).searchParams.get("upstream")).toBe("assumption/a");

  await panel.getByRole("button", { name: "Back to all upstreams" }).click();
  await expect(groups).toHaveCount(3);
  expect(reads.at(-1)).not.toHaveProperty("upstream_key");
  expect(new URL(page.url()).searchParams.get("upstream")).toBeNull();
});

test("a superseded upstream names its replacement, compares against it, offers resting on it first, and re-points every row after a confirm that counts other writers' rows", async ({
  page,
}) => {
  await installApi(page);
  const successor = { key: "assumption/pg2", memory_id: "up-pg2", agent: "planner", user_id: "-", session_id: "-" };
  const replaced = { change: "superseded" as const, successor, version_now: null };
  const rows = [
    entry("decisions/db", { ...replaced, also_settles_other_writers: 1 }, 2),
    entry("decisions/cache", replaced, 2),
  ];
  const { links } = await serveTab(page, () => worklist(rows), rows);
  await page.route("**/v1/memory.get", (r) => {
    const key = String(posted(r).memory_key);
    if (key !== "assumption/pg") return r.fulfill({ json: memoryDetail(key) });
    const superseded = { value: "Writers take a row lock per event.", status: "superseded", superseded_by: "up-pg2" };
    return r.fulfill({ json: memoryDetail(key, { memory_id: "up-pg", ...superseded }) });
  });
  await page.route("**/v1/memory.get_by_id", (r) =>
    r.fulfill({ json: { ...memoryDetail("assumption/pg2", { value: "Writers take an advisory lock." }), version: 1 } }),
  );
  await page.goto(TAB);
  const panel = panelOf(page);
  const group = panel.getByRole("region", {
    name: "assumption/pg was superseded on 12 Dec by bob; 2 memories rest on it; replaced by assumption/pg2",
  });
  await expect(group.getByRole("button", { name: "assumption/pg2", exact: true })).toBeVisible();

  // Compare: the text the rows rested on against the text that replaced it.
  await group.getByRole("button", { name: "Compare assumption/pg" }).click();
  await expect(group.getByRole("button", { name: "assumption/pg2 (what replaced it)" })).toBeVisible();
  await expect(group.getByText("Writers take a row lock per event.")).toBeVisible();
  await expect(group.getByText("Writers take an advisory lock.")).toBeVisible();

  // Resting on the replacement comes before keeping the old upstream, for the step and for
  // each row.
  const names = await group
    .getByRole("button")
    .evaluateAll((buttons) => buttons.map((b) => b.getAttribute("aria-label") ?? b.textContent ?? ""));
  const before = (first: string, second: string) => {
    expect(names).toContain(first);
    expect(names.indexOf(first)).toBeLessThan(names.indexOf(second));
  };
  before(
    "Rest on assumption/pg2 instead, for these 2 memories, upstream assumption/pg",
    "Still holds; keep resting on assumption/pg, for these 2 memories, upstream assumption/pg",
  );
  before("Rest on assumption/pg2 instead: decisions/db", "Still holds; keep resting on assumption/pg: decisions/db");

  // Open upstream shows the superseded row, its replacement one click away.
  await group.getByRole("button", { name: "Open upstream assumption/pg" }).click();
  const drawer = page.getByRole("dialog", { name: "assumption/pg" });
  await expect(drawer.getByRole("button", { name: "assumption/pg2", exact: true })).toBeVisible();
  await expect(drawer.getByText("Superseded by")).toBeVisible();
  await drawer.getByRole("button", { name: "Close inspector" }).click();

  // The step re-points both rows, after a confirm that counts every row at their keys.
  await group
    .getByRole("button", { name: "Rest on assumption/pg2 instead, for these 2 memories, upstream assumption/pg" })
    .click();
  const confirm = page.getByRole("dialog", { name: "Rest on assumption/pg2 instead?" });
  await expect(confirm).toContainText(
    "All 3 rows at these keys, 1 of them written by others, will rest on assumption/pg2 from now on",
  );
  await confirm.getByRole("button", { name: "Rest on it instead" }).click();
  await expect(panel.getByText("decisions/db: Now rests on assumption/pg2.")).toBeVisible();
  await expect(panel.getByText("decisions/cache: Now rests on assumption/pg2.")).toBeVisible();
  await expect(group).toHaveCount(0);
  expect(links.map((l) => `${l.from_key} -> ${l.successor_key}`).sort()).toEqual([
    "decisions/cache -> assumption/pg2",
    "decisions/db -> assumption/pg2",
  ]);
});

test("an expired upstream names no writer, has no Compare and removes its link after a confirm; a replacement the reader cannot read leaves only Still holds, which asks first when another writer's row shares the key", async ({
  page,
}) => {
  await installApi(page);
  const rows = [
    entry("plans/q1", {
      key: "assumption/region",
      memory_id: "up-region",
      change: "expired",
      changed_by: null,
      changed_at: "2026-12-10 00:00:00",
      version_now: null,
    }),
    entry("decisions/old", {
      key: "assumption/old",
      memory_id: "up-old",
      change: "superseded",
      changed_at: "2026-12-09 12:00:00",
      version_now: null,
      also_settles_other_writers: 1,
    }),
  ];
  const { links } = await serveTab(page, () => worklist(rows), rows);
  await page.route("**/v1/memory.get", (r) =>
    r.fulfill({ json: memoryDetail(String(posted(r).memory_key), { value: "Nightly batch loads." }) }),
  );
  await page.goto(TAB);
  const panel = panelOf(page);

  const expired = panel.getByRole("region", {
    name: "assumption/region stopped being valid on 10 Dec; 1 memory rests on it",
  });
  await expect(expired.getByText("The text did not change; it stopped being valid on 10 Dec.")).toBeVisible();
  await expect(expired.getByRole("button", { name: "Compare assumption/region" })).toHaveCount(0);

  // A removal asks first, even for one row with no other writer's row at its key.
  await expired.getByRole("button", { name: "No longer rests on assumption/region: plans/q1" }).click();
  const removal = page.getByRole("dialog", { name: "No longer rests on assumption/region?" });
  await expect(removal).toContainText(
    "The link to assumption/region goes for every row at this key: 1 row, 0 of them written by others",
  );
  expect(links).toEqual([]);
  await removal.getByRole("button", { name: "Remove the link" }).click();
  await expect(expired).toHaveCount(0);
  await expect(panel.locator(LIVE)).toHaveText("1 removed");
  expect(links).toHaveLength(1);
  expect(links[0]).toMatchObject({
    namespace: NAMESPACE,
    from_key: "plans/q1",
    to_key: "assumption/region",
    relation: "depends_on",
    tombstone: true,
  });
  expect(links[0]).not.toHaveProperty("reaffirm");

  const gone = panel.getByRole("region", {
    name: "assumption/old was superseded on 9 Dec by bob; 1 memory rests on it",
  });
  await gone.getByRole("button", { name: "Compare assumption/old" }).click();
  await expect(gone.getByText("The text of 3 Dec by alice", { exact: true })).toBeVisible();
  await expect(gone.getByText("Nightly batch loads.")).toBeVisible();
  await expect(
    gone.getByText(
      "Replaced by a memory that is gone or that you cannot read; this link keeps resting on assumption/old.",
    ),
  ).toBeVisible();
  await expect(gone.getByRole("button", { name: /^Rest on |keep resting on/ })).toHaveCount(0);

  // Its one row's key holds another writer's row, so its Still holds asks first.
  await expect(gone.getByText("+1 row of other writers at this key")).toBeVisible();
  await gone
    .getByRole("button", { name: "Still holds after this change: decisions/old, upstream assumption/old" })
    .click();
  const confirm = page.getByRole("dialog", { name: "Still holds after this change?" });
  await expect(confirm).toContainText(
    "This settles the note on every row at this key: 2 rows, 1 of them written by others.",
  );
  expect(links).toHaveLength(1);
  await confirm.getByRole("button", { name: "Still holds", exact: true }).click();
  await expect(gone).toHaveCount(0);
  expect(links[1]).toMatchObject({ from_key: "decisions/old", to_key: "assumption/old", reaffirm: true });
});

test("Still holds in one upstream's group leaves the row's note from its other upstream", async ({ page }) => {
  await installApi(page);
  const rows = [
    entry("decisions/db", { key: "assumption/a", memory_id: "up-a" }),
    entry("decisions/db", { key: "assumption/b", memory_id: "up-b", changed_at: "2026-12-11 09:30:00" }),
  ];
  const { links } = await serveTab(page, () => worklist(rows), rows);
  await page.goto(TAB);
  const panel = panelOf(page);
  const a = panel.getByRole("region", { name: /^assumption\/a was revised/ });
  const b = panel.getByRole("region", { name: /^assumption\/b was revised/ });
  await a.getByRole("button", { name: "Still holds after this change: decisions/db, upstream assumption/a" }).click();
  await expect(a).toHaveCount(0);
  await expect(b.getByRole("button", { name: "Open decisions/db" })).toBeVisible();
  // A group that leaves hands the focus to the next group's header.
  await expect(b.getByRole("heading")).toBeFocused();
  expect(links).toHaveLength(1);
  expect(links[0]).toMatchObject({ from_key: "decisions/db", to_key: "assumption/a", reaffirm: true });
});

test("Edit from one upstream's group names the other above Save, re-points the replaced upstream first, and the save settles both notes", async ({
  page,
}) => {
  await installApi(page);
  const a2 = { key: "assumption/a2", memory_id: "up-a2", agent: "planner", user_id: "-", session_id: "-" };
  const rows = [
    entry("decisions/db", {
      key: "assumption/a",
      memory_id: "up-a",
      change: "superseded",
      successor: a2,
      version_now: null,
    }),
    entry("decisions/db", { key: "assumption/b", memory_id: "up-b", changed_at: "2026-12-11 09:30:00" }),
  ];
  // Flagged after the save, and carried only by the re-lists after it: its row shows once one
  // of them has landed.
  const later = entry("decisions/plan", {
    key: "assumption/c",
    memory_id: "up-c",
    changed_at: "2026-12-14 09:00:00",
    since: "2026-12-14 08:30:00",
  });
  const { links } = await serveTab(page, (n) => worklist(n === 1 ? rows : [...rows, later]), rows);
  // The drawer's reads answer from before the save too.
  await page.route("**/v1/memory.get", (r) =>
    r.fulfill({ json: memoryDetail("decisions/db", { upstream_changes: rows.map((e) => e.upstream) }) }),
  );
  // The new version, in epoch nanoseconds, written after every note's `since`.
  await page.route("**/v1/memory.set", (r) =>
    r.fulfill({ json: { version: Date.UTC(2026, 11, 14, 8) * 1e6, pinned: false } }),
  );
  const writes: string[] = [];
  page.on("request", (req) => {
    const op = new URL(req.url()).pathname;
    if (op === "/v1/memory.link" || op === "/v1/memory.set") writes.push(op);
  });
  await page.goto(TAB);
  const panel = panelOf(page);
  await panel
    .getByRole("region", { name: /^assumption\/a was superseded/ })
    .getByRole("button", { name: "Edit decisions/db" })
    .click();

  const drawer = page.getByRole("dialog", { name: "decisions/db" });
  await expect(
    drawer.getByText("This memory also rests on assumption/b (revised 11 Dec). Saving a change settles that too."),
  ).toBeVisible();
  // The editor's own box, beside the one the Upstream changes section shows above it.
  const value = drawer.getByRole("textbox", { name: "Memory value" });
  const editor = drawer.locator("section").filter({ has: page.getByRole("textbox", { name: "Memory value" }) });
  await expect(editor.getByRole("checkbox", { name: "Rest on assumption/a2 instead of assumption/a" })).toBeChecked();
  await value.fill("We stay on Postgres 16 for the event store.");
  await drawer.getByRole("button", { name: "Save new version" }).click();
  await expect(
    page.locator("[data-toast-viewport] [data-toast-kind]").filter({ hasText: "Now rests on assumption/a2; saved" }),
  ).toBeVisible();
  expect(writes).toEqual(["/v1/memory.link", "/v1/memory.set"]);
  expect(links[0]).toMatchObject({
    from_key: "decisions/db",
    to_key: "assumption/a",
    reaffirm: true,
    successor_key: "assumption/a2",
  });
  await drawer.getByRole("button", { name: "Close inspector" }).click();

  // Both notes are settled on the tab, and the re-list the save started, answered from
  // before it, does not bring them back.
  await expect(panel.getByRole("button", { name: "Open decisions/plan" })).toBeVisible();
  await expect(panel.getByRole("button", { name: "Open decisions/db" })).toHaveCount(0);
});
