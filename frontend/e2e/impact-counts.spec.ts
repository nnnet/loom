import { expect, test, type Page } from "@playwright/test";
import { installApi, posted } from "./fixtures";

// How many memories rest on a key, said before a person changes it: in the drawer's edit
// Alert and Delete confirm and under each side of a conflict. Each count is memory.backlinks
// with `limit: 1`; a namespace whose probe says it holds no watched edge reads none.

// The first row the fixture's Memories list holds, which its memory.get answers.
const ROW = "alerts/2026-09-19/0000";

/** The probe says whether the namespace may hold a watched edge (`edges`); every count
 *  answers 12. The bodies of the memory.backlinks calls are returned. */
async function answerCounts(page: Page, edges: boolean): Promise<Record<string, unknown>[]> {
  const counts: Record<string, unknown>[] = [];
  await page.route("**/v1/memory.health", (r) =>
    r.fulfill({
      json: { staleness: { upstream_flagged: 0, upstream_flagged_lower_bound: false, upstream_edges: edges } },
    }),
  );
  await page.route("**/v1/memory.backlinks", (r) => {
    counts.push(posted(r));
    return r.fulfill({ json: { found: true, links_in: [], links_out: [], dependents_total: 12 } });
  });
  return counts;
}

/** One conflict in the Review queue: decisions/db against decisions/db-old. */
async function answerConflict(page: Page) {
  await page.route("**/v1/conflicts.list", (r) => {
    const body = posted(r);
    if (body.count_only) return r.fulfill({ json: { rows: [], total: 1 } });
    if (body.keys_only) return r.fulfill({ json: { rows: [], keys: ["decisions/db"] } });
    const row = {
      memory_id: "m-db",
      memory_key: "decisions/db",
      memory_type: "semantic",
      value: "We stay on Postgres.",
      version: 3,
      pinned: false,
      created_at: "2026-12-12T10:00:00Z",
      conflict_with: ["m-db-old"],
      content_sha256: "",
    };
    return r.fulfill({ json: { rows: [row], next_before_version: null } });
  });
  await page.route("**/v1/memory.get_by_id", (r) =>
    r.fulfill({
      json: {
        found: true,
        memory_id: "m-db-old",
        memory_key: "decisions/db-old",
        value: "We move to MySQL.",
        version: 2,
        pinned: false,
        created_at: "2026-12-11T10:00:00Z",
        agent: "planner",
        user_id: "-",
        session_id: "-",
      },
    }),
  );
}

/** Open the list's first row, then its editor, then its Delete confirm, each left by Cancel,
 *  checking what each says of the count: `said` names the editor's Alert and the confirm's
 *  line, or is null where they say nothing of it. */
async function editThenDelete(page: Page, said: { edit: string; remove: string } | null) {
  await page.locator(`[data-memory-key="${ROW}"]`).first().click();
  const drawer = page.getByRole("dialog", { name: ROW });
  await drawer.getByRole("button", { name: "Edit", exact: true }).click();
  const editor = drawer.locator("section").filter({ has: page.getByRole("textbox", { name: "Memory value" }) });
  await expect(editor).toBeVisible();
  if (said) await expect(editor.getByText(said.edit)).toBeVisible();
  else await expect(editor.getByText(/rests? on this/)).toHaveCount(0);
  await editor.getByRole("button", { name: "Cancel" }).click();
  await drawer.getByRole("button", { name: "Delete", exact: true }).click();
  const confirm = page.getByRole("dialog", { name: `Delete ${ROW}?` });
  await expect(confirm).toContainText("The row gets tombstoned");
  if (said) await expect(confirm).toContainText(said.remove);
  else await expect(confirm).not.toContainText("rest on this");
  await confirm.getByRole("button", { name: "Cancel" }).click();
  await drawer.getByRole("button", { name: "Close inspector" }).click();
}

test("the edit Alert, the Delete confirm and each side of a conflict say how many memories rest on the key", async ({
  page,
}) => {
  await installApi(page, { memoryRows: 1 });
  const counts = await answerCounts(page, true);
  await answerConflict(page);
  await page.goto("/memories");
  await editThenDelete(page, {
    edit: "12 memories rest on this; saving new wording flags them.",
    remove: "12 memories rest on this and will be flagged.",
  });

  await page.getByRole("link", { name: /^Review queue/ }).click();
  await expect(page.getByText("We move to MySQL.")).toBeVisible();
  await expect(page.getByText("12 memories rest on this", { exact: true })).toHaveCount(2);
  // One count per key, each reading one link of each list.
  expect(counts.map((c) => c.memory_key).sort()).toEqual([ROW, "decisions/db", "decisions/db-old"].sort());
  for (const c of counts) expect(c).toMatchObject({ limit: 1, agent: "-" });
});

test("where the namespace holds no watched edge, no surface reads a count", async ({ page }) => {
  await installApi(page, { memoryRows: 1 });
  const counts = await answerCounts(page, false);
  await answerConflict(page);
  const probed = page.waitForResponse("**/v1/memory.health");
  await page.goto("/memories");
  // What the probe answered decides every count read after it.
  await probed;
  await editThenDelete(page, null);

  await page.getByRole("link", { name: /^Review queue/ }).click();
  await expect(page.getByText("We move to MySQL.")).toBeVisible();
  await page.waitForLoadState("networkidle");
  await expect(page.getByText(/rests? on this/)).toHaveCount(0);
  expect(counts).toEqual([]);
});
