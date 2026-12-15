import { expect, test } from "@playwright/test";
import { violations } from "./axe";
import { installApi, memoryDetail, mineAs, posted, upstreamChange } from "./fixtures";

// The memory drawer's Upstream changes section against a mocked API: the upstreams that
// changed under a row, Still true settling every note on it (a re-read a lagging replica
// answers from before it does not bring them back), and a viewer's drawer, where no edge
// action, Still true or Rests on… is live.

const KEY = "decisions/db";
const OPEN = `/memories?memory=${encodeURIComponent(KEY)}`;
const REVISED = upstreamChange(KEY, { key: "assumption/a", memory_id: "up-a" });
const EXPIRED = upstreamChange(KEY, {
  key: "assumption/region",
  memory_id: "up-region",
  change: "expired",
  changed_by: null,
  changed_at: "2026-12-10 00:00:00",
  version_now: null,
});

test("the drawer lists the upstreams that changed under a row; after Still true a re-read from before it does not bring their notes back", async ({
  page,
}) => {
  await installApi(page);
  // Raised after the verification and carried only by the re-read: its line shows once the
  // re-read has landed.
  const later = upstreamChange(KEY, {
    key: "assumption/c",
    memory_id: "up-c",
    changed_at: "2026-12-14 09:00:00",
    since: "2026-12-14 08:30:00",
  });
  let reads = 0;
  await page.route("**/v1/memory.get", (r) => {
    reads += 1;
    const changes = reads === 1 ? [REVISED, EXPIRED] : [REVISED, EXPIRED, later];
    return r.fulfill({ json: memoryDetail(KEY, { upstream_changes: changes }) });
  });
  const verifies: Record<string, unknown>[] = [];
  await page.route("**/v1/memory.verify", (r) => {
    verifies.push(posted(r));
    return r.fulfill({
      json: {
        found: true,
        changed: true,
        verified_by: "human:e2e@example.com",
        verified_at: "2026-12-14 08:00:00",
        verification: "human",
        content_sha256: memoryDetail(KEY).content_sha256,
      },
    });
  });
  await page.goto(OPEN);
  const drawer = page.getByRole("dialog", { name: KEY });
  const section = drawer.getByRole("region", { name: "Upstream changes" });
  await expect(section.getByText("assumption/a was revised on 12 Dec by bob")).toBeVisible();
  await expect(section.getByText("assumption/region stopped being valid on 10 Dec")).toBeVisible();
  await expect(section.getByText("The text did not change; it stopped being valid on 10 Dec.")).toBeVisible();
  await expect(section.getByRole("button", { name: "Open upstream assumption/a" })).toBeVisible();
  await expect(section.getByRole("button", { name: "Compare assumption/a" })).toBeVisible();
  // An expiry changed no text: nothing to compare.
  await expect(section.getByRole("button", { name: "Compare assumption/region" })).toHaveCount(0);
  await expect(
    section.getByRole("button", { name: "Still holds after this change, upstream assumption/a" }),
  ).toBeVisible();
  await expect(section.getByRole("button", { name: "No longer rests on assumption/region" })).toBeVisible();
  expect(await violations(page)).toEqual([]);

  await section.getByRole("button", { name: "Still true" }).click();
  const confirm = page.getByRole("dialog", { name: "Mark as still true, signed as you?" });
  await expect(confirm).toContainText(
    "This signs the text as verified by you and settles the notes from all 2 changed upstreams.",
  );
  await confirm.getByRole("button", { name: "Still true" }).click();
  await expect(
    page.locator("[data-toast-viewport] [data-toast-kind]").filter({
      hasText: "Marked still true; the notes from 2 changed upstreams are settled.",
    }),
  ).toBeVisible();
  expect(verifies).toHaveLength(1);
  expect(verifies[0]).toMatchObject({ memory_key: KEY, revoke: false });

  // The re-read still names both changes; only the one raised after the verification shows.
  await expect(section.getByText("assumption/c was revised on 14 Dec by bob")).toBeVisible();
  expect(reads).toBe(2);
  await expect(section.getByText("assumption/a was revised on 12 Dec by bob")).toHaveCount(0);
  await expect(section.getByText("assumption/region stopped being valid on 10 Dec")).toHaveCount(0);
});

test("a viewer's drawer lists the changes with no live edge action, Still true or Rests on…", async ({ page }) => {
  await installApi(page, { viewer: true, mine: mineAs("viewer") });
  const retired = upstreamChange(KEY, {
    key: "assumption/r",
    memory_id: "up-r",
    change: "retired",
    changed_at: "2026-12-11 10:00:00",
    version_now: null,
  });
  await page.route("**/v1/memory.get", (r) =>
    r.fulfill({ json: memoryDetail(KEY, { upstream_changes: [REVISED, retired] }) }),
  );
  // The Links section: the row rests on assumption/a.
  await page.route("**/v1/memory.backlinks", (r) =>
    r.fulfill({
      json: {
        found: true,
        links_in: [],
        links_out: [{ memory_key: "assumption/a", relation: "depends_on", created_at: "2026-12-03 09:00:00" }],
      },
    }),
  );
  const links: Record<string, unknown>[] = [];
  await page.route("**/v1/memory.link", (r) => {
    links.push(posted(r));
    return r.fulfill({ json: { linked: true } });
  });
  await page.goto(OPEN);
  const drawer = page.getByRole("dialog", { name: KEY });
  const section = drawer.getByRole("region", { name: "Upstream changes" });
  // Reading stays open to a viewer.
  await expect(section.getByRole("button", { name: "Open upstream assumption/a" })).not.toHaveAttribute(
    "aria-disabled",
    "true",
  );
  await expect(section.getByRole("button", { name: "Compare assumption/a" })).not.toHaveAttribute(
    "aria-disabled",
    "true",
  );
  const unavailable = [
    section.getByRole("button", { name: "Still holds after this change, upstream assumption/a" }),
    section.getByRole("button", { name: "Still holds after this change, upstream assumption/r" }),
    section.getByRole("button", { name: "No longer rests on assumption/r" }),
    section.getByRole("button", { name: "Still true" }),
  ];
  await drawer.getByRole("button", { name: /^Links/ }).click();
  unavailable.push(
    drawer.getByRole("button", { name: "Rests on…" }),
    drawer.getByRole("button", { name: "No longer rests on assumption/a" }),
  );
  for (const button of unavailable) {
    await expect(button).toHaveAttribute("aria-disabled", "true");
    await button.click({ force: true });
  }
  // Rests on… stayed closed: no search box to pick an upstream from.
  await expect(drawer.getByLabel("Find the memory this rests on")).toHaveCount(0);
  expect(links).toEqual([]);
});
