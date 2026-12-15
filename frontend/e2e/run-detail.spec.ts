import { expect, test } from "@playwright/test";
import { violations } from "./axe";
import { installCoordination, runDetailSeed } from "./coordination";
import { installApi, NAMESPACE } from "./fixtures";

// A run's page shows its code, checks, summary, decisions and questions, in that reading
// order, and a run the viewer cannot read says only what a missing run says.

const SECTIONS = ["Summary", "Checks", "Commits and PRs", "Intents", "Decisions", "Questions"];

test("a run's detail shows each section in order, in the run's own words", async ({ page }) => {
  await installApi(page);
  const calls = await installCoordination(page, { runDetails: { "cc-detail": runDetailSeed(Date.now()) } });
  await page.goto("/runs?run=cc-detail");
  const dialog = page.getByRole("dialog", { name: "Rename Invoice.total to amount" });
  await expect(dialog).toBeVisible();
  await expect(dialog.getByRole("heading", { name: "Questions", level: 3 })).toBeVisible();

  const headings = await dialog.getByRole("heading", { level: 3 }).allTextContents();
  expect(headings.filter((h) => SECTIONS.includes(h))).toEqual(SECTIONS);
  expect(calls["run.get"]?.[0]).toMatchObject({ namespace: NAMESPACE, run_id: "cc-detail" });

  // The head: the closed state, in words, and the run's branch.
  await expect(dialog.locator(".run-state")).toContainText("Completed: ended");
  await expect(dialog.getByText("feat/invoice-rename", { exact: true }).first()).toBeVisible();
  await expect(dialog.getByText("Renamed Invoice.total to amount across billing.")).toBeVisible();
  await expect(dialog.getByText("no passing check")).toBeVisible();
  await expect(dialog.getByText("PR #812 · by branch")).toBeVisible();
  await expect(dialog.getByText("Waiting for PR history: an operator turns it on")).toBeVisible();
  await expect(dialog.getByText("Edited paths are kept for 30 days.")).toBeVisible();
  await expect(dialog.getByText("answered in session")).toBeVisible();
  await expect(dialog.getByRole("button", { name: "Settled by precedent" })).toBeVisible();

  await dialog.getByRole("button", { name: "All check results (2)" }).click();
  await expect(dialog.getByText("ruff check billing")).toBeVisible();
  expect(await violations(page)).toEqual([]);
});

test("a run in a namespace that refuses the read shows the not-found notice", async ({ page }) => {
  await installApi(page);
  await installCoordination(page, { runDetails: {} });
  // The run's namespace refuses: the answer a reader of another namespace gets.
  await page.route("**/v1/run.get", async (route) => {
    const body = route.request().postDataJSON() as { namespace?: string };
    if (body.namespace !== "private") return route.fallback();
    await route.fulfill({
      status: 403,
      json: { detail: { code: "AUTH_INSUFFICIENT", message: "not a reader of this namespace" } },
    });
  });
  await page.goto("/runs?run=x&run_namespace=private");
  await expect(page.getByText("No run you can read has this id.")).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.locator("main")).not.toContainText("private");
  expect(await violations(page)).toEqual([]);
});
