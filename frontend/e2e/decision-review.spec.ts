import { expect, test } from "@playwright/test";
import { violations } from "./axe";
import { decisionReviewed, installApi, meetingDecision, posted } from "./fixtures";

// A person who took part in a meeting confirms a decision mined from it in the memory
// drawer, against a mocked API: Confirm takes Verify's place, sends the hash of the text the
// drawer shows, and the toast's Undo withdraws the confirmation.

const KEY = "decision:redis";
const OPEN = `/memories?memory=${encodeURIComponent(KEY)}`;

test("a participant confirms a meeting decision as written, and Undo withdraws it", async ({ page }) => {
  await installApi(page);
  const reviews: Record<string, unknown>[] = [];
  let decision = meetingDecision(KEY);
  await page.route("**/v1/memory.get", (r) => r.fulfill({ json: decision }));
  await page.route("**/v1/decision.review", (r) => {
    const call = posted(r);
    reviews.push(call);
    const answer = decisionReviewed(decision, call);
    decision = meetingDecision(KEY, {
      confirmation: answer.confirmation,
      review_actions: call.action === "confirm" ? ["withdraw"] : ["confirm"],
      caller_review: call.action === "confirm" ? "confirm" : "",
    });
    return r.fulfill({ json: answer });
  });
  await page.goto(OPEN);
  const drawer = page.getByRole("dialog", { name: KEY });
  const confirm = drawer.getByRole("button", { name: "Confirm" });
  await expect(confirm).toBeVisible();
  await drawer.getByRole("button", { name: "More actions" }).click();
  await expect(page.getByRole("menuitem", { name: "Verify" })).toHaveCount(0);
  await page.keyboard.press("Escape");
  expect(await violations(page)).toEqual([]);

  await confirm.click();
  const toast = page.locator("[data-toast-viewport] [data-toast-kind]").filter({
    hasText: "Confirmed. Shown as confirmed by you (participant).",
  });
  await expect(toast).toBeVisible();
  expect(reviews[0]).toMatchObject({
    memory_id: decision.memory_id,
    action: "confirm",
    if_match_sha256: meetingDecision(KEY).content_sha256,
  });
  await expect(drawer.getByRole("button", { name: "Withdraw my confirmation" })).toBeVisible();

  await toast.getByRole("button", { name: "Undo" }).click();
  await expect(
    page.locator("[data-toast-viewport] [data-toast-kind]").filter({ hasText: "Confirmation withdrawn." }),
  ).toBeVisible();
  expect(reviews[1]).toMatchObject({ memory_id: decision.memory_id, action: "withdraw" });
  expect(reviews[1]).not.toHaveProperty("if_match_sha256");
  await expect(drawer.getByRole("button", { name: "Confirm" })).toBeVisible();
});
