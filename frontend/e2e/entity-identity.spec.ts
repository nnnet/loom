import { expect, test, type Page, type Route } from "@playwright/test";
import { installApi } from "./fixtures";

// Identity in the dashboard: which stored names read as one entity, and the decisions a
// namespace admin records about them. A decision is always previewed before a reason is
// asked for; a commit can be undone from its toast; the Graph walks again after it; and a
// decision whose author was erased names "a removed account".

const AT = "2026-03-02 10:00:00";
const json = (body: unknown) => ({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
const posted = (route: Route): Record<string, unknown> => {
  const body: unknown = route.request().postDataJSON();
  return body && typeof body === "object" ? (body as Record<string, unknown>) : {};
};

/** Settings → Structure's other reads: the fixture's answer for an op it does not know
 *  carries none of their keys. */
async function answerStructure(page: Page) {
  await page.route("**/v1/memory_schema.list", (route) => route.fulfill(json({ schemas: [] })));
  await page.route("**/v1/profile_schema.get", (route) =>
    route.fulfill(json({ found: false, json_schema: {}, updated_by: "", updated_at: null })),
  );
  await page.route("**/v1/namespace.list_ontology", (route) => route.fulfill(json({ entries: [] })));
  await page.route("**/v1/namespace.list_categories", (route) => route.fulfill(json({ categories: [] })));
  await page.route("**/v1/memory.health", (route) => route.fulfill(json({ identity: { pass_state: "not_needed" } })));
}

/** The walk from a seed: two neighbours, and the names the identity read it through. */
function walkFrom(seed: string) {
  const node = (entity: string) => ({
    entity,
    hop: 1,
    cumulative_weight: 0,
    via_co_occur: 3,
    via_relation: "",
    via_direction: "",
    community_id: null,
    path: [seed, entity],
  });
  const joined = seed === "kubernetes";
  return {
    seed,
    seed_community_id: null,
    nodes: [node("docker"), node("helm")],
    truncated: false,
    ...(joined
      ? { identity: [{ asked: seed, display_name: seed, members_used: ["kubernetes", "k8s"], members_total: 2 }] }
      : {}),
  };
}

/** `k8s` alone until the commit, then joined to `kubernetes`. */
async function answerIdentity(page: Page, decided: { same: boolean }, decides: Record<string, unknown>[]) {
  await page.route("**/v1/facts.traverse", (route) => route.fulfill(json(walkFrom(String(posted(route).seed_entity)))));
  await page.route("**/v1/entity.history", (route) => {
    const body = posted(route);
    if (body.only === "matches")
      return route.fulfill(
        json({ decisions: [], matches: [{ name: "kubernetes", display_name: "kubernetes", degree: 3 }] }),
      );
    const name = String(body.entity ?? "");
    const members = decided.same ? [{ name: "kubernetes" }, { name: "k8s", source: "person", decision_id: "d1" }] : [];
    return route.fulfill(
      json({
        decisions: [],
        upgrade_separated: [],
        entity: {
          name,
          display_name: decided.same ? "kubernetes" : name,
          known: true,
          members: members.length ? members : [{ name }],
          members_total: Math.max(1, members.length),
        },
      }),
    );
  });
  await page.route("**/v1/entity.decide", (route) => {
    const body = posted(route);
    decides.push(body);
    const before = { display_name: "k8s", members: [{ name: "k8s" }], members_total: 1 };
    const after = {
      display_name: "kubernetes",
      members: [{ name: "kubernetes" }, { name: "k8s", source: "person", decision_id: "d1" }],
      members_total: 2,
    };
    if (body.dry_run !== false)
      return route.fulfill(
        json({
          dry_run: true,
          applied: false,
          cluster_before: before,
          cluster_after: after,
          facts_by_name: { k8s: { triples: 4, rows: 3 }, kubernetes: { triples: 9, rows: 6 } },
          facts_no_longer_current: [],
          facts_no_longer_current_total: 0,
        }),
      );
    decided.same = true;
    return route.fulfill(
      json({
        dry_run: false,
        applied: true,
        decision_id: "d1",
        decision: {
          decision_id: "d1",
          decision: "same",
          names: ["k8s", "kubernetes"],
          actor: "e2e@example.com",
          decided_at: AT,
          reason: "one cluster",
        },
        cluster_before: before,
        cluster_after: after,
      }),
    );
  });
}

test("Open identity lands on the Identity section; a same is previewed before a reason, then the Graph walks from the joined node", async ({
  page,
}) => {
  await installApi(page);
  const decides: Record<string, unknown>[] = [];
  await answerIdentity(page, { same: false }, decides);
  await page.goto("/graph?seed=k8s&panel=identity");

  // The address opens the seed's Identity section and puts the focus on it.
  const inspector = page.getByRole("complementary", { name: "Inspector" });
  const heading = inspector.getByText("Identity", { exact: true });
  await expect(heading).toBeVisible();
  await expect(page.locator(":focus")).toContainText("Identity");

  await inspector.getByRole("button", { name: "Same entity as… for k8s" }).click();
  const dialog = page.getByRole("dialog", { name: "Same entity as…" });
  const picker = dialog.getByRole("combobox", { name: "Stored name" });
  await picker.fill("kube");
  await expect(dialog.getByRole("option", { name: /kubernetes/ })).toBeVisible();
  await picker.press("Enter");

  // The preview comes first, from a dry run sent with no reason; Confirm waits for one.
  const preview = dialog.getByTestId("entity-preview");
  await expect(preview.getByRole("region", { name: "Names this joins" })).toContainText("kubernetes");
  await expect(preview).toContainText("9 facts, 6 memories");
  const confirm = dialog.getByRole("button", { name: "Confirm" });
  await expect(confirm).toBeDisabled();
  expect(decides.length).toBeGreaterThan(0);
  expect(decides.every((d) => d.dry_run === true && !d.reason)).toBe(true);
  await dialog.getByRole("textbox", { name: "Reason" }).fill("one cluster");
  await confirm.click();
  await expect(dialog).toBeHidden();
  expect(decides.at(-1)).toMatchObject({ decision: "same", entity: "k8s", other: "kubernetes", dry_run: false });

  // The canvas walks again from the joined node, selects it and gives it the focus.
  const node = page.locator('[role="treeitem"][data-entity="kubernetes"]');
  await expect(node).toHaveAttribute("aria-selected", "true");
  await expect(node).toBeFocused();
  await expect(page.getByTestId("identity-notices")).toContainText("Matched through k8s");
});

test("a decision made in Settings → Structure is undone from its toast", async ({ page }) => {
  await installApi(page);
  const join = {
    mention: "payment.py",
    canonical: "payments.py",
    strategy: "edit",
    strategy_label: "spelling variant",
    confidence: 0.71,
    confidence_band: "low",
  };
  const decides: Record<string, unknown>[] = [];
  const made = {
    decision_id: "d7",
    decision: "different",
    names: ["payment.py", "payments.py"],
    actor: "e2e@example.com",
    decided_at: AT,
    reason: "two modules",
  };
  await answerStructure(page);
  await page.route("**/v1/entity.history", (route) => {
    const body = posted(route);
    if (body.only === "automatic_joins")
      return route.fulfill(json({ decisions: [], automatic_joins: decides.length ? [] : [join] }));
    return route.fulfill(json({ decisions: [], matches: [], automatic_joins: [], upgrade_separated: [] }));
  });
  await page.route("**/v1/entity.decide", (route) => {
    const body = posted(route);
    decides.push(body);
    const revoke = body.decision === "revoke";
    const before = {
      display_name: "payments.py",
      members: [{ name: "payments.py" }, { name: "payment.py" }],
      members_total: 2,
    };
    const apart = { display_name: "payment.py", members: [{ name: "payment.py" }], members_total: 1 };
    const committed = body.dry_run === false;
    return route.fulfill(
      json({
        dry_run: !committed,
        applied: committed,
        decision_id: "d7",
        // A new decision's dry run names none; a revoke's names the one it revokes.
        decision: revoke
          ? { ...made, ...(committed ? { revoked_at: AT, revoked_by: "e2e@example.com" } : {}) }
          : committed
            ? made
            : null,
        cluster_before: revoke ? apart : before,
        cluster_after: revoke ? before : apart,
        facts_by_name: {},
        facts_no_longer_current: [],
        facts_no_longer_current_total: 0,
      }),
    );
  });
  await page.goto("/settings?tab=structure", { waitUntil: "domcontentloaded" });

  const joins = page.getByRole("region", { name: "Automatic joins" });
  await joins.getByRole("button", { name: "Not the same: payment.py and payments.py" }).click();
  const dialog = page.getByRole("dialog", { name: "Not the same" });
  await expect(dialog.getByTestId("entity-preview")).toContainText("Names this separates");
  await dialog.getByRole("textbox", { name: "Reason" }).fill("two modules");
  await dialog.getByRole("button", { name: "Confirm" }).click();
  await expect(joins.getByText("No automatic join to review.")).toBeVisible();

  // The toast's Revoke… opens the revoke of the decision just made, previewed again.
  const toast = page.locator("[data-toast-viewport] [data-toast-kind]").filter({ hasText: "Recorded:" });
  await toast.getByRole("button", { name: "Revoke…" }).click();
  const revoke = page.getByRole("dialog", { name: "Revoke a decision" });
  await expect(revoke.getByTestId("entity-preview")).toContainText("Names this joins");
  await revoke.getByRole("textbox", { name: "Reason" }).fill("one module after all");
  await revoke.getByRole("button", { name: "Confirm" }).click();
  await expect(revoke).toBeHidden();
  expect(decides.at(-1)).toMatchObject({ decision: "revoke", decision_id: "d7", dry_run: false });
});

test("entity-erased-actor: a decision whose author was erased names a removed account and no reason", async ({
  page,
}) => {
  await installApi(page);
  await answerStructure(page);
  await page.route("**/v1/entity.history", (route) => {
    const body = posted(route);
    if (body.only === "decisions")
      return route.fulfill(
        json({
          decisions: [
            {
              decision_id: "e1",
              decision: "not_entity",
              names: ["todo"],
              actor: "<erased>",
              decided_at: AT,
              reason: "",
            },
            {
              decision_id: "e2",
              decision: "different",
              names: ["api-v1", "api-v2"],
              actor: "ana@example.com",
              decided_at: AT,
              reason: "two versions",
              revoked_at: AT,
              revoked_by: "<erased>",
              revoke_reason: "",
            },
          ],
        }),
      );
    return route.fulfill(json({ decisions: [], matches: [], automatic_joins: [], upgrade_separated: [] }));
  });
  await page.goto("/settings?tab=structure", { waitUntil: "domcontentloaded" });

  const decisions = page.getByRole("region", { name: "Decisions", exact: true });
  const erased = decisions.getByRole("listitem").filter({ hasText: "'todo' is not an entity" });
  await expect(erased).toContainText(/A removed account on [^:]+$/);
  const revoked = decisions.getByRole("listitem").filter({ hasText: "api-v1 and api-v2 are not the same" });
  await expect(revoked).toContainText(/Revoked by a removed account on [^:]+$/);
  await expect(decisions).not.toContainText("<erased>");
});
