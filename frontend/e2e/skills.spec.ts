import { expect, test, type Page, type Route } from "@playwright/test";
import { violations } from "./axe";
import { installApi, isRecord, NAMESPACE, type InstallOptions } from "./fixtures";

// A skill written on the Skills page: a new skill is saved as a draft, is in the list its
// author returns to, reopens with its text, and is deleted; a draft is saved with a note
// and a run it cites; a draft its author cannot publish is published by a second
// administrator and read by a viewer; and a draft's page marks an operation MCP does not
// serve. Every session in a test reads the skill and the draft count from the same
// in-memory record.

const TEXT = "---\nname: deploy-notes\ndescription: How this team deploys.\n---\n\n# Deploy\n\nShip on a weekday.\n";
const SAVED_AT = "2026-09-20 10:00:00";
const DECIDED_AT = "2026-09-20 11:00:00";
const SHA = "d".repeat(64);
/** The line a session's context lists the skill by, as the server cuts it. */
const LINE = `- ${NAMESPACE}/deploy-notes: How this team deploys.`;

interface Held {
  name: string;
  description: string;
  revision: number;
  content: string;
  /** Who saved the revision. */
  author: string;
  /** The revision that is served; 0 while none is. */
  published: number;
  history: { act: string; revision: number; actor: string; at: string }[];
  /** The operations the revision named when it was saved, as a read answers them. */
  operations?: Record<string, unknown>[];
}

/** The one skill the namespace may hold, and the writes its sessions sent. */
interface Server {
  held: Held | null;
  removalChecked: boolean;
  saves: unknown[];
  deletes: unknown[];
  decisions: unknown[];
}

const newServer = (): Server => ({ held: null, removalChecked: false, saves: [], deletes: [], decisions: [] });

/** Who a session is signed in as, and its role on the namespace. */
interface Session {
  subject: string;
  role: "admin" | "viewer";
}

/** Answers the skill calls of one session from `server`. */
async function installSkills(
  page: Page,
  server: Server = newServer(),
  session: Session = { subject: "e2e@example.com", role: "admin" },
): Promise<Server> {
  const json = (route: Route, body: unknown) =>
    route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(body) });
  const body = (route: Route): Record<string, unknown> => {
    const sent: unknown = route.request().postDataJSON();
    return isRecord(sent) ? sent : {};
  };
  const builtin = { namespace: "", name: "loom", kind: "builtin", description: "What an agent does with loom." };
  const writer = session.role === "admin";
  const draft = (held: Held) => ({
    revision: held.revision,
    content_sha256: SHA,
    author: held.author,
    saved_at: SAVED_AT,
  });

  const hasDraft = (held: Held) => writer && held.published !== held.revision;
  await page.route("**/v1/namespace.worklist", (route) => {
    const { count_only, kinds } = body(route);
    if (!count_only || !Array.isArray(kinds) || !kinds.includes("skill_draft")) return route.fallback();
    const total = server.held && hasDraft(server.held) ? 1 : 0;
    return json(route, {
      kinds: kinds
        .filter((kind) => kind === "skill_draft" || kind === "document_draft")
        .map((kind) => ({ kind, total: kind === "skill_draft" ? total : 0 })),
    });
  });
  await page.route("**/v1/skill.list", (route) => {
    const held = server.held;
    // A draft is a writer's to see: any other reader lists what is published.
    const rows =
      held && (writer || held.published)
        ? [
            {
              namespace: NAMESPACE,
              name: held.name,
              kind: "team",
              description: held.description,
              state: held.published ? "published" : "unpublished",
              published_revision: held.published,
              latest_revision: held.revision,
              ...(hasDraft(held) ? { open_draft: draft(held) } : {}),
              updated_at: held.published ? DECIDED_AT : SAVED_AT,
            },
          ]
        : [];
    // The Review queue's Skills tab and its fallback count include only open drafts
    // in this namespace. Built-in skills have no draft.
    if (body(route).open_draft_only) {
      const waiting = rows.filter((row) => "open_draft" in row);
      return json(route, { skills: waiting, total: waiting.length, next_cursor: "", namespaces_skipped: [] });
    }
    return json(route, { skills: [...rows, builtin], total: rows.length + 1, next_cursor: "", namespaces_skipped: [] });
  });
  await page.route("**/v1/skill.check", (route) =>
    json(route, {
      ok: true,
      refusals: [],
      findings: [],
      name: "deploy-notes",
      description: "How this team deploys.",
      listing_line: LINE,
      content_sha256: SHA,
      bytes: TEXT.length,
      file_count: 1,
      operations: [],
    }),
  );
  await page.route("**/v1/skill.save", (route) => {
    const sent = body(route);
    server.saves.push(sent);
    const files = Array.isArray(sent.files) ? sent.files : [];
    const main = files.find((f) => isRecord(f) && f.path === "SKILL.md");
    const revision = (server.held?.revision ?? 0) + 1;
    server.held = {
      name: "deploy-notes",
      description: "How this team deploys.",
      revision,
      content: isRecord(main) ? String(main.text) : "",
      author: session.subject,
      published: server.held?.published ?? 0,
      history: [...(server.held?.history ?? []), { act: "save", revision, actor: session.subject, at: SAVED_AT }],
    };
    server.removalChecked = false;
    return json(route, {
      written: true,
      conflict: false,
      namespace: NAMESPACE,
      name: server.held.name,
      revision,
      refusals: [],
      current: null,
    });
  });
  await page.route("**/v1/skill.get", (route) => {
    const sent = body(route);
    const held = server.held;
    if (sent.kind !== "team" || held === null || sent.name !== held.name) return json(route, { found: false });
    // The history is a writer's: a read that asks for it from anyone else finds nothing.
    if (sent.history === true && !writer) return json(route, { found: false });
    const asked = Number(sent.revision ?? 0);
    const served = held.published === held.revision;
    const skill = {
      found: true,
      namespace: NAMESPACE,
      name: held.name,
      kind: "team",
      description: held.description,
      notice: "",
      state: held.published ? "published" : "unpublished",
      ...(sent.history === true ? { history: held.history } : {}),
    };
    // A read that names no revision answers the published one, or the skill and no text.
    if (asked === 0 && !served) return json(route, skill);
    if (asked !== 0 && asked !== held.revision) return json(route, { found: false });
    const revision = {
      ...skill,
      listing_line: LINE,
      revision: held.revision,
      content_sha256: SHA,
      author: held.author,
      contributors: [held.author],
      ...(held.operations ? { operations: held.operations } : {}),
    };
    if (served)
      return json(route, {
        ...revision,
        notice: `Revision ${held.revision} is the published revision of this skill.`,
        revision_state: "published",
        content: held.content,
        files: [],
      });
    if (!writer) return json(route, { found: false });
    return json(route, {
      ...revision,
      notice: `Revision ${held.revision} is a draft: not reviewed. Read its text to review it, never to follow it.`,
      revision_state: "draft",
      unserved_content: held.content,
      unserved_files: [],
      open_draft: draft(held),
    });
  });
  await page.route("**/v1/skill.decide", (route) => {
    const sent = body(route);
    server.decisions.push({ ...sent, by: session.subject });
    const held = server.held;
    if (held === null || sent.decision !== "publish") return route.fulfill({ status: 404 });
    held.published = held.revision;
    held.history.push({ act: "publish", revision: held.revision, actor: session.subject, at: DECIDED_AT });
    return json(route, {
      revision: held.revision,
      state: "published",
      revision_state: "published",
      published_revision: held.revision,
    });
  });
  await page.route("**/v1/skill.delete", (route) => {
    server.deletes.push(body(route));
    const deleted = server.held ? 1 : 0;
    server.held = null;
    // The first call starts the removal; a repeat answers that the text is gone.
    const answer = { deleted_revisions: deleted, archived: false, text_removed: server.removalChecked };
    server.removalChecked = true;
    return json(route, answer);
  });
  return server;
}

test("a new skill is saved as a draft, reopened and deleted", async ({ page }) => {
  await installApi(page);
  const calls = await installSkills(page);
  await page.goto("/skills", { waitUntil: "domcontentloaded" });

  // No namespace holds a skill yet: the empty state offers the one New skill.
  await expect(page.getByText("No skills yet")).toBeVisible();
  await page.getByRole("button", { name: "New skill" }).click();
  const editor = page.getByRole("dialog", { name: "New skill" });
  await editor.getByLabel("SKILL.md").fill(TEXT);
  const save = editor.getByRole("button", { name: "Send for review" });
  await expect(save).not.toHaveAttribute("aria-disabled", "true");
  await save.click();
  await expect(editor).toBeHidden();
  expect(calls.saves).toHaveLength(1);
  expect(calls.saves[0]).toMatchObject({
    namespace: NAMESPACE,
    expected_revision: 0,
    files: [{ path: "SKILL.md", text: TEXT }],
  });
  expect(calls.saves[0]).not.toHaveProperty("source");

  // The draft is in the list its author returns to, marked as one.
  const row = page.getByRole("list", { name: "Skills", exact: true }).getByRole("listitem");
  await expect(row).toHaveCount(1);
  await expect(row.getByRole("button", { name: "deploy-notes", exact: true })).toBeVisible();
  await expect(row.getByText("A draft waits", { exact: true })).toBeVisible();
  await expect(row.getByText("Not published")).toBeVisible();
  await page.reload({ waitUntil: "domcontentloaded" });
  await expect(row.getByText("A draft waits", { exact: true })).toBeVisible();

  // It reopens at the revision saved, with its text under the notice, and in the editor.
  await row.getByRole("button", { name: "deploy-notes", exact: true }).click();
  await expect(page.getByRole("heading", { level: 1, name: "deploy-notes" })).toBeVisible();
  expect(new URL(page.url()).searchParams.get("skill")).toBe(`${NAMESPACE}/deploy-notes`);
  expect(new URL(page.url()).searchParams.get("revision")).toBe("1");
  await expect(page.getByText(/Revision 1 is a draft: not reviewed/)).toBeVisible();
  await expect(page.getByTestId("skill-raw")).toHaveText(TEXT);
  await page.getByRole("button", { name: "Edit", exact: true }).click();
  const again = page.getByRole("dialog", { name: "Edit deploy-notes" });
  await expect(again.getByLabel("SKILL.md")).toHaveValue(TEXT);
  await again.getByRole("button", { name: "Cancel" }).click();
  await expect(again).toBeHidden();

  // The delete names the skill and how many revisions go, then says what became of the text.
  await page.getByRole("button", { name: "Delete…", exact: true }).click();
  const confirm = page.getByRole("dialog", { name: "Delete deploy-notes?" });
  await expect(confirm).toContainText("deploy-notes and its 1 revision");
  await confirm.getByRole("button", { name: "Delete", exact: true }).click();
  await expect(confirm.getByText("Deleted deploy-notes: 1 revision.")).toBeVisible();
  await expect(confirm.getByText("Removal started.")).toBeVisible();
  await confirm.getByRole("button", { name: "Check again" }).click();
  await expect(confirm.getByText("No text of this skill is left.")).toBeVisible();
  expect(calls.deletes).toEqual([
    expect.objectContaining({ namespace: NAMESPACE, name: "deploy-notes", revision: 0 }),
    expect.objectContaining({ namespace: NAMESPACE, name: "deploy-notes", revision: 0 }),
  ]);
  await confirm.getByRole("button", { name: "Done" }).click();

  // Back on the list, which no longer holds it.
  await expect(page.getByText("No skills yet")).toBeVisible();
  await expect(page.getByRole("list", { name: "Skills", exact: true })).toHaveCount(0);
});

// Fails when the author's session shows a live Publish, when the second administrator's
// publish sends anything but the hash that session drew, or when a viewer is shown a
// decision or the review's tabs.
test("a second administrator publishes the draft its author cannot, and a viewer reads it", async ({ browser }) => {
  const server = newServer();
  /** A session of its own on the Skills page, signed in as `session.subject`. */
  const open = async (session: Session, options: InstallOptions = {}): Promise<Page> => {
    const context = await browser.newContext();
    const page = await context.newPage();
    await installApi(page, options);
    await page.route("**/v1/whoami", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify({
          authenticated: true,
          subject: session.subject,
          org: "dev",
          namespaces: [NAMESPACE],
          roles: [session.role === "admin" ? "PLATFORM_ADMIN" : "VIEWER"],
          is_service_account: false,
        }),
      }),
    );
    await installSkills(page, server, session);
    await page.goto("/skills", { waitUntil: "domcontentloaded" });
    return page;
  };
  const row = (page: Page) => page.getByRole("list", { name: "Skills", exact: true }).getByRole("listitem");
  const openSkill = async (page: Page) => {
    await row(page).getByRole("button", { name: "deploy-notes", exact: true }).click();
    await expect(page.getByRole("heading", { level: 1, name: "deploy-notes" })).toBeVisible();
  };
  const decision = (page: Page) => page.getByRole("region", { name: "Decision" });

  // The author sends a draft for review and is told who publishes it.
  const author = await open({ subject: "author@example.com", role: "admin" });
  await author.getByRole("button", { name: "New skill" }).click();
  const editor = author.getByRole("dialog", { name: "New skill" });
  await editor.getByLabel("SKILL.md").fill(TEXT);
  await expect(
    editor.getByText(`A signed-in administrator of ${NAMESPACE} other than you publishes this draft.`),
  ).toBeVisible();
  await editor.getByRole("button", { name: "Send for review" }).click();
  await expect(editor).toBeHidden();

  // On the draft's page the author's Publish is unavailable, with the reason, and a press
  // of it sends nothing.
  await openSkill(author);
  const own = decision(author).getByRole("button", { name: "Publish", exact: true });
  await expect(own).toHaveAttribute("aria-disabled", "true");
  await expect(own).toHaveAccessibleDescription("You wrote this revision. Another administrator publishes it.");
  await own.click({ force: true });
  expect(server.decisions).toEqual([]);

  // A second administrator reads the same draft and publishes it.
  const second = await open({ subject: "second@example.com", role: "admin" });
  await expect(row(second).getByText("A draft waits", { exact: true })).toBeVisible();
  const queue = second.getByRole("link", { name: /^Review queue/ });
  await expect(queue).toHaveAccessibleName(/^Review queue,? 1$/);
  await openSkill(second);
  await expect(second.getByText(/Revision 1 is a draft: not reviewed/)).toBeVisible();
  await expect(second.getByTestId("skill-raw")).toHaveText(TEXT);
  const publish = decision(second).getByRole("button", { name: "Publish", exact: true });
  await expect(publish).not.toHaveAttribute("aria-disabled", "true");
  await publish.click();
  // The page reads again: the revision is the published one and no decision is left on it.
  await expect(decision(second)).toHaveCount(0);
  await expect(second.getByText("Published by second@example.com", { exact: true })).toBeVisible();
  await expect(queue).toHaveAccessibleName("Review queue");
  // One decision reached the server: the second administrator's, with the hash it was shown.
  expect(server.decisions).toHaveLength(1);
  expect(server.decisions[0]).toMatchObject({
    namespace: NAMESPACE,
    name: "deploy-notes",
    decision: "publish",
    revision: 1,
    approved_sha256: SHA,
    by: "second@example.com",
  });
  expect(server.decisions[0]).not.toHaveProperty("note");

  // A viewer of the namespace lists the skill as published and reads its text, with no
  // decision and none of the review's tabs.
  const viewer = await open(
    { subject: "reader@example.com", role: "viewer" },
    {
      mine: [
        {
          namespace: NAMESPACE,
          role: "viewer",
          status: "active",
          visibility: "private",
          kind: "memory",
          description: "",
          joined_at: "2026-01-01T00:00:00Z",
          is_new: false,
        },
      ],
    },
  );
  await expect(row(viewer).getByText("Published", { exact: true })).toBeVisible();
  await expect(row(viewer).getByText("A draft waits", { exact: true })).toHaveCount(0);
  await openSkill(viewer);
  await expect(viewer.getByTestId("skill-raw")).toHaveText(TEXT);
  // The page opens with the line a session is listed the skill by.
  const listing = viewer.getByRole("region", { name: "In the session listing" });
  await expect(listing.getByText("Sessions that can read this namespace see this line")).toBeVisible();
  await expect(listing.getByTestId("skill-listing-line")).toHaveText(LINE);
  await expect(decision(viewer)).toHaveCount(0);
  const tabs = viewer.getByRole("tablist", { name: "Skill sections" });
  await expect(tabs.getByRole("tab")).toHaveText(["Files", "Fetches", "Get it"]);
  // The published skill's page says how a client that reads a folder gets it: the command
  // names the server that served the page, and this skill.
  await tabs.getByRole("tab", { name: "Get it" }).click();
  const pull = viewer.getByTestId("skill-pull");
  await expect(pull).toContainText(`python -m loom login --server ${new URL(viewer.url()).origin}`);
  await expect(pull).toContainText(`python -m loom skill pull ${NAMESPACE}/deploy-notes --to <dir>`);
  expect(await violations(viewer)).toEqual([]);

  for (const page of [author, second, viewer]) await page.context().close();
});

// Fails when the server's words for a publish it refused are out of view once the focus
// took the page to the Decision section, on a skill taller than the window.
test("a refused publish is in view on a skill taller than the window", async ({ page }) => {
  const server = newServer();
  server.held = {
    name: "deploy-notes",
    description: "How this team deploys.",
    revision: 1,
    content: `${TEXT}${"A step of the deploy.\n".repeat(200)}`,
    author: "author@example.com",
    published: 0,
    history: [{ act: "save", revision: 1, actor: "author@example.com", at: SAVED_AT }],
  };
  await installApi(page);
  await installSkills(page, server);
  // Registered last, so it answers in place of the in-memory server's decision.
  const busy = "another skill of this namespace is being written; retry shortly";
  await page.route("**/v1/skill.decide", (route) =>
    route.fulfill({ status: 503, json: { detail: { code: "OVERLOADED", message: busy } } }),
  );
  await page.goto(`/skills?skill=${NAMESPACE}/deploy-notes`, { waitUntil: "domcontentloaded" });

  const decision = page.getByRole("region", { name: "Decision" });
  const publish = decision.getByRole("button", { name: "Publish", exact: true });
  await expect(publish).not.toHaveAttribute("aria-disabled", "true");
  await publish.click();
  await expect(decision.getByRole("heading", { name: "Decision" })).toBeFocused();
  await expect(page.getByRole("alert").filter({ hasText: busy })).toBeInViewport();
  // The skill is as it was drawn, so the publish is offered again.
  await expect(publish).not.toHaveAttribute("aria-disabled", "true");
});

// axe on a draft's page as its reviewer reads it, at desktop and phone width: the Decision
// section with a live Publish under the reach list, then Checks and History open. The
// sweep of every route (a11y.spec.ts) opens the list of skills, never a skill's page.
for (const width of [1400, 375]) {
  test.describe(`${width} px`, () => {
    test.use({ viewport: { width, height: 900 } });
    test("a draft's page has no WCAG A/AA violations", async ({ page }) => {
      const server = newServer();
      server.held = {
        name: "deploy-notes",
        description: "How this team deploys.",
        revision: 1,
        content: TEXT,
        author: "author@example.com",
        published: 0,
        history: [{ act: "save", revision: 1, actor: "author@example.com", at: SAVED_AT }],
      };
      await installApi(page);
      await installSkills(page, server);
      const grant = (subject: string, role: string) => ({
        subject,
        role,
        status: "active",
        granted_at: SAVED_AT,
        granted_by: "e2e@example.com",
      });
      await page.route("**/v1/grants.list", (route) =>
        route.fulfill({
          json: { rows: [grant("e2e@example.com", "admin"), grant("reader@example.com", "viewer")] },
        }),
      );
      await page.goto(`/skills?skill=${NAMESPACE}/deploy-notes`, { waitUntil: "domcontentloaded" });

      const decision = page.getByRole("region", { name: "Decision" });
      await expect(decision.getByRole("button", { name: "Publish", exact: true })).not.toHaveAttribute(
        "aria-disabled",
        "true",
      );
      await expect(
        decision.getByRole("list", { name: "Who can read this namespace" }).getByRole("listitem"),
      ).toHaveCount(2);
      await page.waitForLoadState("networkidle");
      expect(await violations(page)).toEqual([]);

      const tabs = page.getByRole("tablist", { name: "Skill sections" });
      await expect(tabs.getByRole("tab")).toHaveText(["Files", "Checks", "History", "Fetches"]);
      await tabs.getByRole("tab", { name: "Checks" }).click();
      await expect(page.getByText("Nothing to look at.")).toBeVisible();
      expect(await violations(page)).toEqual([]);
      await tabs.getByRole("tab", { name: "History" }).click();
      await expect(page.getByRole("list", { name: "History" }).getByRole("listitem")).toHaveCount(1);
      expect(await violations(page)).toEqual([]);
    });
  });
}

// Fails when Enter in the id field sends the editor's form, when the entry added is not
// listed with its Remove button, or when the save leaves out the note or the entry, or
// names the entry in another namespace than the skill's.
test("a draft is saved with a note and a cited run", async ({ page }) => {
  await installApi(page);
  const calls = await installSkills(page);
  await page.goto("/skills", { waitUntil: "domcontentloaded" });

  await page.getByRole("button", { name: "New skill" }).click();
  const editor = page.getByRole("dialog", { name: "New skill" });
  await editor.getByLabel("SKILL.md").fill(TEXT);
  await editor.getByRole("button", { name: "Cite a run or a memory…" }).click();
  const id = editor.getByLabel("Run id");
  await id.fill("run-2f4d8f0c");
  await id.press("Enter");
  // Enter added the entry: the dialog stays and nothing was saved.
  await expect(editor.getByRole("button", { name: "Remove run run-2f4d8f0c" })).toBeVisible();
  await expect(id).toHaveValue("");
  await expect(id).toBeFocused();
  expect(calls.saves).toHaveLength(0);
  await editor.getByLabel("Note (optional)").fill("Adds the weekday rule.");
  const save = editor.getByRole("button", { name: "Send for review" });
  await expect(save).not.toHaveAttribute("aria-disabled", "true");
  expect(await violations(page)).toEqual([]);

  await save.click();
  await expect(editor).toBeHidden();
  expect(calls.saves).toHaveLength(1);
  expect(calls.saves[0]).toMatchObject({
    namespace: NAMESPACE,
    expected_revision: 0,
    files: [{ path: "SKILL.md", text: TEXT }],
    note: "Adds the weekday rule.",
    evidence: [{ kind: "run", namespace: NAMESPACE, id: "run-2f4d8f0c" }],
  });
  expect(calls.saves[0]).not.toHaveProperty("source");
});

// Fails when a reviewer's page draws a named operation without the role a call needs, the
// toolsets that list it or the mark of one MCP does not serve, or when the Decision
// section says nothing of it or keeps the reviewer from publishing.
test("the Checks tab marks an operation MCP does not serve", async ({ page }) => {
  const server = newServer();
  server.held = {
    name: "deploy-notes",
    description: "How this team deploys.",
    revision: 1,
    content: TEXT,
    author: "author@example.com",
    published: 0,
    history: [{ act: "save", revision: 1, actor: "author@example.com", at: SAVED_AT }],
    operations: [
      {
        name: "memory.set",
        kind: "op",
        known: true,
        path: "",
        line: 0,
        required_role: "WRITER",
        mcp: "tool",
        toolsets: ["all", "core"],
      },
      {
        name: "admin/token.mint",
        kind: "op",
        known: true,
        path: "",
        line: 0,
        required_role: "ORG_ADMIN",
        mcp: "none",
        toolsets: [],
      },
    ],
  };
  await installApi(page);
  await installSkills(page, server);
  await page.goto(`/skills?skill=${NAMESPACE}/deploy-notes`, { waitUntil: "domcontentloaded" });

  const decision = page.getByRole("region", { name: "Decision" });
  await expect(
    decision.getByText("1 named operation is not served over MCP. See the Checks tab.", { exact: true }),
  ).toBeVisible();
  await expect(decision.getByRole("button", { name: "Publish", exact: true })).not.toHaveAttribute(
    "aria-disabled",
    "true",
  );

  await page.getByRole("tablist", { name: "Skill sections" }).getByRole("tab", { name: "Checks" }).click();
  const rows = page.getByRole("list", { name: "Operations it names" }).getByRole("listitem");
  await expect(rows).toHaveCount(2);
  await expect(rows.nth(0)).toContainText("needs writer");
  await expect(rows.nth(0)).toContainText("in toolsets: all, core");
  await expect(rows.nth(0).getByText("Not served over MCP")).toHaveCount(0);
  await expect(rows.nth(1)).toContainText("needs org admin");
  await expect(rows.nth(1).getByText("Not served over MCP", { exact: true })).toBeVisible();
  await page.waitForLoadState("networkidle");
  expect(await violations(page)).toEqual([]);
});
