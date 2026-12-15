import { expect, test } from "@playwright/test";
import { installApi, warmUp } from "./fixtures";

// Every route has a budget. One parametrized test over every dashboard route in ROUTES with
// the default fixtures at 4x CPU: the page paints (a heading in the shell's <main>), its largest
// contentful paint and its long tasks stay under budget, and its reads stay one per
// question. The budgets are set for CI's slower runners — they catch a doubling, not a
// drift (the drift shows in the ui.vitals rows).

test.beforeAll(({ browser }, testInfo) => warmUp(browser, testInfo));

const LCP_BUDGET_MS = 2000;
const LONG_TASK_BUDGET_MS = 1500;
// The 15 reads include the sidebar's Auto-resolved probe, its shared count of
// skill and document drafts and the Runs badge.
const CALL_BUDGET = 15;

// A read a route makes exactly once on load: none means the page did not read what it
// shows, and a second is a duplicate read.
const ONE_READ: Record<string, string> = {
  "/copy-rules": "memory.copy_rule.list",
};

// An op a route calls only when its reader asks: a preview is asked for from a rule's
// menu, and the past runs are read when their section is opened.
const NOT_ON_LOAD: Record<string, string> = {
  "/copy-rules": "memory.copy_rule.run",
};

const ROUTES: Array<[string, string]> = [
  ["Memories", "/memories"],
  ["Recall", "/recall"],
  ["Copy rules", "/copy-rules"],
  ["Settings", "/settings"],
  ["Connected accounts", "/settings/connected-accounts"],
  ["Repositories", "/repositories"],
  ["Flow", "/flow"],
  ["Library", "/library"],
  ["Skills", "/skills"],
  ["Conversations", "/conversations"],
  ["Graph", "/graph"],
  ["Namespaces in your org", "/spaces"],
  ["Profile", "/profile"],
  ["Runs", "/runs"],
  ["Runs history", "/runs?runs_tab=history"],
  ["Tasks", "/tasks"],
  ["Review queue", "/admin/review_queue"],
  ["Health", "/admin/health"],
  ["Guardrails", "/admin/guardrails"],
  ["Policies", "/admin/policies"],
  ["Regression suites", "/admin/suites"],
  ["Audit log", "/admin/activity"],
  ["Usage", "/admin/usage"],
  ["Agents", "/admin/agents"],
  ["Users", "/admin/users"],
];

for (const [name, path] of ROUTES) {
  test(`${name}: paints within budget at 4x CPU with one read per question`, async ({ page }) => {
    await page.addInitScript(() => {
      window.__lcp = 0;
      window.__lt = [];
      try {
        new PerformanceObserver((l) => {
          for (const e of l.getEntries()) window.__lcp = e.startTime;
        }).observe({ type: "largest-contentful-paint", buffered: true });
        new PerformanceObserver((l) => {
          for (const e of l.getEntries()) window.__lt.push(e.duration);
        }).observe({ type: "longtask", buffered: true });
      } catch {
        /* not supported */
      }
    });
    // The Runs route renders rows, projected by the request's fields — a field the page reads but did not ask for fails here.
    const api = await installApi(page, path === "/runs?runs_tab=history" ? { runRows: 12 } : {});
    // A route that crashes still paints its heading (the error boundary's), so the budget listens for the crash itself.
    const crashes: string[] = [];
    page.on("pageerror", (e) => crashes.push(String(e.message).slice(0, 160)));
    page.on("console", (m) => {
      if (m.type() === "error" && /crashed/i.test(m.text())) crashes.push(m.text().slice(0, 160));
    });
    const calls: string[] = [];
    page.on("request", (r) => {
      const u = new URL(r.url());
      if (u.pathname.startsWith("/v1/") && u.pathname !== "/v1/ui.vitals") calls.push(u.pathname.replace("/v1/", ""));
    });
    const cdp = await page.context().newCDPSession(page);
    await cdp.send("Emulation.setCPUThrottlingRate", { rate: 4 });
    await page.goto(path, { waitUntil: "domcontentloaded" });
    // The shell's own <main id="main">: the boot screens' sr-only <h1> sits in a bare <main>.
    await expect(page.locator("#main :is(h1, h2)").first()).toBeVisible();
    await page.waitForTimeout(1500);
    const { lcp, lt } = await page.evaluate(() => ({
      lcp: window.__lcp,
      lt: window.__lt.reduce((a, b) => a + b, 0),
    }));
    await cdp.detach();
    test
      .info()
      .annotations.push(
        { type: "lcp_ms", description: String(Math.round(lcp)) },
        { type: "long_task_ms", description: String(Math.round(lt)) },
        { type: "api_calls", description: String(calls.length) },
      );
    expect(crashes, `${name}: the view crashed (${crashes.join(" | ")})`).toEqual([]);
    expect(lcp, `${name}: LCP ${Math.round(lcp)} ms over ${LCP_BUDGET_MS}`).toBeLessThanOrEqual(LCP_BUDGET_MS);
    expect(lt, `${name}: ${Math.round(lt)} ms of long tasks over ${LONG_TASK_BUDGET_MS}`).toBeLessThanOrEqual(
      LONG_TASK_BUDGET_MS,
    );
    expect(
      calls.length,
      `${name}: ${calls.length} reads (${calls.join(", ")}) over ${CALL_BUDGET}`,
    ).toBeLessThanOrEqual(CALL_BUDGET);
    const once = ONE_READ[path];
    if (once)
      expect(
        calls.filter((c) => c === once),
        `${name}: ${once} is read once on load (${calls.join(", ")})`,
      ).toHaveLength(1);
    const later = NOT_ON_LOAD[path];
    if (later) {
      expect(calls, `${name}: ${later} is not called on load`).not.toContain(later);
      expect(
        api.audit.filter((body) => body.event_type === later),
        `${name}: the records of ${later} are not read on load`,
      ).toEqual([]);
    }
  });
}
