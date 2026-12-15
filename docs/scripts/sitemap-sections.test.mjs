import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

import { publishSiteDiscovery } from "./site-discovery.mjs";
import { englishSectionRoutes, routesMissingFromSitemap } from "./sitemap-sections.mjs";

const origin = "https://loom.clickhouse.com";

test("english use-case, reference and operations routes include the use-case index and decisions", () => {
  const routes = englishSectionRoutes();
  assert.ok(routes.includes("/docs/use-cases"));
  assert.ok(routes.includes("/docs/use-cases/decisions"));
  assert.ok(routes.includes("/docs/use-cases/loom-lite"));
  assert.ok(routes.includes("/docs/use-cases/parallel-coding-agents"));
  assert.ok(routes.includes("/docs/reference/operations"));
  assert.ok(routes.includes("/docs/operations/deployment"));
  assert.equal(
    routes.filter((route) => route === "/docs/use-cases" || route.startsWith("/docs/use-cases/")).length,
    16,
  );
});

test("fails when an English use-cases page is missing from the sitemap", () => {
  const routes = englishSectionRoutes().filter(
    (route) => route === "/docs/use-cases" || route.startsWith("/docs/use-cases/"),
  );
  const listed = routes.filter((route) => route !== "/docs/use-cases/decisions");
  const sitemap = `<urlset>
${listed.map((route) => `  <url><loc>${origin}${route}</loc><lastmod>2026-12-14</lastmod></url>`).join("\n")}
</urlset>
`;
  assert.deepEqual(routesMissingFromSitemap(sitemap, routes), ["/docs/use-cases/decisions"]);
});

test("a listed English use-case page with no lastmod is missing", () => {
  const sitemap = `<urlset><url><loc>${origin}/docs/use-cases/decisions</loc></url></urlset>`;
  assert.deepEqual(routesMissingFromSitemap(sitemap, ["/docs/use-cases/decisions"]), ["/docs/use-cases/decisions"]);
});

test("publish keeps English use-case pages, with lastmod, in both sitemaps", (t) => {
  const routes = englishSectionRoutes().filter(
    (route) => route === "/docs/use-cases" || route.startsWith("/docs/use-cases/"),
  );
  const pages = JSON.parse(readFileSync(new URL("./public-pages.json", import.meta.url), "utf8"));
  const sitemap = `<urlset>
${routes.map((route) => `  <url><loc>${origin}${route}</loc><lastmod>2026-12-14</lastmod></url>`).join("\n")}
  <url><loc>${origin}/docs/workflow-library</loc><lastmod>2026-12-14</lastmod></url>
</urlset>
`;
  const directory = mkdtempSync(join(tmpdir(), "loom-docs-sitemap-"));
  t.after(() => rmSync(directory, { recursive: true }));
  mkdirSync(join(directory, "docs"));
  writeFileSync(join(directory, "docs/sitemap.xml"), sitemap);
  publishSiteDiscovery(pathToFileURL(`${directory}/`), {
    root: ["/"],
    aliases: Object.values(pages),
    homeLocales: { en: { href: "/" } },
  });
  const docsSitemap = readFileSync(join(directory, "docs/sitemap.xml"), "utf8");
  const rootSitemap = readFileSync(join(directory, "sitemap.xml"), "utf8");
  assert.deepEqual(routesMissingFromSitemap(docsSitemap, routes), []);
  assert.deepEqual(routesMissingFromSitemap(rootSitemap, routes), []);
  assert.equal(docsSitemap.includes("/docs/workflow-library"), false);
  assert.equal(rootSitemap.includes("/docs/workflow-library"), false);
});
