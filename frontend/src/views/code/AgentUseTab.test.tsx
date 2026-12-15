import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { CodeRepoSummary } from "../../api";
import { codeAgentSessions, codeAgentUse, type CodeAgentUse } from "../../api/agentUse";
import { ApiError } from "../../lib/errors";
import { axeViolations } from "../../test/axe";
import { report, reportNote, reportRow, sessionsPage } from "../../test/agentUse";
import { codeRepoFixture } from "../../test/codeRepos";
import { must } from "../../test/must";
import { act, cleanup, render, screen, waitFor, within } from "../../test/rtl";
import { AgentUseTab } from "./AgentUseTab";

// A repository's Agent use tab: one report read for the whole repository, its figures summed
// from the per-client totals, every rate as its two counts, the server's codes in words with
// the code in a tip, and the server's notes in their places.

vi.mock("../../api/agentUse", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/agentUse")>()),
  codeAgentUse: vi.fn(),
  codeAgentSessions: vi.fn(),
}));

const MAIN: CodeRepoSummary = { ...codeRepoFixture, namespace: "code-app", repo: "acme/app", branch: "main" };
const DEV: CodeRepoSummary = { ...MAIN, namespace: "code-app-dev", branch: "dev" };
const SIBLINGS = [MAIN, DEV];

const claude = reportRow({
  checked: 800,
  eligible: 10,
  answered: 9,
  ran_locally: 789,
  no_full_answer: 1,
  observed: 0,
  ran_locally_reasons: [
    { reason: "modified", count: 7, tokens: 900 },
    { reason: "repeat_allowed", count: 3, tokens: 40 },
    { reason: "shunt_off", count: 2, tokens: 0 },
    { reason: "index_base_unknown", count: 1, tokens: 0 },
  ],
  no_full_answer_reasons: [{ reason: "index_timeout", count: 1, tokens: 20 }],
  outcomes: { followed: 6, re_ran: 1, worked_around: 1, none: 1 },
  answered_of_eligible: { num: 9, den: 10 },
  answered_of_checked: { num: 9, den: 800 },
  re_ran_or_worked_around: { num: 2, den: 9 },
  tokens_saved_net: 4200,
  sessions: 5,
  mcp: { calls: 6, sessions: 2, abstained: 1, followed: 2, fell_back: 1, unattributed_calls: 0 },
  new_ops: { "code.rename_plan": 2, "code.diagram": 1, "code.read:prefix": 0 },
});
const cursor = reportRow({
  client: "cursor",
  checked: 100,
  eligible: 2,
  answered: 2,
  ran_locally: 97,
  observed: 1,
  answered_of_eligible: { num: 2, den: 2 },
  answered_of_checked: { num: 2, den: 100 },
  outcomes: { followed: 1, re_ran: 0, worked_around: 0, none: 1 },
  re_ran_or_worked_around: { num: 0, den: 2 },
  tokens_saved_net: null,
  sessions: 1,
});
const CURSOR_SAVINGS =
  "Est. tokens saved is not measured for Cursor (Grok Build): Loom has not verified that its refusals reach the model.";
const CURSOR_EXPERIMENTAL = "Cursor (Grok Build) support is experimental; checked with versions 3.34.14, 3.34.23.";
const CURSOR_FOLLOW =
  "Calls of the tool an answer named are not seen for Cursor (Grok Build); 'followed' is a lower bound.";
const CURSOR_NOTES = [
  reportNote("client_experimental", CURSOR_EXPERIMENTAL, "cursor"),
  reportNote("savings_not_measured", CURSOR_SAVINGS, "cursor"),
  reportNote("follow_by_tool_unmeasured", CURSOR_FOLLOW, "cursor"),
];

const ANSWER: CodeAgentUse = report({
  first_event: "2026-11-20",
  rows: [
    { ...claude, week: "2026-11-30" },
    { ...cursor, week: "2026-11-30" },
    { ...claude, week: "2026-11-23", tokens_saved_net: 100 },
  ],
  totals: [cursor, claude],
  top_paths: [
    { namespace: "code-app-dev", path: "src/app/cart.py", answers: 4, re_ran: 1, worked_around: 1 },
    { namespace: "code-gone", path: "src/old.py", answers: 1, re_ran: 1, worked_around: 0 },
  ],
  notes: [
    reportNote("data_starts", "Data starts at 2026-11-20; nothing in this scope was recorded before it.", "", {
      first_event: "2026-11-20",
    }),
    ...CURSOR_NOTES,
  ],
});

const asked = () => vi.mocked(codeAgentUse).mock.calls.map(([q]) => q);
const lastAsked = () => asked().at(-1);

/** A read that waits for `resolve`. */
function pending() {
  let resolve: (v: CodeAgentUse) => void = () => {};
  let reject: (e: unknown) => void = () => {};
  const promise = new Promise<CodeAgentUse>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function show(repo = MAIN) {
  return render(<AgentUseTab key={repo.repo} repo={repo} siblings={SIBLINGS} />);
}

// Click UI's Select items carry no option role; they are addressed by value.
async function pick(user: ReturnType<typeof userEvent.setup>, select: string, value: string) {
  await user.click(screen.getByRole("button", { name: select }));
  await user.click(must(document.querySelector<HTMLElement>(`[cui-select-item][data-value="${value}"]`), value));
}

async function tipOf(el: HTMLElement): Promise<string> {
  act(() => el.focus());
  return (await screen.findByRole("tooltip")).textContent ?? "";
}

/** A body row's cells under each heading: the table repeats its heading inside each cell for a narrow
 *  screen. */
function cellTexts(table: HTMLElement): string[][] {
  const headings = within(table)
    .getAllByRole("columnheader")
    .map((th) => th.textContent ?? "");
  return within(table)
    .getAllByRole("row")
    .slice(1)
    .map((tr) =>
      within(tr)
        .getAllByRole("cell")
        .map((c, i) => (c.textContent ?? "").slice(headings[i].length)),
    );
}

const section = (name: string) => must(screen.getByRole("heading", { name }).closest("section"), name);

beforeEach(() => {
  // The fixture's days are this year's, so a day prints without its year.
  vi.useFakeTimers({ toFake: ["Date"], now: new Date("2026-12-10T12:00:00Z") });
  vi.mocked(codeAgentUse).mockReset().mockResolvedValue(ANSWER);
  vi.mocked(codeAgentSessions).mockReset().mockResolvedValue(sessionsPage([]));
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

describe("the Agent use tab", () => {
  it("reads the repository's report on every branch for the last 28 days, every client", async () => {
    const { container } = show();
    await screen.findByText("By client");
    expect(asked()).toEqual([{ org: "dev", namespace: "code-app", branch: "", since_days: 28, client: "" }]);
    const intro = screen.getByText(/How coding agents used this repository's index, on every indexed branch/);
    expect(within(intro).getByRole("link", { name: /How to run the benchmark/ })).toHaveAttribute(
      "href",
      "https://loom.clickhouse.com/docs/benchmarks/running#code-index",
    );
    expect(screen.getByText(/Data starts Nov 20/)).toHaveTextContent(
      "Data starts Nov 20 · last 28 days · Code lookups and local read paths are recorded per session; this repository's maintainers see every session.",
    );
    expect(await axeViolations(container)).toEqual([]);
  });

  it("underlines each link set in its muted text, so it is told from the words around it without colour", async () => {
    // The link colour on muted text is under 3:1 against that text (WCAG 1.4.1): a link there
    // with no underline reads as more of the sentence.
    show();
    await screen.findByText("By client");
    for (const name of [/How to run the benchmark/, /About these numbers/]) {
      const link = screen.getByRole("link", { name });
      expect(must(link.parentElement, "the link's text block")).toHaveClass("text-text-muted");
      expect(link).toHaveClass("underline");
    }
  });

  it("names the day data starts only when the server places it inside the window", async () => {
    // Events before the window: the first one inside it is not where the data starts.
    vi.mocked(codeAgentUse).mockResolvedValue({ ...ANSWER, notes: CURSOR_NOTES });
    show();
    expect(await screen.findByText(/^Last 28 days · Code lookups/)).toBeInTheDocument();
    expect(screen.queryByText(/Data starts/)).toBeNull();
    cleanup();

    vi.mocked(codeAgentUse).mockResolvedValue(report({ empty_reason: "no_hook_events" }));
    show();
    expect(await screen.findByText(/^No code hook events in this window · last 28 days · /)).toBeInTheDocument();
  });

  it("shows a labelled skeleton while the first read runs, never a raw one", async () => {
    vi.mocked(codeAgentUse).mockReturnValue(pending().promise);
    show();
    const loading = screen.getByRole("status", { name: "Loading agent use" });
    await waitFor(() => expect(loading).toHaveTextContent("Loading agent use"), { timeout: 1000 });
    expect(loading.querySelector(".loading-shapes")).not.toBeNull();
  });

  it("sums the clients into the funnel, each rate with its counts", async () => {
    show();
    const funnel = must(
      (await screen.findByText("Reads and searches checked", { selector: "dt" })).closest("dl"),
      "the funnel",
    );
    expect(funnel).toHaveTextContent("900");
    expect(funnel).toHaveTextContent("12 · 12 of 900 checked");
    expect(funnel).toHaveTextContent("11 · 11 of 12 eligible; 11 of 900 checked");
    const bars = [...funnel.querySelectorAll<HTMLElement>(".bg-accent")].map((b) => parseFloat(b.style.width));
    expect(bars).toEqual([100, 1.3, 1.2]);
    // The summed saving covers the measured clients only, and says which it leaves out.
    expect(screen.getByText("an estimate; it can be negative; excludes Cursor (Grok Build)")).toBeInTheDocument();
    const week = cellTexts(screen.getByRole("table", { name: "By week" }))[0];
    expect(week[0]).toBe("Week of Nov 30");
    expect(week.at(-1)).toBe("4,200excludes Cursor (Grok Build)");
  });

  it("lists clients by calls checked, and a client's name filters the report to it", async () => {
    const user = userEvent.setup();
    show();
    const table = await screen.findByRole("table", { name: "By client" });
    expect(cellTexts(table).map((cells) => cells.slice(0, 2))).toEqual([
      ["Claude Code", "800"],
      ["Cursor (Grok Build)experimentalfollowed is a lower bound1 recorded only", "100"],
    ]);
    await user.click(within(table).getByRole("button", { name: "Claude Code" }));
    await waitFor(() => expect(lastAsked()).toMatchObject({ client: "claude-code" }));
    await waitFor(() => expect(screen.queryByRole("table", { name: "By client" })).toBeNull());
    // The name left with its table: the filter it set holds the focus.
    expect(screen.getByRole("button", { name: "Client" })).toHaveFocus();
  });

  it("offers the clients the report counts, never people's own dashboard calls", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    await user.click(screen.getByRole("button", { name: "Client" }));
    const items = [...document.querySelectorAll<HTMLElement>("[cui-select-item]")].map((el) => el.dataset.value);
    expect(items).toContain("claude-code");
    expect(items).not.toContain("dashboard");
  });

  it("reads one branch, another window, and again on Refresh with the last answer kept and busy", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    await pick(user, "Branch", "code-app-dev");
    await waitFor(() => expect(lastAsked()).toMatchObject({ namespace: "code-app", branch: "code-app-dev" }));
    expect(await screen.findByText(/How coding agents used this repository's index on dev:/)).toBeInTheDocument();
    await pick(user, "Window", "90");
    await waitFor(() => expect(lastAsked()).toMatchObject({ since_days: 90, branch: "code-app-dev" }));

    const later = pending();
    vi.mocked(codeAgentUse).mockReturnValue(later.promise);
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(asked()).toHaveLength(4);
    expect(screen.getByRole("table", { name: "By client" }).closest("[aria-busy]")).toHaveAttribute(
      "aria-busy",
      "true",
    );
    await act(async () => later.resolve(ANSWER));
    await waitFor(() => expect(document.querySelector("[aria-busy]")).toBeNull());
  });

  it("reads the sessions again on Refresh, with the same filters", async () => {
    const user = userEvent.setup();
    const sessions = () => vi.mocked(codeAgentSessions).mock.calls.map(([q]) => q);
    show();
    await screen.findByText("By client");
    await pick(user, "Client", "cursor");
    await waitFor(() => expect(sessions().at(-1)).toMatchObject({ client: "cursor" }));
    const before = sessions().length;
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(sessions()).toHaveLength(before + 1));
    expect(sessions().at(-1)).toEqual({
      org: "dev",
      namespace: "code-app",
      branch: "",
      since_days: 28,
      client: "cursor",
    });
  });

  it("words each reason with its count, the code in its tip, fixable reasons first as warnings", async () => {
    show();
    await screen.findByText("Why calls ran locally");
    const why = section("Why calls ran locally");
    const [fixable, byDesign] = within(why).getAllByRole("list");
    expect(within(why).getByText("Can be fixed:")).toBeInTheDocument();
    expect(
      within(fixable)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(["the code hook is turned off · 2", "the server does not know this checkout's commit · 1"]);
    for (const badge of within(fixable).getAllByRole("note"))
      expect(badge.querySelector('[class*="state_warning"]')).not.toBeNull();
    for (const badge of within(byDesign).getAllByRole("note"))
      expect(badge.querySelector('[class*="state_warning"]')).toBeNull();
    const fix = await tipOf(within(fixable).getAllByRole("note")[1]);
    expect(fix).toContain("Fix: Push or pull in that checkout, then the index can answer.");
    expect(fix.endsWith("Code: index_base_unknown.")).toBe(true);
    act(() => (document.activeElement as HTMLElement).blur());

    expect(within(why).getByText("By design:")).toBeInTheDocument();
    expect(
      within(byDesign)
        .getAllByRole("listitem")
        .map((li) => li.textContent),
    ).toEqual(["changed in the working tree · 7", "asked again after an answer · 3"]);
    const tip = await tipOf(within(byDesign).getAllByRole("note")[0]);
    expect(tip.endsWith("Code: modified.")).toBe(true);
    expect(section("Why the index had no full answer")).toHaveTextContent("the index took too long · 1");
  });

  it("states an unmeasured saving with the server's note, and a client's badges with theirs", async () => {
    show();
    const table = await screen.findByRole("table", { name: "By client" });
    const row = must(within(table).getByRole("button", { name: "Cursor (Grok Build)" }).closest("tr"), "Cursor's row");
    expect(within(row).getByText("experimental")).toBeInTheDocument();
    expect(within(row).getByText("1 recorded only")).toBeInTheDocument();
    expect(
      await tipOf(must(within(row).getByText("not measured").closest<HTMLElement>("[role=note]"), "the tokens tip")),
    ).toBe(CURSOR_SAVINGS);
    act(() => (document.activeElement as HTMLElement).blur());
    expect(
      await tipOf(must(within(row).getByText("experimental").closest<HTMLElement>("[role=note]"), "the badge tip")),
    ).toBe(CURSOR_EXPERIMENTAL);
    act(() => (document.activeElement as HTMLElement).blur());
    expect(
      await tipOf(
        must(within(row).getByText("followed is a lower bound").closest<HTMLElement>("[role=note]"), "the follow tip"),
      ),
    ).toBe(CURSOR_FOLLOW);
    // The note the intro covers is not drawn again.
    expect(screen.queryByText(/nothing in this scope was recorded before it/)).toBeNull();
  });

  it("draws a filtered client's badge notes as alerts, since its By client row is gone", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    vi.mocked(codeAgentUse).mockResolvedValue(report({ rows: [cursor], totals: [cursor], notes: CURSOR_NOTES }));
    await pick(user, "Client", "cursor");
    await waitFor(() => expect(screen.queryByRole("table", { name: "By client" })).toBeNull());
    for (const text of [CURSOR_EXPERIMENTAL, CURSOR_FOLLOW])
      expect(screen.getByText(text).closest('[class*="alert_state_info"]')).not.toBeNull();
    // The funnel's tokens hint says it already.
    expect(screen.queryByText(CURSOR_SAVINGS)).toBeNull();
    expect(screen.getByText("not measured for Cursor (Grok Build)")).toBeInTheDocument();
  });

  it("draws a warning note and an info note as alerts, the hook note with its install link", async () => {
    vi.mocked(codeAgentUse).mockResolvedValue({
      ...ANSWER,
      notes: [
        reportNote("trace_log_off", "Code lookups and hook events are not being recorded."),
        reportNote(
          "mcp_without_hook",
          "Codex calls the index over MCP, but no code hook reported: install or enable the Loom plugin; LOOM_SHUNT_REPORT=off also stops hook events.",
          "codex",
        ),
      ],
    });
    show();
    const warning = await screen.findByText("Code lookups and hook events are not being recorded.");
    expect(warning.closest('[class*="alert_state_warning"]')).not.toBeNull();
    expect(screen.queryByText(/recorded per session/)).toBeNull();
    const hook = screen.getByText(/Codex calls the index over MCP/);
    expect(hook.closest('[class*="alert_state_info"]')).not.toBeNull();
    expect(within(hook).getByRole("link", { name: /Install the code hook/ })).toHaveAttribute(
      "href",
      "https://loom.clickhouse.com/docs/features/code-index/agent-use#clients-with-a-code-hook",
    );
    // The text names the client already: no lead-in repeats it.
    expect(within(hook).queryByText("Codex.")).toBeNull();
  });

  it("shows no recorded-only figure for a client whose answers' follows are all counted", async () => {
    const codex = reportRow({
      client: "codex",
      checked: 40,
      eligible: 4,
      answered: 4,
      observed: 0,
      outcomes: { followed: 3, re_ran: 0, worked_around: 0, none: 1 },
      answered_of_eligible: { num: 4, den: 4 },
      answered_of_checked: { num: 4, den: 40 },
      re_ran_or_worked_around: { num: 0, den: 4 },
    });
    vi.mocked(codeAgentUse).mockResolvedValue(report({ rows: [codex], totals: [codex] }));
    show();
    await screen.findByRole("table", { name: "By client" });
    expect(screen.queryByText("Recorded only")).toBeNull();
    expect(screen.queryByText(/recorded only/)).toBeNull();
    expect(section("After an answer")).toHaveTextContent("Followed3of 4 answers");
  });

  it.each([
    ["no_hook_events", "No agent activity recorded yet"],
    ["trace_log_off", "Code lookups are not recorded here"],
    ["no_readable_repositories", "Nothing to report"],
    ["brand_new", "Nothing to report"],
  ])("words an empty report (%s) and keeps the filters", async (reason, title) => {
    vi.mocked(codeAgentUse).mockResolvedValue(
      report({ empty_reason: reason, notes: [reportNote(reason, "The server's own words.")] }),
    );
    show();
    expect(await screen.findByRole("heading", { name: title })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Window" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Refresh" })).toBeInTheDocument();
    expect(screen.queryByText("By week")).toBeNull();
    // The empty state says it: the matching note is not drawn above it.
    expect(screen.queryByText("The server's own words.")).toBeNull();
    // Nothing recorded, so nothing is recorded per session.
    if (reason === "trace_log_off") expect(screen.queryByText(/recorded per session/)).toBeNull();
    // The line says no hook reported only when that is the server's reason.
    if (reason === "no_hook_events") {
      expect(screen.getByText(/^No code hook events in this window · /)).toBeInTheDocument();
      expect(screen.getByRole("link", { name: /Make your agent use the index/ })).toHaveAttribute(
        "href",
        "https://loom.clickhouse.com/docs/features/code-index/agent-use#clients-with-a-code-hook",
      );
    } else expect(screen.queryByText(/No code hook events/)).toBeNull();
  });

  it("says a client filter found nothing, and clears it", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    vi.mocked(codeAgentUse).mockResolvedValue(report({ empty_reason: "no_hook_events" }));
    await pick(user, "Client", "gemini");
    expect(await screen.findByText("Nothing from Gemini CLI in this window.")).toBeInTheDocument();
    vi.mocked(codeAgentUse).mockResolvedValue(ANSWER);
    await user.click(screen.getByRole("button", { name: "Clear the client filter" }));
    await waitFor(() => expect(lastAsked()).toMatchObject({ client: "" }));
    expect(await screen.findByText("By client")).toBeInTheDocument();
  });

  it("says a branch filter found nothing, and shows every branch with the focus on the filter", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    vi.mocked(codeAgentUse).mockResolvedValue(report({ empty_reason: "no_hook_events" }));
    await pick(user, "Branch", "code-app-dev");
    expect(await screen.findByText("Nothing on dev in this window.")).toBeInTheDocument();
    vi.mocked(codeAgentUse).mockResolvedValue(ANSWER);
    await user.click(screen.getByRole("button", { name: "Show every branch" }));
    await waitFor(() => expect(lastAsked()).toMatchObject({ branch: "" }));
    expect(await screen.findByText("By client")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Branch" })).toHaveFocus();
  });

  it("lists the answers to improve as served, each branch by name", async () => {
    show();
    const table = await screen.findByRole("table", { name: "Answers agents re-ran or worked around" });
    expect(cellTexts(table)).toEqual([
      ["src/app/cart.py", "dev", "4", "1", "1"],
      ["src/old.py", "code-gone", "1", "1", "0"],
    ]);
  });

  it("says no answer was re-run or worked around only when none was, else why no file is listed", async () => {
    const answered = reportRow({ answered: 2, outcomes: { followed: 2, re_ran: 0, worked_around: 0, none: 0 } });
    vi.mocked(codeAgentUse).mockResolvedValue(report({ rows: [answered], totals: [answered] }));
    show();
    const none = "No answer was re-run or worked around in this window.";
    const hidden =
      "Their files are not listed: a restricted namespace's paths stay hidden, and a search that named no path has none.";
    expect(await screen.findByText(none)).toBeInTheDocument();
    expect(screen.queryByText(hidden)).toBeNull();
    cleanup();

    // A restricted namespace's answers: counted above, their paths never served.
    const reRan = reportRow({ answered: 2, outcomes: { followed: 1, re_ran: 1, worked_around: 0, none: 0 } });
    vi.mocked(codeAgentUse).mockResolvedValue(report({ rows: [reRan], totals: [reRan], top_paths: [] }));
    show();
    expect(await screen.findByText(hidden)).toBeInTheDocument();
    expect(screen.queryByText(none)).toBeNull();
    expect(screen.queryByRole("table", { name: "Answers agents re-ran or worked around" })).toBeNull();
  });

  it("names the newer tools in words, each op only in its tooltip", async () => {
    show();
    await screen.findByText("Newer tools");
    const tools = section("Newer tools");
    expect(tools).toHaveTextContent("Rename plans2");
    expect(tools).toHaveTextContent("Diagrams1");
    expect(tools).toHaveTextContent("Scope reads0");
    expect(document.body.textContent).not.toMatch(/code\.(rename_plan|diagram|read)/);
    expect(await tipOf(within(tools).getAllByRole("note")[0])).toBe("Calls of code.rename_plan");
  });

  it("names each code tool call figure, the calls without a session with a tip", async () => {
    show();
    await screen.findByText("Code tool calls");
    const tools = section("Code tool calls");
    expect([...must(tools.querySelector(".grid"), "the figures").children].map((s) => s.textContent)).toEqual([
      "Calls6",
      "Sessions2",
      "Index abstained1",
      "Read a returned file2",
      "Searched after a miss1",
      "Without a session0",
    ]);
    expect(await tipOf(within(tools).getByRole("note"))).toBe(
      "Calls from a client whose connection does not say which session it belongs to.",
    );
  });

  it("says there were no hook events once when the report holds code tool calls alone", async () => {
    const hookless =
      "No code hook events in this window. Claude Code and Codex: install or enable the Loom plugin; Cursor (Grok Build), GitHub Copilot CLI, Gemini CLI and OpenCode: loom install --client cursor|copilot|gemini|opencode.";
    const codex = reportRow({
      client: "codex",
      mcp: { calls: 3, sessions: 0, abstained: 0, followed: 1, fell_back: 0, unattributed_calls: 3 },
    });
    vi.mocked(codeAgentUse).mockResolvedValue(
      report({
        rows: [codex],
        totals: [codex],
        notes: [
          reportNote("no_hook_events", hookless),
          reportNote(
            "mcp_without_hook",
            "Codex calls the index over MCP, but no code hook reported: install or enable the Loom plugin; LOOM_SHUNT_REPORT=off also stops hook events.",
            "codex",
          ),
        ],
      }),
    );
    show();
    await screen.findByText("Code tool calls");
    expect(screen.getAllByText(/No code hook events in this window/)).toHaveLength(1);
    expect(screen.getByText(hookless).closest('[class*="alert_state_info"]')).not.toBeNull();
    expect(screen.getByText(/^Last 28 days · Code lookups/)).toBeInTheDocument();
  });

  it("gives the tokens saved figure no hint when no client is measured and none checked a call", async () => {
    const mcp = reportRow({
      client: "mcp",
      tokens_saved_net: null,
      sessions: 1,
      mcp: { calls: 4, sessions: 1, abstained: 0, followed: 1, fell_back: 0, unattributed_calls: 0 },
    });
    vi.mocked(codeAgentUse).mockResolvedValue(report({ rows: [mcp], totals: [mcp] }));
    show();
    await screen.findByText("Code tool calls");
    const figure = must(
      screen.getByRole("button", { name: "How tokens saved is estimated" }).closest(".tabular")?.parentElement,
      "the tokens figure",
    );
    expect(figure).toHaveTextContent(/^not measured$/);
    expect(screen.queryByText(/can be negative|not measured for/)).toBeNull();
  });

  it("says a server without the report does not report agent use yet", async () => {
    vi.mocked(codeAgentUse).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP" }));
    show();
    expect(await screen.findByText("This server does not report agent use yet.")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  });

  it("keeps the report on screen when a refresh reaches a replica without it", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    vi.mocked(codeAgentUse).mockRejectedValue(new ApiError({ status: 404, code: "UNKNOWN_OP" }));
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(await screen.findByText(/^Showing the last read; couldn't refresh agent use: .+/)).toBeInTheDocument();
    expect(screen.getByText("By client")).toBeInTheDocument();
  });

  it("shows a failed first read with Retry, which reads again", async () => {
    const user = userEvent.setup();
    vi.mocked(codeAgentUse).mockRejectedValueOnce(new ApiError({ status: 500, code: "INTERNAL", message: "boom" }));
    show();
    expect(await screen.findByText("Couldn't load agent use")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("By client")).toBeInTheDocument();
    expect(asked()).toHaveLength(2);
  });

  it("reads again on Retry from the skeleton, so a second failure mounts its alert anew", async () => {
    const user = userEvent.setup();
    const boom = new ApiError({ status: 500, code: "INTERNAL", message: "boom" });
    const again = pending();
    vi.mocked(codeAgentUse).mockRejectedValueOnce(boom).mockReturnValueOnce(again.promise);
    show();
    const first = await screen.findByText("Couldn't load agent use");
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("status", { name: "Loading agent use" })).toBeInTheDocument();
    expect(screen.queryByText("Couldn't load agent use")).toBeNull();
    await act(async () => again.reject(boom));
    const second = await screen.findByText("Couldn't load agent use");
    expect(second).not.toBe(first);
    expect(screen.getByRole("alert")).toContainElement(second);
  });

  it("takes the couldn't-refresh line away while a Refresh runs, and puts it back when that fails too", async () => {
    const user = userEvent.setup();
    const boom = new ApiError({ status: 500, code: "INTERNAL", message: "boom" });
    const line = /^Showing the last read; couldn't refresh agent use: /;
    show();
    await screen.findByText("By client");
    const again = pending();
    vi.mocked(codeAgentUse).mockRejectedValueOnce(boom).mockReturnValueOnce(again.promise);
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    expect(await screen.findByText(line)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(screen.queryByText(line)).toBeNull());
    expect(screen.getByRole("table", { name: "By client" }).closest("[aria-busy]")).toHaveAttribute(
      "aria-busy",
      "true",
    );
    await act(async () => again.reject(boom));
    expect(await screen.findByText(line)).toBeInTheDocument();
    expect(screen.getByText("By client")).toBeInTheDocument();
  });

  it("offers a shorter window when the report is too big to read in time", async () => {
    const user = userEvent.setup();
    const tooBig = new ApiError({ status: 422, code: "SCOPE_TOO_LARGE", message: "too many events" });
    show();
    await screen.findByText("By client");
    // With an answer on screen, the line keeps it.
    vi.mocked(codeAgentUse).mockRejectedValue(tooBig);
    await pick(user, "Window", "180");
    expect(
      await screen.findByText(
        "Too much activity to report in time; showing the last read. Choose a shorter window, one branch or one client.",
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("By client")).toBeInTheDocument();
    cleanup();

    // Nothing on screen: its own state, announced, never the generic error.
    show();
    const heading = await screen.findByRole("heading", { name: "Too much activity to report in time" });
    expect(screen.getByRole("alert")).toContainElement(heading);
    expect(screen.queryByText("Couldn't load agent use")).toBeNull();
    expect(screen.queryByRole("button", { name: "Last 28 days" })).toBeNull();
    await pick(user, "Window", "180");
    vi.mocked(codeAgentUse).mockResolvedValue(ANSWER);
    await user.click(await screen.findByRole("button", { name: "Last 28 days" }));
    await waitFor(() => expect(lastAsked()).toMatchObject({ since_days: 28 }));
    expect(await screen.findByText("By client")).toBeInTheDocument();
  });

  it("at the shortest window offers Retry alone, which reads again from the skeleton", async () => {
    const user = userEvent.setup();
    const tooBig = new ApiError({ status: 422, code: "SCOPE_TOO_LARGE" });
    vi.mocked(codeAgentUse).mockRejectedValue(tooBig);
    show();
    await pick(user, "Window", "7");
    await waitFor(() => expect(lastAsked()).toMatchObject({ since_days: 7 }));
    const title = { name: "Too much activity to report in time" };
    const first = await screen.findByRole("heading", title);
    expect(screen.getByRole("alert")).toContainElement(first);
    expect(screen.queryByRole("button", { name: "Last 28 days" })).toBeNull();
    const again = pending();
    vi.mocked(codeAgentUse).mockReturnValue(again.promise);
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByRole("status", { name: "Loading agent use" })).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    // A second failure mounts the alert anew, so it is announced again.
    await act(async () => again.reject(tooBig));
    const second = await screen.findByRole("heading", title);
    expect(second).not.toBe(first);
    expect(screen.getByRole("alert")).toContainElement(second);
  });

  it("drops an answer for a client the tab has left", async () => {
    const user = userEvent.setup();
    show();
    await screen.findByText("By client");
    const first = pending();
    const second = pending();
    vi.mocked(codeAgentUse).mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
    await pick(user, "Client", "cursor");
    await pick(user, "Client", "claude-code");
    const onlyClaude = report({ rows: [claude], totals: [claude] });
    await act(async () => second.resolve(onlyClaude));
    await act(async () => first.resolve(report({ rows: [cursor], totals: [cursor] })));
    const funnel = must(screen.getByText("Reads and searches checked", { selector: "dt" }).closest("dl"), "the funnel");
    expect(funnel).toHaveTextContent("9 · 9 of 10 eligible; 9 of 800 checked");
  });

  it("keeps its read when the page shows another branch of the repository", async () => {
    const { rerender } = show();
    await screen.findByText("By client");
    rerender(<AgentUseTab key={DEV.repo} repo={DEV} siblings={SIBLINGS} />);
    await screen.findByText("By client");
    expect(asked()).toHaveLength(1);
  });
});
