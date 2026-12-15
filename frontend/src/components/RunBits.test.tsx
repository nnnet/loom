import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it } from "vitest";
import { axeViolations } from "../test/axe";
import { act, cleanup, render, screen } from "../test/rtl";
import { whoOf } from "../lib/runWords";
import { useStore } from "../lib/state";
import { ChecksLine, DetailsHidden, NoReadableRun, RequirementList, RunStateChip, VisibleToLine } from "./RunBits";

// A run's state, checks and requirements read as text as well as colour, and the lines for a
// run the viewer cannot read link to the Sharing page.

afterEach(() => cleanup());

const chip = (over: Partial<Parameters<typeof RunStateChip>[0]> = {}) => (
  <RunStateChip
    state="waiting_on_person"
    reason="question"
    stateSince="2026-09-21T11:48:00Z"
    lastActivityAt="2026-09-21T11:58:00Z"
    startedAt="2026-09-21T11:00:00Z"
    who={whoOf("human:me@example.com", true)}
    client="claude-code"
    checks={[]}
    {...over}
  />
);

describe("RunStateChip", () => {
  // Fails when the state is only a colour, or its time is not machine-readable.
  it("says the state in words and its time in a <time>", async () => {
    const { container } = render(chip());
    const state = container.querySelector(".run-state");
    expect(state?.textContent).toMatch(/^Waiting on you: question, asked/);
    const time = container.querySelector("time");
    expect(time?.getAttribute("dateTime")).toBe("2026-09-21T11:48:00.000Z");
    expect(await axeViolations(container)).toEqual([]);
  });

  // Fails when a permission prompt does not say what clears it.
  it("tells what clears a permission prompt", async () => {
    render(chip({ reason: "permission" }));
    const detail = screen.getByRole("note");
    expect(detail).toHaveTextContent("permission prompt shown");
    act(() => detail.focus());
    expect(await screen.findByRole("tooltip")).toHaveTextContent(
      "Clears when the approved command finishes, the prompt is denied or the turn moves on.",
    );
  });

  it("draws no colon or time when the state has neither", () => {
    const { container } = render(chip({ state: "stuck", reason: "repeated_failure" }));
    expect(container.querySelector(".run-state")?.textContent).toBe("Stuck");
    expect(container.querySelector("time")).toBeNull();
  });
});

describe("ChecksLine and RequirementList", () => {
  it("lists each check's latest result, and nothing for none", () => {
    const { container, rerender } = render(
      <ChecksLine
        checks={[
          { name: "pytest", latest: "fail", streak: 2 },
          { name: "ruff", latest: "pass", streak: 1 },
        ]}
      />,
    );
    expect(container).toHaveTextContent("pytest failing, 2 in a row; ruff passing");
    rerender(<ChecksLine checks={[]} />);
    expect(container).toBeEmptyDOMElement();
  });

  // Fails when a run with no requirements draws an empty list, or coverage is colour alone.
  it("says a run declared none, and marks each requirement in words", async () => {
    const { container, rerender } = render(<RequirementList requirements={[]} showText />);
    expect(container).toHaveTextContent("No requirements declared for this run.");
    rerender(
      <RequirementList
        requirements={[
          { id: "R1", text: "Invoices round to cents", covered: true },
          { id: "R2", text: "Refunds keep the tax", covered: false },
        ]}
        showText={false}
      />,
    );
    expect(screen.getByText("R1").parentElement).toHaveTextContent("R1covered");
    expect(screen.getByText("R2").parentElement).toHaveTextContent("R2no passing check");
    expect(screen.queryByText("Invoices round to cents")).toBeNull();
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("VisibleToLine, DetailsHidden and NoReadableRun", () => {
  afterEach(() => useStore.setState({ identity: null }));

  it("says who sees the run, and nothing for no audience", () => {
    const { container, rerender } = render(<VisibleToLine visibleTo={[{ kind: "you", name: "" }]} />);
    expect(container).toHaveTextContent("Visible to: you");
    rerender(<VisibleToLine visibleTo={[]} />);
    expect(container).toBeEmptyDOMElement();
  });

  // Fails when the way to share runs is not a link to the Sharing page.
  it("links the way to share runs to the Sharing page", async () => {
    window.history.replaceState(null, "", "/runs?namespace=ns");
    useStore.setState({ identity: { org: "dev", namespace: "ns", agent: "loom-ui" }, view: "runs" });
    const { container } = render(
      <>
        <DetailsHidden actor="human:maya" namespace="personal-maya" />
        <NoReadableRun />
      </>,
    );
    expect(container).toHaveTextContent(
      "Details hidden: ask maya for read on personal-maya, or share a team namespace.",
    );
    expect(container).toHaveTextContent(
      "No run you can read is linked. Runs are shared through a team namespace or a grant.",
    );
    await userEvent.click(screen.getByRole("button", { name: "a team namespace or a grant" }));
    expect(useStore.getState().view).toBe("sharing");
    expect(await axeViolations(container)).toEqual([]);
  });
});
