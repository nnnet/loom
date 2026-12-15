import { cleanup, render, screen, waitFor } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DecisionOrigin } from "../api";
import type { ReviewResult } from "../api/decisionReview";
import { ApiError } from "../lib/errors";
import { axeViolations } from "../test/axe";
import { CHANGED_LINE, DecisionReviewActions, type ReviewFields } from "./DecisionReviewActions";
import { ACTIONS_UNREAD_LINE, REVIEWS_OVER_CAP_LINE, REVIEWS_UNREAD_LINE } from "./DecisionTrust";

// A decision's review actions come from the read: Confirm and Withdraw my confirmation
// when offered, and a refused action shown closed with the server's own sentence.

vi.mock("./Toast", () => ({ toast: vi.fn(), toastError: vi.fn() }));
vi.mock("../api/decisionReview", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/decisionReview")>()),
  reviewDecision: vi.fn(),
}));
import { reviewDecision } from "../api/decisionReview";
import { toast } from "./Toast";

const SHA = "c".repeat(64);
const NOT_ON_LIST =
  "You aren't on this meeting's attendee list as ana@acme.com. Ask someone with write access to this namespace to confirm it.";
const WRITER = "Confirming needs write access to this namespace.";

const result = (participant: boolean, actor = "human:ana@acme.com"): ReviewResult => ({
  changed: true,
  memory_id: "m1",
  namespace: "team",
  version: 4,
  content_sha256: SHA,
  status: "active",
  confirmation: {
    state: "confirmed",
    by: [{ actor, at: "2026-11-03T14:12:00Z", participant }],
    process_checked: false,
    stale_review: false,
    needs_evidence: false,
    marked_wrong: null,
  },
  review_id: "r1",
  actor,
  check_flags_reviewed: 0,
  sha256_before: SHA,
  participant,
});

function show(fields: ReviewFields, origin: DecisionOrigin = "meeting", onReviewed = () => {}) {
  return render(
    <DecisionReviewActions
      org="dev"
      namespace="team"
      memoryId="m1"
      origin={origin}
      contentSha256={SHA}
      fields={fields}
      onReviewed={onReviewed}
    />,
  );
}

afterEach(() => {
  cleanup();
  vi.clearAllMocks();
});

describe("DecisionReviewActions", () => {
  it("offers a writer or a participant Confirm, and Withdraw my confirmation once confirmed", async () => {
    show({ review_actions: ["confirm"], review_refusals: {}, review_refusal_text: {} });
    const confirm = screen.getByRole("button", { name: "Confirm" });
    expect(confirm).not.toHaveAttribute("aria-disabled");
    expect(screen.queryByRole("button", { name: "Withdraw my confirmation" })).toBeNull();
    expect(await axeViolations(document.body)).toEqual([]);
    cleanup();
    show({ review_actions: ["withdraw"], review_refusals: {}, review_refusal_text: {} });
    expect(screen.queryByRole("button", { name: "Confirm" })).toBeNull();
    expect(screen.getByRole("button", { name: "Withdraw my confirmation" })).not.toHaveAttribute("aria-disabled");
  });

  it.each([
    ["a reader who took no part", "meeting", NOT_ON_LIST],
    ["a reader of a recorded decision", "recorded", WRITER],
  ] as const)("shows %s Confirm closed, with exactly the server's sentence", (_who, origin, text) => {
    show({ review_actions: [], review_refusals: { confirm: "x" }, review_refusal_text: { confirm: text } }, origin);
    const confirm = screen.getByRole("button", { name: "Confirm" });
    expect(confirm).toHaveAttribute("aria-disabled", "true");
    expect(confirm).toHaveAccessibleDescription(text);
    expect(text.includes("service account")).toBe(false);
  });

  it("shows no action whose refusal has no sentence, and nothing for a server a release behind", () => {
    const { container } = show({ review_actions: [], review_refusals: { withdraw: "person_required" } });
    expect(container).toBeEmptyDOMElement();
    cleanup();
    expect(show({}).container).toBeEmptyDOMElement();
  });

  it.each([
    ["meeting", "Confirm the meeting decided this, as written. It doesn't mean you agree."],
    ["chat", "Confirm the Slack conversation decided this, as written. It doesn't mean you agree."],
    ["document", "Confirm this decision is right, as written."],
    ["recorded", "Confirm this decision is right, as written."],
  ] as const)("says what a confirm of a %s decision means", async (origin, tip) => {
    show({ review_actions: ["confirm"] }, origin);
    await userEvent.hover(screen.getByRole("button", { name: "Confirm" }));
    expect(await screen.findByRole("tooltip")).toHaveTextContent(tip);
  });

  it("confirms the text it shows and undoes it with a withdraw", async () => {
    const reviewed = vi.fn();
    vi.mocked(reviewDecision).mockResolvedValue(result(true));
    show({ review_actions: ["confirm"] }, "meeting", reviewed);
    await userEvent.click(screen.getByRole("button", { name: "Confirm" }));
    await waitFor(() =>
      expect(reviewDecision).toHaveBeenCalledWith({ org: "dev", namespace: "team" }, "m1", "confirm", {
        ifMatch: SHA,
      }),
    );
    expect(toast).toHaveBeenCalledWith("Confirmed. Shown as confirmed by you (participant).", "ok", {
      action: expect.objectContaining({ label: "Undo" }),
    });
    expect(reviewed).toHaveBeenCalled();
    const undo = vi.mocked(toast).mock.calls[0]?.[2]?.action;
    vi.mocked(reviewDecision).mockResolvedValue(result(false));
    undo?.run();
    await waitFor(() =>
      expect(reviewDecision).toHaveBeenLastCalledWith({ org: "dev", namespace: "team" }, "m1", "withdraw", {
        ifMatch: undefined,
      }),
    );
    await waitFor(() => expect(toast).toHaveBeenLastCalledWith("Confirmation withdrawn.", "ok"));
  });

  // The caller's own record decides "(participant)": the newest confirmation may be another
  // person's, as after a repeat confirm by Ana once Ben, who attended, confirmed.
  it("names no participation the caller's own record lacks", async () => {
    const ben = { actor: "human:ben@acme.com", at: "2026-11-03T15:00:00Z", participant: true };
    const mine = result(false);
    vi.mocked(reviewDecision).mockResolvedValue({
      ...mine,
      changed: false,
      confirmation: { ...mine.confirmation, by: [ben, ...mine.confirmation.by] },
    });
    show({ review_actions: ["confirm"] }, "document");
    await userEvent.click(screen.getByRole("button", { name: "Confirm" }));
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith("Confirmed. Shown as confirmed by you.", "ok", expect.anything()),
    );
  });

  it("says the decision changed when the confirm is refused for another text", async () => {
    const reviewed = vi.fn();
    vi.mocked(reviewDecision).mockRejectedValue(
      new ApiError({ status: 409, code: "PRECONDITION_FAILED", message: "changed" }),
    );
    show({ review_actions: ["confirm"] }, "meeting", reviewed);
    await userEvent.click(screen.getByRole("button", { name: "Confirm" }));
    await waitFor(() => expect(toast).toHaveBeenCalledWith(CHANGED_LINE, "info"));
    expect(reviewed).toHaveBeenCalled();
  });

  it.each([
    ["decision_trust: review_records_unread (TimeoutError)", REVIEWS_UNREAD_LINE],
    ["decision_trust: review_records_over_cap", REVIEWS_OVER_CAP_LINE],
    ["decision_trust: item_facts_unread (TimeoutError)", ACTIONS_UNREAD_LINE],
    ["decision_trust: roles_unread", ACTIONS_UNREAD_LINE],
  ])("says a read that could not decide them (%s) instead of offering none", (note, line) => {
    show({ review_actions: [], review_refusals: {}, review_refusal_text: {}, degraded: [note] });
    expect(screen.getByText(line)).toBeInTheDocument();
    expect(screen.queryByRole("button")).toBeNull();
  });
});
