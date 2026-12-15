import { cleanup, render, screen } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { DecisionConfirmation, DecisionOrigin, DecisionQuote, DecisionReview, MemoryById } from "../api";
import { axeViolations } from "../test/axe";
import {
  ACTIONS_UNREAD_LINE,
  ConfirmationLabel,
  DecisionDate,
  OriginBadge,
  QuoteLink,
  REVIEWS_OVER_CAP_LINE,
  REVIEWS_UNREAD_LINE,
  ReviewHistory,
  reviewNotice,
  SaidBy,
  SourceGoneBanner,
} from "./DecisionTrust";

vi.mock("../api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api")>()),
  getMemoryById: vi.fn(),
}));
import { getMemoryById } from "../api";

// Where a decision came from, who said its outcome and when, the link to the words, and the
// banner of a decision whose source document was removed.

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

const MEETING: DecisionQuote = {
  text: "We ship the beta on Friday.",
  turn_id: 4,
  speaker: "Ben",
  offset_start_ms: 754_000,
  offset_end_ms: 760_000,
  said_at: "2026-11-03T14:12:00Z",
  permalink: "",
  recording_file: 1,
  recording_files: 1,
  offset_text: "12:34 into the recording",
  link: "https://zoom.us/rec/share/abc",
  link_kind: "recording",
  time_precision: "turn",
  section_window: "",
};

const quote = (over: Partial<DecisionQuote>): DecisionQuote => ({ ...MEETING, ...over });

describe("OriginBadge", () => {
  it.each<[DecisionOrigin, string]>([
    ["meeting", "From a meeting transcript"],
    ["chat", "From Slack"],
    ["document", "From a document"],
    ["recorded", "Recorded"],
  ])("names a %s decision's origin", (origin, words) => {
    render(<OriginBadge origin={origin} />);
    expect(screen.getByText(words)).toBeInTheDocument();
  });

  it("calls a chat decision Slack, never a thread", () => {
    const { container } = render(<OriginBadge origin="chat" />);
    expect(container.textContent).not.toMatch(/thread/i);
  });
});

describe("SaidBy", () => {
  it("says who said a meeting quote, where in the recording and when", () => {
    render(<SaidBy quote={MEETING} origin="meeting" />);
    expect(screen.getByText("Said by Ben · 12:34 into the recording · Nov 3, 2026, 14:12 UTC")).toBeInTheDocument();
  });

  it("prints a later recording file's offset as the server words it", () => {
    const later = quote({
      offset_start_ms: 5_000,
      said_at: "2026-11-03T14:20:00Z",
      recording_file: 2,
      recording_files: 2,
      offset_text: "0:05 into recording 2 of 2",
    });
    render(<SaidBy quote={later} origin="meeting" />);
    expect(screen.getByText("Said by Ben · 0:05 into recording 2 of 2 · Nov 3, 2026, 14:20 UTC")).toBeInTheDocument();
  });

  it("prints a Meet export's marker offset", () => {
    const marker = quote({
      offset_end_ms: null,
      recording_file: 0,
      recording_files: 0,
      offset_text: "12:34 into the meeting",
      time_precision: "marker",
      link: "https://drive.google.com/file/d/x",
      link_kind: "transcript",
    });
    render(<SaidBy quote={marker} origin="meeting" />);
    expect(screen.getByText("Said by Ben · 12:34 into the meeting · Nov 3, 2026, 14:12 UTC")).toBeInTheDocument();
  });

  it("says who wrote a chat quote and when, with no offset", () => {
    const chat = quote({
      speaker: "Ana",
      offset_start_ms: null,
      offset_end_ms: null,
      said_at: "2026-12-03T09:41:00Z",
      permalink: "https://acme.slack.com/archives/C1/p1",
      recording_file: 0,
      recording_files: 0,
      offset_text: "",
      link: "https://acme.slack.com/archives/C1/p1",
      link_kind: "chat",
    });
    render(<SaidBy quote={chat} origin="chat" />);
    expect(screen.getByText("Said by Ana · Dec 3, 2026, 09:41 UTC")).toBeInTheDocument();
  });

  it("names the section of a quote with no turn", () => {
    const unlocated = quote({
      turn_id: null,
      speaker: "",
      offset_start_ms: null,
      offset_end_ms: null,
      said_at: null,
      offset_text: "",
      time_precision: "section",
      section_window: "10:00–15:00",
    });
    render(<SaidBy quote={unlocated} origin="meeting" />);
    expect(screen.getByText("Said between 10:00 and 15:00 into the recording")).toBeInTheDocument();
  });

  it("prints no line for a quote with no turn and no window", () => {
    const unlocated = quote({
      turn_id: null,
      speaker: "",
      offset_start_ms: null,
      said_at: null,
      offset_text: "",
      time_precision: "section",
      section_window: "",
    });
    const { container } = render(<SaidBy quote={unlocated} origin="meeting" />);
    expect(container.textContent).not.toMatch(/Said/);
  });

  it("passes axe", async () => {
    const { container } = render(<SaidBy quote={MEETING} origin="meeting" />);
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("QuoteLink", () => {
  it("opens the recording, saying where to go in it", async () => {
    const open = vi.spyOn(window, "open").mockImplementation(() => null);
    render(<QuoteLink quote={MEETING} />);
    const button = screen.getByRole("button", { name: "Open recording" });
    expect(button).toHaveAccessibleName("Open recording");
    expect(button).toHaveAccessibleDescription("then go to 12:34");
    await userEvent.click(button);
    expect(open).toHaveBeenCalledWith(MEETING.link, "_blank", "noopener,noreferrer");
  });

  it("names the recording file of a meeting recorded in several", () => {
    const later = quote({ offset_start_ms: 5_000, recording_file: 2, recording_files: 2 });
    render(<QuoteLink quote={later} />);
    expect(screen.getByRole("button", { name: "Open recording" })).toHaveAccessibleDescription(
      "then go to 0:05 in recording 2 of 2",
    );
  });

  it("opens a Meet export's transcript, with no place to go", () => {
    const marker = quote({
      recording_file: 0,
      recording_files: 0,
      time_precision: "marker",
      link: "https://drive.google.com/file/d/x",
      link_kind: "transcript",
    });
    const { container } = render(<QuoteLink quote={marker} />);
    const button = screen.getByRole("button", { name: "Open transcript in Drive" });
    expect(button).not.toHaveAttribute("aria-describedby");
    expect(container.textContent).not.toMatch(/then go to/);
  });

  it("opens the transcript of a recording whose link is not kept, with no place to go", () => {
    // A recorded meeting whose recording link is off: the server links the transcript.
    const transcript = quote({ link: "https://drive.google.com/file/d/x", link_kind: "transcript" });
    const { container } = render(<QuoteLink quote={transcript} />);
    expect(screen.getByRole("button", { name: "Open transcript in Drive" })).not.toHaveAttribute("aria-describedby");
    expect(screen.queryByRole("button", { name: "Open recording" })).toBeNull();
    expect(container.textContent).not.toMatch(/then go to/);
  });

  it("opens a chat quote's message in Slack", () => {
    const chat = quote({
      offset_start_ms: null,
      recording_file: 0,
      recording_files: 0,
      link: "https://acme.slack.com/archives/C1/p1",
      link_kind: "chat",
    });
    render(<QuoteLink quote={chat} />);
    expect(screen.getByRole("button", { name: "Open in Slack" })).not.toHaveAttribute("aria-describedby");
  });

  it("shows no button without a link", () => {
    render(<QuoteLink quote={quote({ link: "", link_kind: "" })} />);
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("never promises a position in the link's own words", () => {
    const { container } = render(<SaidBy quote={MEETING} origin="meeting" />);
    expect(container.textContent).not.toMatch(/into it/);
  });
});

describe("SourceGoneBanner", () => {
  it("says the source is gone and why the decision stays", async () => {
    const { container } = render(<SourceGoneBanner />);
    expect(screen.getByRole("status")).toHaveTextContent(
      "Source gone: the document this decision was mined from was removed. A person stood behind the decision, so it stays.",
    );
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("DecisionDate", () => {
  // Fails when a meeting or chat decision reads as decided on the day it was mined, or a
  // recorded one reads as said.
  it.each<[DecisionOrigin | undefined, string]>([
    ["meeting", "Said Nov 3, 2026"],
    ["chat", "Said Nov 3, 2026"],
    ["document", "Decided Nov 3, 2026"],
    ["recorded", "Decided Nov 3, 2026"],
    // A server that predates origin: the date it serves is when the decision was recorded.
    [undefined, "Decided Nov 3, 2026"],
  ])("dates a %s decision as %s", (origin, text) => {
    render(<DecisionDate madeAt="2026-11-03T14:12:00Z" origin={origin} />);
    const time = screen.getByText(text);
    expect(time.tagName).toBe("TIME");
    expect(time).toHaveAttribute("dateTime", "2026-11-03T14:12:00.000Z");
  });

  it("takes the day in UTC, with the UTC time in its tooltip", async () => {
    render(<DecisionDate madeAt="2026-11-03T23:30:00Z" origin="meeting" />);
    await userEvent.hover(screen.getByText("Said Nov 3, 2026"));
    expect(await screen.findByRole("tooltip")).toHaveTextContent("Nov 3, 2026, 23:30 UTC");
  });

  it("renders nothing for a time that does not parse", () => {
    const { container } = render(<DecisionDate madeAt="" origin="meeting" />);
    expect(container).toBeEmptyDOMElement();
  });

  it("passes axe", async () => {
    const { container } = render(<DecisionDate madeAt="2026-11-03T14:12:00Z" origin="meeting" />);
    expect(await axeViolations(container)).toEqual([]);
  });
});

const NOBODY: DecisionConfirmation = {
  state: "unconfirmed",
  by: [],
  process_checked: false,
  stale_review: false,
  needs_evidence: false,
  marked_wrong: null,
};
const confirmation = (over: Partial<DecisionConfirmation>): DecisionConfirmation => ({ ...NOBODY, ...over });
const ANA = { actor: "human:ana@acme.com", at: "2026-11-03T15:00:00Z", participant: true };
const BEN = { actor: "human:ben@acme.com", at: "2026-11-03T14:30:00Z", participant: false };

describe("ConfirmationLabel", () => {
  it.each<[DecisionOrigin, DecisionConfirmation, string]>([
    ["meeting", NOBODY, "Unconfirmed · from a meeting"],
    ["chat", NOBODY, "Unconfirmed · from Slack"],
    [
      "meeting",
      confirmation({ state: "confirmed", by: [ANA, BEN] }),
      "Confirmed by ana@acme.com (participant) and 1 other",
    ],
    ["chat", confirmation({ state: "confirmed", by: [ANA] }), "Confirmed by ana@acme.com (participant)"],
    ["meeting", confirmation({ state: "corrected", by: [BEN] }), "Edited by ben@acme.com"],
    ["chat", confirmation({ state: "corrected", by: [ANA, BEN] }), "Edited by ben@acme.com and 1 other"],
    ["meeting", confirmation({ process_checked: true }), "Checked by a process"],
    ["chat", confirmation({ process_checked: true }), "Checked by a process"],
    [
      "meeting",
      confirmation({ marked_wrong: { actor: "human:cy@acme.com", at: "2026-11-04T08:00:00Z" } }),
      "Marked wrong by cy@acme.com",
    ],
    ["chat", confirmation({ needs_evidence: true }), "Unconfirmed · from Slack · A steward asked for evidence"],
  ])("labels a %s decision", (origin, c, words) => {
    render(<ConfirmationLabel origin={origin} confirmation={c} status="active" />);
    expect(screen.getByText(words)).toBeInTheDocument();
  });

  it("labels no rejected row, no document or recorded decision, and nothing a server a release behind sends", () => {
    const confirmed = confirmation({ state: "confirmed", by: [ANA] });
    for (const [origin, c, status] of [
      ["meeting", confirmed, "rejected"],
      ["document", confirmed, "active"],
      ["recorded", confirmed, "active"],
      ["meeting", undefined, "active"],
    ] as const) {
      const { container } = render(<ConfirmationLabel origin={origin} confirmation={c} status={status} />);
      expect(container).toBeEmptyDOMElement();
      cleanup();
    }
  });

  it.each(["review_records_unread (TimeoutError)", "review_records_over_cap"])(
    "says the reviews went unread rather than unconfirmed when the read names %s",
    (effect) => {
      render(
        <ConfirmationLabel
          origin="meeting"
          confirmation={NOBODY}
          status="active"
          degraded={["decision_trust: roles_unread", `decision_trust: ${effect}`]}
        />,
      );
      expect(screen.getByText("Reviews could not be read")).toBeInTheDocument();
      expect(screen.queryByText(/Unconfirmed/)).toBeNull();
    },
  );
});

describe("reviewNotice", () => {
  it("puts the unread reviews in place of the label and the actions, and unread rights in place of the actions", () => {
    expect(reviewNotice(["decision_trust: review_records_unread (TimeoutError)"])).toEqual({
      line: REVIEWS_UNREAD_LINE,
      labelKept: false,
    });
    expect(reviewNotice(["decision_trust: roles_unread", "decision_trust: review_records_over_cap"])).toEqual({
      line: REVIEWS_OVER_CAP_LINE,
      labelKept: false,
    });
    expect(reviewNotice(["decision_trust: item_facts_unread (TimeoutError)"])).toEqual({
      line: ACTIONS_UNREAD_LINE,
      labelKept: true,
    });
    expect(REVIEWS_UNREAD_LINE).not.toMatch(/Unconfirmed/);
  });

  it("says nothing for a whole read, or for a note of another read", () => {
    expect(reviewNotice(undefined)).toBeNull();
    expect(reviewNotice([])).toBeNull();
    expect(reviewNotice(["memory.get: recall_breakdown_unread"])).toBeNull();
  });
});

const review = (over: Partial<DecisionReview>): DecisionReview => ({
  review_id: "r1",
  action: "confirm",
  via: "decision.review",
  actor: "human:ana@acme.com",
  at: "2026-03-04T14:02:00Z",
  participant: false,
  fields: [],
  before: null,
  after: null,
  reason: "",
  note: "",
  withdraws: "",
  ...over,
});

describe("ReviewHistory", () => {
  it("reads the records when opened and words each one", async () => {
    const reviews = [
      review({ review_id: "r1", participant: true }),
      review({
        review_id: "r2",
        action: "correct",
        actor: "human:ben@acme.com",
        fields: ["outcome", "alternatives"],
        before: "Keep the in-process cache at 64 MB",
        after: null,
      }),
      review({ review_id: "r3", action: "reject", actor: "human:cy@acme.com", reason: "Not decided here" }),
      review({
        review_id: "r4",
        action: "withdraw",
        actor: "human:dee@acme.com",
        withdraws: "r3",
        fields: ["as_admin"],
      }),
      review({ review_id: "r5", action: "process_checked", actor: "process:ci-bot", note: "Linted." }),
    ];
    vi.mocked(getMemoryById).mockResolvedValue({ found: true, reviews } as MemoryById);
    const { container } = render(<ReviewHistory org="acme" memoryId="m-1" />);
    expect(getMemoryById).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole("button", { name: "Review history" }));
    expect(getMemoryById).toHaveBeenCalledWith("acme", "m-1", { include_reviews: true, omit_high_value: true });
    const items = await screen.findAllByRole("listitem");
    expect(items.map((li) => li.textContent)).toEqual([
      "Confirmed · ana@acme.com (participant) · Mar 4, 2026, 14:02 UTC",
      "Corrected · ben@acme.com · Mar 4, 2026, 14:02 UTCChanged: outcome, alternativesBefore: Keep the in-process cache at 64 MBAfter: Text no longer kept",
      "Marked wrong · cy@acme.com · Mar 4, 2026, 14:02 UTCReason: Not decided here",
      "Reopened · dee@acme.com (namespace admin) · Mar 4, 2026, 14:02 UTC",
      "Checked · ci-bot · Mar 4, 2026, 14:02 UTCNote: Linted.",
    ]);
    expect(await axeViolations(container)).toEqual([]);
  });

  it("says when no one reviewed the decision, and when the read failed", async () => {
    vi.mocked(getMemoryById).mockResolvedValue({ found: true, reviews: [] } as unknown as MemoryById);
    render(<ReviewHistory org="acme" memoryId="m-1" />);
    await userEvent.click(screen.getByRole("button", { name: "Review history" }));
    expect(await screen.findByText("No one has reviewed this decision.")).toBeInTheDocument();
    cleanup();
    vi.mocked(getMemoryById).mockRejectedValue(new Error("down"));
    render(<ReviewHistory org="acme" memoryId="m-2" />);
    await userEvent.click(screen.getByRole("button", { name: "Review history" }));
    expect(await screen.findByText("The review history could not be read.")).toBeInTheDocument();
  });

  it.each<[string, Record<string, string[]>]>([
    ["records went unread", { degraded: ["decision_trust: review_records_unread (TimeoutError)"] }],
    ["a server a release behind ignored the option", { ignored_args: ["include_reviews"] }],
  ])("reads no reviews as a failed read when %s", async (_why, answer) => {
    vi.mocked(getMemoryById).mockResolvedValue({ found: true, ...answer } as unknown as MemoryById);
    render(<ReviewHistory org="acme" memoryId="m-3" />);
    await userEvent.click(screen.getByRole("button", { name: "Review history" }));
    expect(await screen.findByText("The review history could not be read.")).toBeInTheDocument();
    expect(screen.queryByText("No one has reviewed this decision.")).toBeNull();
  });

  it("reads again when reopened after a failed read", async () => {
    vi.mocked(getMemoryById)
      .mockRejectedValueOnce(new Error("down"))
      .mockResolvedValueOnce({ found: true, reviews: [] } as unknown as MemoryById);
    render(<ReviewHistory org="acme" memoryId="m-4" />);
    const toggle = screen.getByRole("button", { name: "Review history" });
    await userEvent.click(toggle);
    expect(await screen.findByText("The review history could not be read.")).toBeInTheDocument();
    await userEvent.click(toggle);
    await userEvent.click(toggle);
    expect(await screen.findByText("No one has reviewed this decision.")).toBeInTheDocument();
  });
});
