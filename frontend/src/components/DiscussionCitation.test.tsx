import { cleanup, render, screen } from "../test/rtl";
import { afterEach, describe, expect, it } from "vitest";
import type { DiscussionHit, DiscussionTurn } from "../api";
import { axeViolations } from "../test/axe";
import { DiscussionCitation, DiscussionCitationLink, discussionLabel } from "./DiscussionCitation";

// Who said a search row's passage and when: the speakers the agent's label lists, where the
// passage plays, a chat's time in words a screen reader reads, and the link with the time to
// go to beside it.

afterEach(cleanup);

const turn = (more: Partial<DiscussionTurn> = {}): DiscussionTurn => ({
  turn_id: 1,
  speaker: "Ben",
  offset_start_ms: 754_000,
  offset_end_ms: 760_000,
  recording_file: 1,
  said_at: "2026-11-03T14:12:00Z",
  permalink: "",
  char_start: 0,
  char_end: 20,
  ...more,
});

const hit = (more: Partial<DiscussionHit> = {}): DiscussionHit => ({
  kind: "meeting",
  title: "Weekly",
  topic: "",
  item_time: "2026-11-03T14:00:00Z",
  recording_link: null,
  recording_files: 1,
  time_precision: "turn",
  confidence_available: false,
  low_confidence_spans: [],
  offset_text: "12:34 into the recording",
  turns: [turn(), turn({ turn_id: 3, speaker: "Ana", offset_start_ms: 765_000, offset_end_ms: 771_000 })],
  turn_count: 3,
  speakers: ["Ben", "Ana"],
  turns_truncated: false,
  ...more,
});

const line = (d: DiscussionHit) => render(<DiscussionCitation discussion={d} />).container.textContent;

describe("DiscussionCitation", () => {
  it("names a meeting passage's speakers and where it plays", () => {
    expect(line(hit())).toBe("Ben, Ana · 12:34–12:51 into the recording");
  });

  it("lists three speakers, then how many more", () => {
    expect(line(hit({ speakers: ["Ben", "Ana", "Cy", "Dee"] }))).toBe(
      "Ben, Ana, Cy and 1 more · 12:34–12:51 into the recording",
    );
  });

  it("gives only the first offset across recording files, and names a later file", () => {
    const across = hit({
      recording_files: 2,
      turns: [
        turn({ offset_start_ms: 1_198_000, offset_end_ms: 1_200_000 }),
        turn({ turn_id: 4, speaker: "Ana", recording_file: 2, offset_start_ms: 3_000, offset_end_ms: 9_000 }),
      ],
    });
    expect(line(across)).toBe("Ben, Ana · 19:58 into recording 1 of 2");
    cleanup();
    const later = hit({
      recording_files: 2,
      speakers: ["Ben"],
      turns: [turn({ recording_file: 2, offset_start_ms: 5_000, offset_end_ms: 21_000 })],
    });
    expect(line(later)).toBe("Ben · 0:05–0:21 into recording 2 of 2");
  });

  it("gives a Meet export's time marker and a section nothing more", () => {
    const marker = hit({
      time_precision: "marker",
      recording_files: 0,
      speakers: ["Ben"],
      turns: [turn({ offset_end_ms: null, recording_file: 0 })],
    });
    expect(line(marker)).toBe("Ben · 12:34 into the meeting");
    cleanup();
    const section = hit({ time_precision: "section", turns: [], speakers: [], turn_count: 0 });
    expect(render(<DiscussionCitation discussion={section} />).container.innerHTML).toBe("");
  });

  it("says a chat message's time in words a screen reader reads", async () => {
    const chat = hit({
      kind: "chat",
      recording_files: 0,
      speakers: ["Ana"],
      turns: [turn({ speaker: "Ana", offset_start_ms: null, offset_end_ms: null, recording_file: 0 })],
    });
    const { container } = render(<DiscussionCitation discussion={chat} />);
    expect(container.textContent).toMatch(/^Ana · /);
    expect(container.textContent).toContain("14:12 UTC");
    expect(discussionLabel(chat)).toMatch(/^Ana · .*14:12 UTC$/);
    expect(await axeViolations(container)).toEqual([]);
  });
});

describe("DiscussionCitationLink", () => {
  it("opens the recording and says where to go in it, beside the link", async () => {
    const d = hit({ recording_link: "https://zoom.us/rec/share/xyz" });
    const { container } = render(<DiscussionCitationLink discussion={d} name="Weekly" id="row-0" />);
    const link = screen.getByRole("link", { name: "Open recording: Weekly (opens in a new tab)" });
    expect(link).toHaveAttribute("href", "https://zoom.us/rec/share/xyz");
    const goTo = screen.getByText("then go to 12:34");
    expect(link.getAttribute("aria-describedby")).toBe(goTo.id);
    expect(link).not.toContainElement(goTo);
    expect(await axeViolations(container)).toEqual([]);
  });

  it("links a chat's first cited message and nothing for a link that fails the check", () => {
    const message = "https://acme.slack.com/archives/C1/p1";
    const chat = hit({ kind: "chat", turns: [turn({ permalink: message, offset_start_ms: null })] });
    render(<DiscussionCitationLink discussion={chat} name="general" id="row-1" />);
    const link = screen.getByRole("link", { name: /^Open in Slack/ });
    expect(link).toHaveAttribute("href", message);
    expect(link).not.toHaveAttribute("aria-describedby");
    cleanup();
    const unsafe = hit({ recording_link: "http://zoom.us/rec/share/xyz" });
    const { container } = render(<DiscussionCitationLink discussion={unsafe} name="Weekly" id="row-2" />);
    expect(container.innerHTML).toBe("");
  });
});
