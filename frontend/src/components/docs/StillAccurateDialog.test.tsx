import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { PartOut } from "../../api/knowledge";
import { confirmSections } from "../../api/livingDocs";
import { axeViolations } from "../../test/axe";
import { cleanup, render, screen, within } from "../../test/rtl";
import { toast } from "../Toast";
import { mark, part } from "./fixtures";
import { StillAccurateDialog } from "./StillAccurateDialog";

vi.mock("../../api/livingDocs", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../api/livingDocs")>()),
  confirmSections: vi.fn(),
}));
vi.mock("../Toast", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../Toast")>()),
  toast: vi.fn(),
}));

const TARGET = { org: "acme", namespace: "team", sourceUri: "loom://docs/setup.md", revision: 3 };

function open(over: { onConfirmed?: () => void; onReload?: () => void; onOpenChange?: (o: boolean) => void } = {}) {
  render(
    <StillAccurateDialog
      open
      onOpenChange={over.onOpenChange ?? (() => {})}
      target={TARGET}
      mark={mark({ parts: [part(), part({ key: "sym:b", declared: "load", state: "moved", change_kind: "" })] })}
      mode="confirm"
      onConfirmed={over.onConfirmed ?? (() => {})}
      onReload={over.onReload ?? (() => {})}
    />,
  );
  return screen.getByRole("dialog", { name: "Still accurate" });
}

const confirmWith = async (dialog: HTMLElement, note: string) => {
  if (note) await userEvent.type(within(dialog).getByLabelText("Why it still holds (required)"), note);
  await userEvent.click(within(dialog).getByRole("button", { name: "Still accurate" }));
};

describe("StillAccurateDialog", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("lists every open part with its state and change, with no axe violation", async () => {
    const dialog = open();
    expect(dialog).toHaveTextContent(
      "Records that this section still holds after the change. It records no stewardship review.",
    );
    expect(within(dialog).getByText("parse_config · Changed · body change")).toBeInTheDocument();
    expect(within(dialog).getByText("load · Moved")).toBeInTheDocument();
    expect(await axeViolations(dialog)).toEqual([]);
  });

  it("asks for the note before it sends anything", async () => {
    const dialog = open();
    await confirmWith(dialog, "");
    expect(within(dialog).getByRole("alert")).toHaveTextContent("Write why the section still holds.");
    expect(confirmSections).not.toHaveBeenCalled();
  });

  it("closes the mark and says so", async () => {
    vi.mocked(confirmSections).mockResolvedValue({ outcome: "updated", confirm_results: [] });
    const onConfirmed = vi.fn();
    const onOpenChange = vi.fn();
    await confirmWith(open({ onConfirmed, onOpenChange }), "Same behaviour");
    expect(toast).toHaveBeenCalledWith("Marked as still accurate.", "ok");
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(onConfirmed).toHaveBeenCalled();
  });

  it("shows the server's note on a conflict, with Reload in place of the confirm", async () => {
    const note = "Setup > Config changed again in 89abcdef0123; read it again before you confirm.";
    vi.mocked(confirmSections).mockResolvedValue({
      outcome: "conflict",
      confirm_results: [{ index: 0, section: "Setup > Config", result: "conflict" }],
      note,
    });
    const onReload = vi.fn();
    const onConfirmed = vi.fn();
    const dialog = open({ onReload, onConfirmed });
    await confirmWith(dialog, "Same behaviour");
    expect(within(dialog).getByRole("alert")).toHaveTextContent(note);
    expect(within(dialog).queryByRole("button", { name: "Still accurate" })).toBeNull();
    await userEvent.click(within(dialog).getByRole("button", { name: "Reload the document" }));
    expect(onReload).toHaveBeenCalled();
    expect(onConfirmed).not.toHaveBeenCalled();
  });

  it("says a document written since the revision read was not confirmed, with Reload", async () => {
    vi.mocked(confirmSections).mockResolvedValue({
      outcome: "conflict",
      current: { revision: 4, content_sha256: "c", actor: "human:dana", written_at: new Date().toISOString() },
    });
    const onReload = vi.fn();
    const onConfirmed = vi.fn();
    const dialog = open({ onReload, onConfirmed });
    await confirmWith(dialog, "Same behaviour");
    expect(vi.mocked(confirmSections).mock.calls[0][2]).toMatchObject({ expected_revision: 3 });
    const alert = within(dialog).getByRole("alert");
    expect(alert).toHaveTextContent("loom://docs/setup.md changed since you opened it. Nothing was saved.");
    expect(alert).toHaveTextContent("Live now: revision 4 by dana (person)");
    expect(within(dialog).queryByRole("button", { name: "Still accurate" })).toBeNull();
    await userEvent.click(within(alert).getByRole("button", { name: "Reload" }));
    expect(onReload).toHaveBeenCalled();
    expect(onConfirmed).not.toHaveBeenCalled();
  });

  it("says a server that ignores the confirm changed nothing", async () => {
    vi.mocked(confirmSections).mockResolvedValue({ outcome: "updated", ignored_args: ["confirm", "note"] });
    const onConfirmed = vi.fn();
    const dialog = open({ onConfirmed });
    await confirmWith(dialog, "Same behaviour");
    expect(within(dialog).getByRole("alert")).toHaveTextContent(
      "This server does not support confirm; nothing was changed.",
    );
    expect(onConfirmed).not.toHaveBeenCalled();
  });

  it("sends one seen_decision per readable open part", async () => {
    vi.mocked(confirmSections).mockResolvedValue({ outcome: "updated", confirm_results: [] });
    const decision = (key: string, over: Partial<PartOut> = {}) =>
      part({ key: `team/${key}`, kind: "decision", declared: "", state: "changed", change_kind: "", ...over });
    render(
      <StillAccurateDialog
        open
        onOpenChange={() => {}}
        target={TARGET}
        mark={mark({
          cause: "decision",
          section: "",
          repos: [],
          parts: [
            decision("decision:0123456789abcdef", {
              decision: { readable: true, namespace: "team", key: "decision:0123456789abcdef", version_now: 4 },
            }),
            decision("decision:fedcba9876543210", { decision: { readable: false } }),
          ],
        })}
        mode="confirm"
        onConfirmed={() => {}}
        onReload={() => {}}
      />,
    );
    await confirmWith(screen.getByRole("dialog", { name: "Still accurate" }), "Still holds");
    expect(vi.mocked(confirmSections).mock.calls[0][2].confirm).toEqual([
      { section: "", seen_decision: { namespace: "team", key: "decision:0123456789abcdef", version: 4 } },
    ]);
  });
});
