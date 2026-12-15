import { useState } from "react";
import { cleanup, render, screen, waitFor } from "../test/rtl";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import * as E from "../lib/entityIdentity";
import { EntityNamePicker } from "./EntityNamePicker";

vi.mock("../api/entity", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../api/entity")>()),
  entityHistory: vi.fn(),
}));
import { entityHistory } from "../api/entity";

const scope = { org: "acme", namespace: "team" };

describe("EntityNamePicker", () => {
  afterEach(() => {
    cleanup();
    vi.clearAllMocks();
  });

  it("waits for 2 characters, finds a path by its last segment and picks from the keyboard", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      decisions: [],
      matches: [
        { name: "src/payments.py", display_name: "src/payments.py", degree: 3 },
        { name: "memorycard.tsx", display_name: "memorycard.tsx" },
      ],
    });
    const onPick = vi.fn();
    render(<EntityNamePicker scope={scope} id="pick" exclude="memorycard.tsx" value="" onPick={onPick} />);
    const box = screen.getByRole("combobox", { name: E.PICK_LABEL });
    await userEvent.type(box, "p");
    expect(screen.getByText(E.TYPE_TWO)).toBeInTheDocument();
    await userEvent.type(box, "ayments");
    await screen.findByRole("option", { name: /src\/payments\.py/ });
    expect(entityHistory).toHaveBeenCalledTimes(1);
    expect(entityHistory).toHaveBeenCalledWith(scope, { prefix: "payments", only: "matches" }, expect.anything());
    // The name the decision is about is left out.
    expect(screen.queryByRole("option", { name: /memorycard/ })).toBeNull();
    expect(screen.getByText("3 co-mentions")).toBeInTheDocument();
    await userEvent.keyboard("{Enter}");
    expect(onPick).toHaveBeenCalledWith("src/payments.py");
  });

  it("says no stored name matches, and a failed read offers Retry", async () => {
    vi.mocked(entityHistory)
      .mockResolvedValueOnce({ decisions: [], matches: [] })
      .mockRejectedValueOnce(new Error("down"));
    render(<EntityNamePicker scope={scope} id="pick" value="" onPick={vi.fn()} />);
    const box = screen.getByRole("combobox", { name: E.PICK_LABEL });
    await userEvent.type(box, "zz");
    expect(await screen.findByText(E.noStoredName("zz"))).toBeInTheDocument();
    await userEvent.type(box, "z");
    await waitFor(() => expect(screen.getByRole("button", { name: E.RETRY })).toBeInTheDocument());
  });

  it("closes the list on Escape, and drops the pick once the field is edited", async () => {
    vi.mocked(entityHistory).mockResolvedValue({
      decisions: [],
      matches: [{ name: "src/payments.py", display_name: "src/payments.py", degree: 3 }],
    });
    const picks: string[] = [];
    function Picker() {
      const [value, setValue] = useState("");
      return (
        <EntityNamePicker
          scope={scope}
          id="pick"
          value={value}
          onPick={(n) => {
            picks.push(n);
            setValue(n);
          }}
        />
      );
    }
    render(<Picker />);
    const box = screen.getByRole("combobox", { name: E.PICK_LABEL });
    await userEvent.type(box, "pay");
    await screen.findByRole("option", { name: /src\/payments\.py/ });
    await userEvent.keyboard("{Escape}");
    expect(box).toHaveAttribute("aria-expanded", "false");
    expect(screen.queryByText(E.TYPE_TWO)).toBeNull();
    await userEvent.type(box, "m");
    await screen.findByRole("option", { name: /src\/payments\.py/ });
    await userEvent.keyboard("{Enter}");
    expect(picks).toEqual(["src/payments.py"]);
    await userEvent.type(box, "x");
    expect(picks).toEqual(["src/payments.py", ""]);
  });
});
