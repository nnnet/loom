import { act, renderHook, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import type { AuditEntry, ConflictRow } from "../../api";
import { NO_RESTATES, RESTATES_EVENT, restateNoteOf, restateOf, restatesFrom, useRestates } from "./restates";

vi.mock("../../api", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api")>();
  return { ...actual, listAuditLog: vi.fn() };
});

import { listAuditLog, REQUEST_TIMEOUT_MS } from "../../api";

// The Review queue's reading of `memory.restates_flagged` audit rows: which flag is a
// restater's newest, and when the row is decided as a restatement (allow or contract,
// against the row that replaced the value) or keeps the generic decisions with a note.

const S = "s-replaced-the-value";
const T = "t-another-memory";
const R = "r-restates-the-old-value";
const SHA = "a".repeat(64);

type Item = {
  memory_id?: unknown;
  value_sha256?: unknown;
  version?: unknown;
  conflict_with?: unknown;
  was_conflicted?: unknown;
};

function event(successor: string, key: string, flagged: Item[], already: Item[] = []): AuditEntry {
  const subject = { memory_id: successor, memory_key: key, count: flagged.length, flagged, already };
  return {
    ts: "2026-11-01T10:00:00Z",
    event_type: RESTATES_EVENT,
    actor: "process:loom",
    subject: JSON.stringify(subject),
    request_id: "rq",
  };
}

const item = (over: Item = {}): Item => ({
  memory_id: R,
  value_sha256: SHA,
  version: 7,
  conflict_with: [S],
  was_conflicted: false,
  ...over,
});

function row(memory_id: string, conflict_with: string[], over: Partial<ConflictRow> = {}): ConflictRow {
  return {
    memory_id,
    memory_key: `${memory_id}-key`,
    memory_type: "semantic",
    value: "v",
    version: 7,
    pinned: false,
    created_at: "2026-11-01T10:00:00Z",
    conflict_with,
    content_sha256: SHA,
    ...over,
  };
}

describe("restatesFrom", () => {
  it("keeps each restater's newest flag", () => {
    const newer = event(S, "staging_deploy_day", [item({ conflict_with: ["s-older", S] })]);
    const older = event("s-older", "older_key", [item({ conflict_with: ["s-older"] })]);
    const r = restatesFrom([newer, older]);
    expect(r.get(R)).toEqual({
      successorId: S,
      successorKey: "staging_deploy_day",
      restaterSha: SHA,
      conflictWith: ["s-older", S],
      wasConflicted: false,
    });
  });

  it("reads flagged items only, and skips one without its conflict_with or prior state", () => {
    const r = restatesFrom([
      event(
        S,
        "k",
        [
          item({ memory_id: "no-links", conflict_with: undefined }),
          item({ memory_id: "not-ids", conflict_with: [S, 7] }),
          item({ memory_id: "no-state", was_conflicted: "no" }),
        ],
        [item()],
      ),
    ]);
    expect(r.size).toBe(0);
  });

  it("skips an event whose subject is not one", () => {
    const broken = { ...event(S, "k", [item()]), subject: "not json" };
    expect(restatesFrom([broken]).size).toBe(0);
  });
});

describe("restateNoteOf and restateOf", () => {
  const restates = restatesFrom([event(S, "staging_deploy_day", [item()])]);

  it("a row flagged against the replacing row, at the flagged text and links, is a restate", () => {
    const r = row(R, [S]);
    expect(restateNoteOf(r, restates)?.successorId).toBe(S);
    expect(restateOf(r, restates, [r])?.successorKey).toBe("staging_deploy_day");
  });

  it("needs the link and the unchanged hash for the note", () => {
    expect(restateNoteOf(row(R, [T]), restates)).toBeNull();
    expect(restateNoteOf(row(R, [S], { content_sha256: "b".repeat(64) }), restates)).toBeNull();
    expect(restateNoteOf(row("unflagged", [S]), restates)).toBeNull();
  });

  it("a restater that awaited another decision is a note, not a restate", () => {
    const awaited = restatesFrom([event(S, "staging_deploy_day", [item({ was_conflicted: true })])]);
    const r = row(R, [T, S]);
    expect(restateNoteOf(r, awaited)).not.toBeNull();
    expect(restateOf(r, awaited, [r])).toBeNull();
  });

  it("a restater flagged against another row since its flag is a note, not a restate", () => {
    const r = row(R, [S, T]);
    expect(restateNoteOf(r, restates)).not.toBeNull();
    expect(restateOf(r, restates, [r])).toBeNull();
  });

  it("tells a later flag from the restate flag by conflict_with, at epoch-nanosecond versions", () => {
    // The flag wrote 1765000000000000007; a later flag of R against W wrote + 1. Read as
    // JSON numbers the two versions are one double, so only conflict_with tells them apart.
    const flagged = restatesFrom([
      event(S, "staging_deploy_day", [item({ version: JSON.parse("1765000000000000007") })]),
    ]);
    const r = row(R, [S, "w-later-write"], { version: JSON.parse("1765000000000000008") });
    expect(r.version).toBe(JSON.parse("1765000000000000007"));
    expect(restateNoteOf(r, flagged)).not.toBeNull();
    expect(restateOf(r, flagged, [r])).toBeNull();
  });

  it("a restater whose read scope hides a peer is a note, not a restate", () => {
    // A write outside the reader's scope flagged R after its restate flag: R stores [S, W],
    // and the reader is served [S], as the flag wrote it.
    const r = row(R, [S], { conflict_with_hidden: true });
    expect(restateNoteOf(r, restates)).not.toBeNull();
    expect(restateOf(r, restates, [r])).toBeNull();
    expect(restateOf(row(R, [S], { conflict_with_hidden: false }), restates, [])?.successorId).toBe(S);
  });

  it("a restater unlinked from a row it named when flagged is a note, not a restate", () => {
    // R named T from a settled pair when it was flagged; the resolver then unlinked T.
    const flagged = restatesFrom([event(S, "staging_deploy_day", [item({ conflict_with: [T, S] })])]);
    expect(restateOf(row(R, [T, S]), flagged, [])?.successorId).toBe(S);
    expect(restateOf(row(R, [S]), flagged, [])).toBeNull();
    expect(restateOf(row(R, [S, T]), flagged, [])).toBeNull();
  });

  it("a loaded peer that names the row back makes it a note", () => {
    // R and T were settled once and still name each other; T awaits a decision again.
    const r = row(R, [T, S]);
    const t = row(T, [R, "u-third"]);
    expect(restateOf(r, restates, [r, t])).toBeNull();
    expect(restateNoteOf(r, restates)).not.toBeNull();
  });

  it("a successor with its own conflict leaves a restate row", () => {
    const r = row(R, [S]);
    const s = row(S, [T]);
    expect(restateOf(r, restates, [r, s])?.successorId).toBe(S);
  });

  it("a restater revised since its flag is no restate", () => {
    const r = row(R, [], { version: 8, content_sha256: "c".repeat(64) });
    expect(restateNoteOf(r, restates)).toBeNull();
    expect(restateOf(r, restates, [r])).toBeNull();
  });
});

describe("useRestates", () => {
  beforeEach(() => {
    vi.mocked(listAuditLog).mockReset();
  });

  it("reads flags only once the queue has rows and forgets them when it empties", async () => {
    vi.mocked(listAuditLog).mockResolvedValue({ rows: [event(S, "staging_deploy_day", [item()])] });
    const { result, rerender } = renderHook(({ hasRows }) => useRestates("acme", "ops", hasRows ? 0 : null), {
      initialProps: { hasRows: false },
    });
    expect(listAuditLog).not.toHaveBeenCalled();
    rerender({ hasRows: true });
    await waitFor(() => expect(result.current?.get(R)?.successorId).toBe(S));
    rerender({ hasRows: false });
    expect(result.current).toBe(NO_RESTATES);
    expect(listAuditLog).toHaveBeenCalledTimes(1);
  });

  it("reads the namespace's restate rows once", async () => {
    vi.mocked(listAuditLog).mockResolvedValue({ rows: [event(S, "staging_deploy_day", [item()])] });
    const { result } = renderHook(() => useRestates("acme", "ops", 0));
    await waitFor(() => expect(result.current?.get(R)?.successorId).toBe(S));
    expect(listAuditLog).toHaveBeenCalledTimes(1);
    expect(vi.mocked(listAuditLog).mock.calls[0][0]).toEqual({ org: "acme", namespace: "ops" });
    expect(vi.mocked(listAuditLog).mock.calls[0][1]).toMatchObject({
      limit: 500,
      event_type: RESTATES_EVENT,
      fields: ["ts", "subject"],
    });
  });

  it("keeps the flags on screen while a reload reads, and drops them for another namespace", async () => {
    vi.mocked(listAuditLog).mockResolvedValueOnce({ rows: [event(S, "staging_deploy_day", [item()])] });
    const { result, rerender } = renderHook(({ ns, reload }) => useRestates("acme", ns, reload), {
      initialProps: { ns: "ops", reload: 0 },
    });
    await waitFor(() => expect(result.current?.get(R)?.successorId).toBe(S));
    let answer: (page: { rows: AuditEntry[] }) => void = () => {};
    vi.mocked(listAuditLog).mockReturnValueOnce(new Promise((resolve) => (answer = resolve)));
    rerender({ ns: "ops", reload: 1 });
    await waitFor(() => expect(listAuditLog).toHaveBeenCalledTimes(2));
    expect(result.current?.get(R)?.successorId).toBe(S); // the reload has not answered
    answer({ rows: [event(T, "release_day", [item()])] });
    await waitFor(() => expect(result.current?.get(R)?.successorId).toBe(T));
    vi.mocked(listAuditLog).mockReturnValueOnce(new Promise(() => {}));
    rerender({ ns: "dev", reload: 1 });
    expect(result.current).toBeNull();
  });

  it("releases a stalled queue even when the browser lacks AbortSignal.any", async () => {
    vi.useFakeTimers();
    vi.stubGlobal("AbortSignal", { timeout: () => new AbortController().signal });
    onTestFinished(() => {
      vi.useRealTimers();
      vi.unstubAllGlobals();
    });
    vi.mocked(listAuditLog).mockImplementation(
      (_id, opts) =>
        new Promise((_resolve, reject) => {
          const signal = opts?.signal;
          signal?.addEventListener("abort", () => reject(signal.reason));
        }),
    );
    const { result } = renderHook(() => useRestates("acme", "ops", 0));
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0);
    });
    expect(listAuditLog).toHaveBeenCalledTimes(1);
    expect(result.current).toBeNull();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(REQUEST_TIMEOUT_MS);
    });
    expect(result.current).toBe(NO_RESTATES);
  });

  it("cancels an unfinished read on navigation", async () => {
    vi.mocked(listAuditLog).mockReturnValueOnce(new Promise(() => {}));
    const { unmount } = renderHook(() => useRestates("acme", "ops", 0));
    await waitFor(() => expect(listAuditLog).toHaveBeenCalledTimes(1));
    const signal = vi.mocked(listAuditLog).mock.calls[0][1]?.signal;
    expect(signal?.aborted).toBe(false);
    unmount();
    expect(signal?.aborted).toBe(true);
  });

  it("gives NO_RESTATES when the read fails", async () => {
    vi.mocked(listAuditLog).mockRejectedValue(new Error("403"));
    const { result } = renderHook(() => useRestates("acme", "ops", 0));
    await waitFor(() => expect(listAuditLog).toHaveBeenCalledTimes(1));
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(result.current).toBe(NO_RESTATES);
  });
});
