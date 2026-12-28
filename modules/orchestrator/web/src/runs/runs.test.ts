import { describe, expect, it } from "vitest";
import type { Run } from "../api";
import { appendLines, dayStart, isOpen, pageSlice, runCancel, runSeconds, stateBadge } from "./runs";

const run = (over: Partial<Run>): Run =>
  ({
    id: "r",
    state: "running",
    queued_at: "2026-11-30T10:00:00Z",
    started_at: null,
    finished_at: null,
    ...over,
  }) as Run;

describe("runs", () => {
  it("follows only open runs and gives every state a badge", () => {
    expect(isOpen("queued") && isOpen("running")).toBe(true);
    expect(isOpen("succeeded") || isOpen("lost")).toBe(false);
    expect(stateBadge("failed")).toBe("badge--bad");
    expect(stateBadge("lost")).toBe("badge--bad");
    expect(stateBadge("timed_out")).toBe("badge--warn");
    expect(stateBadge("succeeded")).toBe("badge--good");
    expect(stateBadge("cancelled")).toBe("badge--warn");
  });

  it("offers Cancel only on an open run the person may cancel", () => {
    expect(runCancel(run({ may: { cancel: true } }))).toBe("offered");
    expect(runCancel(run({}))).toBe("offered");
    expect(runCancel(run({ state: "queued", may: { cancel: false } }))).toBe("refused");
    expect(runCancel(run({ state: "succeeded", may: { cancel: true } }))).toBe("hidden");
    expect(runCancel(run({ cancel_requested: true, may: { cancel: true } }))).toBe("hidden");
    expect(runCancel(run({ owner: "quality", may: { cancel: false } }))).toBe("hidden");
  });

  it("counts how long a run ran, or runs until now", () => {
    expect(runSeconds(run({}), 0)).toBeNull();
    const started = run({ started_at: "2026-11-30T10:00:00Z" });
    expect(runSeconds(started, Date.parse("2026-11-30T10:01:30Z"))).toBe(90);
    const ended = run({ started_at: "2026-11-30T10:00:00Z", finished_at: "2026-11-30T10:00:20Z" });
    expect(runSeconds(ended, Date.parse("2026-11-30T11:00:00Z"))).toBe(20);
  });

  it("says which rows a page shows", () => {
    expect(pageSlice(140, 2, 50, 50)).toEqual({ page: 2, pages: 3, from: 51, to: 100, total: 140 });
    expect(pageSlice(140, 9, 50, 40)).toEqual({ page: 3, pages: 3, from: 101, to: 140, total: 140 });
    expect(pageSlice(0, 1, 50, 0)).toEqual({ page: 1, pages: 1, from: 0, to: 0, total: 0 });
  });

  it("takes a whole local day for a date filter", () => {
    const from = dayStart("2026-11-30")!;
    const to = dayStart("2026-11-30", true)!;
    expect(Date.parse(to) - Date.parse(from)).toBe(24 * 3600 * 1000);
    expect(dayStart("30/11/2026")).toBeUndefined();
    expect(dayStart(undefined)).toBeUndefined();
  });

  it("appends log lines in order, never twice", () => {
    const have = [{ seq: 1 }, { seq: 2 }];
    expect(appendLines(have, [{ seq: 2 }, { seq: 3 }]).map((l) => l.seq)).toEqual([1, 2, 3]);
    expect(appendLines([], [{ seq: 1 }])).toEqual([{ seq: 1 }]);
  });
});
