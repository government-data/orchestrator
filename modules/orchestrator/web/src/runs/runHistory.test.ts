import { describe, expect, it } from "vitest";
import type { Run } from "../api";
import { axisMax, chosenRun, runBars, runSummary, shortSecs } from "./runHistory";

const run = (id: string, over: Partial<Run>): Run =>
  ({
    id,
    state: "succeeded",
    queued_at: "2026-12-01T10:00:00Z",
    started_at: "2026-12-01T10:00:00Z",
    finished_at: "2026-12-01T10:00:05Z",
    ...over,
  }) as Run;

describe("a flow's runs as bars", () => {
  const runs = [
    run("b", { queued_at: "2026-12-02T10:00:00Z", state: "failed", started_at: "2026-12-02T10:00:00Z", finished_at: "2026-12-02T10:00:40Z" }),
    run("a", {}),
    run("c", { queued_at: "2026-12-03T10:00:00Z", state: "queued", started_at: null, finished_at: null }),
  ];
  const now = Date.parse("2026-12-03T10:00:10Z");

  it("puts the oldest first, high by duration on a round axis", () => {
    const { bars, max } = runBars(runs, now);
    expect(bars.map((b) => b.id)).toEqual(["a", "b", "c"]);
    expect(max).toBe(60);
    expect(bars[1].height).toBeCloseTo((40 / 60) * 100);
    expect(bars[2].secs).toBeNull();
    expect(axisMax(5)).toBe(10);
    expect(axisMax(100000)).toBe(172800);
  });

  it("sums up how they went: ended, successful, typical and failing", () => {
    expect(runSummary(runs, now)).toEqual({ finished: 2, succeeded: 1, typicalSecs: 5, failingStreak: 1 });
    expect(shortSecs(45)).toBe("45 s");
    expect(shortSecs(720)).toBe("12 min");
    expect(shortSecs(7500)).toBe("2 h 5 min");
  });

  it("shows the run asked for, the newest in a state, or the newest", () => {
    expect(chosenRun(runs, { run: "a" })?.id).toBe("a");
    expect(chosenRun(runs, { state: "failed" })?.id).toBe("b");
    expect(chosenRun(runs, {})?.id).toBe("c");
    expect(chosenRun([], {})).toBeNull();
  });
});
