/**
 * A flow's runs as bars, as the previous orchestrator web's: a bar per run,
 * oldest to newest, its height by how long it took and its colour by its
 * state.
 */
import type { Run, RunState } from "../api";
import { runSeconds } from "./runs";

export interface RunBar {
  id: string;
  state: RunState;
  /** How long it took (or has run while open); `null` before it started. */
  secs: number | null;
  /** Its height, 0 to 100 of the axis's top. */
  height: number;
  run: Run;
}

/** A round top for the axis, at least `secs`. */
export function axisMax(secs: number): number {
  const steps = [10, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400];
  return steps.find((s) => s >= secs) ?? Math.ceil(secs / 86400) * 86400;
}

/** Seconds, short, for the axis and the tips: `45 s`, `12 min`, `2 h 5 min`. */
export function shortSecs(secs: number): string {
  const s = Math.round(secs);
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.round(s / 60)} min`;
  const h = Math.floor(s / 3600);
  const m = Math.round((s % 3600) / 60);
  return m ? `${h} h ${m} min` : `${h} h`;
}

/** The bars, oldest first, and the axis's top. */
export function runBars(runs: Run[], now: number): { bars: RunBar[]; max: number } {
  const ordered = [...runs].sort((a, b) => Date.parse(a.queued_at) - Date.parse(b.queued_at));
  const longest = Math.max(1, ...ordered.map((r) => runSeconds(r, now) ?? 0));
  const max = axisMax(longest);
  return {
    max,
    bars: ordered.map((run) => {
      const secs = runSeconds(run, now);
      return { id: run.id, state: run.state, secs, height: secs === null ? 0 : (secs / max) * 100, run };
    }),
  };
}

export interface RunSummary {
  /** Ended (not queued nor running). */
  finished: number;
  succeeded: number;
  /** The median of the successful ones, in seconds. */
  typicalSecs: number | null;
  /** Failed, lost or timed out in a row, the newest. */
  failingStreak: number;
}

const BAD: RunState[] = ["failed", "lost", "timed_out"];

export function runSummary(runs: Run[], now: number): RunSummary {
  const done = runs.filter((r) => r.state !== "queued" && r.state !== "running");
  const ok = done.filter((r) => r.state === "succeeded");
  const secs = ok
    .map((r) => runSeconds(r, now))
    .filter((s): s is number => s !== null)
    .sort((a, b) => a - b);
  const typicalSecs = secs.length ? secs[Math.floor((secs.length - 1) / 2)] : null;
  const newestFirst = [...done].sort((a, b) => Date.parse(b.queued_at) - Date.parse(a.queued_at));
  let failingStreak = 0;
  for (const r of newestFirst) {
    if (!BAD.includes(r.state)) break;
    failingStreak++;
  }
  return { finished: done.length, succeeded: ok.length, typicalSecs, failingStreak };
}

/** The run a flow's page shows: the one asked for, the newest in the
 * state asked for, or the newest. */
export function chosenRun(runs: Run[], asked: { run?: string; state?: string }): Run | null {
  const newestFirst = [...runs].sort((a, b) => Date.parse(b.queued_at) - Date.parse(a.queued_at));
  if (asked.run) return newestFirst.find((r) => r.id === asked.run) ?? null;
  if (asked.state) return newestFirst.find((r) => r.state === asked.state) ?? null;
  return newestFirst[0] ?? null;
}
