import type { Run, RunState } from "../api";
import { formatSeconds } from "../flows/flows";

/** States still open: their screens follow them. */
export const isOpen = (state: RunState) => state === "queued" || state === "running";

/**
 * Whether a run's page offers Cancel: `hidden` when there is nothing to
 * cancel (ended, already asked) or its module keeps it; `refused` (shown
 * disabled, with the reason) when the person lacks the permission, as the
 * server's `may.cancel` says; else `offered`. An older server without
 * `may` offers it and refuses the call itself.
 */
export function runCancel(run: Run): "hidden" | "refused" | "offered" {
  if (!isOpen(run.state) || run.cancel_requested || run.owner) return "hidden";
  return run.may?.cancel === false ? "refused" : "offered";
}

/** The badge a state is shown with (always with its text), in the
 * previous orchestrator web's colours: open ones in the accent, a stop
 * asked for or a time limit as a warning, a failure or a lost run as a
 * refusal. */
export function stateBadge(state: RunState): string {
  switch (state) {
    case "succeeded":
      return "badge--good";
    case "queued":
    case "running":
      return "badge--active";
    case "failed":
    case "lost":
      return "badge--bad";
    case "timed_out":
    case "cancelled":
      return "badge--warn";
  }
}

/** How long it ran, or has run until `now`; none before it started. */
export function runSeconds(run: Run, now: number): number | null {
  if (!run.started_at) return null;
  const end = run.finished_at ? Date.parse(run.finished_at) : now;
  return Math.max(0, (end - Date.parse(run.started_at)) / 1000);
}

/** A duration for a table, `—` when there is none. */
export const durationText = (secs: number | null) => (secs === null ? "—" : formatSeconds(secs));

/** A page of a list: which rows of the total it shows. */
export interface PageSlice {
  page: number;
  pages: number;
  from: number;
  to: number;
  total: number;
}

export function pageSlice(total: number, page: number, size: number, rows: number): PageSlice {
  const pages = Math.max(1, Math.ceil(total / size));
  const current = Math.min(Math.max(1, page), pages);
  const from = total === 0 ? 0 : (current - 1) * size + 1;
  return { page: current, pages, from, to: total === 0 ? 0 : from + rows - 1, total };
}

/** A day (`YYYY-MM-DD`, local) as the instant it starts, or the next one
 * starts (`next`), for a `to` that takes the whole day. */
export function dayStart(day: string | undefined, next = false): string | undefined {
  if (!day || !/^\d{4}-\d{2}-\d{2}$/.test(day)) return undefined;
  const [y, m, d] = day.split("-").map(Number);
  return new Date(y, m - 1, d + (next ? 1 : 0)).toISOString();
}

/** The log's lines after `after`, kept in order and without repeats. */
export function appendLines<T extends { seq: number }>(have: T[], got: T[]): T[] {
  const last = have.length ? have[have.length - 1].seq : 0;
  return [...have, ...got.filter((l) => l.seq > last)];
}
