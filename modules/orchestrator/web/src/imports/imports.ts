/**
 * The import of what a runner found on its cluster (decision 0011, point
 * 1): a person picks artefacts, gives each its folder, name, run kind and
 * timeout, and confirms what the engine flagged; the server imports them
 * one by one (at most 500) and says why any was skipped.
 */

export type FlagKind = "code" | "path" | "missing";

export interface Flag {
  kind: FlagKind;
  subject: string;
}

export interface FoundSchedule {
  source: { kind: "cron"; file: string; line: number } | { kind: "timer"; unit: string };
  calendar: { calendar: "cron" | "unsupported"; value: string };
  timezone: string | null;
}

export interface FoundArtefact {
  path: string;
  segments: string[];
  sha256: string;
  size_bytes: number;
  flags: Flag[];
  schedules: FoundSchedule[];
}

export interface Runner {
  machine: string;
  engine: string;
  line: string;
}

/** What a person fills in for one artefact. */
export interface Choice {
  path: string;
  picked: boolean;
  folder: string;
  name: string;
  kind: string;
  timeoutMinutes: number;
  flagsConfirmed: boolean;
}

export interface ImportItem {
  path: string;
  folder: string;
  name: string;
  kind: string;
  timeout_secs: number;
  confirmed_flags: Flag[];
}

export const SKIP_REASONS = [
  "not_found",
  "flags_not_confirmed",
  "unknown_kind",
  "invalid",
  "duplicate",
  "already_imported",
  "name_taken",
] as const;

export interface ImportAnswer {
  imported: { path: string; flow: string; deploy: string }[];
  skipped: { path: string; reason: (typeof SKIP_REASONS)[number] }[];
}

/** At most this many in one import. */
export const MAX_IMPORT = 500;

/** The first segment proposes the folder, the rest the name. */
export function propose(a: FoundArtefact): Choice {
  const [first = "", ...rest] = a.segments;
  return {
    path: a.path,
    picked: false,
    folder: rest.length ? first : "",
    name: rest.length ? rest.join("/") : first,
    kind: "",
    timeoutMinutes: 60,
    flagsConfirmed: a.flags.length === 0,
  };
}

/** Why a picked choice cannot be sent yet, or `null`. */
export function problem(c: Choice): "folder" | "name" | "kind" | "timeout" | "flags" | null {
  const len = (s: string, max: number) => s.trim().length >= 1 && [...s.trim()].length <= max;
  if (!len(c.folder, 120)) return "folder";
  if (!len(c.name, 200)) return "name";
  if (!c.kind.trim()) return "kind";
  if (!Number.isFinite(c.timeoutMinutes) || c.timeoutMinutes <= 0 || c.timeoutMinutes > 1_000_000) {
    return "timeout";
  }
  return c.flagsConfirmed ? null : "flags";
}

/** The import's items: the picked choices, each with its artefact's flags
 * confirmed exactly. */
export function items(choices: Choice[], found: FoundArtefact[]): ImportItem[] {
  const byPath = new Map(found.map((a) => [a.path, a]));
  return choices
    .filter((c) => c.picked && problem(c) === null && byPath.has(c.path))
    .map((c) => ({
      path: c.path,
      folder: c.folder.trim(),
      name: c.name.trim(),
      kind: c.kind.trim(),
      timeout_secs: Math.round(c.timeoutMinutes * 60),
      confirmed_flags: byPath.get(c.path)!.flags,
    }));
}

/** A size in bytes, in the largest unit under 1024. */
export function formatBytes(n: number): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i += 1;
  }
  return i === 0 ? `${v} B` : `${v.toFixed(1)} ${units[i]}`;
}
