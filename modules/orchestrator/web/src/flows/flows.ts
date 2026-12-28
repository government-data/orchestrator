import type { Flow, FlowMay, Folder } from "../api";

/** Folds case and accents: «Informe» finds «informé». */
export const fold = (s: string) =>
  s
    .normalize("NFD")
    .replace(/\p{M}/gu, "")
    .toLowerCase();

/** The flows with every word of `search` in their name, description,
 * folder, engine, kind, cluster or deployed path; those with all of it in
 * the name first. */
export function searchFlows(flows: Flow[], folders: Folder[], search: string): Flow[] {
  const terms = fold(search).split(/\s+/).filter(Boolean);
  if (terms.length === 0) return flows;
  const folderName = new Map(folders.map((f) => [f.id, f.name]));
  const has = (text: string) => terms.every((t) => fold(text).includes(t));
  return flows
    .map((flow, i) => ({ flow, i }))
    .filter(({ flow }) =>
      has(
        [
          flow.name,
          flow.description,
          folderName.get(flow.folder_id) ?? "",
          flow.engine,
          engineLabel(flow.engine),
          flow.kind,
          flow.cluster ?? "",
          flow.summary?.deployed?.path ?? "",
        ].join(" "),
      ),
    )
    .sort((a, b) => Number(!has(a.flow.name)) - Number(!has(b.flow.name)) || a.i - b.i)
    .map(({ flow }) => flow);
}

/** What a flow's row says of it: disabled, paused or active. */
export type FlowStatus = "disabled" | "paused" | "active";

export function flowStatus(flow: Flow): FlowStatus {
  if (!flow.enabled) return "disabled";
  return flow.paused_at ? "paused" : "active";
}

/** A duration in seconds as `1 h 5 min`, `3 min 20 s`, `45 s`. */
export function formatSeconds(total: number): string {
  const s = Math.max(0, Math.round(total));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const rest = s % 60;
  if (h > 0) return m > 0 ? `${h} h ${m} min` : `${h} h`;
  if (m > 0) return rest > 0 ? `${m} min ${rest} s` : `${m} min`;
  return `${rest} s`;
}

/** The list's status filter: by how its last run is, or by the flow. */
export const STATUS_FILTERS = ["open", "failed", "succeeded", "never", "paused", "disabled"] as const;
export type StatusFilter = (typeof STATUS_FILTERS)[number];

export const parseStatus = (raw: string | undefined): StatusFilter | "" =>
  (STATUS_FILTERS as readonly string[]).includes(raw ?? "") ? (raw as StatusFilter) : "";

/** Whether a flow's last run is still open (queued or running). */
export const lastOpen = (flow: Flow) => {
  const s = flow.summary?.last_run?.state;
  return s === "queued" || s === "running";
};

export function matchesStatus(flow: Flow, status: StatusFilter | ""): boolean {
  const last = flow.summary?.last_run?.state;
  switch (status) {
    case "":
      return true;
    case "open":
      return lastOpen(flow);
    case "failed":
      return last === "failed" || last === "timed_out" || last === "lost";
    case "succeeded":
      return last === "succeeded";
    case "never":
      return !last;
    case "paused":
      return flowStatus(flow) === "paused";
    case "disabled":
      return flowStatus(flow) === "disabled";
  }
}

/** An engine's short name (`engine-sql` → `sql`). */
export const engineKey = (engine: string) => engine.replace(/^engine-/, "");

/** What an engine is called in the list: its short name, capitalised.
 * No engine is named here: each comes from its own module. */
export const engineLabel = (engine: string) => {
  const key = engineKey(engine);
  return key.charAt(0).toUpperCase() + key.slice(1);
};

/** The engines whose tasks carry a version (a deployed file): none
 * today; the SQL engine runs statements, with nothing deployed to version. */
const VERSIONED = new Set<string>();

/** Whether an engine's tasks carry a version (their column and button). */
export const hasVersions = (engine: string) => VERSIONED.has(engineKey(engine));

/** The version the list shows: the engine's, or the digest's start. */
export const versionText = (flow: Flow): string | null => {
  const d = flow.summary?.deployed;
  return d?.version || d?.sha256?.slice(0, 12) || null;
};

/** What the person may do with a flow: the server's word, or (an older
 * server) what the flow allows. */
export const flowMay = (flow: Flow): FlowMay =>
  flow.may ?? {
    run: flow.enabled && !flow.owner && !flow.core,
    cancel: !flow.owner,
    pause: !flow.owner && !flow.core,
  };

/** Why an action of a flow is not offered: the module or the core keeps
 * it, else the person lacks the permission; `null` when it is offered. The
 * keys name texts of `flows`. */
export function whyNot(
  flow: Flow,
  what: keyof FlowMay,
): { key: "byModule" | "byCore" | "cannotRun" | "cannotCancel" | "cannotPause"; owner?: string } | null {
  if (flowMay(flow)[what]) return null;
  if (flow.owner) return { key: "byModule", owner: flow.owner };
  if (flow.core && what !== "cancel") return { key: "byCore" };
  if (what === "run" && !flow.enabled) return null;
  return { key: what === "run" ? "cannotRun" : what === "cancel" ? "cannotCancel" : "cannotPause" };
}
