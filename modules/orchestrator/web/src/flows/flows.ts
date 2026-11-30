import type { Flow, Folder } from "../api";

/** Folds case and accents: «Informe» finds «informé». */
export const fold = (s: string) =>
  s
    .normalize("NFD")
    .replace(/\p{M}/gu, "")
    .toLowerCase();

/** The flows with every word of `search` in their name, description,
 * folder, kind or cluster; those with all of it in the name first. */
export function searchFlows(flows: Flow[], folders: Folder[], search: string): Flow[] {
  const terms = fold(search).split(/\s+/).filter(Boolean);
  if (terms.length === 0) return flows;
  const folderName = new Map(folders.map((f) => [f.id, f.name]));
  const has = (text: string) => terms.every((t) => fold(text).includes(t));
  return flows
    .map((flow, i) => ({ flow, i }))
    .filter(({ flow }) =>
      has(
        [flow.name, flow.description, folderName.get(flow.folder_id) ?? "", flow.kind, flow.cluster ?? ""].join(" "),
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
