/**
 * The people's API (`/orchestrator/api/v1/…`) with the person's access
 * token. With no live token, or when the API answers 401, the person is
 * sent to sign in and comes back to the page they were on. Other refusals
 * reach the screen as an {@link ApiError}: 403 (the core says they do not
 * hold the action), 409, 503…
 */
import { accessToken, forgetSession, signIn } from "./auth";

const BASE = "/orchestrator/api/v1";

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

function here(): string {
  return `${location.pathname}${location.search}`;
}

/** A query string of the values set (empty and undefined left out). */
export function query(values: Record<string, string | number | undefined | null>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(values)) {
    if (v !== undefined && v !== null && v !== "") q.set(k, String(v));
  }
  const text = q.toString();
  return text ? `?${text}` : "";
}

export async function call<T>(method: string, path: string, body?: unknown): Promise<T> {
  const token = accessToken();
  if (!token) return signIn(here());
  const res = await fetch(`${BASE}${path}`, {
    method,
    headers: {
      Authorization: `Bearer ${token}`,
      ...(body === undefined ? {} : { "Content-Type": "application/json" }),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (res.status === 401) {
    forgetSession();
    return signIn(here());
  }
  const text = await res.text();
  const json = text ? (JSON.parse(text) as unknown) : null;
  if (!res.ok) {
    const why = (json as { error?: unknown } | null)?.error;
    throw new ApiError(res.status, typeof why === "string" ? why : `HTTP ${res.status}`);
  }
  return json as T;
}

export interface Folder {
  id: string;
  name: string;
}

export interface Flow {
  id: string;
  folder_id: string;
  name: string;
  description: string;
  engine: string;
  line: string;
  kind: string;
  cluster: string | null;
  timeout_secs: number;
  allow_overlap: boolean;
  paused_at: string | null;
  enabled: boolean;
}

export const api = {
  folders: () => call<{ folders: Folder[] }>("GET", "/folders").then((a) => a.folders),
  flows: (folder?: string) =>
    call<{ flows: Flow[] }>("GET", `/flows${query({ folder })}`).then((a) => a.flows),
  runNow: (flow: string) =>
    call<{ run: string }>("POST", `/flows/${encodeURIComponent(flow)}/runs`).then((a) => a.run),
};
