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
    /** The refusal's code (`run_ended`, `module_task`…), if it sent one. */
    readonly code?: string,
    /** The server's own words (English), if it sent any. */
    readonly said?: string,
    /** The answer's `X-Request-Id`, which the installation's logs name. */
    readonly requestId?: string,
  ) {
    super(message);
  }
}

/** The refusal an answer that is not ok carries: `{"error", "message"}`. */
export function refusalOf(status: number, body: unknown, requestId?: string | null): ApiError {
  const o = (body && typeof body === "object" ? body : {}) as { error?: unknown; message?: unknown };
  const text = (v: unknown) => (typeof v === "string" && v.trim() !== "" ? v.trim() : undefined);
  const error = text(o.error);
  const message = text(o.message);
  // An older server sent its words as `error`: a code is lower snake case.
  const code = error && /^[a-z0-9_]+$/.test(error) ? error : undefined;
  const said = message ?? (code ? undefined : error);
  return new ApiError(status, code ?? said ?? `HTTP ${status}`, code, said, requestId ?? undefined);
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
  if (!token) return signIn();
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
    return signIn();
  }
  const text = await res.text();
  if (!res.ok) {
    let body: unknown = null;
    try {
      body = text ? (JSON.parse(text) as unknown) : null;
    } catch {
      // Not JSON (a proxy's page): said by its status.
    }
    throw refusalOf(res.status, body, res.headers.get("x-request-id"));
  }
  return (text ? JSON.parse(text) : null) as T;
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
  /** Its default parameters (`{"name": value}`). */
  parameters: Record<string, unknown>;
  timeout_secs: number;
  allow_overlap: boolean;
  paused_at: string | null;
  enabled: boolean;
  /** What the list shows of it besides the flow (only in the list). */
  summary?: FlowSummary | null;
  /** The module that keeps it and starts its runs; `null`: a person's. */
  owner?: string | null;
  /** The tasks whose runs of the day it waits for. */
  waits_for?: { id: string; name: string }[];
  /** The core's own flow (retired: the core starts its runs). */
  core?: boolean;
  /** What the person may do with it now (their permissions and what the
   * flow allows); absent from an older server. */
  may?: FlowMay;
}

/** What a person may do with a flow. */
export interface FlowMay {
  run: boolean;
  cancel: boolean;
  pause: boolean;
}

/** A flow's runs, schedules and last deploy, for the list. */
export interface FlowSummary {
  /** Its runs in each state; a state with none is left out. */
  counts: Partial<Record<RunState, number>>;
  last_run: {
    id: string;
    state: RunState;
    queued_at: string;
    started_at: string | null;
    finished_at: string | null;
  } | null;
  /** The soonest fire of its enabled schedules. */
  next_run_at: string | null;
  schedules_active: number;
  schedules_paused: number;
  /** What its last deploy left on the cluster. */
  deployed: { path: string; version: string | null; sha256: string | null; at: string | null } | null;
}

export const RUN_STATES = [
  "queued",
  "running",
  "succeeded",
  "failed",
  "timed_out",
  "cancelled",
  "lost",
] as const;
export type RunState = (typeof RUN_STATES)[number];

/** A run as people see it: no parameters, no one who started it. */
export interface Run {
  id: string;
  flow_id: string;
  flow_name: string;
  folder_id: string;
  engine: string;
  line: string;
  kind: string;
  cluster: string | null;
  state: RunState;
  trigger: string;
  schedule_id: string | null;
  chain_id: string | null;
  attempt: number;
  retry_of: string | null;
  queued_at: string;
  started_at: string | null;
  finished_at: string | null;
  runner: string | null;
  progress_fraction: number | null;
  cancel_requested: boolean;
  interruption: string | null;
  error_class: string | null;
  counts: Record<string, unknown> | null;
  /** What its module says it is about (`dataset`, `cut`…). */
  labels?: Record<string, string>;
  /** The module that keeps its flow, which starts and stops its runs. */
  owner?: string | null;
  /** What the person may do with it (one run's page only; absent from a
   * page of runs and from an older server). */
  may?: { cancel: boolean };
}

export interface RunFilter {
  flow?: string;
  folder?: string;
  state?: string;
  from?: string;
  to?: string;
  /** `name:value`, a label of its chain. */
  label?: string;
  limit: number;
  offset: number;
}

/** A flow's schedule: a cron (or a trigger) in a zone. */
export interface Schedule {
  id: string;
  flow_id: string;
  cron: string;
  timezone: string;
  trigger: unknown;
  parameters: Record<string, unknown>;
  timeout_secs: number | null;
  enabled: boolean;
  next_fire_at: string | null;
  last_fire_at: string | null;
  /** The core keeps it: only the core changes it. */
  kept_by_core: boolean;
}

export interface LogLine {
  seq: number;
  stream: string;
  line: string;
  logged_at: string;
}

export const api = {
  folders: () => call<{ folders: Folder[] }>("GET", "/folders").then((a) => a.folders),
  flows: (folder?: string) =>
    call<{ flows: Flow[] }>("GET", `/flows${query({ folder })}`).then((a) => a.flows),
  /** Pauses a flow (its schedules do not fire) or resumes it. */
  pauseFlow: (flow: string, paused: boolean) =>
    call<unknown>(paused ? "PUT" : "DELETE", `/flows/${encodeURIComponent(flow)}/pause`),
  flow: (id: string) => call<Flow>("GET", `/flows/${encodeURIComponent(id)}`),
  /** Queues a run now, with `parameters` over the flow's own. */
  runNow: (flow: string, parameters?: Record<string, unknown>) =>
    call<{ run: string }>(
      "POST",
      `/flows/${encodeURIComponent(flow)}/runs`,
      parameters ? { parameters } : undefined,
    ).then((a) => a.run),
  schedules: (flow: string) =>
    call<{ schedules: Schedule[] }>("GET", `/flows/${encodeURIComponent(flow)}/schedules`).then(
      (a) => a.schedules,
    ),
  runs: (f: RunFilter) => call<{ total: number; runs: Run[] }>("GET", `/runs${query({ ...f })}`),
  run: (id: string) => call<Run>("GET", `/runs/${encodeURIComponent(id)}`),
  runLog: (id: string, after: number) =>
    call<{ lines: LogLine[] }>("GET", `/runs/${encodeURIComponent(id)}/logs${query({ after })}`).then(
      (a) => a.lines,
    ),
  cancel: (id: string) =>
    call<{ state: string; cancel_requested?: boolean }>(
      "POST",
      `/runs/${encodeURIComponent(id)}/cancel`,
    ),
};
