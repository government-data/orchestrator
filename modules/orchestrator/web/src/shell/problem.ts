/**
 * What a person reads for a failed call (pure but for the texts): a
 * refusal's code the web knows is said in the person's language; else
 * the server's own words; else its status. The request's id (the
 * answer's `X-Request-Id`, which the installation's logs name) goes
 * beside it, smaller, for support.
 */
import { ApiError } from "../api";
import { t } from "../i18n";

/** A failure in words, and the request's id when the answer had one. */
export interface ProblemText {
  text: string;
  requestId?: string;
}

/** The refusal codes said in the person's language. */
export const KNOWN_CODES = [
  "run_ended",
  "module_task",
  "core_task",
  "core_schedule",
  "schedule_ended",
  "flow_disabled",
  "not_queued",
  "name_taken",
  "not_allowed",
  "permissions_unavailable",
  "not_found",
  "too_early",
  "unavailable",
] as const;

/** The statuses said in the person's language whatever the words. */
const STATUS_TEXTS: Record<number, string> = {
  403: "errors.forbidden",
  404: "errors.notFound",
  425: "errors.tooEarly",
  503: "errors.unavailable",
};

export function problemOf(error: unknown): ProblemText {
  if (error instanceof ApiError) {
    const requestId = error.requestId;
    const code = error.code;
    if (code && (KNOWN_CODES as readonly string[]).includes(code)) {
      return { text: t(`errors.code.${code}`), requestId };
    }
    const byStatus = STATUS_TEXTS[error.status];
    if (byStatus) return { text: t(byStatus), requestId };
    if (error.said) return { text: t("errors.refused", { why: error.said }), requestId };
    if (error.status >= 500) return { text: t("errors.server", { status: error.status }), requestId };
    return { text: t("errors.status", { status: error.status }), requestId };
  }
  // `fetch` refused before any answer: the server or the network is away.
  if (error instanceof TypeError) return { text: t("errors.network") };
  return { text: t("errors.unexpected") };
}

/** The request's id, as the small text beside a failure. */
export const requestText = (id: string): string => t("errors.request", { id });
