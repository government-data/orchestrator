import { A, useParams } from "@solidjs/router";
import { createResource, createSignal, For, onCleanup, Show, type JSX } from "solid-js";
import { api, type LogLine } from "../api";
import { formatDateTime, formatTime, t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { appendLines, durationText, isOpen, runSeconds } from "./runs";
import { StateBadge } from "./StateBadge";

/** One run: its state, times, attempt and outcome, its log as its runner
 * sent it, and cancel while it is open. Followed while open. */
export const RunDetail = () => {
  const params = useParams<{ id: string }>();
  const [run, { refetch }] = createResource(() => params.id, (id) => api.run(id));
  const [lines, setLines] = createSignal<LogLine[]>([]);
  const [logError, setLogError] = createSignal<unknown>();
  const [cancelError, setCancelError] = createSignal<unknown>();
  const [cancelling, setCancelling] = createSignal(false);

  const readLog = async () => {
    try {
      const have = lines();
      const got = await api.runLog(params.id, have.length ? have[have.length - 1].seq : 0);
      setLines(appendLines(have, got));
      setLogError(undefined);
    } catch (e) {
      setLogError(e);
    }
  };
  void readLog();
  const timer = setInterval(() => {
    const r = run.latest;
    if (r && isOpen(r.state) && !document.hidden) {
      void refetch();
      void readLog();
    }
  }, 3_000);
  onCleanup(() => clearInterval(timer));

  const cancel = async () => {
    if (!confirm(t("run.cancelConfirm"))) return;
    setCancelling(true);
    try {
      await api.cancel(params.id);
      setCancelError(undefined);
      await refetch();
    } catch (e) {
      setCancelError(e);
    } finally {
      setCancelling(false);
    }
  };

  const fact = (label: string, value: () => JSX.Element) => (
    <>
      <dt>{label}</dt>
      <dd>{value() || "—"}</dd>
    </>
  );

  return (
    <Page
      title={run.latest?.flow_name ?? t("run.title")}
      subtitle={t("run.subtitle")}
      back={run.latest && { href: `/runs?flow=${run.latest.flow_id}`, label: t("run.flowRuns") }}
      actions={
        <Show when={run.latest && isOpen(run.latest.state) && !run.latest.cancel_requested}>
          <button type="button" class="btn btn--danger btn--sm" disabled={cancelling()} onClick={() => void cancel()}>
            {t("run.cancel")}
          </button>
        </Show>
      }
    >
      <Problem error={run.error ?? cancelError()} />
      <Show when={run.latest}>
        {(r) => (
          <>
            <Show when={r().cancel_requested && isOpen(r().state)}>
              <div class="notice notice--info">{t("run.cancelAsked")}</div>
            </Show>
            <dl class="card details">
              {fact(t("runs.state"), () => <StateBadge state={r().state} />)}
              {fact(t("runs.trigger"), () => t(`runs.triggers.${r().trigger}`, { defaultValue: r().trigger }))}
              {fact(t("runs.attempt"), () => String(r().attempt))}
              {fact(t("runs.queuedAt"), () => formatDateTime(r().queued_at))}
              {fact(t("run.startedAt"), () => formatDateTime(r().started_at))}
              {fact(t("run.finishedAt"), () => formatDateTime(r().finished_at))}
              {fact(t("runs.duration"), () => durationText(runSeconds(r(), Date.now())))}
              {fact(t("flows.engine"), () => `${r().engine} ${r().line} · ${r().kind}`)}
              {fact(t("run.cluster"), () => r().cluster ?? r().runner)}
              {fact(t("run.progress"), () =>
                r().progress_fraction === null ? "" : `${Math.round((r().progress_fraction ?? 0) * 100)} %`,
              )}
              {fact(t("run.interruption"), () =>
                r().interruption ? t(`run.interruptions.${r().interruption}`, { defaultValue: r().interruption }) : "",
              )}
              {fact(t("run.errorClass"), () => r().error_class)}
            </dl>
            <Show when={r().retry_of}>
              <p>
                <A class="link" href={`/runs/${r().retry_of}`}>
                  {t("run.retryOf")}
                </A>
              </p>
            </Show>
            <Show when={r().counts && Object.keys(r().counts ?? {}).length > 0}>
              <div class="section">
                <h2>{t("run.counts")}</h2>
                <dl class="card details">
                  <For each={Object.entries(r().counts ?? {})}>
                    {([k, v]) => fact(k, () => String(v))}
                  </For>
                </dl>
              </div>
            </Show>
          </>
        )}
      </Show>
      <div class="section">
        <h2>{t("run.log")}</h2>
        <Problem error={logError()} />
        <div class="log" role="log" aria-live="polite">
          <Show when={lines().length > 0} fallback={<div class="log__empty">{t("run.noLog")}</div>}>
            <For each={lines()}>
              {(l) => (
                <div class="log-line" classList={{ "log-line--err": l.stream === "stderr" }}>
                  <span class="log-line__time" title={formatDateTime(l.logged_at)}>
                    {formatTime(l.logged_at)}
                  </span>
                  <span class="log-line__stream">{l.stream.toUpperCase()}</span>
                  <span class="log-line__text">{l.line}</span>
                </div>
              )}
            </For>
          </Show>
        </div>
      </div>
    </Page>
  );
};
