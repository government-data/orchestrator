import { A, useParams } from "@solidjs/router";
import { createResource, createSignal, For, onCleanup, Show, type JSX } from "solid-js";
import { api, type Run } from "../api";
import { formatDateTime, t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { confirmAction } from "../shell/Confirm";
import { RunLog } from "./RunLog";
import { durationText, isOpen, runCancel, runSeconds } from "./runs";
import { StateBadge } from "./StateBadge";

const fact = (label: string, value: () => JSX.Element) => (
  <>
    <dt>{label}</dt>
    <dd>{value() || "—"}</dd>
  </>
);

/** A run's facts: its state, origin, attempt, times, where it ran and how
 * it ended, and its counts. */
export const RunFacts = (props: { run: Run }) => {
  const r = () => props.run;
  return (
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
        {fact(t("run.cluster"), () => r().cluster ?? t("flows.anyServer"))}
        {fact(t("run.runner"), () => r().runner && <span class="mono">{r().runner}</span>)}
        {fact(t("run.progress"), () =>
          r().progress_fraction === null ? "" : `${Math.round((r().progress_fraction ?? 0) * 100)} %`,
        )}
        {fact(t("run.interruption"), () =>
          r().interruption ? t(`run.interruptions.${r().interruption}`, { defaultValue: r().interruption }) : "",
        )}
        {fact(t("run.errorClass"), () => r().error_class)}
        <For each={Object.entries(r().labels ?? {})}>
          {([k, v]) =>
            fact(t(`run.labels.${k}`, { defaultValue: k }), () => (
              <A class="link" href={`/runs?label=${encodeURIComponent(`${k}:${v}`)}`} title={t("run.labelHelp")}>
                {v}
              </A>
            ))
          }
        </For>
        <For each={Object.entries(r().counts ?? {})}>{([k, v]) => fact(k, () => String(v))}</For>
      </dl>
      <Show when={r().retry_of}>
        <p>
          <A class="link" href={`/runs/${r().retry_of}`}>
            {t("run.retryOf")}
          </A>
        </p>
      </Show>
    </>
  );
};

/** One run on its own page (a link to it): its facts, its log, and
 * cancel while it is open. Followed while open. */
export const RunDetail = () => {
  const params = useParams<{ id: string }>();
  const [run, { refetch }] = createResource(() => params.id, (id) => api.run(id));
  const [cancelError, setCancelError] = createSignal<unknown>();
  const [cancelling, setCancelling] = createSignal(false);
  const timer = setInterval(() => {
    const r = run.latest;
    if (r && isOpen(r.state) && !document.hidden) void refetch();
  }, 3_000);
  onCleanup(() => clearInterval(timer));

  // Asked in the confirmation dialog, which sends the cancel and says
  // there why it was refused.
  const cancel = async () => {
    setCancelling(true);
    const ok = await confirmAction({
      title: t("run.cancelConfirm"),
      message: t("run.cancelBody"),
      details: [t("run.cancelDetail")],
      confirmLabel: t("run.cancelConfirm"),
      cancelLabel: t("run.cancelKeep"),
      pendingLabel: t("run.cancelling"),
      run: () => api.cancel(params.id),
    });
    setCancelling(false);
    if (!ok) return;
    setCancelError(undefined);
    await refetch();
  };

  return (
    <Page
      title={run.latest?.flow_name ?? t("run.title")}
      subtitle={t("run.subtitle")}
      back={run.latest && { href: `/flows/${run.latest.flow_id}`, label: t("run.flow") }}
      actions={
        <Show when={run.latest && runCancel(run.latest)} keyed>
          {(offer) => (
            <Show when={offer !== "hidden"}>
              <button
                type="button"
                class="btn btn--danger btn--sm"
                disabled={cancelling() || offer === "refused"}
                title={offer === "refused" ? t("flows.cannotCancel") : t("run.cancelConfirm")}
                onClick={() => void cancel()}
              >
                {t("run.cancel")}
              </button>
              <Show when={offer === "refused"}>
                <span class="muted" style={{ "font-size": "12px", "align-self": "center" }}>
                  {t("flows.cannotCancel")}
                </span>
              </Show>
            </Show>
          )}
        </Show>
      }
    >
      <Problem error={run.error ?? cancelError()} />
      <Show when={run.latest}>{(r) => <RunFacts run={r()} />}</Show>
      <div class="section">
        <h2>{t("run.log")}</h2>
        <RunLog runId={params.id} open={!!run.latest && isOpen(run.latest.state)} />
      </div>
    </Page>
  );
};
