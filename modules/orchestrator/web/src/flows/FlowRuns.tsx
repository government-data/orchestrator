import { createMemo, createSignal, For, Index, onCleanup, Show } from "solid-js";
import type { Run, Schedule } from "../api";
import { formatDateTime, t } from "../i18n";
import { Icon } from "../shell/icons";
import { runBars, runSummary, shortSecs, type RunBar } from "../runs/runHistory";
import { isOpen } from "../runs/runs";
import { StateBadge } from "../runs/StateBadge";

const LEGEND = ["succeeded", "failed", "timed_out", "running", "queued"] as const;

/**
 * «Ejecuciones» in a flow's page, as the previous orchestrator web's: its
 * runs as bars (one per run, high by how long it took, coloured by its
 * state; a click chooses it, and its log shows below), or its schedules.
 */
export const FlowRuns = (props: {
  runs: Run[];
  loading: boolean;
  schedules: Schedule[] | undefined;
  /** Its schedules do not fire while it is paused. */
  paused: boolean;
  chosen: string | null;
  onChoose: (id: string) => void;
  onRefresh: () => void;
}) => {
  const [view, setView] = createSignal<"chart" | "schedules">("chart");
  // The clock of the open bars; the network is the page's.
  const [now, setNow] = createSignal(Date.now());
  const timer = setInterval(() => setNow(Date.now()), 5000);
  onCleanup(() => clearInterval(timer));
  const chart = createMemo(() => runBars(props.runs, now()));
  const summary = createMemo(() => runSummary(props.runs, now()));

  const [tip, setTip] = createSignal<{ bar: RunBar; x: number; y: number; width: number } | null>(null);
  const point = (bar: RunBar, slot: HTMLElement) => {
    const fill = slot.firstElementChild as HTMLElement | null;
    setTip({
      bar,
      x: slot.offsetLeft + slot.offsetWidth / 2,
      y: fill ? fill.offsetTop : 0,
      width: slot.parentElement?.clientWidth ?? 0,
    });
  };

  return (
    <div class="section">
      <div class="toolbar">
        <h2 class="flush">{view() === "schedules" ? t("flow.schedules") : t("flow.runs")}</h2>
        <span class="toolbar__spacer" />
        <div class="toggle" role="group" aria-label={t("flow.view")}>
          <button
            type="button"
            class="icon-btn"
            classList={{ "icon-btn--pressed": view() === "chart" }}
            aria-pressed={view() === "chart"}
            aria-label={t("flow.chart")}
            title={t("flow.chart")}
            onClick={() => setView("chart")}
          >
            <Icon name="chart" />
          </button>
          <button
            type="button"
            class="icon-btn"
            classList={{ "icon-btn--pressed": view() === "schedules" }}
            aria-pressed={view() === "schedules"}
            aria-label={t("flow.schedules")}
            title={t("flow.schedules")}
            onClick={() => setView("schedules")}
          >
            <Icon name="clock" />
          </button>
        </div>
        <button
          type="button"
          class="icon-btn"
          aria-label={t("flow.refresh")}
          title={t("flow.refresh")}
          onClick={() => props.onRefresh()}
        >
          <Icon name="refresh" />
        </button>
      </div>

      <Show when={view() === "schedules"}>
        <div class="card table-wrap">
          <table class="table">
            <thead>
              <tr>
                <th>{t("flow.when")}</th>
                <th>{t("flow.zone")}</th>
                <th>{t("flow.nextFire")}</th>
                <th>{t("flow.lastFire")}</th>
                <th>{t("flows.status")}</th>
              </tr>
            </thead>
            <tbody>
              <For
                each={props.schedules ?? []}
                fallback={
                  <tr>
                    <td colSpan={5} class="empty">
                      {props.schedules ? t("flow.noSchedules") : t("app.loading")}
                    </td>
                  </tr>
                }
              >
                {(s) => (
                  <tr classList={{ "row--disabled": !s.enabled }}>
                    <td class="mono">{s.cron || t("flow.trigger")}</td>
                    <td>{s.timezone}</td>
                    <td>
                      {!s.enabled
                        ? "—"
                        : props.paused
                          ? t("flow.pausedNoFire")
                          : formatDateTime(s.next_fire_at) || "—"}
                    </td>
                    <td>{formatDateTime(s.last_fire_at) || "—"}</td>
                    <td>
                      <span class={`badge ${s.enabled ? "badge--good" : ""}`}>
                        {s.enabled ? t("flow.enabled") : t("flow.disabled")}
                      </span>
                      <Show when={s.kept_by_core}>
                        {" "}
                        <span class="badge" title={t("flow.keptByCoreHelp")}>
                          {t("flow.keptByCore")}
                        </span>
                      </Show>
                    </td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </div>
      </Show>

      <Show when={view() === "chart"}>
        <Show
          when={props.runs.length > 0}
          fallback={<div class="card empty">{props.loading ? t("app.loading") : t("flow.noRuns")}</div>}
        >
          <div class="card bars">
            <div class="bars__summary">
              <span>
                <strong>
                  {summary().finished
                    ? `${Math.round((summary().succeeded / summary().finished) * 100)} %`
                    : "—"}
                </strong>{" "}
                {t("flow.successfulOf", { count: summary().finished })}
              </span>
              <Show when={summary().typicalSecs !== null}>
                <span>
                  {t("flow.typical")} <strong>{shortSecs(summary().typicalSecs!)}</strong>
                </span>
              </Show>
              <Show when={summary().failingStreak > 1}>
                <span class="bars__alert">{t("flow.failingStreak", { count: summary().failingStreak })}</span>
              </Show>
              <span class="toolbar__spacer" />
              <ul class="bars__legend" aria-label={t("flow.colours")}>
                <For each={[...LEGEND]}>
                  {(s) => (
                    <li>
                      <i class={`bars__swatch run-tone--${s}`} />
                      {t(`runs.states.${s}`)}
                    </li>
                  )}
                </For>
              </ul>
            </div>
            <div class="bars__chart">
              <div class="bars__axis" aria-hidden="true">
                <span>{shortSecs(chart().max)}</span>
                <span>{shortSecs(chart().max / 2)}</span>
                <span>0</span>
              </div>
              <div class="bars__plot" onMouseLeave={() => setTip(null)}>
                {/* Index, not For: a refresh reuses the bars (no flicker, the focus kept). */}
                <Index each={chart().bars}>
                  {(b) => (
                    <button
                      type="button"
                      class={`bars__slot run-tone--${b().state}`}
                      classList={{
                        "bars__slot--pointed": tip()?.bar.id === b().id,
                        "bars__slot--chosen": props.chosen === b().id,
                      }}
                      aria-label={`${t(`runs.states.${b().state}`)}, ${formatDateTime(b().run.queued_at)}${
                        b().secs !== null ? `, ${shortSecs(b().secs!)}` : ""
                      }`}
                      aria-pressed={props.chosen === b().id}
                      onClick={() => props.onChoose(b().id)}
                      onMouseEnter={(e) => point(b(), e.currentTarget)}
                      onFocus={(e) => point(b(), e.currentTarget)}
                      onBlur={() => setTip(null)}
                    >
                      <span class="bars__fill" style={{ height: `${b().height}%` }} />
                    </button>
                  )}
                </Index>
                <Show when={tip()}>
                  {(g) => (
                    <RunTip
                      bar={g().bar}
                      top={g().y}
                      // Centred on the bar, inside the chart (it is 300 px wide).
                      left={Math.min(Math.max(g().x, 150), Math.max(150, g().width - 150))}
                    />
                  )}
                </Show>
              </div>
            </div>
            <div class="bars__dates">
              <span>{formatDateTime(chart().bars[0]?.run.queued_at)}</span>
              <span>{formatDateTime(chart().bars[chart().bars.length - 1]?.run.queued_at)}</span>
            </div>
          </div>
        </Show>
      </Show>
    </div>
  );
};

/** A run's facts, floating over its bar. */
const RunTip = (props: { bar: RunBar; left: number; top: number }) => {
  const r = () => props.bar.run;
  return (
    <div class="bars__tip" role="tooltip" style={{ left: `${props.left}px`, top: `${props.top}px` }}>
      <div class="bars__tip-head">
        <StateBadge state={r().state} />
        <span>{formatDateTime(r().queued_at)}</span>
      </div>
      <dl>
        <dt>{t("runs.trigger")}</dt>
        <dd>{t(`runs.triggers.${r().trigger}`, { defaultValue: r().trigger })}</dd>
        <dt>{t("run.startedAt")}</dt>
        <dd>{r().started_at ? formatDateTime(r().started_at) : t("flow.waitingRunner")}</dd>
        <Show when={r().finished_at}>
          <dt>{t("run.finishedAt")}</dt>
          <dd>{formatDateTime(r().finished_at)}</dd>
        </Show>
        <Show when={props.bar.secs !== null}>
          <dt>{t("runs.duration")}</dt>
          <dd>
            {isOpen(r().state)
              ? t("flow.runningFor", { duration: shortSecs(props.bar.secs!) })
              : shortSecs(props.bar.secs!)}
          </dd>
        </Show>
        <dt>{t("run.cluster")}</dt>
        <dd>{r().cluster ?? t("flows.anyServer")}</dd>
        <Show when={r().runner}>
          <dt>{t("run.runner")}</dt>
          <dd class="mono">{r().runner}</dd>
        </Show>
        <Show when={r().error_class}>
          <dt>{t("run.errorClass")}</dt>
          <dd>{r().error_class}</dd>
        </Show>
      </dl>
      <p class="bars__tip-foot">{t("flow.clickForLog")}</p>
    </div>
  );
};
