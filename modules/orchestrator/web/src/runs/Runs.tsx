import { A, useSearchParams } from "@solidjs/router";
import { createResource, For, onCleanup, Show } from "solid-js";
import { api, RUN_STATES } from "../api";
import { formatDateTime, t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { Pager } from "../shell/Pager";
import { dayStart, durationText, isOpen, pageSlice, runSeconds } from "./runs";
import { StateBadge } from "./StateBadge";

const SIZE = 50;

type Params = {
  flow?: string;
  folder?: string;
  state?: string;
  label?: string;
  from?: string;
  to?: string;
  page?: string;
};

/** A run's labels in one line: its table and cut first. */
const labelText = (labels: Record<string, string> | undefined) =>
  ["dataset", "cut", "source"]
    .map((k) => labels?.[k])
    .filter(Boolean)
    .join(" · ");

/** Every run, newest first, by flow, folder, state and days, a page at a
 * time. The filters live in the URL, so going back keeps them. */
export const Runs = () => {
  const [params, setParams] = useSearchParams<Params>();
  const [folders] = createResource(() => api.folders());
  const page = () => Math.max(1, Number(params.page) || 1);
  const filter = () => ({
    flow: params.flow,
    folder: params.folder,
    state: params.state,
    label: params.label,
    from: dayStart(params.from),
    to: dayStart(params.to, true),
    limit: SIZE,
    offset: (page() - 1) * SIZE,
  });
  const [runs, { refetch }] = createResource(filter, (f) => api.runs(f));
  // Queued and running runs change: the list follows them.
  const timer = setInterval(() => {
    if (runs.latest?.runs.some((r) => isOpen(r.state)) && !document.hidden) void refetch();
  }, 10_000);
  onCleanup(() => clearInterval(timer));
  const set = (next: Partial<Params>) => setParams({ ...next, page: undefined }, { replace: true });
  const slice = () => pageSlice(runs.latest?.total ?? 0, page(), SIZE, runs.latest?.runs.length ?? 0);

  return (
    <Page title={t("runs.title")} subtitle={t("runs.subtitle")}>
      <Problem error={runs.error ?? folders.error} />
      <div class="toolbar">
        <select
          aria-label={t("flows.folder")}
          value={params.folder ?? ""}
          onChange={(e) => set({ folder: e.currentTarget.value || undefined })}
        >
          <option value="">{t("flows.allFolders")}</option>
          <For each={folders.latest ?? []}>{(f) => <option value={f.id}>{f.name}</option>}</For>
        </select>
        <select
          aria-label={t("runs.state")}
          value={params.state ?? ""}
          onChange={(e) => set({ state: e.currentTarget.value || undefined })}
        >
          <option value="">{t("runs.allStates")}</option>
          <For each={RUN_STATES}>{(s) => <option value={s}>{t(`runs.states.${s}`)}</option>}</For>
        </select>
        <Show when={params.flow}>
          <button type="button" class="btn btn--sm" onClick={() => set({ flow: undefined })}>
            {t("runs.allFlows")}
          </button>
        </Show>
        <Show when={params.label}>
          {(l) => (
            <button type="button" class="btn btn--sm" onClick={() => set({ label: undefined })}>
              {t("runs.labelFilter", { label: l() })}
            </button>
          )}
        </Show>
        <Show when={runs.latest}>
          {(r) => (
            <span class="muted" aria-live="polite">
              {t("runs.count", { count: r().total })}
            </span>
          )}
        </Show>
        <span class="toolbar__spacer" />
        <label class="toolbar__labelled">
          {t("runs.from")}
          <input type="date" value={params.from ?? ""} onChange={(e) => set({ from: e.currentTarget.value || undefined })} />
        </label>
        <label class="toolbar__labelled">
          {t("runs.to")}
          <input type="date" value={params.to ?? ""} onChange={(e) => set({ to: e.currentTarget.value || undefined })} />
        </label>
      </div>
      <div class="card table-wrap">
        <table class="table">
          <thead>
            <tr>
              <th>{t("runs.flow")}</th>
              <th>{t("runs.labels")}</th>
              <th>{t("runs.state")}</th>
              <th>{t("runs.trigger")}</th>
              <th>{t("runs.queuedAt")}</th>
              <th>{t("runs.duration")}</th>
              <th>{t("runs.attempt")}</th>
              <th>{t("run.runner")}</th>
            </tr>
          </thead>
          <tbody>
            <For
              each={runs.latest?.runs ?? []}
              fallback={
                <tr>
                  <td colSpan={8} class="empty">
                    {runs.loading ? t("app.loading") : t("runs.none")}
                  </td>
                </tr>
              }
            >
              {(run) => (
                <tr>
                  <td>
                    <A class="link" href={`/runs/${run.id}`}>
                      {run.flow_name}
                    </A>
                  </td>
                  <td class="muted">{labelText(run.labels) || "—"}</td>
                  <td>
                    <StateBadge state={run.state} />
                  </td>
                  <td>{t(`runs.triggers.${run.trigger}`, { defaultValue: run.trigger })}</td>
                  <td>{formatDateTime(run.queued_at)}</td>
                  <td>{durationText(runSeconds(run, Date.now()))}</td>
                  <td>{run.attempt}</td>
                  <td class="mono">{run.runner ?? <span class="muted">—</span>}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </div>
      <Pager slice={slice()} onPage={(p) => setParams({ page: String(p) })} />
    </Page>
  );
};
