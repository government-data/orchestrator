import { A, useSearchParams } from "@solidjs/router";
import { createResource, createSignal, For, Show } from "solid-js";
import { api, type Flow } from "../api";
import { Page, Problem } from "../shell/common";
import { t } from "../i18n";
import { flowStatus, formatSeconds, searchFlows } from "./flows";

const STATUS_BADGE = { active: "badge--good", paused: "", disabled: "" } as const;

/** Every flow the person may see, by folder and words; each can be run now. */
export const Flows = () => {
  const [params, setParams] = useSearchParams<{ folder?: string; q?: string }>();
  const [folders] = createResource(() => api.folders());
  const [flows] = createResource(
    () => params.folder ?? "",
    (folder) => api.flows(folder || undefined),
  );
  const [started, setStarted] = createSignal<{ flow: string; run?: string; error?: unknown }>();
  const folderName = (id: string) => folders()?.find((f) => f.id === id)?.name ?? "";
  const shown = () => searchFlows(flows() ?? [], folders() ?? [], params.q ?? "");

  const pending = (id: string) =>
    started()?.flow === id && !started()?.run && !started()?.error;

  const runNow = async (flow: Flow) => {
    setStarted({ flow: flow.id });
    try {
      setStarted({ flow: flow.id, run: await api.runNow(flow.id) });
    } catch (error) {
      setStarted({ flow: flow.id, error });
    }
  };

  return (
    <Page title={t("flows.title")} subtitle={t("flows.subtitle")}>
      <Problem error={folders.error ?? flows.error} />
      <div class="filters">
        <label class="field">
          {t("flows.folder")}
          <select
            value={params.folder ?? ""}
            onChange={(e) => setParams({ folder: e.currentTarget.value || undefined })}
          >
            <option value="">{t("flows.allFolders")}</option>
            <For each={folders.latest ?? []}>{(f) => <option value={f.id}>{f.name}</option>}</For>
          </select>
        </label>
        <label class="field">
          {t("flows.search")}
          <input
            type="search"
            value={params.q ?? ""}
            onInput={(e) => setParams({ q: e.currentTarget.value || undefined }, { replace: true })}
          />
        </label>
      </div>
      <Show when={started()?.error}>
        <Problem error={started()?.error} />
      </Show>
      <div class="card table-wrap">
        <table class="table">
          <thead>
            <tr>
              <th>{t("flows.name")}</th>
              <th>{t("flows.folder")}</th>
              <th>{t("flows.engine")}</th>
              <th>{t("flows.kind")}</th>
              <th>{t("flows.timeout")}</th>
              <th>{t("flows.status")}</th>
              <th />
            </tr>
          </thead>
          <tbody>
            <For
              each={shown()}
              fallback={
                <tr>
                  <td colSpan={7} class="muted">
                    {flows.loading ? t("app.loading") : t("flows.none")}
                  </td>
                </tr>
              }
            >
              {(flow) => (
                <tr>
                  <td>
                    <A class="link" href={`/runs?flow=${flow.id}`} title={t("flows.seeRuns")}>
                      {flow.name}
                    </A>
                    <Show when={flow.description}>
                      <div class="muted">{flow.description}</div>
                    </Show>
                  </td>
                  <td>{folderName(flow.folder_id)}</td>
                  <td class="mono">
                    {flow.engine} {flow.line}
                  </td>
                  <td class="mono">{flow.kind}</td>
                  <td>{formatSeconds(flow.timeout_secs)}</td>
                  <td>
                    <span class={`badge ${STATUS_BADGE[flowStatus(flow)]}`}>
                      {t(`flows.statuses.${flowStatus(flow)}`)}
                    </span>
                  </td>
                  <td>
                    <Show
                      when={started()?.flow === flow.id && started()?.run}
                      fallback={
                        <button
                          type="button"
                          class="btn"
                          disabled={!flow.enabled || pending(flow.id)}
                          onClick={() => void runNow(flow)}
                        >
                          {t("flows.runNow")}
                        </button>
                      }
                    >
                      <A class="badge badge--active" href={`/runs/${started()?.run}`}>
                        {t("flows.queued")}
                      </A>
                    </Show>
                  </td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </div>
    </Page>
  );
};
