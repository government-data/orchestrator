import { A, useSearchParams } from "@solidjs/router";
import { createMemo, createResource, createSignal, For, onCleanup, Show } from "solid-js";
import { api, type Flow } from "../api";
import { formatDateTime, t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { confirmAction } from "../shell/Confirm";
import { Icon, type IconName } from "../shell/icons";
import { EngineChip, ListIcon, RunCircles, Track } from "./FlowParts";
import {
  engineKey,
  engineLabel,
  flowStatus,
  lastOpen,
  matchesStatus,
  parseStatus,
  searchFlows,
  STATUS_FILTERS,
  versionText,
  hasVersions,
  flowMay,
  whyNot,
} from "./flows";

type Params = { engine?: string; folder?: string; status?: string; q?: string };

/** «Data workflows», as the previous orchestrator web's: every flow the
 * person may see, by engine, folder, status and words, with its runs,
 * schedules and version, run, stopped, paused and followed from its row. */
export const Flows = () => {
  const [params, setParams] = useSearchParams<Params>();
  const set = (next: Partial<Params>) =>
    setParams(
      Object.fromEntries(Object.entries(next).map(([k, v]) => [k, v || undefined])),
      { replace: true },
    );
  const [folders] = createResource(() => api.folders());
  const [flows, { refetch }] = createResource(
    () => params.folder ?? "",
    (folder) => api.flows(folder || undefined),
  );
  // Open runs change: the list follows them.
  const timer = setInterval(() => {
    if (!document.hidden && (flows.latest ?? []).some(lastOpen)) void refetch();
  }, 4000);
  onCleanup(() => clearInterval(timer));

  const [error, setError] = createSignal<unknown>();
  const folderName = (id: string) => folders()?.find((f) => f.id === id)?.name ?? "";
  const engines = createMemo(() =>
    [...new Set((flows.latest ?? []).map((f) => f.engine))].sort((a, b) =>
      engineLabel(a).localeCompare(engineLabel(b)),
    ),
  );
  // The version column, only when some task's engine has versions.
  const versions = createMemo(() => (flows.latest ?? []).some((f) => hasVersions(f.engine)));
  const shown = createMemo(() =>
    searchFlows(flows.latest ?? [], folders.latest ?? [], params.q ?? "").filter(
      (f) =>
        (!params.engine || engineKey(f.engine) === params.engine) &&
        matchesStatus(f, parseStatus(params.status)),
    ),
  );

  /** What is in flight, by `<action>:<flow>`: no double clicks. */
  const [pending, setPending] = createSignal<Set<string>>(new Set());
  const busy = (key: string) => pending().has(key);
  const act = async (key: string, work: () => Promise<unknown>) => {
    setPending((p) => new Set(p).add(key));
    setError(undefined);
    try {
      await work();
      await refetch();
    } catch (e) {
      setError(e);
    } finally {
      setPending((p) => {
        const next = new Set(p);
        next.delete(key);
        return next;
      });
    }
  };

  // Several chosen to pause or resume at once.
  const [selected, setSelected] = createSignal<Set<string>>(new Set());
  const select = (ids: string[], on: boolean) =>
    setSelected((now) => {
      const next = new Set(now);
      for (const id of ids) {
        if (on) next.add(id);
        else next.delete(id);
      }
      return next;
    });
  const chosen = () => shown().filter((f) => selected().has(f.id));
  const allShown = () => shown().length > 0 && shown().every((f) => selected().has(f.id));
  const pauseChosen = (paused: boolean) =>
    act("batch", async () => {
      // A module's flow (and the core's) is not a person's to pause, nor
      // one the person may not pause: left out.
      await Promise.all(chosen().filter((f) => flowMay(f).pause).map((f) => api.pauseFlow(f.id, paused)));
      setSelected(new Set<string>());
    });

  return (
    <Page title={t("flows.title")}>
      <div class="toolbar">
        <Show when={engines().length > 1}>
          <select
            aria-label={t("flows.engine")}
            value={params.engine ?? ""}
            onChange={(e) => set({ engine: e.currentTarget.value })}
          >
            <option value="">{t("flows.allEngines")}</option>
            <For each={engines()}>
              {(e) => <option value={engineKey(e)}>{engineLabel(e)}</option>}
            </For>
          </select>
        </Show>
        <select
          aria-label={t("flows.folder")}
          value={params.folder ?? ""}
          onChange={(e) => set({ folder: e.currentTarget.value })}
        >
          <option value="">{t("flows.allFolders")}</option>
          <For each={folders.latest ?? []}>{(f) => <option value={f.id}>{f.name}</option>}</For>
        </select>
        <select
          aria-label={t("flows.status")}
          value={parseStatus(params.status)}
          onChange={(e) => set({ status: e.currentTarget.value })}
        >
          <option value="">{t("flows.allStatuses")}</option>
          <For each={[...STATUS_FILTERS]}>
            {(s) => <option value={s}>{t(`flows.filters.${s}`)}</option>}
          </For>
        </select>
        <input
          class="toolbar__search"
          type="search"
          aria-label={t("flows.search")}
          placeholder={t("flows.searchHint")}
          value={params.q ?? ""}
          onInput={(e) => set({ q: e.currentTarget.value })}
        />
        <Show when={flows.latest}>
          {(all) => (
            <span class="muted" aria-live="polite">
              {shown().length === all().length
                ? t("flows.count", { count: shown().length })
                : t("flows.countOf", { count: shown().length, total: all().length })}
            </span>
          )}
        </Show>
        <span class="toolbar__spacer" />
        <button
          type="button"
          class="icon-btn"
          classList={{ "icon-btn--busy": flows.loading }}
          aria-label={t("flows.refresh")}
          title={t("flows.refresh")}
          onClick={() => void refetch()}
        >
          <Show when={flows.loading} fallback={<Icon name="refresh" />}>
            <span class="spin">
              <Icon name="spinner" />
            </span>
          </Show>
        </button>
      </div>
      <Problem error={error() ?? folders.error ?? flows.error} />
      <Show when={chosen().length > 0}>
        <div class="card batch">
          <strong>{t("flows.selected", { count: chosen().length })}</strong>
          <button type="button" class="btn" disabled={busy("batch")} onClick={() => void pauseChosen(true)}>
            <Icon name="pause" /> {t("flows.pauseSelected")}
          </button>
          <button type="button" class="btn" disabled={busy("batch")} onClick={() => void pauseChosen(false)}>
            <Icon name="resume" /> {t("flows.resumeSelected")}
          </button>
          <button type="button" class="btn" onClick={() => setSelected(new Set<string>())}>
            {t("flows.clearSelection")}
          </button>
        </div>
      </Show>
      <div class="card table-wrap">
        <table class="table">
          <thead>
            <tr>
              <th class="table__check">
                <input
                  type="checkbox"
                  aria-label={t("flows.selectAll")}
                  checked={allShown()}
                  disabled={shown().length === 0}
                  onChange={(e) => select(shown().map((f) => f.id), e.currentTarget.checked)}
                />
              </th>
              <th>{t("flows.flow")}</th>
              <th>{t("flows.engine")}</th>
              <th>{t("flows.folder")}</th>
              <th>{t("flows.server")}</th>
              <Show when={versions()}>
                <th>{t("flows.version")}</th>
              </Show>
              <th>{t("flows.runs")}</th>
              <th />
            </tr>
          </thead>
          <tbody>
            <For
              each={shown()}
              fallback={
                <tr>
                  <td colSpan={versions() ? 8 : 7} class="empty">
                    <Show
                      when={!flows.loading || flows.latest}
                      fallback={t("app.loading")}
                    >
                      <Show when={(flows.latest?.length ?? 0) > 0} fallback={t("flows.none")}>
                        {t("flows.noMatch")}{" "}
                        <button type="button" class="btn btn--sm" onClick={() => set({ engine: "", folder: "", status: "", q: "" })}>
                          {t("flows.clearFilters")}
                        </button>
                      </Show>
                    </Show>
                  </td>
                </tr>
              }
            >
              {(flow) => (
                <FlowRow
                  flow={flow}
                  folder={folderName(flow.folder_id)}
                  versions={versions()}
                  selected={selected().has(flow.id)}
                  onSelect={(on) => select([flow.id], on)}
                  busy={busy}
                  onRun={() => void act(`run:${flow.id}`, () => api.runNow(flow.id))}
                  onCancel={() => {
                    const run = flow.summary?.last_run?.id;
                    // Asked in the confirmation dialog, which sends the
                    // cancel and says there why it was refused.
                    if (run)
                      void act(`cancel:${flow.id}`, () =>
                        confirmAction({
                          title: t("run.cancelConfirm"),
                          message: t("flows.cancelBody", { name: flow.name }),
                          details: [t("run.cancelDetail")],
                          confirmLabel: t("run.cancelConfirm"),
                          cancelLabel: t("run.cancelKeep"),
                          pendingLabel: t("run.cancelling"),
                          run: () => api.cancel(run),
                        }),
                      );
                  }}
                  onPause={() =>
                    void act(`pause:${flow.id}`, () => api.pauseFlow(flow.id, !flow.paused_at))
                  }
                />
              )}
            </For>
          </tbody>
        </table>
      </div>
    </Page>
  );
};

const RowButton = (props: {
  icon: IconName;
  label: string;
  tone?: "primary" | "danger";
  busy?: boolean;
  disabled?: boolean;
  onClick: () => void;
}) => (
  <button
    type="button"
    class={`icon-btn${props.tone ? ` icon-btn--${props.tone}` : ""}`}
    classList={{ "icon-btn--busy": props.busy }}
    aria-label={props.label}
    title={props.label}
    aria-busy={props.busy ? "true" : undefined}
    disabled={props.disabled || props.busy}
    onClick={() => props.onClick()}
  >
    <Show when={props.busy} fallback={<Icon name={props.icon} />}>
      <span class="spin">
        <Icon name="spinner" />
      </span>
    </Show>
  </button>
);

const RowLink = (props: { icon: IconName; label: string; href?: string | null }) => (
  <Show
    when={props.href}
    fallback={
      <button type="button" class="icon-btn" aria-label={props.label} title={props.label} disabled>
        <Icon name={props.icon} />
      </button>
    }
  >
    {(href) => (
      <A class="icon-btn" href={href()} aria-label={props.label} title={props.label}>
        <Icon name={props.icon} />
      </A>
    )}
  </Show>
);

/** A flow's row: its name and path, engine, folder, cluster, version, its
 * runs' circles with the last and next run's clocks, and its actions. */
const FlowRow = (props: {
  flow: Flow;
  folder: string;
  /** The version column is shown. */
  versions: boolean;
  selected: boolean;
  onSelect: (on: boolean) => void;
  busy: (key: string) => boolean;
  onRun: () => void;
  onCancel: () => void;
  onPause: () => void;
}) => {
  const f = () => props.flow;
  const sum = () => f().summary ?? null;
  const last = () => sum()?.last_run ?? null;
  const open = () => lastOpen(f());
  const page = () => `/flows/${f().id}`;
  const may = () => flowMay(f());
  /** Why `what` is not offered, in words; `null` when it is. */
  const blocked = (what: "run" | "cancel" | "pause") => {
    const why = whyNot(f(), what);
    return why ? t(`flows.${why.key}`, { owner: why.owner ?? "" }) : null;
  };
  const runLabel = () =>
    blocked("run") ??
    (!f().enabled
      ? t("flows.disabledFlow")
      : open()
        ? last()?.state === "queued"
          ? t("flows.alreadyQueued")
          : t("flows.alreadyRunning")
        : t("flows.runFlow", { name: f().name }));
  return (
    <tr classList={{ "row--disabled": !f().enabled }}>
      <td class="table__check">
        <input
          type="checkbox"
          aria-label={t("flows.select", { name: f().name })}
          checked={props.selected}
          onChange={(e) => props.onSelect(e.currentTarget.checked)}
        />
      </td>
      <td>
        <div class="flow-name">
          <A class="link flow-name__link" href={page()} title={f().description || f().name}>
            <span dir="ltr">{f().name}</span>
          </A>
          <Show when={flowStatus(f()) !== "active"}>
            <span class={`badge ${flowStatus(f()) === "paused" ? "badge--warn" : ""}`} style={{ "margin-left": "6px" }}>
              {t(`flows.statuses.${flowStatus(f())}`)}
            </span>
          </Show>
          <Show when={sum()?.deployed?.path}>
            {(path) => (
              <Track
                label={`${t("flows.path")}: ${path()}`}
                copy={path()}
                small
                atLine
                text={
                  <>
                    <strong>{t("flows.path")}</strong>
                    <span class="mono">{path()}</span>
                  </>
                }
              >
                <Icon name="copy" size={14} />
              </Track>
            )}
          </Show>
        </div>
      </td>
      <td>
        <EngineChip engine={f().engine} line={f().line} />
      </td>
      <td>{props.folder}</td>
      <td>{f().cluster ?? <span class="muted">{t("flows.anyServer")}</span>}</td>
      <Show when={props.versions}>
        <td>
          <Track
            label={versionText(f()) ? `${t("flows.version")} ${versionText(f())}` : t("flows.noVersion")}
            off={!versionText(f())}
            copy={sum()?.deployed?.sha256 ?? versionText(f())}
            text={
              <>
                <strong>{t("flows.version")}</strong>
                <Show when={versionText(f())} fallback={<span class="muted">{t("flows.noVersion")}</span>}>
                  {(v) => <span class="mono">{v()}</span>}
                </Show>
                <Show when={sum()?.deployed?.sha256}>
                  {(sha) => <div class="mono muted">{sha().slice(0, 16)}…</div>}
                </Show>
                <Show when={sum()?.deployed?.at}>
                  {(at) => <div class="muted">{t("flows.deployedAt", { date: formatDateTime(at()) })}</div>}
                </Show>
              </>
            }
          >
            <ListIcon which="version" />
          </Track>
        </td>
      </Show>
      <td>
        <div class="flow-runs">
          <RunCircles counts={sum()?.counts ?? {}} href={(s) => `${page()}?state=${s}`} />
          <span class="flow-runs__clocks">
            <Track
              label={t("flows.lastRun")}
              off={!last()}
              tone={last()?.state ?? null}
              text={
                <>
                  <strong>{t("flows.lastRun")}</strong>
                  <Show when={last()} fallback={t("flows.neverRan")}>
                    {(r) => (
                      <>
                        {t(`runs.states.${r().state}`)} ·{" "}
                        {formatDateTime(r().finished_at ?? r().started_at ?? r().queued_at)}
                      </>
                    )}
                  </Show>
                </>
              }
            >
              <ListIcon which="last" />
            </Track>
            <Track
              label={t("flows.nextRun")}
              off={!sum()?.next_run_at || !!f().paused_at}
              text={
                <>
                  <strong>{t("flows.nextRun")}</strong>
                  <Show
                    when={!f().paused_at && sum()?.next_run_at}
                    fallback={
                      f().paused_at
                        ? t("flows.pausedNoFire")
                        : sum()?.schedules_paused
                          ? t("flows.schedulesPaused", { count: sum()!.schedules_paused })
                          : t("flows.noSchedule")
                    }
                  >
                    {(next) => (
                      <>
                        {formatDateTime(next())}
                        <Show when={(sum()?.schedules_active ?? 0) > 1}>
                          <div class="muted">
                            {t("flows.schedulesActive", { count: sum()!.schedules_active })}
                          </div>
                        </Show>
                      </>
                    )}
                  </Show>
                </>
              }
            >
              <ListIcon which="next" />
            </Track>
          </span>
        </div>
      </td>
      <td>
        <div class="row-actions">
          <RowButton
            icon="play"
            tone="primary"
            label={runLabel()}
            busy={open() || props.busy(`run:${f().id}`)}
            disabled={!may().run}
            onClick={props.onRun}
          />
          <RowButton
            icon="stop"
            tone="danger"
            label={
              blocked("cancel") ?? (open() ? t("flows.cancelRun") : t("flows.nothingToCancel"))
            }
            busy={props.busy(`cancel:${f().id}`)}
            disabled={!open() || !may().cancel}
            onClick={props.onCancel}
          />
          <RowButton
            icon={f().paused_at ? "resume" : "pause"}
            label={
              blocked("pause") ??
              (f().paused_at
                ? t("flows.resumeFlow", { name: f().name })
                : t("flows.pauseFlow", { name: f().name }))
            }
            busy={props.busy(`pause:${f().id}`)}
            disabled={!may().pause}
            onClick={props.onPause}
          />
          <RowLink
            icon="log"
            label={t("flows.lastLog")}
            href={last() ? `${page()}?run=${last()!.id}` : null}
          />
          <RowLink icon="details" label={t("flows.details")} href={page()} />
        </div>
      </td>
    </tr>
  );
};
