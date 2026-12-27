import { A, useParams, useSearchParams } from "@solidjs/router";
import { createMemo, createResource, createSignal, For, onCleanup, Show } from "solid-js";
import { api, type Flow } from "../api";
import { formatDateTime, t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { confirmAction } from "../shell/Confirm";
import { Icon } from "../shell/icons";
import { RunFacts } from "../runs/RunDetail";
import { RunLog } from "../runs/RunLog";
import { chosenRun } from "../runs/runHistory";
import { isOpen } from "../runs/runs";
import { StateBadge } from "../runs/StateBadge";
import { EngineChip } from "./FlowParts";
import { FlowRuns } from "./FlowRuns";
import { flowMay, flowStatus, formatSeconds, hasVersions, versionText, whyNot } from "./flows";
import "./flows.css";

/** Why `what` is not offered on `flow`, in words; `null` when it is. */
const why = (flow: Flow, what: "run" | "cancel" | "pause") => {
  const w = whyNot(flow, what);
  return w ? t(`flows.${w.key}`, { owner: w.owner ?? "" }) : null;
};

/** The runs the page reads: the newest, for the bars and Stop. */
const RUNS = 50;

/**
 * A flow, as the previous orchestrator web's flow page: run it (as it is or
 * with other variables), stop what it has open, pause or resume it, its
 * version; its facts; and its runs nested below, as bars, with the chosen
 * run's facts and log.
 */
export const FlowDetail = () => {
  const params = useParams<{ id: string }>();
  const [query, setQuery] = useSearchParams<{ run?: string; state?: string }>();
  const [flow, { refetch: refetchFlow }] = createResource(() => params.id, (id) => api.flow(id));
  const [folders] = createResource(() => api.folders());
  const [runs, { refetch: refetchRuns }] = createResource(
    () => params.id,
    (id) => api.runs({ flow: id, limit: RUNS, offset: 0 }),
  );
  const [schedules, { refetch: refetchSchedules }] = createResource(
    () => params.id,
    (id) => api.schedules(id),
  );
  const list = () => runs.latest?.runs ?? [];
  const open = () => list().filter((r) => isOpen(r.state) && !r.cancel_requested);
  const refresh = async () => {
    await Promise.all([refetchFlow(), refetchRuns(), refetchSchedules()]);
  };
  // Open runs change: the page follows them.
  const timer = setInterval(() => {
    if (!document.hidden && list().some((r) => isOpen(r.state))) void refresh();
  }, 4000);
  onCleanup(() => clearInterval(timer));

  const chosen = createMemo(() => chosenRun(list(), { run: query.run, state: query.state }));
  const choose = (id: string) => setQuery({ run: id, state: undefined }, { replace: true });

  const [error, setError] = createSignal<unknown>();
  const [busy, setBusy] = createSignal<string | null>(null);
  const act = async (what: string, work: () => Promise<unknown>) => {
    setBusy(what);
    setError(undefined);
    try {
      await work();
      await refresh();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(null);
    }
  };
  const run = (parameters?: Record<string, unknown>) =>
    act("run", async () => {
      const id = await api.runNow(params.id, parameters);
      setAsking(false);
      setQuery({ run: id, state: undefined }, { replace: true });
    });
  // Asked in the confirmation dialog, which sends the cancels and says
  // there why one was refused.
  const stop = (name: string) =>
    act("stop", async () => {
      const ids = open().map((r) => r.id);
      if (ids.length === 0) return;
      await confirmAction({
        title: t("flow.stopConfirm", { count: ids.length }),
        message: t("flow.stopBody", { count: ids.length, name }),
        details: [t("run.cancelDetail")],
        confirmLabel: t("flow.stopConfirm", { count: ids.length }),
        cancelLabel: t("run.cancelKeep"),
        pendingLabel: t("run.cancelling"),
        run: () => Promise.all(ids.map((id) => api.cancel(id))),
      });
    });
  const togglePause = (f: Flow) => act("pause", () => api.pauseFlow(f.id, !f.paused_at));

  const [asking, setAsking] = createSignal(false);
  const [showVersion, setShowVersion] = createSignal(false);
  const folderName = (id: string) => folders()?.find((f) => f.id === id)?.name ?? "";

  return (
    <Show when={flow.latest} fallback={<Problem error={flow.error} />}>
      {(f) => (
        <Page
          title={f().name}
          subtitle={`${folderName(f().folder_id)} · ${f().cluster ?? t("flows.anyServer")}`}
          back={{ href: "/flows", label: t("flows.title") }}
          actions={
            <>
              <Show when={!f().owner}>
                <button
                  type="button"
                  class="btn btn--primary"
                  disabled={!!busy() || !flowMay(f()).run}
                  title={why(f(), "run") ?? (f().enabled ? t("flow.runHelp") : t("flows.disabledFlow"))}
                  onClick={() => void run()}
                >
                  <Icon name="play" /> {t("flow.run")}
                </button>
                <button
                  type="button"
                  class="btn"
                  disabled={!!busy() || !flowMay(f()).run}
                  title={why(f(), "run") ?? t("flow.runWithHelp")}
                  onClick={() => setAsking((a) => !a)}
                >
                  <Icon name="play" /> {t("flow.runWith")}
                </button>
              <button
                type="button"
                class="btn btn--danger"
                disabled={!!busy() || open().length === 0 || !flowMay(f()).cancel}
                title={
                  why(f(), "cancel") ??
                  (open().length === 0 ? t("flows.nothingToCancel") : t("flow.stopHelp", { count: open().length }))
                }
                onClick={() => void stop(f().name)}
              >
                <Icon name="stop" /> {t("flow.stop")}
              </button>
              <button
                type="button"
                class="btn"
                disabled={!!busy() || !flowMay(f()).pause}
                title={why(f(), "pause") ?? (f().paused_at ? t("flow.resumeHelp") : t("flow.pauseHelp"))}
                onClick={() => void togglePause(f())}
              >
                <Icon name={f().paused_at ? "resume" : "pause"} /> {f().paused_at ? t("flow.resume") : t("flow.pause")}
              </button>
              </Show>
              <Show when={hasVersions(f().engine)}>
                <button
                  type="button"
                  class="btn"
                  classList={{ "btn--pressed": showVersion() }}
                  aria-pressed={showVersion()}
                  title={t("flow.versionHelp")}
                  onClick={() => setShowVersion((v) => !v)}
                >
                  <Icon name="branch" /> {t("flows.version")}
                </button>
              </Show>
            </>
          }
        >
          <Problem error={error() ?? runs.error ?? schedules.error} />
          <Show when={f().owner}>
            {(owner) => <div class="notice notice--info">{t("flow.ownedBy", { owner: owner() })}</div>}
          </Show>
          <Show when={asking()}>
            <RunWith flow={f()} busy={busy() === "run"} onRun={(p) => void run(p)} onCancel={() => setAsking(false)} />
          </Show>
          <Show when={showVersion() && hasVersions(f().engine)}>
            <div class="card">
              <h2 class="flush">{t("flows.version")}</h2>
              <Show when={f().summary?.deployed} fallback={<p class="muted">{t("flow.noDeploy")}</p>}>
                {(d) => (
                  <dl class="details">
                    <dt>{t("flows.version")}</dt>
                    <dd class="mono">{versionText(f()) ?? "—"}</dd>
                    <dt>SHA-256</dt>
                    <dd class="mono">{d().sha256 ?? "—"}</dd>
                    <dt>{t("flows.path")}</dt>
                    <dd class="mono">{d().path}</dd>
                    <dt>{t("flow.deployed")}</dt>
                    <dd>{formatDateTime(d().at) || "—"}</dd>
                  </dl>
                )}
              </Show>
            </div>
          </Show>
          <dl class="card details">
            <dt>{t("flows.engine")}</dt>
            <dd>
              <EngineChip engine={f().engine} line={f().line} /> <span class="mono">{f().kind}</span>
            </dd>
            <dt>{t("flows.folder")}</dt>
            <dd>{folderName(f().folder_id)}</dd>
            <dt>{t("flows.server")}</dt>
            <dd>{f().cluster ?? t("flows.anyServer")}</dd>
            <dt>{t("flows.status")}</dt>
            <dd>
              <span
                class={`badge ${flowStatus(f()) === "active" ? "badge--good" : flowStatus(f()) === "paused" ? "badge--warn" : ""}`}
              >
                {t(`flows.statuses.${flowStatus(f())}`)}
              </span>
            </dd>
            <dt>{t("flow.description")}</dt>
            <dd>{f().description || "—"}</dd>
            <Show when={(f().waits_for ?? []).length > 0}>
              <dt title={t("flow.waitsForHelp")}>{t("flow.waitsFor")}</dt>
              <dd>
                <For each={f().waits_for ?? []}>
                  {(w, i) => (
                    <>
                      {i() > 0 ? ", " : ""}
                      <A class="link" href={`/flows/${w.id}`}>
                        {w.name}
                      </A>
                    </>
                  )}
                </For>
              </dd>
            </Show>
            <dt>{t("flow.timeout")}</dt>
            <dd>{formatSeconds(f().timeout_secs)}</dd>
            <dt>{t("flow.overlap")}</dt>
            <dd>{f().allow_overlap ? t("flow.overlapYes") : t("flow.overlapNo")}</dd>
            <dt>{t("flow.variables")}</dt>
            <dd>
              <Show when={Object.keys(f().parameters ?? {}).length > 0} fallback="—">
                <span class="mono">{JSON.stringify(f().parameters)}</span>
              </Show>
            </dd>
          </dl>

          <FlowRuns
            runs={list()}
            loading={runs.loading}
            schedules={schedules.latest}
            paused={!!f().paused_at}
            chosen={chosen()?.id ?? null}
            onChoose={choose}
            onRefresh={() => void refresh()}
          />

          <Show when={chosen()}>
            {(r) => (
              <div class="section">
                <div class="toolbar">
                  <h2 class="flush">
                    {t("flow.runOf", { date: formatDateTime(r().queued_at) })}
                  </h2>
                  <StateBadge state={r().state} />
                  <span class="toolbar__spacer" />
                  <A class="btn btn--sm" href={`/runs/${r().id}`}>
                    {t("flow.openRun")}
                  </A>
                </div>
                <RunFacts run={r()} />
                <h3>{t("run.log")}</h3>
                <RunLog runId={r().id} open={isOpen(r().state)} />
              </div>
            )}
          </Show>
        </Page>
      )}
    </Show>
  );
};

/** «Con otras variables…»: the flow's variables, each changeable, and new
 * ones; the run takes them over the flow's own. A value is read as JSON
 * when it is JSON (`5`, `true`, `{…}`), else as text. */
const RunWith = (props: {
  flow: Flow;
  busy: boolean;
  onRun: (parameters: Record<string, unknown>) => void;
  onCancel: () => void;
}) => {
  const shown = (v: unknown) => (typeof v === "string" ? v : JSON.stringify(v));
  const [rows, setRows] = createSignal(
    Object.entries(props.flow.parameters ?? {}).map(([name, value]) => ({ name, value: shown(value) })),
  );
  const set = (i: number, key: "name" | "value", value: string) =>
    setRows((all) => all.map((r, j) => (j === i ? { ...r, [key]: value } : r)));
  const read = (text: string): unknown => {
    try {
      return JSON.parse(text);
    } catch {
      return text;
    }
  };
  const submit = (e: SubmitEvent) => {
    e.preventDefault();
    const parameters: Record<string, unknown> = {};
    for (const r of rows()) {
      const name = r.name.trim();
      if (name) parameters[name] = read(r.value);
    }
    props.onRun(parameters);
  };
  return (
    <form class="card run-with" onSubmit={submit}>
      <h2 class="flush">{t("flow.runWith")}</h2>
      <p class="muted">{t("flow.runWithText")}</p>
      <For each={rows()}>
        {(r, i) => (
          <div class="run-with__row">
            <input
              aria-label={t("flow.variableName")}
              placeholder={t("flow.variableName")}
              value={r.name}
              onInput={(e) => set(i(), "name", e.currentTarget.value)}
            />
            <input
              class="mono"
              aria-label={t("flow.variableValue", { name: r.name })}
              placeholder={t("flow.variableValueHint")}
              value={r.value}
              onInput={(e) => set(i(), "value", e.currentTarget.value)}
            />
            <button
              type="button"
              class="btn btn--sm"
              onClick={() => setRows((all) => all.filter((_, j) => j !== i()))}
            >
              {t("flow.removeVariable")}
            </button>
          </div>
        )}
      </For>
      <div class="run-with__actions">
        <button type="button" class="btn btn--sm" onClick={() => setRows((all) => [...all, { name: "", value: "" }])}>
          {t("flow.addVariable")}
        </button>
        <span class="toolbar__spacer" />
        <button type="button" class="btn" onClick={() => props.onCancel()}>
          {t("flow.cancel")}
        </button>
        <button type="submit" class="btn btn--primary" disabled={props.busy}>
          <Icon name="play" /> {t("flow.run")}
        </button>
      </div>
    </form>
  );
};
