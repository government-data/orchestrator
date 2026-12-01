import { useSearchParams } from "@solidjs/router";
import { createSignal, For, Show } from "solid-js";
import { createStore } from "solid-js/store";
import { api, ApiError } from "../api";
import { t } from "../i18n";
import { Page, Problem } from "../shell/common";
import { FoundTable } from "./FoundTable";
import { items, MAX_IMPORT, propose, type Choice, type FoundArtefact, type ImportAnswer } from "./imports";

type Params = { machine?: string; engine?: string; line?: string };

/** What a runner found on its cluster, to import: which runner, then its
 * artefacts to pick, then what the import did. */
export const Import = () => {
  const [params, setParams] = useSearchParams<Params>();
  const [runner, setRunner] = createStore({
    machine: params.machine ?? "",
    engine: params.engine ?? "",
    line: params.line ?? "",
  });
  const [found, setFound] = createSignal<FoundArtefact[]>();
  const [choices, setChoices] = createStore<Choice[]>([]);
  const [error, setError] = createSignal<unknown>();
  const [notice, setNotice] = createSignal<string>();
  const [answer, setAnswer] = createSignal<ImportAnswer>();
  const [busy, setBusy] = createSignal(false);
  const ready = () => !!(runner.machine.trim() && runner.engine.trim() && runner.line.trim());
  const named = () => ({
    machine: runner.machine.trim(),
    engine: runner.engine.trim(),
    line: runner.line.trim(),
  });

  const act = async (work: () => Promise<void>) => {
    setBusy(true);
    setError(undefined);
    setNotice(undefined);
    try {
      await work();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };

  const load = () =>
    act(async () => {
      setParams(named(), { replace: true });
      setAnswer(undefined);
      const got = await api.found(named());
      setFound(got);
      setChoices(got.map(propose));
    });

  const scan = () =>
    act(async () => {
      try {
        await api.scan(named());
        setNotice(t("import.scanAsked"));
      } catch (e) {
        if (e instanceof ApiError && e.status === 409) setNotice(t("import.scanNever"));
        else throw e;
      }
    });

  const toSend = () => items(choices, found() ?? []);

  const send = () =>
    act(async () => {
      setAnswer(await api.importItems(named(), toSend()));
      const got = await api.found(named());
      setFound(got);
      setChoices(got.map(propose));
    });

  return (
    <Page title={t("import.title")} subtitle={t("import.subtitle")}>
      <form
        class="toolbar"
        onSubmit={(e) => {
          e.preventDefault();
          void load();
        }}
      >
        <For each={["machine", "engine", "line"] as const}>
          {(key) => (
            <label class="toolbar__labelled">
              {t(`import.${key}`)}
              <input
                required
                value={runner[key]}
                onInput={(e) => setRunner(key, e.currentTarget.value)}
              />
            </label>
          )}
        </For>
        <button type="submit" class="btn btn--primary" disabled={busy() || !ready()}>
          {t("import.show")}
        </button>
        <button type="button" class="btn" disabled={busy() || !ready()} onClick={() => void scan()}>
          {t("import.scan")}
        </button>
      </form>
      <Problem error={error()} />
      <Show when={notice()}>
        <div class="notice notice--info">{notice()}</div>
      </Show>
      <Show when={answer()}>
        {(a) => (
          <div class="notice notice--info">
            <p>{t("import.done", { count: a().imported.length })}</p>
            <ul>
              <For each={a().skipped}>
                {(s) => (
                  <li>
                    <span class="mono">{s.path}</span>: {t(`import.skipped.${s.reason}`)}
                  </li>
                )}
              </For>
            </ul>
          </div>
        )}
      </Show>
      <Show when={found()}>
        {(list) => (
          <>
            <FoundTable found={list()} choices={choices} setChoices={setChoices} />
            <div class="toolbar">
              <button
                type="button"
                class="btn btn--primary"
                disabled={busy() || toSend().length === 0 || toSend().length > MAX_IMPORT}
                onClick={() => void send()}
              >
                {t("import.send", { count: toSend().length })}
              </button>
              <Show when={toSend().length > MAX_IMPORT}>
                <span class="muted">{t("import.tooMany", { max: MAX_IMPORT })}</span>
              </Show>
            </div>
          </>
        )}
      </Show>
    </Page>
  );
};
