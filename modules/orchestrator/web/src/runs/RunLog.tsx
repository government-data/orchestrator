import { createEffect, createSignal, For, on, onCleanup, Show } from "solid-js";
import { api, type LogLine } from "../api";
import { formatDateTime, formatTime, t } from "../i18n";
import { Problem } from "../shell/common";
import { appendLines } from "./runs";

/** A run's log as its runner sent it: read from the start, then followed
 * while `open` says the run is still open. */
export const RunLog = (props: { runId: string; open: boolean }) => {
  const [lines, setLines] = createSignal<LogLine[]>([]);
  const [error, setError] = createSignal<unknown>();
  let reading = false;
  const read = async () => {
    if (reading) return;
    reading = true;
    const id = props.runId;
    try {
      const have = lines();
      const got = await api.runLog(id, have.length ? have[have.length - 1].seq : 0);
      if (id === props.runId) setLines(appendLines(have, got));
      setError(undefined);
    } catch (e) {
      setError(e);
    } finally {
      reading = false;
    }
  };
  createEffect(
    on(
      () => props.runId,
      () => {
        setLines([]);
        void read();
      },
    ),
  );
  const timer = setInterval(() => {
    if (props.open && !document.hidden) void read();
  }, 3_000);
  onCleanup(() => clearInterval(timer));

  return (
    <>
      <Problem error={error()} />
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
    </>
  );
};
