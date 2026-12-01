import { For, Show } from "solid-js";
import type { SetStoreFunction } from "solid-js/store";
import { t } from "../i18n";
import { formatBytes, problem, type Choice, type FoundArtefact } from "./imports";

/** The artefacts a runner found: pick each, name it, confirm its flags. */
export const FoundTable = (props: {
  found: FoundArtefact[];
  choices: Choice[];
  setChoices: SetStoreFunction<Choice[]>;
}) => {
  const text = (i: number, key: "folder" | "name" | "kind") => (
    <input
      aria-label={t(`import.${key}`)}
      value={props.choices[i][key]}
      onInput={(e) => props.setChoices(i, key, e.currentTarget.value)}
    />
  );
  return (
    <div class="card table-wrap">
      <table class="table">
        <thead>
          <tr>
            <th />
            <th>{t("import.artefact")}</th>
            <th>{t("import.folder")}</th>
            <th>{t("import.name")}</th>
            <th>{t("import.kind")}</th>
            <th>{t("import.timeout")}</th>
            <th>{t("import.flags")}</th>
            <th>{t("import.schedules")}</th>
          </tr>
        </thead>
        <tbody>
          <For
            each={props.found}
            fallback={
              <tr>
                <td colSpan={8} class="empty">
                  {t("import.none")}
                </td>
              </tr>
            }
          >
            {(a, i) => (
              <tr>
                <td>
                  <input
                    type="checkbox"
                    aria-label={t("import.pick")}
                    checked={props.choices[i()].picked}
                    onChange={(e) => props.setChoices(i(), "picked", e.currentTarget.checked)}
                  />
                </td>
                <td>
                  <div class="mono">{a.path}</div>
                  <div class="muted">{formatBytes(a.size_bytes)}</div>
                  <Show when={props.choices[i()].picked && problem(props.choices[i()])}>
                    {(p) => <div class="problem">{t(`import.problems.${p()}`)}</div>}
                  </Show>
                </td>
                <td class="field">{text(i(), "folder")}</td>
                <td class="field">{text(i(), "name")}</td>
                <td class="field">{text(i(), "kind")}</td>
                <td class="field">
                  <input
                    type="number"
                    min="1"
                    aria-label={t("import.timeout")}
                    value={props.choices[i()].timeoutMinutes}
                    onInput={(e) => props.setChoices(i(), "timeoutMinutes", e.currentTarget.valueAsNumber)}
                  />
                </td>
                <td>
                  <Show when={a.flags.length > 0} fallback={<span class="muted">—</span>}>
                    <ul class="flags">
                      <For each={a.flags}>
                        {(f) => (
                          <li>
                            <span class="badge">{t(`import.flagKinds.${f.kind}`)}</span>{" "}
                            <span class="mono">{f.subject}</span>
                          </li>
                        )}
                      </For>
                    </ul>
                    <label class="check">
                      <input
                        type="checkbox"
                        checked={props.choices[i()].flagsConfirmed}
                        onChange={(e) => props.setChoices(i(), "flagsConfirmed", e.currentTarget.checked)}
                      />{" "}
                      {t("import.confirmFlags")}
                    </label>
                  </Show>
                </td>
                <td>
                  <For each={a.schedules} fallback={<span class="muted">—</span>}>
                    {(s) => (
                      <div class="mono">
                        {s.calendar.calendar === "cron" ? s.calendar.value : t("import.unsupported")}
                      </div>
                    )}
                  </For>
                </td>
              </tr>
            )}
          </For>
        </tbody>
      </table>
    </div>
  );
};
