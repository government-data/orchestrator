import { Show, type JSX, type ParentComponent } from "solid-js";
import { ApiError } from "../api";
import { t } from "../i18n";

/** A screen's head and body, as the core's feature pages. */
export const Page: ParentComponent<{ title: string; subtitle?: string; actions?: JSX.Element }> = (
  props,
) => (
  <section>
    <header class="feature__header">
      <div style={{ flex: 1 }}>
        <h1 class="feature__title">{props.title}</h1>
        <Show when={props.subtitle}>
          <p class="feature__subtitle">{props.subtitle}</p>
        </Show>
      </div>
      {props.actions}
    </header>
    {props.children}
  </section>
);

/** What a person reads for an error of the API. */
export function problemText(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === 403) return t("errors.forbidden");
    if (error.status === 503) return t("errors.unavailable");
    if (error.status === 404) return t("errors.notFound");
    return t("errors.refused", { why: error.message });
  }
  return t("errors.unexpected");
}

export const Problem = (props: { error: unknown }) => (
  <Show when={props.error}>
    <div class="notice" role="alert">
      {problemText(props.error)}
    </div>
  </Show>
);
