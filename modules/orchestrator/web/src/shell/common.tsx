import { A } from "@solidjs/router";
import { Show, type JSX, type ParentComponent } from "solid-js";
import { ApiError } from "../api";
import { t } from "../i18n";
import { Icon } from "./icons";

/** A screen's head and body, as the previous orchestrator web's: an optional way
 * back above the title, the actions at the head's right. */
export const Page: ParentComponent<{
  title: string;
  subtitle?: string;
  actions?: JSX.Element;
  back?: { href: string; label: string };
}> = (props) => (
  <section>
    <Show when={props.back}>
      {(b) => (
        <A class="back" href={b().href}>
          <Icon name="back" size={14} />
          {b().label}
        </A>
      )}
    </Show>
    <header class="feature__header">
      <div class="feature__text">
        <h1 class="feature__title">{props.title}</h1>
        <Show when={props.subtitle}>
          <p class="feature__subtitle">{props.subtitle}</p>
        </Show>
      </div>
      <Show when={props.actions}>
        <div class="feature__actions">{props.actions}</div>
      </Show>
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
