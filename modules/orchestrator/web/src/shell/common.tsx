import { A } from "@solidjs/router";
import { Show, type JSX, type ParentComponent } from "solid-js";
import { Icon } from "./icons";
import { problemOf, requestText, type ProblemText } from "./problem";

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

/** A failure's words, and its request's id as smaller text. */
export const ProblemLines = (props: { problem: ProblemText }) => (
  <>
    <span>{props.problem.text}</span>
    <Show when={props.problem.requestId}>
      {(id) => <small class="problem__ref">{requestText(id())}</small>}
    </Show>
  </>
);

export const Problem = (props: { error: unknown }) => (
  <Show when={props.error}>
    <div class="notice" role="alert">
      <ProblemLines problem={problemOf(props.error)} />
    </div>
  </Show>
);
