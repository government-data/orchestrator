/**
 * A flow's row pieces in the flow list, as the previous orchestrator web's
 * «Data workflows»: the engine's chip, the runs' circles, and an icon that
 * says something on hover (the path, the version, the last and next run).
 */
import { A } from "@solidjs/router";
import { createSignal, For, onCleanup, Show, type JSX } from "solid-js";
import { Portal } from "solid-js/web";
import type { RunState } from "../api";
import { t } from "../i18n";
import { engineLabel } from "./flows";
import "./flows.css";

/** An engine's icon: a database (the SQL engine, the one today); each
 * engine that comes later may get its own here. */
const EngineIcon = () => (
  <svg
    width="16"
    height="16"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="2"
    stroke-linecap="round"
    aria-hidden="true"
  >
    <ellipse cx="12" cy="5.5" rx="7.5" ry="2.5" />
    <path d="M4.5 5.5v13c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5v-13M4.5 12c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5" />
  </svg>
);

/** What the flow runs with: its icon and its name (its line on hover). */
export const EngineChip = (props: { engine: string; line: string }) => (
  <span class="flow-engine" title={`${props.engine} ${props.line}`}>
    <EngineIcon />
    {engineLabel(props.engine)}
  </span>
);

/** The states that always have their circle, from queued to ended; the
 * others only when there are any. */
const CIRCLES: RunState[] = ["queued", "running", "succeeded", "failed"];
const OTHERS: RunState[] = ["timed_out", "cancelled", "lost"];

/** How many runs there are in each state, in coloured circles with the
 * number inside; a circle leads to the flow's runs in that state. */
export function RunCircles(props: {
  counts: Partial<Record<RunState, number>>;
  href: (state: RunState) => string;
}): JSX.Element {
  const states = () => [...CIRCLES, ...OTHERS.filter((s) => (props.counts[s] ?? 0) > 0)];
  return (
    <span class="circles">
      <For each={states()}>
        {(s) => {
          const n = () => props.counts[s] ?? 0;
          const text = () => `${t(`runs.states.${s}`)}: ${n()}`;
          const content = () => (n() > 99 ? "99+" : n());
          return (
            <Show
              when={n() > 0}
              fallback={
                <span class={`circle circle--zero run-tone--${s}`} title={text()} aria-label={text()}>
                  {content()}
                </span>
              }
            >
              <A
                href={props.href(s)}
                class={`circle circle--link run-tone--${s}`}
                title={`${text()} · ${t("flows.seeThem")}`}
                aria-label={`${text()}, ${t("flows.seeThem")}`}
              >
                {content()}
              </A>
            </Show>
          );
        }}
      </For>
    </span>
  );
}

/** An icon that says `text` in a bubble on hover or focus; fixed to the
 * window, so the table does not clip it. With `copy`, a click copies it. */
export function Track(props: {
  label: string;
  text: JSX.Element;
  off?: boolean;
  /** A run state's colour (how the last one ended). */
  tone?: RunState | null;
  copy?: string | null;
  small?: boolean;
  /** The bubble on a single line (a path). */
  atLine?: boolean;
  children: JSX.Element;
}): JSX.Element {
  const [copied, setCopied] = createSignal(false);
  const onCopy = async () => {
    if (!props.copy) return;
    await navigator.clipboard?.writeText(props.copy);
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };
  const [bubble, setBubble] = createSignal<{ x: number; y: number; down: boolean } | null>(null);
  const show = (it: HTMLElement) => {
    const r = it.getBoundingClientRect();
    const down = r.top < 110;
    setBubble({
      x: Math.min(Math.max(r.left + r.width / 2, 140), window.innerWidth - 140),
      y: down ? r.bottom + 8 : r.top - 8,
      down,
    });
  };
  const hide = () => setBubble(null);
  window.addEventListener("scroll", hide, true);
  onCleanup(() => window.removeEventListener("scroll", hide, true));
  return (
    <>
      <span
        class={`track ${props.tone ? `track--tone run-tone--${props.tone}` : ""}`}
        classList={{
          "track--off": props.off,
          "track--copy": !!props.copy,
          "track--small": props.small,
        }}
        tabIndex={0}
        role={props.copy ? "button" : "img"}
        aria-label={props.copy ? `${props.label}: ${t("flows.clickToCopy")}` : props.label}
        onClick={() => void onCopy()}
        onKeyDown={(e) => {
          if (props.copy && (e.key === "Enter" || e.key === " ")) {
            e.preventDefault();
            void onCopy();
          }
        }}
        onMouseEnter={(e) => show(e.currentTarget)}
        onMouseLeave={hide}
        onFocus={(e) => show(e.currentTarget)}
        onBlur={hide}
      >
        {props.children}
      </span>
      <Show when={bubble()}>
        {(g) => (
          <Portal>
            <div
              class="track__bubble"
              classList={{ "track__bubble--line": props.atLine }}
              role="tooltip"
              // Kept inside the window: measured once placed, it shifts.
              ref={(it) =>
                queueMicrotask(() => {
                  const r = it.getBoundingClientRect();
                  const excess = r.right - (window.innerWidth - 8);
                  if (excess > 0) it.style.left = `${g().x - excess}px`;
                  else if (r.left < 8) it.style.left = `${g().x + (8 - r.left)}px`;
                })
              }
              style={{
                left: `${g().x}px`,
                top: `${g().y}px`,
                transform: g().down ? "translate(-50%, 0)" : "translate(-50%, -100%)",
              }}
            >
              {props.text}
              <Show when={props.copy}>
                <div class="track__foot">{copied() ? t("flows.copied") : t("flows.clickToCopy")}</div>
              </Show>
            </div>
          </Portal>
        )}
      </Show>
    </>
  );
}

/** The list's icons: a clock backwards (the last run), one forwards (the
 * next) and a tag (the version). */
export function ListIcon(props: { which: "last" | "next" | "version" }): JSX.Element {
  return (
    <svg
      viewBox="0 0 24 24"
      width="18"
      height="18"
      fill="none"
      stroke="currentColor"
      stroke-width="1.8"
      stroke-linecap="round"
      stroke-linejoin="round"
      aria-hidden="true"
    >
      {props.which === "last" ? (
        <path d="M3.5 12a8.5 8.5 0 1 0 2.5-6M3 3.5V8h4.5M12 7.5V12l3 2" />
      ) : props.which === "next" ? (
        <path d="M20.5 12A8.5 8.5 0 1 1 18 6M21 3.5V8h-4.5M12 7.5V12l3 2" />
      ) : (
        <path d="M3 11.5V4h7.5L21 14.5 14.5 21 3 11.5ZM7.5 7.5h.01" />
      )}
    </svg>
  );
}
