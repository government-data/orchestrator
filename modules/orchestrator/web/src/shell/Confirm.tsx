import { createEffect, createSignal, createUniqueId, For, onCleanup, Show, type Component } from "solid-js";
import { Portal, render } from "solid-js/web";
import { t } from "../i18n";
import { confirmReady, FOCUSABLE, initialFocus, trapTab, type ConfirmTone } from "./confirm";
import { ProblemLines } from "./common";
import { problemOf, type ProblemText } from "./problem";

/** What a confirmation says and asks. */
export interface ConfirmText {
  title: string;
  /** What will happen. */
  message: string;
  /** Its consequences, one per line. */
  details?: string[];
  /** The button names the action. */
  confirmLabel: string;
  cancelLabel?: string;
  pendingLabel?: string;
  /** `danger` (the default): cannot be undone; cancel takes the focus. */
  tone?: ConfirmTone;
  /** A name typed again before the action may go. */
  typeToConfirm?: string;
}

/**
 * The action-confirmation dialog (an alertdialog), as the core's
 * feature-kit one: what will happen and its consequences, cancel and a
 * button naming the action, the running state (Escape and the overlay do
 * not close it then) and the failure said inside it. Tab stays inside;
 * the focus goes back where it was when it closes.
 */
export const ConfirmDialog: Component<
  ConfirmText & {
    open: boolean;
    pending?: boolean;
    /** The failure said inside: words, or words and the request's id. */
    error?: string | ProblemText;
    onCancel: () => void;
    onConfirm: (typed?: string) => void;
  }
> = (props) => {
  const id = createUniqueId();
  const tone = () => props.tone ?? "danger";
  const [typed, setTyped] = createSignal("");
  const ready = () =>
    confirmReady({ pending: props.pending, typeToConfirm: props.typeToConfirm, typed: typed() });
  let box: HTMLDivElement | undefined;
  let cancelBtn: HTMLButtonElement | undefined;
  let confirmBtn: HTMLButtonElement | undefined;
  let typedField: HTMLInputElement | undefined;
  const cancel = () => {
    if (!props.pending) props.onCancel();
  };
  createEffect(() => {
    if (!props.open) return;
    setTyped("");
    const before = document.activeElement;
    queueMicrotask(() => {
      const at = initialFocus({ tone: tone(), typeToConfirm: props.typeToConfirm });
      (at === "typed" ? typedField : at === "cancel" ? cancelBtn : confirmBtn)?.focus();
    });
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        cancel();
      } else if (e.key === "Tab" && box) {
        const inside = [...box.querySelectorAll<HTMLElement>(FOCUSABLE)];
        const active = document.activeElement as HTMLElement | null;
        const to = trapTab(inside, active && inside.includes(active) ? active : null, e.shiftKey);
        if (to) {
          e.preventDefault();
          to.focus();
        }
      }
    };
    document.addEventListener("keydown", onKey);
    onCleanup(() => {
      document.removeEventListener("keydown", onKey);
      if (before instanceof HTMLElement && before.isConnected) before.focus();
    });
  });
  return (
    <Show when={props.open}>
      <Portal>
        <div class="confirm__overlay" onClick={(e) => e.target === e.currentTarget && cancel()}>
          <div
            ref={box}
            class="confirm"
            classList={{ "confirm--danger": tone() === "danger" }}
            role="alertdialog"
            aria-modal="true"
            aria-labelledby={`${id}-title`}
            aria-describedby={`${id}-msg`}
          >
            <h2 class="confirm__title" id={`${id}-title`}>
              {props.title}
            </h2>
            <form
              onSubmit={(e) => {
                e.preventDefault();
                if (ready()) props.onConfirm(props.typeToConfirm ? typed().trim() : undefined);
              }}
            >
              <div id={`${id}-msg`}>
                <p class="confirm__text">{props.message}</p>
                <Show when={props.details?.length}>
                  <ul class="confirm__details">
                    <For each={props.details}>{(line) => <li>{line}</li>}</For>
                  </ul>
                </Show>
              </div>
              <Show when={props.typeToConfirm}>
                {(name) => (
                  <label class="confirm__typed field">
                    <span>{t("confirm.type", { name: name() })}</span>
                    <input
                      ref={typedField}
                      autocomplete="off"
                      spellcheck={false}
                      disabled={props.pending}
                      value={typed()}
                      onInput={(e) => setTyped(e.currentTarget.value)}
                    />
                  </label>
                )}
              </Show>
              <Show when={props.error}>
                {(err) => (
                  <p class="confirm__error" role="alert">
                    <ProblemLines problem={typeof err() === "string" ? { text: err() as string } : (err() as ProblemText)} />
                  </p>
                )}
              </Show>
              <div class="confirm__actions">
                <button ref={cancelBtn} type="button" class="btn" disabled={props.pending} onClick={cancel}>
                  {props.cancelLabel ?? t("confirm.cancel")}
                </button>
                <button
                  ref={confirmBtn}
                  type="submit"
                  class="btn"
                  classList={{ "btn--danger": tone() === "danger", "btn--primary": tone() !== "danger" }}
                  disabled={!ready()}
                  aria-busy={props.pending ? "true" : undefined}
                >
                  {props.pending ? (props.pendingLabel ?? t("confirm.working")) : props.confirmLabel}
                </button>
              </div>
            </form>
          </div>
        </div>
      </Portal>
    </Show>
  );
};

/**
 * `await confirmAction({ title, message, confirmLabel, run })`: asks, runs
 * `run` inside the dialog and resolves `true` once it succeeded, `false`
 * when cancelled; a failure is said in the dialog, which stays open.
 */
export function confirmAction(
  opts: ConfirmText & { run?: (typed?: string) => Promise<unknown> },
): Promise<boolean> {
  return new Promise((resolve) => {
    const host = document.createElement("div");
    document.body.append(host);
    const [open, setOpen] = createSignal(true);
    const [pending, setPending] = createSignal(false);
    const [error, setError] = createSignal<ProblemText>();
    const finish = (ok: boolean) => {
      setOpen(false);
      resolve(ok);
      queueMicrotask(() => {
        dispose();
        host.remove();
      });
    };
    const confirm = async (typed?: string) => {
      if (!opts.run) return finish(true);
      setPending(true);
      setError(undefined);
      try {
        await opts.run(typed);
        finish(true);
      } catch (err) {
        setError(problemOf(err));
      } finally {
        setPending(false);
      }
    };
    const dispose = render(
      () => (
        <ConfirmDialog
          {...opts}
          open={open()}
          pending={pending()}
          error={error()}
          onCancel={() => finish(false)}
          onConfirm={(typed) => void confirm(typed)}
        />
      ),
      host,
    );
  });
}
