/**
 * The UI languages, Spanish and English, with i18next, as the core's web
 * (its `i18n` package): the active language is a Solid signal, so changing
 * it repaints without a reload. The choice is kept under the core's key in
 * this origin's storage, so the orchestrator opens in the language the
 * person chose in the core; without one, the browser's (Spanish unless it
 * is English).
 */
import i18next from "i18next";
import { createSignal } from "solid-js";
import en from "./locales/en.json";
import es from "./locales/es.json";

export const LANGS = ["es", "en"] as const;
export type Lang = (typeof LANGS)[number];
export const DEFAULT_LANG: Lang = "es";

/** The core's web keeps the language here; the same origin shares it. */
const STORAGE_KEY = "orq.lang";

/** A dictionary: nested keys down to a text. */
export type Messages = { [key: string]: string | Messages };

export function isLang(value: unknown): value is Lang {
  return typeof value === "string" && (LANGS as readonly string[]).includes(value);
}

/** The language of a list like the browser's (`["en-US", "es"]`). */
export function pickLang(preferred: readonly string[]): Lang {
  for (const tag of preferred) {
    const base = tag.toLowerCase().split("-")[0];
    if (isLang(base)) return base;
  }
  return DEFAULT_LANG;
}

function detect(): Lang {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    if (isLang(saved)) return saved;
  } catch {
    // No storage: the browser's.
  }
  if (typeof navigator !== "undefined") {
    return pickLang(navigator.languages?.length ? navigator.languages : [navigator.language]);
  }
  return DEFAULT_LANG;
}

const [current, setCurrent] = createSignal<Lang>(detect());

void i18next.init({
  lng: current(),
  fallbackLng: DEFAULT_LANG,
  supportedLngs: [...LANGS],
  initAsync: false,
  resources: { en: { app: en }, es: { app: es } },
  defaultNS: "app",
  interpolation: { escapeValue: false },
  returnNull: false,
});

/** The active language (reactive). */
export const lang = current;

/** Changes the UI language and remembers it. */
export function setLang(next: Lang): void {
  if (!isLang(next)) return;
  try {
    localStorage.setItem(STORAGE_KEY, next);
  } catch {
    // Without storage, it lasts until a reload.
  }
  void i18next.changeLanguage(next);
  if (typeof document !== "undefined") document.documentElement.lang = next;
  setCurrent(next);
}

/** A key's text in the active language, with its values. Reactive in JSX. */
export function t(key: string, values?: Record<string, unknown>): string {
  current();
  return i18next.t(key, (values ?? {}) as Record<string, string>);
}

/** The BCP 47 tag for `Intl`. */
export function locale(l: Lang = current()): string {
  return l === "es" ? "es-CO" : "en-US";
}

/** Date and time in the active language; empty for none. */
export function formatDateTime(value: string | null | undefined): string {
  if (!value) return "";
  const d = new Date(value);
  return Number.isNaN(d.getTime())
    ? ""
    : new Intl.DateTimeFormat(locale(), { dateStyle: "medium", timeStyle: "medium" }).format(d);
}

/** The time of day alone (a log line's), 24 hours; empty for none. */
export function formatTime(value: string | null | undefined): string {
  if (!value) return "";
  const d = new Date(value);
  return Number.isNaN(d.getTime())
    ? ""
    : new Intl.DateTimeFormat(locale(), {
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hourCycle: "h23",
      }).format(d);
}

/** A dictionary's keys, flattened (`runs.title`), for the tests. */
export function flatKeys(messages: Messages, prefix = ""): string[] {
  return Object.entries(messages).flatMap(([k, v]) =>
    typeof v === "string" ? [prefix + k] : flatKeys(v, `${prefix}${k}.`),
  );
}
