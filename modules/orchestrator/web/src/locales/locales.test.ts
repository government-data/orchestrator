import { describe, expect, it } from "vitest";
import { flatKeys } from "../i18n";
import en from "./en.json";
import es from "./es.json";

type Tree = { [k: string]: string | Tree };

/** Texts that write a count before a noun that changes with it, without _one/_other forms. */
function bareCounts(tree: Tree, nouns: RegExp, at = ""): string[] {
  return Object.entries(tree).flatMap(([k, v]) => {
    const path = at ? `${at}.${k}` : k;
    if (typeof v !== "string") return bareCounts(v, nouns, path);
    return !/_(one|other)$/.test(k) && nouns.test(v) ? [path] : [];
  });
}

describe("the texts", () => {
  it("have the same keys in English and Spanish, none empty", () => {
    expect(flatKeys(es).sort()).toEqual(flatKeys(en).sort());
    const values = (m: object): string[] =>
      Object.values(m).flatMap((v) => (typeof v === "string" ? [v] : values(v)));
    expect([...values(en), ...values(es)].every((v) => v.trim() !== "")).toBe(true);
  });

  it("give a count before a noun its singular and plural forms", () => {
    const es_ =
      /\{\{\s*\w+\s*\}\}\s+(tareas|ejecuciones|programaciones|carpetas|intentos|registros|líneas|días|horas|minutos|segundos|eventos|avisos)\b/;
    const en_ =
      /\{\{\s*\w+\s*\}\}\s+(tasks|runs|schedules|folders|attempts|records|lines|days|hours|minutes|seconds|events|notices)\b/;
    expect(bareCounts(es as Tree, es_)).toEqual([]);
    expect(bareCounts(en as Tree, en_)).toEqual([]);
  });

  it("say Spanish in Spanish: no English word, no tú or usted", () => {
    // Permission names («orchestrator:RunWorkflow») and placeholders are
    // left out: they are written as the platform names them.
    const english =
      /(?<!\p{L})(task|tasks|flow|flows|run|runs|runner|runners|schedule|schedules|cancel|pause|resume|deploy|core|orchestrator|the|and|of)(?!\p{L})/iu;
    const tone = /(?<!\p{L})(tú|tu|tus|usted|ustedes|te|ti|puedes|debes|quieres)(?!\p{L})/iu;
    const words = (v: string) => v.replace(/«[^»]*»/g, "").replace(/\{\{[^}]*\}\}/g, "");
    const offending = (re: RegExp) =>
      flatKeys(es).filter((k) => re.test(words(String(k.split(".").reduce<unknown>((t, p) => (t as Tree)[p], es)))));
    expect(offending(english)).toEqual([]);
    expect(offending(tone)).toEqual([]);
  });
});
