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
      /\{\{\s*\w+\s*\}\}\s+(tasks|ejecuciones|programaciones|carpetas|intentos|registros|líneas|días|horas|minutos|segundos|eventos|avisos)\b/;
    const en_ =
      /\{\{\s*\w+\s*\}\}\s+(tasks|runs|schedules|folders|attempts|records|lines|days|hours|minutes|seconds|events|notices)\b/;
    expect(bareCounts(es as Tree, es_)).toEqual([]);
    expect(bareCounts(en as Tree, en_)).toEqual([]);
  });
});
