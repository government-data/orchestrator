import { describe, expect, it } from "vitest";
import { flatKeys } from "../i18n";
import en from "./en.json";
import es from "./es.json";

describe("the texts", () => {
  it("have the same keys in English and Spanish, none empty", () => {
    expect(flatKeys(es).sort()).toEqual(flatKeys(en).sort());
    const values = (m: object): string[] =>
      Object.values(m).flatMap((v) => (typeof v === "string" ? [v] : values(v)));
    expect([...values(en), ...values(es)].every((v) => v.trim() !== "")).toBe(true);
  });
});
