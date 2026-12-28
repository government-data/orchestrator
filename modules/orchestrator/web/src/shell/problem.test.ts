import { afterAll, describe, expect, it } from "vitest";
import { ApiError, refusalOf } from "../api";
import { setLang } from "../i18n";
import en from "../locales/en.json";
import es from "../locales/es.json";
import { KNOWN_CODES, problemOf, requestText } from "./problem";

afterAll(() => setLang("es"));

describe("a refused answer's body", () => {
  it("keeps the code, the words and the request id", () => {
    const e = refusalOf(409, { error: "run_ended", message: "the run has ended" }, "abc-1");
    expect([e.status, e.code, e.said, e.requestId]).toEqual([409, "run_ended", "the run has ended", "abc-1"]);
  });
  it("takes an older server's words in `error` as words, not a code", () => {
    const e = refusalOf(409, { error: "the run has ended" });
    expect([e.code, e.said]).toEqual([undefined, "the run has ended"]);
  });
  it("is said by its status when it is not JSON or empty", () => {
    const e = refusalOf(502, null, null);
    expect([e.code, e.said, e.requestId, e.message]).toEqual([undefined, undefined, undefined, "HTTP 502"]);
  });
});

describe("what a person reads", () => {
  it("says a known code in Spanish, impersonal, with the request id beside", () => {
    setLang("es");
    const p = problemOf(refusalOf(409, { error: "run_ended", message: "the run has ended" }, "req-9"));
    expect(p.text).toBe("La ejecución ya terminó: no queda nada que cancelar.");
    expect(p.requestId).toBe("req-9");
    expect(requestText("req-9")).toBe("Referencia: req-9");
    expect(problemOf(refusalOf(409, { error: "module_task", message: "x" })).text).toMatch(/^Tarea de un módulo/);
  });
  it("says it in English too", () => {
    setLang("en");
    expect(problemOf(refusalOf(409, { error: "run_ended" })).text).toBe(
      "The run has already finished: there is nothing left to cancel.",
    );
    expect(problemOf(refusalOf(403, { error: "not_allowed", message: "…" })).text).toMatch(/^You may not do this/);
    expect(requestText("r")).toBe("Reference: r");
  });
  it("says 403, 404, 425 and 503 in words whatever the server said", () => {
    setLang("es");
    expect(problemOf(refusalOf(403, { error: "forbidden by proxy" })).text).toMatch(/^Sin permiso/);
    expect(problemOf(refusalOf(404, { error: "not_found", message: "no such run" })).text).toBe("Ya no existe.");
    expect(problemOf(refusalOf(425, {})).text).toMatch(/^Todavía no/);
    expect(problemOf(refusalOf(503, { error: "permissions_unavailable" })).text).toMatch(/permisos/);
  });
  it("falls back on the server's words for a code it does not know, never the bare code", () => {
    setLang("es");
    const p = problemOf(refusalOf(409, { error: "conflict", message: "a flow of that name is in the folder" }));
    expect(p.text).toBe("Rechazado: a flow of that name is in the folder");
    expect(problemOf(refusalOf(409, { error: "conflict" })).text).toBe("Rechazado por el servidor (HTTP 409).");
    expect(problemOf(refusalOf(500, { error: "internal" })).text).toMatch(/HTTP 500/);
  });
  it("says a network failure and anything else", () => {
    setLang("es");
    expect(problemOf(new TypeError("Failed to fetch")).text).toMatch(/^Sin respuesta del orquestador/);
    expect(problemOf(new Error("x")).text).toBe("Algo salió mal. Intentar de nuevo.");
    expect(problemOf(new ApiError(418, "HTTP 418")).text).toBe("Rechazado por el servidor (HTTP 418).");
  });
  it("has every known code in both languages", () => {
    const codes = (l: { errors: { code: Record<string, string> } }) => Object.keys(l.errors.code).sort();
    expect(codes(es)).toEqual([...KNOWN_CODES].sort());
    expect(codes(en)).toEqual([...KNOWN_CODES].sort());
  });
  it("addresses no one in Spanish", () => {
    const all = JSON.stringify(es.errors);
    expect(all).not.toMatch(/\b(tú|usted|puedes|puede usted|intenta|espera|pide)\b/i);
  });
});
