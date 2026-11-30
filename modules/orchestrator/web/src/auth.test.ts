import { describe, expect, it } from "vitest";
import {
  authorizeUrl,
  base64url,
  challenge,
  isLive,
  randomString,
  readCallback,
  safeReturn,
  sessionFrom,
} from "./auth";

describe("PKCE", () => {
  it("makes RFC 7636's challenge of its example verifier", async () => {
    expect(await challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk")).toBe(
      "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
    );
  });

  it("makes verifiers of 43 characters RFC 7636 allows", () => {
    const v = randomString(32);
    expect(v).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(randomString(32)).not.toBe(v);
    expect(base64url(new Uint8Array([251, 255]))).toBe("-_8");
  });

  it("asks the provider for a code with the challenge and the state", () => {
    const url = new URL(
      authorizeUrl(
        { authorization_endpoint: "https://qd.example/api/oauth/authorize", client_id: "orchestrator" },
        "https://qd.example/orchestrator/auth/callback",
        "ch",
        "st",
      ),
    );
    expect(url.origin + url.pathname).toBe("https://qd.example/api/oauth/authorize");
    expect(Object.fromEntries(url.searchParams)).toEqual({
      response_type: "code",
      client_id: "orchestrator",
      redirect_uri: "https://qd.example/orchestrator/auth/callback",
      scope: "openid",
      code_challenge: "ch",
      code_challenge_method: "S256",
      state: "st",
    });
  });
});

describe("the way back", () => {
  const pending = { state: "s1", verifier: "v", returnTo: "/orchestrator/runs" };

  it("takes the code only with the state it sent", () => {
    expect(readCallback("?code=c&state=s1", pending)).toEqual({ code: "c" });
    expect(readCallback("?code=c&state=other", pending)).toEqual({ error: "state" });
    expect(readCallback("?code=c&state=s1", null)).toEqual({ error: "state" });
    expect(readCallback("?error=access_denied&state=s1", pending)).toEqual({ error: "denied" });
  });

  it("goes back only to a path of this web", () => {
    expect(safeReturn("/orchestrator/runs?state=failed")).toBe("/orchestrator/runs?state=failed");
    for (const bad of ["https://evil.test/", "//evil.test/", "/core", "/orchestrator\\x", null]) {
      expect(safeReturn(bad)).toBe("/orchestrator/");
    }
    expect(safeReturn("/orchestrator/auth/callback?code=c")).toBe("/orchestrator/");
  });

  it("keeps a token until shortly before it expires", () => {
    const s = sessionFrom({ access_token: "at", expires_in: 900 }, 1_000);
    expect(s).toEqual({ token: "at", expiresAt: 901_000 });
    expect(isLive(s, 800_000)).toBe(true);
    expect(isLive(s, 880_000)).toBe(false);
    expect(isLive(null, 0)).toBe(false);
  });
});
