import { afterEach, describe, expect, it, vi } from "vitest";

/** The page's address and its session storage, as a browser has them. */
function browser(path: string) {
  const store = new Map<string, string>();
  const assigned: string[] = [];
  const location = {
    origin: "https://qd.example",
    pathname: path,
    search: "",
    assign: (url: string) => assigned.push(url),
  };
  vi.stubGlobal("location", location);
  vi.stubGlobal("sessionStorage", {
    getItem: (k: string) => store.get(k) ?? null,
    setItem: (k: string, v: string) => store.set(k, v),
    removeItem: (k: string) => store.delete(k),
  });
  let configs = 0;
  vi.stubGlobal("fetch", async () => {
    configs += 1;
    // The router moves the address while the configuration is fetched.
    location.pathname = "/orchestrator/flows/f-1";
    return new Response(
      JSON.stringify({ authorization_endpoint: "https://qd.example/api/oauth/authorize", client_id: "orchestrator" }),
    );
  });
  return { store, assigned, configs: () => configs };
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.resetModules();
});

describe("signing in again", () => {
  it("leaves once for all the calls that found the token gone, back to where the page went", async () => {
    const b = browser("/orchestrator/flows");
    const { signIn } = await import("./auth");
    for (let i = 0; i < 4; i++) void signIn();
    await vi.waitFor(() => expect(b.assigned).toHaveLength(1));
    expect(b.configs()).toBe(1);
    const pending = JSON.parse(b.store.get("orchestrator.signin")!);
    expect(pending.returnTo).toBe("/orchestrator/flows/f-1");
    expect(new URL(b.assigned[0]).searchParams.get("state")).toBe(pending.state);
  });

  it("goes back to the path it is given", async () => {
    const b = browser("/orchestrator/flows");
    const { signIn } = await import("./auth");
    void signIn("/orchestrator/");
    await vi.waitFor(() => expect(b.assigned).toHaveLength(1));
    expect(JSON.parse(b.store.get("orchestrator.signin")!).returnTo).toBe("/orchestrator/");
  });
});
