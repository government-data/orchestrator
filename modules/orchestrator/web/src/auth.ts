/**
 * Sign-in with the core's provider (decision 0011, step 17): the
 * authorization code with PKCE (RFC 7636, S256), of the module's people's
 * client. The page keeps the verifier and the state for the trip; the
 * orchestrator's server trades the code with the client's secret
 * (`POST /orchestrator/auth/token`) and answers the access token only. The
 * token is kept in this tab's session storage until it expires; then the
 * person is sent through the provider again, which signs them in at once
 * while their core session lasts.
 */

export const CALLBACK_PATH = "/orchestrator/auth/callback";
const HOME = "/orchestrator/";
const PENDING_KEY = "orchestrator.signin";
const SESSION_KEY = "orchestrator.session";
/** A token this close to its end is not used. */
const MARGIN_MS = 30_000;

export interface AuthConfig {
  authorization_endpoint: string;
  client_id: string;
}

/** What the page keeps while the person is at the provider. */
export interface Pending {
  state: string;
  verifier: string;
  returnTo: string;
}

export interface Session {
  token: string;
  expiresAt: number;
}

export function base64url(bytes: Uint8Array): string {
  let text = "";
  for (const b of bytes) text += String.fromCharCode(b);
  return btoa(text).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

/** `n` random bytes, base64url: 32 make a 43-character verifier. */
export function randomString(n = 32): string {
  return base64url(crypto.getRandomValues(new Uint8Array(n)));
}

/** The S256 challenge of a verifier. */
export async function challenge(verifier: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier));
  return base64url(new Uint8Array(digest));
}

/** Where a person may come back to: a path of this web only. */
export function safeReturn(path: string | null | undefined): string {
  if (!path || !path.startsWith(HOME) || path.startsWith("//") || path.includes("\\")) {
    return HOME;
  }
  return path.startsWith(CALLBACK_PATH) ? HOME : path;
}

export function authorizeUrl(
  config: AuthConfig,
  redirectUri: string,
  codeChallenge: string,
  state: string,
): string {
  const url = new URL(config.authorization_endpoint);
  url.search = new URLSearchParams({
    response_type: "code",
    client_id: config.client_id,
    redirect_uri: redirectUri,
    scope: "openid",
    code_challenge: codeChallenge,
    code_challenge_method: "S256",
    state,
  }).toString();
  return url.toString();
}

/** The code the provider sent back, or why there is none. */
export function readCallback(
  search: string,
  pending: Pending | null,
): { code: string } | { error: "denied" | "state" } {
  const q = new URLSearchParams(search);
  const code = q.get("code");
  if (!pending || q.get("state") !== pending.state) return { error: "state" };
  if (q.get("error") || !code) return { error: "denied" };
  return { code };
}

export function sessionFrom(
  answer: { access_token: string; expires_in: number },
  now: number,
): Session {
  return { token: answer.access_token, expiresAt: now + answer.expires_in * 1000 };
}

export function isLive(session: Session | null, now: number): session is Session {
  return !!session && session.expiresAt - MARGIN_MS > now;
}

function readJson<T>(key: string): T | null {
  try {
    const raw = sessionStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : null;
  } catch {
    return null;
  }
}

function writeJson(key: string, value: unknown): void {
  try {
    if (value === null) sessionStorage.removeItem(key);
    else sessionStorage.setItem(key, JSON.stringify(value));
  } catch {
    // Without storage the person signs in again on the next load.
  }
}

/** The access token, while it lasts. */
export function accessToken(): string | null {
  const session = readJson<Session>(SESSION_KEY);
  return isLive(session, Date.now()) ? session.token : null;
}

export function forgetSession(): void {
  writeJson(SESSION_KEY, null);
}

let trip: Promise<never> | null = null;

/**
 * Sends the person to the provider, once however many calls ask at the same
 * time (a page's calls each find the token gone), to come back to
 * `returnTo` or, without it, to where the page is when it leaves: a page's
 * first calls start before the router has moved the address to it.
 */
export function signIn(returnTo?: string): Promise<never> {
  trip ??= startSignIn(returnTo).catch((e: unknown) => {
    trip = null;
    throw e;
  });
  return trip;
}

async function startSignIn(returnTo?: string): Promise<never> {
  const res = await fetch("/orchestrator/auth/config");
  if (!res.ok) throw new Error(`sign-in config: HTTP ${res.status}`);
  const config = (await res.json()) as AuthConfig;
  const pending: Pending = {
    state: randomString(16),
    verifier: randomString(32),
    returnTo: safeReturn(returnTo ?? `${location.pathname}${location.search}`),
  };
  writeJson(PENDING_KEY, pending);
  const redirectUri = `${location.origin}${CALLBACK_PATH}`;
  location.assign(authorizeUrl(config, redirectUri, await challenge(pending.verifier), pending.state));
  return new Promise<never>(() => {});
}

/** Ends the trip: the code traded for a token; the path to go back to. */
export async function completeSignIn(search: string): Promise<string> {
  const pending = readJson<Pending>(PENDING_KEY);
  writeJson(PENDING_KEY, null);
  const got = readCallback(search, pending);
  if ("error" in got) throw new Error(got.error);
  const res = await fetch("/orchestrator/auth/token", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      code: got.code,
      code_verifier: pending!.verifier,
      redirect_uri: `${location.origin}${CALLBACK_PATH}`,
    }),
  });
  if (!res.ok) throw new Error(res.status === 400 ? "refused" : "unavailable");
  writeJson(SESSION_KEY, sessionFrom(await res.json(), Date.now()));
  return pending!.returnTo;
}
