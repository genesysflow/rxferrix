/**
 * Auth for a {@link RxFerrixClient}: sign-up / sign-in against the server's `/api/auth/*` endpoints, token storage,
 * automatic refresh (wired into `client.setAuth`), OAuth redirects and cross-tab sync.
 *
 * ```ts
 * const client = new RxFerrixClient("http://localhost:8090");
 * const auth = getAuth(client);                      // restores a stored session, if any
 * const r = await auth.signIn({ email, password });
 * if (r.mfaRequired) await auth.verifyMfa(r.mfaToken, codeFromAuthenticatorApp);
 * auth.subscribe(() => console.log(auth.state()));   // { isLoading, isAuthenticated, userId, isAdmin }
 * ```
 *
 * Two-factor authentication (an authenticator app, with recovery codes) is per account: `setupTotp()` +
 * `confirmTotp(code)` turn it on, `getMfaStatus()`, `disableMfa(code)` and `regenerateRecoveryCodes(code)` manage it.
 *
 * Tokens are kept in `localStorage` (or the `storage` you pass; an in-memory store when neither exists, e.g. SSR).
 * The access token is short-lived (15 minutes by default) and refreshed with the refresh token shortly before it
 * expires and whenever the server rejects it. Refresh tokens rotate on every use; refreshes are serialized across
 * tabs with the Web Locks API when available, and tabs pick up each other's tokens through `storage` events.
 */
import { makeFunctionReference, type Id } from "./api.js";
import type { RxFerrixClient } from "./client.js";
import { RxFerrixError } from "./errors.js";
import type { ErrorData } from "./protocol.js";

/** Where tokens are persisted. `localStorage` satisfies it; async implementations (e.g. secure storage) work too. */
export interface AuthStorage {
  getItem(key: string): string | null | Promise<string | null>;
  setItem(key: string, value: string): void | Promise<void>;
  removeItem(key: string): void | Promise<void>;
}

/** Keeps tokens in memory only (lost on reload). */
export class MemoryAuthStorage implements AuthStorage {
  private readonly items = new Map<string, string>();
  getItem(key: string): string | null {
    return this.items.get(key) ?? null;
  }
  setItem(key: string, value: string): void {
    this.items.set(key, value);
  }
  removeItem(key: string): void {
    this.items.delete(key);
  }
}

export interface RxFerrixAuthOptions {
  /** Token storage. Defaults to `localStorage` when available, else memory. */
  storage?: AuthStorage;
  /** Storage key. Defaults to `"rxferrix.auth:" + client.url`. */
  storageKey?: string;
  /** `fetch` implementation (defaults to the global one). */
  fetch?: typeof fetch;
  /** Follow sign-in / sign-out / refreshes made in other tabs (via `storage` events). Default true. */
  syncTabs?: boolean;
}

/** The auth state, as shown by `useRxFerrixAuth()` / `useAuth()`. */
export interface AuthState {
  /** True until the stored session has been checked, and after a sign-in until the server confirmed the token. */
  readonly isLoading: boolean;
  /** The server has accepted the current access token. */
  readonly isAuthenticated: boolean;
  /** The signed-in user's id (also set while `isLoading` right after a sign-in). */
  readonly userId: Id<"_users"> | null;
  /** True for admin sessions (`signInAsAdmin`). */
  readonly isAdmin: boolean;
}

/** The tokens the server returns on sign-in and refresh. */
export interface AuthTokens {
  accessToken: string;
  refreshToken: string;
  /** Seconds until the access token expires. */
  expiresIn: number;
  userId?: string;
  adminId?: string;
}

/** Proof of email ownership: the token from an email link, or the email address plus the code from the email. */
export type CodeProof = { token: string } | { email: string; code: string };

/**
 * How a sign-in ended. With two-factor authentication enabled on the account, the first step (password, magic link,
 * OAuth, password reset) returns `mfaRequired` with a short-lived `mfaToken` instead of signing in; finish with
 * {@link RxFerrixAuth.verifyMfa}`(mfaToken, code)`, where `code` is from the authenticator app or a recovery code.
 */
export type SignInResult = { mfaRequired: false } | { mfaRequired: true; mfaToken: string; methods: string[] };

/** The account's two-factor authentication (`GET /api/auth/mfa`). */
export interface MfaStatus {
  /** Sign-ins need a code. */
  enabled: boolean;
  /** A setup was started but not confirmed with a first code yet. */
  pending: boolean;
  recoveryCodesLeft: number;
  /** The enabled factors (`"totp"`). */
  methods: string[];
}

/** A started authenticator (TOTP) setup: show the QR code (or the secret) and ask for the first code. */
export interface MfaSetup {
  /** The secret in base32, for entering by hand. */
  secret: string;
  /** The `otpauth://totp/...` URI the QR code encodes. */
  uri: string;
  /** The QR code as an `<svg>` element (inline it; it scales to its container). */
  qrSvg: string;
}

/** What {@link RxFerrixAuth.handleRedirectCallback} found in the URL. */
export type RedirectResult =
  | { type: "signedIn" }
  /** The account has two-factor authentication: ask for a code, then `verifyMfa(mfaToken, code)`. */
  | { type: "mfaRequired"; mfaToken: string }
  | { type: "emailVerified" }
  /**
   * A verification link opened in a browser without the account's session: confirming it takes the account's
   * password (so that an account someone else created with this address isn't verified for them). Ask for it, then
   * call `verifyEmail({ token }, { password })`. The link stays usable until then.
   */
  | { type: "emailVerificationPasswordRequired"; token: string }
  /**
   * A magic link opened while this browser is signed in. Signing in with it would replace the current session,
   * maybe with another account (anyone can send a link to their own account), so nothing was redeemed: ask the user,
   * then call `verifyMagicLink(token)` to switch, or ignore it.
   */
  | { type: "confirmMagicLink"; token: string }
  /** A password reset link: ask for a new password, then call `resetPassword({ token }, password)`. */
  | { type: "passwordReset"; token: string }
  | { type: "error"; error: RxFerrixError };

/** Sign-in methods enabled on the server (`GET /api/auth/providers`). */
export interface AuthProviders {
  password: boolean;
  magicLink: boolean;
  signups: boolean;
  /** OAuth provider ids, e.g. `["github", "google"]`. */
  oauth: string[];
}

/** A user document (`_users`). Contains no secrets. */
export interface User {
  _id: Id<"_users">;
  _creationTime: number;
  email: string | null;
  emailVerified: boolean;
  name: string | null;
  image: string | null;
}

/**
 * Hand-written references to rxferrix's built-in functions (codegen leaves system functions out of `api`).
 *
 * - `systemApi.auth.me`: the signed-in user (reactive), or `null`.
 * - `systemApi.auth.updateProfile`: set `name` / `image`; omitted fields are unchanged, `""` clears.
 */
export const systemApi = {
  auth: {
    me: makeFunctionReference<"query", Record<string, never>, User | null>("query", "_system/auth:me"),
    updateProfile: makeFunctionReference<"mutation", { name?: string | null; image?: string | null }, null>(
      "mutation",
      "_system/auth:update_profile",
    ),
  },
} as const;

/** The server's answer to a sign-in that needs a second factor. */
interface MfaRequiredResponse {
  mfaRequired: true;
  mfaToken: string;
  methods?: string[];
}

interface StoredTokens {
  accessToken: string;
  refreshToken: string;
  /** ms since the epoch. */
  expiresAt: number;
  userId: string | null;
  adminId: string | null;
}

/** Refresh access tokens that expire within this window instead of using them. */
const EXPIRY_LEEWAY_MS = 10_000;
/** A refresh that hasn't been answered by then is given up (a black-holed connection after a network switch). */
const REFRESH_TIMEOUT_MS = 10_000;
/**
 * While a refresh request is unanswered, the same request is sent again at these times after the first, next to the
 * ones already out: the first answer to arrive is used. The server may have rotated the token for a request whose
 * answer never arrives; it answers the same request the same way for 10 seconds after that (its default
 * `refresh_reuse_grace`) and revokes the session for a rotated token presented later. Asking again early is the only
 * way to still get that answer, and it costs a request that is merely slow nothing: it is not given up for it.
 */
const REFRESH_ASK_AGAIN_MS = [3_000, 6_000];

/** What `POST /api/auth/refresh` answered. */
interface RefreshAnswer {
  ok: boolean;
  status: number;
  body: unknown;
}

function defaultStorage(): AuthStorage {
  try {
    const ls = (globalThis as { localStorage?: AuthStorage }).localStorage;
    if (ls) {
      // Accessing it can throw (disabled storage, sandboxed iframes).
      ls.getItem("rxferrix.auth:probe");
      return ls;
    }
  } catch {
    // fall through
  }
  return new MemoryAuthStorage();
}

/** A synchronous `localStorage`, if this environment has a usable one. */
function webStorage(): { getItem(k: string): string | null; setItem(k: string, v: string): void; removeItem(k: string): void } | null {
  try {
    const ls = (globalThis as { localStorage?: Storage }).localStorage;
    if (ls) {
      ls.getItem("rxferrix.auth:probe");
      return ls;
    }
  } catch {
    // fall through
  }
  return null;
}

/** 32 random bytes, base64url: an OAuth `client_state`. Null without Web Crypto (no guessable stand-in). */
function randomState(): string | null {
  const c = (globalThis as { crypto?: { getRandomValues?<T extends Uint8Array>(a: T): T } }).crypto;
  if (!c?.getRandomValues) return null;
  const bytes = c.getRandomValues(new Uint8Array(32));
  let bin = "";
  for (const b of bytes) bin += String.fromCharCode(b);
  return btoa(bin).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

/** Compares in time independent of where the strings differ. */
function sameString(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

/**
 * Whether tokens from a URL are an impersonation session's (`POST /api/admin/impersonate`): its refresh token starts
 * with `imp.`, which the server gives no other session, and its access token carries `imp`. A forged access token
 * is refused by the server, and the refresh token then can't sign in as anyone but the impersonated user, so neither
 * half can be made up to sign the reader into another account.
 */
function isImpersonation(accessToken: string, refreshToken: string): boolean {
  if (!refreshToken.startsWith("imp.")) return false;
  try {
    const payload = accessToken.split(".")[1] ?? "";
    const json = atob(payload.replace(/-/g, "+").replace(/_/g, "/")) as string;
    return (JSON.parse(json) as { imp?: unknown }).imp === true;
  } catch {
    return false;
  }
}

function parseStored(raw: string | null): StoredTokens | null {
  if (!raw) return null;
  try {
    const v = JSON.parse(raw) as Partial<StoredTokens>;
    if (typeof v.accessToken !== "string" || typeof v.refreshToken !== "string" || typeof v.expiresAt !== "number") {
      return null;
    }
    return {
      accessToken: v.accessToken,
      refreshToken: v.refreshToken,
      expiresAt: v.expiresAt,
      userId: typeof v.userId === "string" ? v.userId : null,
      adminId: typeof v.adminId === "string" ? v.adminId : null,
    };
  } catch {
    return null;
  }
}

function toStored(t: AuthTokens): StoredTokens {
  return {
    accessToken: t.accessToken,
    refreshToken: t.refreshToken,
    expiresAt: Date.now() + t.expiresIn * 1000,
    userId: t.userId ?? null,
    adminId: t.adminId ?? null,
  };
}

const LOADING_STATE: AuthState = Object.freeze({ isLoading: true, isAuthenticated: false, userId: null, isAdmin: false });
const SIGNED_OUT_STATE: AuthState = Object.freeze({
  isLoading: false,
  isAuthenticated: false,
  userId: null,
  isAdmin: false,
});

/** An error from an auth endpoint (`RxFerrixError` with the server's `code`, e.g. `"invalid_credentials"`). */
function errorFrom(status: number, body: unknown): RxFerrixError {
  const b = (body ?? {}) as { errorMessage?: string; errorData?: ErrorData | null };
  if (typeof b.errorMessage === "string") return RxFerrixError.fromServer(b.errorMessage, b.errorData ?? null);
  return new RxFerrixError(`Auth request failed with HTTP ${status}`, { code: "http_error", data: { status } });
}

function notify(listeners: Set<() => void>): void {
  for (const l of [...listeners]) {
    try {
      l();
    } catch (e) {
      console.error("[rxferrix] auth listener threw", e);
    }
  }
}

/** Auth bound to one {@link RxFerrixClient}. Create it with {@link getAuth}. */
export class RxFerrixAuth {
  readonly client: RxFerrixClient;
  private readonly storage: AuthStorage;
  private readonly storageKey: string;
  private readonly fetchImpl: typeof fetch;
  private readonly baseUrl: string;
  private tokens: StoredTokens | null = null;
  private current: AuthState = LOADING_STATE;
  private readonly listeners = new Set<() => void>();
  /** The client has taken over the access token of the session that `current` is still loading ({@link _loadsUser}). */
  private hasToken = false;
  /** Whether that session began with nobody signed in. */
  private fromSignedOut = true;
  private readonly tokenListeners = new Set<() => void>();
  private readonly loaded: Promise<void>;
  private refreshing: Promise<string | null> | null = null;
  private removeStorageListener: () => void = () => {};

  /** Bumped whenever who is signed in may change (sign-in, sign-out, another tab): see `doRefresh`. */
  private epoch = 0;

  constructor(client: RxFerrixClient, options: RxFerrixAuthOptions = {}) {
    this.client = client;
    this.storage = options.storage ?? defaultStorage();
    this.storageKey = options.storageKey ?? `rxferrix.auth:${client.url}`;
    const f = options.fetch ?? (globalThis as { fetch?: typeof fetch }).fetch;
    if (!f) throw new Error("RxFerrixAuth: no global fetch available; pass the `fetch` option");
    // Called as a plain function: browsers throw "Illegal invocation" when `window.fetch` is called as a method of
    // another object (e.g. `this.fetchImpl(...)`).
    this.fetchImpl = (input, init) => f(input, init);
    this.baseUrl = client.url.replace(/\/+$/, "");
    this.loaded = this.load(client._hasSentQueries);
    // Holds the socket's subscriptions back until the stored session (if any) has been sent with Authenticate.
    this.client._setAuth(this.fetchToken, this.onServerAuthChange, this.onToken);
    if (options.syncTabs !== false) this.listenToOtherTabs();
    client.onClose(() => this.dispose());
  }

  // ---------------------------------------------------------------------------------------------------------------
  // State

  /** The current state; referentially stable until it changes. */
  state(): AuthState {
    return this.current;
  }

  /** Calls `listener` whenever {@link state} changes. Returns an unsubscribe function. */
  subscribe(listener: () => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  /**
   * @internal Whether `systemApi.auth.me` is worth subscribing to: signed in, or about to be, with the token on its
   * way to the server ahead of the subscription. The user then arrives along with the server's confirmation.
   *
   * Not before the client has the token: the query could run anonymously, and its `null` would still be shown once
   * the session is confirmed. Nor while one session replaces another: the previous user would be. A subscription
   * dropped until the confirmation starts from nothing.
   */
  get _loadsUser(): boolean {
    return this.current.isAuthenticated || (this.current.isLoading && this.hasToken);
  }

  /** @internal Calls `listener` whenever {@link _loadsUser} may have changed. Returns an unsubscribe function. */
  _subscribeLoadsUser(listener: () => void): () => void {
    const unsubscribe = this.subscribe(listener);
    this.tokenListeners.add(listener);
    return () => {
      unsubscribe();
      this.tokenListeners.delete(listener);
    };
  }

  /** The client has taken over a token (and sends it before anything subscribed from now on). */
  private onToken = (): void => {
    if (this.fromSignedOut) this.setHasToken(true);
  };

  private setHasToken(value: boolean): void {
    if (this.hasToken === value) return;
    this.hasToken = value;
    notify(this.tokenListeners);
  }

  /** A session begins (a sign-in, here or in another tab): loading until the server confirms its token. */
  private setPending(t: StoredTokens): void {
    this.fromSignedOut = !this.current.isLoading && !this.current.isAuthenticated;
    this.setHasToken(false);
    this.setState(this.pendingState(t));
  }

  private setState(next: AuthState): void {
    const prev = this.current;
    if (
      prev.isLoading === next.isLoading &&
      prev.isAuthenticated === next.isAuthenticated &&
      prev.userId === next.userId &&
      prev.isAdmin === next.isAdmin
    ) {
      return;
    }
    this.current = Object.freeze({ ...next });
    notify(this.listeners);
  }

  private pendingState(t: StoredTokens): AuthState {
    return { isLoading: true, isAuthenticated: false, userId: t.userId as Id<"_users"> | null, isAdmin: t.adminId !== null };
  }

  /** Called by the client once the server accepted (true) or rejected / dropped (false) the token. */
  private onServerAuthChange = (isAuthenticated: boolean): void => {
    const t = this.tokens;
    if (isAuthenticated && t) {
      this.setState({ isLoading: false, isAuthenticated: true, userId: t.userId as Id<"_users"> | null, isAdmin: t.adminId !== null });
    } else if (!isAuthenticated) {
      // No token, or the server rejected it (and the forced refresh did not help), or the refresh failed.
      this.setState(SIGNED_OUT_STATE);
    }
  };

  // ---------------------------------------------------------------------------------------------------------------
  // Tokens

  /** `late`: queries went out before this auth was created (see the warning below). */
  private async load(late = false): Promise<void> {
    try {
      this.tokens = parseStored(await this.storage.getItem(this.storageKey));
    } catch {
      this.tokens = null;
    }
    if (late && this.tokens) {
      console.warn(
        "[rxferrix] auth was attached after queries were sent: they ran anonymously, without the stored session. " +
          "Attach it at startup: `<RxFerrixProvider client={client} auth>`, `setupRxFerrix(url, { auth: true })`, or " +
          "`getAuth(client)` right after `new RxFerrixClient(...)`.",
      );
    }
    this.setState(this.tokens ? this.pendingState(this.tokens) : SIGNED_OUT_STATE);
  }

  private async readStorage(): Promise<StoredTokens | null> {
    try {
      return parseStored(await this.storage.getItem(this.storageKey));
    } catch {
      return null;
    }
  }

  private async saveTokens(t: StoredTokens | null): Promise<void> {
    this.tokens = t;
    try {
      if (t) await this.storage.setItem(this.storageKey, JSON.stringify(t));
      else await this.storage.removeItem(this.storageKey);
    } catch (e) {
      console.warn("[rxferrix] could not persist auth tokens", e);
    }
  }

  /** Store fresh tokens and authenticate the socket with them. */
  private async signedIn(tokens: AuthTokens): Promise<void> {
    await this.loaded;
    this.epoch++;
    const t = toStored(tokens);
    await this.saveTokens(t);
    this.setPending(t);
    this.client._setAuth(this.fetchToken, this.onServerAuthChange, this.onToken);
  }

  /** The `fetchToken` given to `client.setAuth`. */
  private fetchToken = async ({ forceRefresh }: { forceRefresh: boolean }): Promise<string | null> => {
    await this.loaded;
    const t = this.tokens;
    if (!t) return null;
    if (!forceRefresh && t.expiresAt - Date.now() > EXPIRY_LEEWAY_MS) return t.accessToken;
    return this.refresh();
  };

  /**
   * A valid access token (refreshed when it is about to expire), or null when signed out. Useful for calling your
   * own HTTP endpoints or the HTTP function API with `Authorization: Bearer`.
   */
  async getAccessToken(options: { forceRefresh?: boolean } = {}): Promise<string | null> {
    return this.fetchToken({ forceRefresh: options.forceRefresh ?? false });
  }

  /** One refresh at a time per tab, and (with Web Locks) per origin. */
  private refresh(): Promise<string | null> {
    if (!this.refreshing) {
      this.refreshing = this.withLock(() => this.doRefresh()).finally(() => {
        this.refreshing = null;
      });
    }
    return this.refreshing;
  }

  private async withLock<T>(fn: () => Promise<T>): Promise<T> {
    const locks = (globalThis as { navigator?: { locks?: { request(name: string, cb: () => Promise<T>): Promise<T> } } })
      .navigator?.locks;
    if (locks && typeof locks.request === "function") return locks.request(`rxferrix-auth-refresh:${this.storageKey}`, fn);
    return fn();
  }

  /** Use tokens another tab stored, if they are newer than ours and still fresh. */
  private async adoptNewerStoredTokens(used: StoredTokens): Promise<string | null> {
    const stored = await this.readStorage();
    if (stored && stored.refreshToken !== used.refreshToken) {
      this.tokens = stored;
      if (stored.expiresAt - Date.now() > EXPIRY_LEEWAY_MS) return stored.accessToken;
    }
    return null;
  }

  private async doRefresh(): Promise<string | null> {
    // A sign-in, sign-out or another tab's change while the request is out makes its answer someone else's session:
    // it must not be stored over theirs.
    const epoch = this.epoch;
    const before = this.tokens;
    if (!before) return null;
    const adopted = await this.adoptNewerStoredTokens(before);
    if (adopted) return adopted;
    // With our own tokens, then with each newer pair another tab turns out to have stored (a couple at most).
    for (let round = 0; round < 3; round++) {
      const t = this.tokens;
      if (!t) return null;
      const answer = await this.postRefresh(t.refreshToken, () => epoch === this.epoch && this.tokens === t);
      if (epoch !== this.epoch || this.tokens !== t) return this.tokens?.accessToken ?? null;
      if (answer.ok) {
        const next = toStored(answer.body as AuthTokens);
        await this.saveTokens(next);
        return next.accessToken;
      }
      if (answer.status !== 401) throw errorFrom(answer.status, answer.body);
      // Lost a race with another tab that rotated the token a moment ago: use its tokens.
      const raced = await this.adoptNewerStoredTokens(t);
      if (raced) return raced;
      // Its tokens are newer than ours but their access token is used up as well: refresh with them. Signing out
      // here would wipe them for every tab. Only if they are newer: an older pair left in storage (a write that
      // failed) is a rotated token, and presenting it would revoke the session.
      const stored = this.tokens;
      if (stored !== t && stored !== null && stored.expiresAt > t.expiresAt) continue;
      await this.saveTokens(null);
      this.setState(SIGNED_OUT_STATE);
      return null;
    }
    // Tabs kept handing each other tokens that were refused: not an answer. The caller tries again later.
    throw new RxFerrixError("Could not refresh the session", { code: "network_error" });
  }

  /**
   * `POST /api/auth/refresh`, sent again while it is unanswered (see {@link REFRESH_ASK_AGAIN_MS}) and once more
   * right away when a request fails outright; the first complete answer wins. An answer whose body can't be read
   * counts as none: the server may have rotated the token, and only asking again gets the new one.
   */
  private postRefresh(refreshToken: string, stillWanted: () => boolean): Promise<RefreshAnswer> {
    return new Promise<RefreshAnswer>((resolve, reject) => {
      const abort = typeof AbortController === "function" ? new AbortController() : null;
      const timers: ReturnType<typeof setTimeout>[] = [];
      let asksLeft = REFRESH_ASK_AGAIN_MS.length;
      let pending = 0;
      let done = false;
      const finish = (settle: () => void): void => {
        if (done) return;
        done = true;
        for (const timer of timers) clearTimeout(timer);
        settle();
        // The requests still out: their answers are no longer needed (the server gives each the same one).
        abort?.abort();
      };
      const fail = (cause: unknown): void =>
        finish(() =>
          // Offline: keep the session; the next reconnect or AuthError tries again.
          reject(new RxFerrixError("Could not reach the server to refresh the session", { code: "network_error", cause })),
        );
      const ask = (): void => {
        pending++;
        const request = this.fetchImpl(`${this.baseUrl}/api/auth/refresh`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ refreshToken }),
          ...(abort ? { signal: abort.signal } : {}),
        }).then(async (res): Promise<RefreshAnswer> => {
          const body = (await res.json().catch(() => null)) as unknown;
          if (res.ok && body === null) throw new Error("the refresh answer could not be read");
          return { ok: res.ok, status: res.status, body };
        });
        request.then(
          (answer) => finish(() => resolve(answer)),
          (cause: unknown) => {
            pending--;
            if (done) return;
            // Failed outright (a network that just changed): the request may have arrived all the same.
            if (asksLeft > 0 && stillWanted()) {
              asksLeft--;
              ask();
            } else if (pending === 0) {
              fail(cause);
            }
          },
        );
      };
      for (const ms of REFRESH_ASK_AGAIN_MS) {
        timers.push(
          setTimeout(() => {
            if (!done && asksLeft > 0 && stillWanted()) {
              asksLeft--;
              ask();
            }
          }, ms),
        );
      }
      timers.push(setTimeout(() => fail(new Error(`no answer within ${REFRESH_TIMEOUT_MS} ms`)), REFRESH_TIMEOUT_MS));
      ask();
    });
  }

  private listenToOtherTabs(): void {
    const g = globalThis as {
      addEventListener?: (type: string, l: (e: { key: string | null; newValue: string | null }) => void) => void;
      removeEventListener?: (type: string, l: (e: { key: string | null; newValue: string | null }) => void) => void;
    };
    if (typeof g.addEventListener !== "function") return;
    const handler = (e: { key: string | null; newValue: string | null }) => {
      if (e.key !== this.storageKey && e.key !== null) return;
      void this.loaded.then(() => this.onOtherTabChange(parseStored(e.key === null ? null : e.newValue)));
    };
    g.addEventListener("storage", handler);
    this.removeStorageListener = () => g.removeEventListener?.("storage", handler);
  }

  private onOtherTabChange(next: StoredTokens | null): void {
    this.epoch++;
    const had = this.tokens;
    this.tokens = next;
    if (!next) {
      if (had) {
        this.client.clearAuth();
        this.setState(SIGNED_OUT_STATE);
      }
      return;
    }
    const sameSession = had !== null && had.userId === next.userId && had.adminId === next.adminId;
    if (!sameSession) {
      // Signed in (or as someone else) in another tab.
      this.setPending(next);
      this.client._setAuth(this.fetchToken, this.onServerAuthChange, this.onToken);
    }
    // Same session, rotated tokens: the next refresh picks them up.
  }

  /** Stop listening to other tabs. Does not sign out. */
  dispose(): void {
    this.removeStorageListener();
    this.listeners.clear();
    this.tokenListeners.clear();
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Endpoints

  /** The JSON answer of an auth endpoint (`null` if it isn't JSON); rejects with an {@link RxFerrixError}. */
  private async request(path: string, init?: RequestInit): Promise<unknown> {
    let res: Response;
    try {
      res = await this.fetchImpl(`${this.baseUrl}/api/auth/${path}`, init);
    } catch (e) {
      throw new RxFerrixError("Could not reach the server", { code: "network_error", cause: e });
    }
    const json = (await res.json().catch(() => null)) as unknown;
    if (!res.ok) throw errorFrom(res.status, json);
    return json;
  }

  private async post<T>(path: string, body: unknown, bearer?: string): Promise<T> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (bearer) headers.Authorization = `Bearer ${bearer}`;
    const json = await this.request(path, { method: "POST", headers, body: JSON.stringify(body) });
    const device = (json as { deviceToken?: unknown } | null)?.deviceToken;
    if (typeof device === "string") await this.rememberDevice(device);
    return json as T;
  }

  /**
   * Where the device token of the last sign-in is kept. Not cleared by `signOut`: it stands for "this browser signed
   * in to the account before", which is what lets its next password sign-in through while someone else's guesses
   * have used up the account's budget on the server. It grants nothing else.
   */
  private get deviceKey(): string {
    return `${this.storageKey}:device`;
  }

  private async rememberDevice(token: string): Promise<void> {
    try {
      await this.storage.setItem(this.deviceKey, token);
    } catch {
      // Without it, sign-ins count on the account's budget, as from a new browser.
    }
  }

  /** The stored device token, sent with password sign-ins (the server ignores one of another account). */
  private async deviceToken(): Promise<{ deviceToken?: string }> {
    try {
      const token = await this.storage.getItem(this.deviceKey);
      return token ? { deviceToken: token } : {};
    } catch {
      return {};
    }
  }

  /** The sign-in methods enabled on the server. */
  async providers(): Promise<AuthProviders> {
    return (await this.request("providers")) as AuthProviders;
  }

  /**
   * Create an account with email and password and sign in. Resolves `{ verificationRequired: true }` (without
   * signing in) when the server requires a verified email first. `redirectTo` is the page the verification email
   * links to (it must be allowed by the server's `--auth-redirect-url` list), and what the server's sign-up check
   * (`before_sign_up`) sees: an invite page passes its own URL. A refused sign-up rejects with the check's code
   * (`signup_not_allowed`, or the app's own, such as `invite_required`).
   */
  async signUp(args: {
    email: string;
    password: string;
    name?: string;
    redirectTo?: string;
  }): Promise<{ verificationRequired: boolean }> {
    const res = await this.post<AuthTokens | { verificationRequired: true }>("signup", args);
    if ("accessToken" in res) {
      await this.signedIn(res);
      return { verificationRequired: false };
    }
    return { verificationRequired: true };
  }

  /** Tokens: signed in. A second-factor token: the caller finishes with {@link verifyMfa}. */
  private async signedInOrMfa(res: AuthTokens | MfaRequiredResponse): Promise<SignInResult> {
    if ("mfaRequired" in res && res.mfaRequired) {
      return { mfaRequired: true, mfaToken: res.mfaToken, methods: res.methods ?? ["totp"] };
    }
    await this.signedIn(res as AuthTokens);
    return { mfaRequired: false };
  }

  /**
   * Sign in with email and password. Rejects with code `"invalid_credentials"` on a wrong email or password. With
   * two-factor authentication on the account, resolves `{ mfaRequired: true, mfaToken }` without signing in: finish
   * with {@link verifyMfa}.
   */
  async signIn(args: { email: string; password: string }): Promise<SignInResult> {
    return this.signedInOrMfa(await this.post("signin", { ...args, ...(await this.deviceToken()) }));
  }

  /**
   * Sign in to an admin account (dashboard). Functions then see `ctx.auth.is_admin()`. Resolves `mfaRequired` like
   * {@link signIn} when the administrator has two-factor authentication.
   */
  async signInAsAdmin(args: { email: string; password: string }): Promise<SignInResult> {
    return this.signedInOrMfa(await this.post("admin/signin", { ...args, ...(await this.deviceToken()) }));
  }

  /**
   * The second step of a sign-in: the `mfaToken` of a `mfaRequired` result plus a code from the authenticator app
   * (or a recovery code) sign in. Rejects with `invalid_mfa_code` (wrong or already used), `mfa_locked` (too many
   * wrong codes; wait) or `invalid_mfa_token` (the sign-in expired after 5 minutes: start again).
   */
  async verifyMfa(mfaToken: string, code: string): Promise<void> {
    await this.signedIn(await this.post<AuthTokens>("mfa/verify", { mfaToken, code }));
  }

  // ---------------------------------------------------------------------------------------------------------------
  // Two-factor authentication of the signed-in account

  private async bearer(): Promise<string> {
    const token = await this.getAccessToken();
    if (!token) throw new RxFerrixError("Sign in first", { code: "unauthenticated" });
    return token;
  }

  /** Whether the signed-in account has two-factor authentication, and how many recovery codes are left. */
  async getMfaStatus(): Promise<MfaStatus> {
    const token = await this.bearer();
    return (await this.request("mfa", { headers: { Authorization: `Bearer ${token}` } })) as MfaStatus;
  }

  /**
   * Start setting up an authenticator app (TOTP) for the signed-in account: returns the QR code and secret to
   * enroll with; nothing changes until {@link confirmTotp} gets the app's first code. Accounts with a password
   * must give it (`password_required`, `invalid_current_password`); `mfa_already_enabled` when it is on already.
   */
  async setupTotp(args: { password?: string } = {}): Promise<MfaSetup> {
    return this.post<MfaSetup>("mfa/totp/setup", args, await this.bearer());
  }

  /**
   * Confirm the setup with the authenticator's first code. From then on, sign-ins need a code. Resolves the recovery
   * codes: show them once and tell the user to keep them; each works once in place of a code. `invalid_mfa_code`.
   */
  async confirmTotp(code: string): Promise<{ recoveryCodes: string[] }> {
    return this.post("mfa/totp/confirm", { code }, await this.bearer());
  }

  /**
   * Turn two-factor authentication off for the signed-in account. Needs a current code (or a recovery code) once the
   * factor is confirmed; a pending setup is dropped without one. `invalid_mfa_code`, `mfa_not_enabled`.
   */
  async disableMfa(code?: string): Promise<void> {
    await this.post("mfa/disable", code ? { code } : {}, await this.bearer());
  }

  /** Replace the recovery codes (a current code or recovery code proves it's the user); the old ones stop working. */
  async regenerateRecoveryCodes(code: string): Promise<{ recoveryCodes: string[] }> {
    return this.post("mfa/recovery-codes", { code }, await this.bearer());
  }

  /** Whether the server has no administrator yet (`GET /api/auth/admin/setup`). */
  async needsAdminSetup(): Promise<boolean> {
    const json = (await this.request("admin/setup")) as { needsSetup?: boolean } | null;
    return json?.needsSetup === true;
  }

  /**
   * Create the first administrator with the one-time setup token that `serve` prints as `/_/setup#token=…`, and
   * sign in as them. Rejects with code `"invalid_setup_token"` or `"setup_done"`.
   */
  async setupAdmin(args: { token: string; email: string; password: string }): Promise<void> {
    await this.signedIn(await this.post<AuthTokens>("admin/setup", args));
  }

  /** End the session on the server and forget the tokens (also in other tabs). */
  async signOut(): Promise<void> {
    await this.loaded;
    this.epoch++;
    const t = this.tokens;
    await this.saveTokens(null);
    this.client.clearAuth();
    this.setState(SIGNED_OUT_STATE);
    if (t) {
      try {
        await this.post("signout", { refreshToken: t.refreshToken });
      } catch {
        // The local sign-out already happened; the session expires on its own.
      }
    }
  }

  /** Email a verification link and code (no-op for unknown or already verified addresses). */
  async requestEmailVerification(args: { email: string; redirectTo?: string }): Promise<void> {
    await this.post("verify-email/request", args);
  }

  /**
   * Confirm an email address with the link token or the code. The server also wants proof that this is the account's
   * holder: the session of this client when it is signed in as the account (sent automatically), else the account's
   * `password` (rejects with `password_required` without it, `invalid_credentials` for a wrong one, and leaves the
   * code usable either way). An account without a password needs neither.
   */
  async verifyEmail(proof: CodeProof, options: { password?: string } = {}): Promise<void> {
    const bearer = await this.getAccessToken().catch(() => null);
    const body = options.password ? { ...proof, password: options.password } : proof;
    await this.post("verify-email/confirm", body, bearer ?? undefined);
  }

  /** Email a password reset link and code. Succeeds whether or not the account exists. */
  async requestPasswordReset(args: { email: string; redirectTo?: string }): Promise<void> {
    await this.post("reset/request", args);
  }

  /**
   * Change the signed-in user's password; `currentPassword` proves it's them. Their other sessions end, this one stays
   * signed in. Fails with an `RxFerrixError` code such as `invalid_current_password` or `weak_password`.
   */
  async changePassword(currentPassword: string, newPassword: string): Promise<void> {
    await this.post("password/change", { currentPassword, newPassword }, await this.bearer());
  }

  /**
   * Set a new password with the reset link token or code; ends other sessions and signs in (or resolves
   * `mfaRequired` like {@link signIn}: a reset email doesn't bypass the second factor).
   */
  async resetPassword(proof: CodeProof, password: string): Promise<SignInResult> {
    return this.signedInOrMfa(await this.post("reset/confirm", { ...proof, password }));
  }

  /** Email a magic sign-in link and a one-time code. Succeeds whether or not the account exists. */
  async requestMagicLink(args: { email: string; redirectTo?: string }): Promise<void> {
    await this.post("magic/request", args);
  }

  /** Sign in with the one-time code from a magic link email (or resolve `mfaRequired`, as {@link signIn}). */
  async verifyCode(args: { email: string; code: string }): Promise<SignInResult> {
    return this.signedInOrMfa(await this.post("magic/verify", args));
  }

  /**
   * Sign in with the token of a magic link (usually done by {@link handleRedirectCallback}); resolves `mfaRequired`
   * as {@link signIn} does.
   */
  async verifyMagicLink(token: string): Promise<SignInResult> {
    return this.signedInOrMfa(await this.post("magic/verify", { token }));
  }

  /**
   * The URL that starts an OAuth sign-in with `provider`, returning to `redirectTo` (default: this page). It carries
   * this browser's `client_state` (a random value kept in `localStorage`, or in memory without one), which the server
   * returns with the tokens: {@link handleRedirectCallback} accepts tokens only with it, so a link carrying someone
   * else's tokens can't sign this browser into their account. Start OAuth sign-ins with this URL (or
   * {@link signInWithOAuth}), not a hand-built one.
   */
  oauthUrl(provider: string, options: { redirectTo?: string } = {}): string {
    const loc = (globalThis as { location?: { href: string } }).location;
    const redirectTo = options.redirectTo ?? (loc ? loc.href.split("#")[0] : undefined);
    const params = new URLSearchParams();
    if (redirectTo) params.set("redirect_to", redirectTo);
    const state = this.oauthState();
    if (state) params.set("client_state", state);
    const query = params.toString();
    return `${this.baseUrl}/api/auth/oauth/${encodeURIComponent(provider)}${query ? `?${query}` : ""}`;
  }

  /** Where the OAuth `client_state` is kept between the start and the redirect back. */
  private get oauthStateKey(): string {
    return `${this.storageKey}:oauth-state`;
  }

  private memoryOAuthState: string | null = null;

  /**
   * This browser's OAuth `client_state`: the one already kept, so several `oauthUrl` calls (a button per provider)
   * and a flow finished in another tab agree, or a new one. Used up by the redirect that brings it back.
   */
  private oauthState(): string | null {
    const ls = webStorage();
    let state: string | null = null;
    try {
      state = ls ? ls.getItem(this.oauthStateKey) : this.memoryOAuthState;
    } catch {
      state = this.memoryOAuthState;
    }
    if (state) return state;
    state = randomState();
    if (!state) return null;
    this.memoryOAuthState = state;
    try {
      ls?.setItem(this.oauthStateKey, state);
    } catch {
      // Kept in memory: a flow started and finished in this page (a popup, a native deep link) still works.
    }
    return state;
  }

  /** Whether `returned` is this browser's OAuth `client_state`; if so it is used up. */
  private takeOAuthState(returned: string | undefined): boolean {
    const ls = webStorage();
    let kept: string | null = this.memoryOAuthState;
    try {
      kept = ls?.getItem(this.oauthStateKey) ?? kept;
    } catch {
      // the memory copy
    }
    if (!returned || !kept || !sameString(returned, kept)) return false;
    this.memoryOAuthState = null;
    try {
      ls?.removeItem(this.oauthStateKey);
    } catch {
      // nothing to clean
    }
    return true;
  }

  /**
   * Start an OAuth sign-in: a full-page redirect to the provider. After approval the server redirects back to
   * `redirectTo` (which must be allowed by the server's `--auth-redirect-url` list) with the tokens in the URL
   * fragment; call {@link handleRedirectCallback} on that page.
   */
  signInWithOAuth(provider: string, options: { redirectTo?: string } = {}): void {
    const loc = (globalThis as { location?: { assign(url: string): void } }).location;
    if (!loc) throw new Error("signInWithOAuth needs a browser (window.location)");
    loc.assign(this.oauthUrl(provider, options));
  }

  /**
   * Handle the `#rxferrix_…` fragment that OAuth redirects and email links put on the URL: stores tokens (OAuth),
   * signs in (magic link), confirms the email (verification link) or returns the reset token (password reset). With
   * two-factor authentication on the account, OAuth and magic links end in `{ type: "mfaRequired", mfaToken }`:
   * ask for a code and call {@link verifyMfa}. The `rxferrix_` parameters are removed from the address bar first,
   * so a reload can't replay them. Returns null when the URL has none.
   *
   * Anyone can make a URL, so what it carries only signs this browser in when it is this browser's own:
   * - OAuth tokens (and an OAuth second-factor token) need the `client_state` this browser's {@link oauthUrl} sent;
   *   otherwise `{ type: "error" }` with code `state_mismatch`. An administrator's impersonation link, which no page
   *   started, is recognized by marks only the server can give it.
   * - A magic link is meant to work on another device, so it carries no such value; but it doesn't replace a session
   *   this browser already has: then the result is `{ type: "confirmMagicLink", token }` and nothing is redeemed.
   *   Ask the user whether to switch accounts, then call {@link verifyMagicLink}`(token)`.
   * - A verification link needs this browser's session of the account, or else the result is
   *   `{ type: "emailVerificationPasswordRequired", token }` (see {@link verifyEmail}).
   */
  async handleRedirectCallback(url?: string): Promise<RedirectResult | null> {
    const g = globalThis as {
      location?: { href: string };
      history?: { state: unknown; replaceState(state: unknown, title: string, url: string): void };
    };
    const href = url ?? g.location?.href;
    if (!href) return null;
    const parsed = new URL(href);
    const params = new URLSearchParams(parsed.hash.replace(/^#/, ""));
    const ours = new Map<string, string>();
    for (const [k, v] of params) if (k.startsWith("rxferrix_")) ours.set(k, v);
    if (ours.size === 0) return null;
    for (const k of ours.keys()) params.delete(k);
    const rest = params.toString();
    parsed.hash = rest ? `#${rest}` : "";
    if (g.history && g.location && (url === undefined || url === g.location.href)) {
      g.history.replaceState(g.history.state, "", parsed.toString());
    }

    try {
      const error = ours.get("rxferrix_error");
      if (error) {
        const message = ours.get("rxferrix_error_description") ?? "Sign-in failed";
        return { type: "error", error: new RxFerrixError(message, { code: error }) };
      }
      const access = ours.get("rxferrix_access_token");
      const refresh = ours.get("rxferrix_refresh_token");
      const stateMismatch = (): RedirectResult => ({
        type: "error",
        error: new RxFerrixError("This sign-in wasn't started in this browser; sign in again", { code: "state_mismatch" }),
      });
      if (access && refresh) {
        if (!this.takeOAuthState(ours.get("rxferrix_state")) && !isImpersonation(access, refresh)) return stateMismatch();
        const expiresIn = Number(ours.get("rxferrix_expires_in") ?? "900");
        const userId = ours.get("rxferrix_user_id");
        await this.signedIn({ accessToken: access, refreshToken: refresh, expiresIn, ...(userId ? { userId } : {}) });
        return { type: "signedIn" };
      }
      const mfaToken = ours.get("rxferrix_mfa_token");
      if (mfaToken) {
        if (!this.takeOAuthState(ours.get("rxferrix_state"))) return stateMismatch();
        return { type: "mfaRequired", mfaToken };
      }
      const magic = ours.get("rxferrix_magic_token");
      if (magic) {
        await this.loaded;
        if (this.tokens) return { type: "confirmMagicLink", token: magic };
        const r = await this.verifyMagicLink(magic);
        return r.mfaRequired ? { type: "mfaRequired", mfaToken: r.mfaToken } : { type: "signedIn" };
      }
      const verify = ours.get("rxferrix_verify_token");
      if (verify) {
        try {
          await this.verifyEmail({ token: verify });
        } catch (e) {
          if (e instanceof RxFerrixError && e.code === "password_required") {
            return { type: "emailVerificationPasswordRequired", token: verify };
          }
          throw e;
        }
        return { type: "emailVerified" };
      }
      const reset = ours.get("rxferrix_reset_token");
      if (reset) return { type: "passwordReset", token: reset };
    } catch (e) {
      return { type: "error", error: e instanceof RxFerrixError ? e : new RxFerrixError(String(e), { cause: e }) };
    }
    return null;
  }
}

const instances = new WeakMap<RxFerrixClient, RxFerrixAuth>();

/**
 * The {@link RxFerrixAuth} of `client`, created on first use (with `options`). Later calls return the same instance
 * (and ignore `options`), so hooks like `useRxFerrixAuth()` share it. Call it once early (e.g. next to
 * `new RxFerrixClient`) to pass options such as a custom `storage`.
 */
export function getAuth(client: RxFerrixClient, options?: RxFerrixAuthOptions): RxFerrixAuth {
  let auth = instances.get(client);
  if (!auth) {
    auth = new RxFerrixAuth(client, options);
    instances.set(client, auth);
  }
  return auth;
}
