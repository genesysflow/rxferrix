import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RxFerrixAuth, RxFerrixClient, RxFerrixError, MemoryAuthStorage, getAuth, systemApi } from "../src/index.js";
import { FakeServer } from "../src/testing.js";

const URL_BASE = "http://localhost:3210";
const KEY = `rxferrix.auth:${URL_BASE}`;

/** A JWT-shaped token whose payload carries `exp` (the client schedules refreshes from it). */
function jwt(name: string, expSeconds: number): string {
  const b64 = (o: unknown) => btoa(JSON.stringify(o)).replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
  return `${b64({ alg: "HS256", typ: "JWT" })}.${b64({ sub: name, exp: expSeconds })}.sig`;
}

function tokens(name: string, ttlSeconds = 900) {
  return {
    accessToken: jwt(name, Math.floor(Date.now() / 1000) + ttlSeconds),
    refreshToken: `refresh-${name}`,
    expiresIn: ttlSeconds,
    userId: "user1",
  };
}

function stored(name: string, expiresAt: number) {
  return JSON.stringify({ accessToken: jwt(name, Math.floor(expiresAt / 1000)), refreshToken: `refresh-${name}`, expiresAt, userId: "user1" });
}

type Route = (body: Record<string, unknown>) => { status: number; body: unknown };

/** A fetch mock answering `/api/auth/*` from `routes` and recording every call. */
function mockFetch(routes: Record<string, Route>) {
  const calls: { path: string; body: Record<string, unknown> | undefined }[] = [];
  const fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const path = new URL(String(input)).pathname;
    const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : undefined;
    calls.push({ path, body });
    const route = routes[path];
    const r = route ? route(body ?? {}) : { status: 404, body: { status: "error", errorMessage: "not found" } };
    return new Response(JSON.stringify(r.body), { status: r.status, headers: { "Content-Type": "application/json" } });
  });
  return { fetch: fetch as unknown as typeof globalThis.fetch, calls };
}

function authError(status: number, code: string, message = code) {
  return { status, body: { status: "error", errorMessage: message, errorData: { code, data: null } } };
}

/** `setImmediate` is not faked, so waiting on it lets real async work (Response bodies) progress. */
const setImmediateReal = (globalThis as unknown as { setImmediate(cb: () => void): void }).setImmediate;

/** Lets promise chains that include real async work (Response bodies) finish. */
async function settle(): Promise<void> {
  for (let i = 0; i < 10; i++) await new Promise<void>((r) => setImmediateReal(r));
}

let server: FakeServer;
let client: RxFerrixClient;
let storage: MemoryAuthStorage;

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"] });
  server = new FakeServer();
  client = new RxFerrixClient(URL_BASE, { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
  storage = new MemoryAuthStorage();
});

afterEach(() => {
  client.close();
  vi.useRealTimers();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

async function openAndDrain() {
  server.open();
  await settle();
  return server.drain();
}

describe("RxFerrixAuth", () => {
  it("restores a stored session and authenticates the socket before subscribing", async () => {
    // One stored value: built twice, the token's `exp` (in seconds) would differ across a second boundary.
    const session = stored("a", Date.now() + 600_000);
    storage.setItem(KEY, session);
    const { fetch, calls } = mockFetch({});
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    expect(auth.state()).toMatchObject({ isLoading: true, isAuthenticated: false });
    client.watchQuery(systemApi.auth.me).onUpdate(() => {});
    const sent = await openAndDrain();
    expect(sent.map((m) => m.type)).toEqual(["Connect", "Authenticate", "ModifyQuerySet"]);
    expect(sent[1]).toMatchObject({ token: JSON.parse(session).accessToken });
    expect(sent[2]).toMatchObject({ modifications: [{ udfPath: "_system/auth:me" }] });
    expect(calls).toEqual([]);
    server.transition({ identity: 1, querySet: 1, ts: 1 });
    expect(auth.state()).toEqual({ isLoading: false, isAuthenticated: true, userId: "user1", isAdmin: false });
  });

  it("signs in, stores the tokens and sends Authenticate", async () => {
    const t = tokens("b");
    const { fetch, calls } = mockFetch({ "/api/auth/signin": () => ({ status: 200, body: t }) });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const listener = vi.fn();
    auth.subscribe(listener);
    await openAndDrain();
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: false, userId: null });

    await auth.signIn({ email: "a@b.co", password: "pw" });
    await settle();
    expect(calls).toEqual([{ path: "/api/auth/signin", body: { email: "a@b.co", password: "pw" } }]);
    expect(JSON.parse(storage.getItem(KEY)!)).toMatchObject({ accessToken: t.accessToken, refreshToken: t.refreshToken });
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: t.accessToken }]);
    expect(auth.state()).toMatchObject({ isLoading: true, userId: "user1" });
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: true });
    expect(listener).toHaveBeenCalled();
  });

  it("calls fetch as a plain function (browsers reject a fetch called as a method of another object)", async () => {
    const t = tokens("c");
    const seen: unknown[] = [];
    const fetch = function (this: unknown) {
      seen.push(this);
      return Promise.resolve(new Response(JSON.stringify(t), { status: 200 }));
    } as unknown as typeof globalThis.fetch;
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    await auth.signIn({ email: "a@b.co", password: "pw" });
    expect(seen).toEqual([undefined]);
  });

  it("creates the first admin with the setup token and signs in as them", async () => {
    const t = { ...tokens("admin"), userId: undefined, adminId: "admin1" };
    const { fetch, calls } = mockFetch({
      "/api/auth/admin/setup": (b) => (b.token === "good" ? { status: 200, body: t } : authError(401, "invalid_setup_token")),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    const err = await auth.setupAdmin({ token: "bad", email: "a@b.co", password: "pw" }).catch((e: unknown) => e);
    expect(err).toMatchObject({ code: "invalid_setup_token" });
    await auth.setupAdmin({ token: "good", email: "a@b.co", password: "pw" });
    await settle();
    expect(calls.at(-1)).toEqual({ path: "/api/auth/admin/setup", body: { token: "good", email: "a@b.co", password: "pw" } });
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: t.accessToken }]);
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state()).toEqual({ isLoading: false, isAuthenticated: true, userId: null, isAdmin: true });
  });

  it("rejects with the server's error code", async () => {
    const { fetch } = mockFetch({ "/api/auth/signin": () => authError(401, "invalid_credentials", "Invalid email or password") });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    const err = await auth.signIn({ email: "a@b.co", password: "nope" }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(RxFerrixError);
    expect(err).toMatchObject({ code: "invalid_credentials", message: "Invalid email or password" });
    expect(storage.getItem(KEY)).toBeNull();
    expect(auth.state().isAuthenticated).toBe(false);
  });

  it("rejects with network_error when the server can't be reached", async () => {
    const fetch = vi.fn(async () => Promise.reject(new TypeError("Failed to fetch")));
    const auth = new RxFerrixAuth(client, { storage, fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false });
    await openAndDrain();
    const signIn = () => auth.signIn({ email: "a@b.co", password: "pw" });
    for (const call of [() => auth.providers(), () => auth.needsAdminSetup(), signIn]) {
      const err = await call().catch((e: unknown) => e);
      expect(err).toBeInstanceOf(RxFerrixError);
      expect(err).toMatchObject({ code: "network_error" });
    }
  });

  it("refreshes an expired stored token first and persists the rotated tokens", async () => {
    storage.setItem(KEY, stored("old", Date.now() - 1000));
    const fresh = tokens("new");
    const { fetch, calls } = mockFetch({ "/api/auth/refresh": () => ({ status: 200, body: fresh }) });
    new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const sent = await openAndDrain();
    expect(calls).toEqual([{ path: "/api/auth/refresh", body: { refreshToken: "refresh-old" } }]);
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: fresh.accessToken });
    expect(JSON.parse(storage.getItem(KEY)!).refreshToken).toBe("refresh-new");
  });

  it("answers an AuthError with a forced refresh and re-authenticates on the next socket", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const fresh = tokens("b");
    const { fetch, calls } = mockFetch({ "/api/auth/refresh": () => ({ status: 200, body: fresh }) });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    server.push({ type: "AuthError", error: "access token expired" });
    await settle();
    expect(calls.map((c) => c.path)).toEqual(["/api/auth/refresh"]);
    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: fresh.accessToken });
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state().isAuthenticated).toBe(true);
  });

  it("refreshes an expired access token before sending it, and keeps the session while that fails", async () => {
    // Stored as good for a while, but the access token itself has expired (a laptop waking up after the night).
    const expired = jwt("old", Math.floor(Date.now() / 1000) - 60);
    storage.setItem(KEY, JSON.stringify({ accessToken: expired, refreshToken: "refresh-old", expiresAt: Date.now() + 600_000, userId: "user1" }));
    const fresh = tokens("new");
    let refreshes = 0;
    const { fetch } = mockFetch({
      "/api/auth/refresh": () => (++refreshes === 1 ? authError(429, "rate_limited") : { status: 200, body: fresh }),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    client.watchQuery(systemApi.auth.me).onUpdate(() => {});
    const sent = await openAndDrain();
    // The expired token isn't sent (it would be refused, and that would sign the user out), nor are queries.
    expect(sent.map((m) => m.type)).toEqual(["Connect"]);
    expect(auth.state()).toMatchObject({ isLoading: true });
    expect(JSON.parse(storage.getItem(KEY)!).refreshToken).toBe("refresh-old");
    vi.advanceTimersByTime(2_500); // the retry's backoff
    await settle();
    expect(refreshes).toBe(2);
    const later = server.drain();
    expect(later.map((m) => m.type)).toEqual(["Authenticate", "ModifyQuerySet"]);
    expect(later[0]).toMatchObject({ token: fresh.accessToken });
  });

  it("doesn't store what a refresh returns after the user signed out meanwhile", async () => {
    storage.setItem(KEY, stored("old", Date.now() - 1000));
    let answer!: (r: Response) => void;
    const fetch = vi.fn(async (input: string | URL | Request) => {
      const path = new URL(String(input)).pathname;
      if (path === "/api/auth/refresh") return new Promise<Response>((r) => (answer = r));
      return new Response("{}", { status: 200, headers: { "Content-Type": "application/json" } });
    }) as unknown as typeof globalThis.fetch;
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await settle();
    await auth.signOut();
    answer(new Response(JSON.stringify(tokens("new")), { status: 200, headers: { "Content-Type": "application/json" } }));
    await settle();
    expect(storage.getItem(KEY)).toBeNull();
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: false });
  });

  it("stops listening to other tabs when the client closes", () => {
    const removed = vi.fn();
    vi.stubGlobal("addEventListener", vi.fn());
    vi.stubGlobal("removeEventListener", removed);
    const { fetch } = mockFetch({});
    new RxFerrixAuth(client, { storage, fetch });
    client.close();
    expect(removed).toHaveBeenCalledWith("storage", expect.any(Function));
  });

  it("signs out locally when the refresh token is rejected", async () => {
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    const { fetch } = mockFetch({ "/api/auth/refresh": () => authError(401, "refresh_token_reused") });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const sent = await openAndDrain();
    expect(sent.map((m) => m.type)).toEqual(["Connect"]);
    expect(storage.getItem(KEY)).toBeNull();
    expect(auth.state()).toEqual({ isLoading: false, isAuthenticated: false, userId: null, isAdmin: false });
  });

  it("drops to signed out when the server revokes the session of a live socket", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const { fetch, calls } = mockFetch({ "/api/auth/refresh": () => authError(401, "invalid_refresh_token") });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state().isAuthenticated).toBe(true);
    // Signed out elsewhere, or revoked from the dashboard: the server ends the socket right away.
    server.push({ type: "AuthError", error: "session has ended" });
    await settle();
    expect(calls.map((c) => c.path)).toEqual(["/api/auth/refresh"]);
    expect(auth.state()).toEqual({ isLoading: false, isAuthenticated: false, userId: null, isAdmin: false });
    expect(storage.getItem(KEY)).toBeNull();
    vi.advanceTimersByTime(20_000);
    const sent = await openAndDrain();
    expect(sent.map((m) => m.type)).toEqual(["Connect"]);
  });

  it("adopts tokens another tab rotated when its own refresh is stale", async () => {
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    const other = stored("other-tab", Date.now() + 600_000);
    const { fetch } = mockFetch({
      "/api/auth/refresh": () => {
        storage.setItem(KEY, other); // the other tab won the race
        return authError(401, "stale_refresh_token");
      },
    });
    new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const sent = await openAndDrain();
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: JSON.parse(other).accessToken });
  });

  it("refreshes with the newer tokens of another tab when theirs are used up too, instead of wiping them", async () => {
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    const other = stored("other-tab", Date.now() - 500); // rotated by another tab; its access token is spent as well
    const fresh = tokens("fresh");
    const { fetch, calls } = mockFetch({
      "/api/auth/refresh": (body) => {
        if (body.refreshToken === "refresh-a") {
          storage.setItem(KEY, other);
          return authError(401, "stale_refresh_token");
        }
        return { status: 200, body: fresh };
      },
    });
    new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const sent = await openAndDrain();
    expect(calls.map((c) => c.body?.refreshToken)).toEqual(["refresh-a", "refresh-other-tab"]);
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: fresh.accessToken });
    expect(JSON.parse(storage.getItem(KEY)!).refreshToken).toBe("refresh-fresh");
  });

  it("asks again next to a refresh that is slow, and uses the answer that comes first", async () => {
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    const fresh = tokens("fresh");
    const answers: ((r: Response) => void)[] = [];
    const fetch = vi.fn(() => new Promise<Response>((resolve) => answers.push(resolve))) as unknown as typeof globalThis.fetch;
    new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await settle();
    expect(answers.length).toBe(1);
    // Unanswered after 3 seconds: asked again, the first request still out (it is slow, not lost).
    vi.advanceTimersByTime(3_000);
    await settle();
    expect(answers.length).toBe(2);
    // The slow first one answers after all: used, nothing was given up.
    answers[0]!(new Response(JSON.stringify(fresh), { status: 200, headers: { "Content-Type": "application/json" } }));
    const sent = await openAndDrain();
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: fresh.accessToken });
    vi.advanceTimersByTime(20_000);
    await settle();
    expect(answers.length).toBe(2);
    expect(JSON.parse(storage.getItem(KEY)!).refreshToken).toBe("refresh-fresh");
  });

  it("does not refresh with an older pair left in storage", async () => {
    const now = Date.now();
    storage.setItem(KEY, stored("a", now - 1000));
    const { fetch, calls } = mockFetch({
      "/api/auth/refresh": () => {
        storage.setItem(KEY, stored("older", now - 60_000)); // not newer than ours: a rotated token
        return authError(401, "stale_refresh_token");
      },
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    expect(calls.map((c) => c.body?.refreshToken)).toEqual(["refresh-a"]);
    expect(storage.getItem(KEY)).toBeNull();
    expect(auth.state().isAuthenticated).toBe(false);
  });

  it("asks for the refresh once more when no answer comes, with the same token", async () => {
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    const fresh = tokens("fresh");
    const asked: unknown[] = [];
    // The first answer is lost on the way (the server did rotate); the server answers the same request the same way.
    const fetch = vi.fn(async (_input: string | URL | Request, init?: RequestInit) => {
      asked.push(JSON.parse(String(init?.body)).refreshToken);
      if (asked.length === 1) throw new TypeError("network changed");
      return new Response(JSON.stringify(fresh), { status: 200, headers: { "Content-Type": "application/json" } });
    }) as unknown as typeof globalThis.fetch;
    new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const sent = await openAndDrain();
    expect(asked).toEqual(["refresh-a", "refresh-a"]);
    expect(sent[1]).toEqual({ type: "Authenticate", baseVersion: 0, token: fresh.accessToken });
    expect(JSON.parse(storage.getItem(KEY)!).refreshToken).toBe("refresh-fresh");
  });

  it("signs out: forgets the tokens, clears the socket identity and ends the session", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const { fetch, calls } = mockFetch({ "/api/auth/signout": () => ({ status: 200, body: {} }) });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });
    await auth.signOut();
    expect(storage.getItem(KEY)).toBeNull();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 1, token: null }]);
    expect(calls).toEqual([{ path: "/api/auth/signout", body: { refreshToken: "refresh-a" } }]);
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: false });
  });

  it("calls the email endpoints", async () => {
    const t = tokens("c");
    const ok = () => ({ status: 200, body: {} });
    const { fetch, calls } = mockFetch({
      "/api/auth/signup": () => ({ status: 200, body: { verificationRequired: true } }),
      "/api/auth/reset/request": ok,
      "/api/auth/reset/confirm": () => ({ status: 200, body: t }),
      "/api/auth/magic/request": ok,
      "/api/auth/magic/verify": () => ({ status: 200, body: t }),
      "/api/auth/verify-email/confirm": ok,
      "/api/auth/password/change": ok,
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    expect(await auth.signUp({ email: "a@b.co", password: "long enough" })).toEqual({ verificationRequired: true });
    expect(storage.getItem(KEY)).toBeNull();
    await auth.requestPasswordReset({ email: "a@b.co", redirectTo: "http://app.test/reset" });
    await auth.resetPassword({ email: "a@b.co", code: "123456" }, "new password");
    await auth.requestMagicLink({ email: "a@b.co" });
    await auth.verifyCode({ email: "a@b.co", code: "654321" });
    await auth.verifyEmail({ token: "vt" });
    await auth.changePassword("new password", "newer password");
    const changeInit = (fetch as unknown as { mock: { calls: [unknown, RequestInit][] } }).mock.calls.at(-1)![1];
    expect((changeInit.headers as Record<string, string>).Authorization).toBe(`Bearer ${t.accessToken}`);
    expect(calls.map((c) => [c.path, c.body])).toEqual([
      ["/api/auth/signup", { email: "a@b.co", password: "long enough" }],
      ["/api/auth/reset/request", { email: "a@b.co", redirectTo: "http://app.test/reset" }],
      ["/api/auth/reset/confirm", { email: "a@b.co", code: "123456", password: "new password" }],
      ["/api/auth/magic/request", { email: "a@b.co" }],
      ["/api/auth/magic/verify", { email: "a@b.co", code: "654321" }],
      ["/api/auth/verify-email/confirm", { token: "vt" }],
      ["/api/auth/password/change", { currentPassword: "new password", newPassword: "newer password" }],
    ]);
    expect(JSON.parse(storage.getItem(KEY)!).accessToken).toBe(t.accessToken);
  });

  it("stops at the second factor and signs in with verifyMfa", async () => {
    const t = tokens("m");
    const { fetch, calls } = mockFetch({
      "/api/auth/signin": () => ({ status: 200, body: { mfaRequired: true, mfaToken: "mfa-1", methods: ["totp"] } }),
      "/api/auth/mfa/verify": (b) => (b.code === "123456" ? { status: 200, body: t } : authError(400, "invalid_mfa_code")),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();

    const r = await auth.signIn({ email: "a@b.co", password: "pw" });
    expect(r).toEqual({ mfaRequired: true, mfaToken: "mfa-1", methods: ["totp"] });
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: false });
    expect(storage.getItem(KEY)).toBeNull();
    expect(server.drain()).toEqual([]);

    const wrong = await auth.verifyMfa("mfa-1", "000000").catch((e: unknown) => e);
    expect(wrong).toMatchObject({ code: "invalid_mfa_code" });
    await auth.verifyMfa("mfa-1", "123456");
    await settle();
    expect(calls.at(-1)).toEqual({ path: "/api/auth/mfa/verify", body: { mfaToken: "mfa-1", code: "123456" } });
    expect(JSON.parse(storage.getItem(KEY)!)).toMatchObject({ accessToken: t.accessToken });
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: t.accessToken }]);
  });

  it("manages the signed-in account's second factor with the bearer token", async () => {
    const t = tokens("f");
    storage.setItem(KEY, JSON.stringify({ ...t, expiresAt: Date.now() + 600_000, adminId: null }));
    const seenAuth: (string | null)[] = [];
    const fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const path = new URL(String(input)).pathname;
      seenAuth.push(new Headers(init?.headers).get("Authorization"));
      const body = init?.body ? (JSON.parse(String(init.body)) as Record<string, unknown>) : {};
      const answer = (v: unknown) => new Response(JSON.stringify(v), { status: 200, headers: { "Content-Type": "application/json" } });
      if (path === "/api/auth/mfa") return answer({ enabled: false, pending: false, recoveryCodesLeft: 0, methods: [] });
      if (path === "/api/auth/mfa/totp/setup") {
        expect(body).toEqual({ password: "pw" });
        return answer({ secret: "ABC", uri: "otpauth://totp/x", qrSvg: "<svg/>" });
      }
      if (path === "/api/auth/mfa/totp/confirm") return answer({ recoveryCodes: ["aaaaa-bbbbb"] });
      if (path === "/api/auth/mfa/recovery-codes") return answer({ recoveryCodes: ["ccccc-ddddd"] });
      if (path === "/api/auth/mfa/disable") {
        expect(body).toEqual({ code: "654321" });
        return answer({});
      }
      return new Response("{}", { status: 404 });
    }) as unknown as typeof globalThis.fetch;
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();

    expect(await auth.getMfaStatus()).toEqual({ enabled: false, pending: false, recoveryCodesLeft: 0, methods: [] });
    expect(await auth.setupTotp({ password: "pw" })).toEqual({ secret: "ABC", uri: "otpauth://totp/x", qrSvg: "<svg/>" });
    expect(await auth.confirmTotp("123456")).toEqual({ recoveryCodes: ["aaaaa-bbbbb"] });
    expect(await auth.regenerateRecoveryCodes("aaaaa-bbbbb")).toEqual({ recoveryCodes: ["ccccc-ddddd"] });
    await auth.disableMfa("654321");
    expect(seenAuth).toEqual(Array(5).fill(`Bearer ${t.accessToken}`));

    await auth.signOut();
    const err = await auth.getMfaStatus().catch((e: unknown) => e);
    expect(err).toMatchObject({ code: "unauthenticated" });
  });

  it("handles OAuth and email-link redirects and cleans the URL", async () => {
    const t = tokens("o");
    const { fetch, calls } = mockFetch({ "/api/auth/magic/verify": () => ({ status: 200, body: t }) });
    const replaceState = vi.fn();
    const location = { href: "", assign: vi.fn() };
    vi.stubGlobal("location", location);
    vi.stubGlobal("history", { state: null, replaceState });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();

    // The OAuth start carries this browser's client_state; the redirect back returns it with the tokens.
    const state = new URL(auth.oauthUrl("github", { redirectTo: "http://app.test/cb?x=1" })).searchParams.get("client_state")!;
    expect(state).toMatch(/^[A-Za-z0-9_-]{43}$/);
    location.href = `http://app.test/cb?x=1#tab=2&rxferrix_access_token=${t.accessToken}&rxferrix_refresh_token=r1&rxferrix_expires_in=900&rxferrix_user_id=u9&rxferrix_state=${state}`;
    expect(await auth.handleRedirectCallback()).toEqual({ type: "signedIn" });
    expect(replaceState).toHaveBeenLastCalledWith(null, "", "http://app.test/cb?x=1#tab=2");
    expect(JSON.parse(storage.getItem(KEY)!)).toMatchObject({ accessToken: t.accessToken, refreshToken: "r1", userId: "u9" });
    await settle();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: t.accessToken }]);

    location.href = "http://app.test/cb#rxferrix_error=access_denied&rxferrix_error_description=No%20thanks";
    const failed = await auth.handleRedirectCallback();
    expect(failed).toMatchObject({ type: "error", error: { code: "access_denied", message: "No thanks" } });
    expect(replaceState).toHaveBeenLastCalledWith(null, "", "http://app.test/cb");

    location.href = "http://app.test/reset#rxferrix_reset_token=rt";
    expect(await auth.handleRedirectCallback()).toEqual({ type: "passwordReset", token: "rt" });

    // Signed in already: a magic link isn't redeemed over the session, the app is asked to confirm.
    location.href = "http://app.test/#rxferrix_magic_token=mt";
    expect(await auth.handleRedirectCallback()).toEqual({ type: "confirmMagicLink", token: "mt" });
    expect(calls).toEqual([]);
    await auth.verifyMagicLink("mt");
    expect(calls).toEqual([{ path: "/api/auth/magic/verify", body: { token: "mt" } }]);
    // Signed out, it signs in.
    await auth.signOut();
    calls.length = 0;
    location.href = "http://app.test/#rxferrix_magic_token=mt2";
    expect(await auth.handleRedirectCallback()).toEqual({ type: "signedIn" });
    expect(calls).toEqual([{ path: "/api/auth/magic/verify", body: { token: "mt2" } }]);

    // An account with two-factor authentication: OAuth returns the second-factor token in the fragment.
    const mfaState = new URL(auth.oauthUrl("github")).searchParams.get("client_state");
    location.href = `http://app.test/cb#rxferrix_mfa_token=mfa-9&rxferrix_state=${mfaState}`;
    expect(await auth.handleRedirectCallback()).toEqual({ type: "mfaRequired", mfaToken: "mfa-9" });
    expect(replaceState).toHaveBeenLastCalledWith(null, "", "http://app.test/cb");

    location.href = "http://app.test/#nothing=here";
    expect(await auth.handleRedirectCallback()).toBeNull();

    const url = new URL(auth.oauthUrl("github", { redirectTo: "http://app.test/cb?a=b" }));
    expect(`${url.origin}${url.pathname}`).toBe(`${URL_BASE}/api/auth/oauth/github`);
    expect(url.searchParams.get("redirect_to")).toBe("http://app.test/cb?a=b");
    // One client_state until a redirect uses it up: buttons for several providers agree.
    expect(url.searchParams.get("client_state")).toBe(new URL(auth.oauthUrl("google")).searchParams.get("client_state"));
    location.href = "http://app.test/page#frag";
    auth.signInWithOAuth("google");
    const assigned = new URL((location.assign.mock.calls.at(-1) as [string])[0]);
    expect(assigned.pathname).toBe("/api/auth/oauth/google");
    expect(assigned.searchParams.get("redirect_to")).toBe("http://app.test/page");
  });

  it("refuses tokens in a URL that this browser's sign-in didn't ask for (login CSRF)", async () => {
    const t = tokens("x");
    const { fetch } = mockFetch({});
    vi.stubGlobal("location", { href: "", assign: vi.fn() });
    vi.stubGlobal("history", { state: null, replaceState: vi.fn() });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    const loc = globalThis.location as unknown as { href: string };
    const attacker = `rxferrix_access_token=${t.accessToken}&rxferrix_refresh_token=r-attacker&rxferrix_expires_in=900`;

    // No sign-in started here, or another one's state: nothing is stored.
    for (const extra of ["", "&rxferrix_state=made-up-by-the-attacker"]) {
      loc.href = `http://app.test/cb#${attacker}${extra}`;
      expect(await auth.handleRedirectCallback()).toMatchObject({ type: "error", error: { code: "state_mismatch" } });
      expect(storage.getItem(KEY)).toBeNull();
    }
    const state = new URL(auth.oauthUrl("github")).searchParams.get("client_state")!;
    loc.href = `http://app.test/cb#rxferrix_mfa_token=theirs`;
    expect(await auth.handleRedirectCallback()).toMatchObject({ type: "error", error: { code: "state_mismatch" } });
    // A wrong one doesn't use up the browser's own: its real sign-in still lands.
    loc.href = `http://app.test/cb#${attacker}&rxferrix_state=${state.slice(1)}x`;
    expect(await auth.handleRedirectCallback()).toMatchObject({ type: "error" });
    loc.href = `http://app.test/cb#${attacker}&rxferrix_state=${state}`;
    expect(await auth.handleRedirectCallback()).toEqual({ type: "signedIn" });
    // Used once: the same URL again is refused.
    await auth.signOut();
    loc.href = `http://app.test/cb#${attacker}&rxferrix_state=${state}`;
    expect(await auth.handleRedirectCallback()).toMatchObject({ type: "error", error: { code: "state_mismatch" } });

    // An administrator's impersonation link: marked by the server (an `imp.` refresh token and the `imp` claim).
    const b64 = (o: unknown) => btoa(JSON.stringify(o)).replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
    const impAccess = `${b64({ alg: "HS256", typ: "JWT" })}.${b64({ sub: "u", imp: true, exp: 9999999999 })}.sig`;
    loc.href = `http://app.test/#rxferrix_access_token=${impAccess}&rxferrix_refresh_token=imp.abc&rxferrix_expires_in=900`;
    expect(await auth.handleRedirectCallback()).toEqual({ type: "signedIn" });
    await auth.signOut();
    // Half the marks is no mark: the attacker's own access token with a made-up `imp.` refresh token, or a claim
    // on an ordinary refresh token.
    for (const [access, refresh] of [[t.accessToken, "imp.abc"], [impAccess, "r-attacker"]]) {
      loc.href = `http://app.test/#rxferrix_access_token=${access}&rxferrix_refresh_token=${refresh}&rxferrix_expires_in=900`;
      expect(await auth.handleRedirectCallback()).toMatchObject({ type: "error", error: { code: "state_mismatch" } });
    }
    expect(storage.getItem(KEY)).toBeNull();
  });

  it("asks for the password when a verification link is opened without the account's session", async () => {
    const t = tokens("v");
    const { fetch, calls } = mockFetch({
      "/api/auth/signin": () => ({ status: 200, body: t }),
      "/api/auth/verify-email/confirm": (body) =>
        body.password === "pw" ? { status: 200, body: {} } : authError(400, "password_required"),
    });
    vi.stubGlobal("location", { href: "", assign: vi.fn() });
    vi.stubGlobal("history", { state: null, replaceState: vi.fn() });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    const loc = globalThis.location as unknown as { href: string };
    loc.href = "http://app.test/#rxferrix_verify_token=vt";
    expect(await auth.handleRedirectCallback()).toEqual({ type: "emailVerificationPasswordRequired", token: "vt" });
    await auth.verifyEmail({ token: "vt" }, { password: "pw" });
    expect(calls.at(-1)!.body).toEqual({ token: "vt", password: "pw" });
    // Signed in, the session goes along (the server checks that it is the account's).
    await auth.signIn({ email: "a@b.co", password: "pw" });
    await auth.verifyEmail({ token: "vt2" }, { password: "pw" });
    const init = (fetch as unknown as { mock: { calls: [unknown, RequestInit][] } }).mock.calls.at(-1)![1];
    expect((init.headers as Record<string, string>).Authorization).toBe(`Bearer ${t.accessToken}`);
  });

  it("keeps the device token of a sign-in, also after signing out, and sends it with the next one", async () => {
    const t = { ...tokens("d"), deviceToken: "device-1" };
    const { fetch, calls } = mockFetch({
      "/api/auth/signin": () => ({ status: 200, body: t }),
      "/api/auth/admin/signin": () => ({ status: 200, body: { ...t, deviceToken: "device-2" } }),
      "/api/auth/signout": () => ({ status: 200, body: {} }),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    await auth.signIn({ email: "a@b.co", password: "pw" });
    expect(calls[0]!.body).toEqual({ email: "a@b.co", password: "pw" });
    await auth.signOut();
    await auth.signIn({ email: "a@b.co", password: "pw" });
    expect(calls.at(-1)!.body).toEqual({ email: "a@b.co", password: "pw", deviceToken: "device-1" });
    await auth.signInAsAdmin({ email: "a@b.co", password: "pw" });
    expect(calls.at(-1)!.body).toEqual({ email: "a@b.co", password: "pw", deviceToken: "device-1" });
    expect(storage.getItem(`${KEY}:device`)).toBe("device-2");
  });

  it("follows sign-in and sign-out in other tabs", async () => {
    let handler: ((e: { key: string | null; newValue: string | null }) => void) | undefined;
    vi.stubGlobal("addEventListener", (type: string, l: typeof handler) => {
      if (type === "storage") handler = l;
    });
    vi.stubGlobal("removeEventListener", () => {});
    const { fetch } = mockFetch({});
    const auth = new RxFerrixAuth(client, { storage, fetch });
    await openAndDrain();
    expect(handler).toBeDefined();

    const other = stored("tab2", Date.now() + 600_000);
    handler!({ key: KEY, newValue: other });
    storage.setItem(KEY, other);
    await settle();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 0, token: JSON.parse(other).accessToken }]);
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state().isAuthenticated).toBe(true);

    handler!({ key: KEY, newValue: null });
    await settle();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 1, token: null }]);
    expect(auth.state().isAuthenticated).toBe(false);
    handler!({ key: "unrelated", newValue: "x" });
    auth.dispose();
  });

  it("leaves isLoading after signing in as an admin while already signed in", async () => {
    const session = stored("a", Date.now() + 600_000);
    storage.setItem(KEY, session);
    const admin = { ...tokens("admin"), userId: undefined, adminId: "admin1" };
    const { fetch } = mockFetch({ "/api/auth/admin/signin": () => ({ status: 200, body: admin }) });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    server.transition({ identity: 1, ts: 1 });
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: true, isAdmin: false });

    await auth.signInAsAdmin({ email: "a@b.co", password: "pw" });
    await settle();
    expect(server.drain()).toEqual([{ type: "Authenticate", baseVersion: 1, token: admin.accessToken }]);
    expect(auth.state()).toMatchObject({ isLoading: true, isAdmin: true });
    server.transition({ identity: 2, ts: 1 });
    expect(auth.state()).toEqual({ isLoading: false, isAuthenticated: true, userId: null, isAdmin: true });
  });

  it("has the user loaded before the confirmation only for a session that began signed out", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const { fetch } = mockFetch({
      "/api/auth/signin": () => ({ status: 200, body: { ...tokens("b"), userId: "user2" } }),
      "/api/auth/signout": () => ({ status: 200, body: {} }),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    const seen: boolean[] = [];
    auth._subscribeLoadsUser(() => {
      if (seen[seen.length - 1] !== auth._loadsUser) seen.push(auth._loadsUser);
    });
    const changes = vi.fn();
    auth.subscribe(changes);
    expect(auth._loadsUser).toBe(false); // no token yet
    await openAndDrain();
    expect(auth.state().isLoading).toBe(true);
    expect(auth._loadsUser).toBe(true);
    expect(changes).toHaveBeenCalledTimes(1); // the state's own listeners hear of the state only
    server.transition({ identity: 1, ts: 1 });

    // As someone else: not until the server has confirmed it, or the previous user could be shown.
    await auth.signIn({ email: "b@b.co", password: "pw" });
    await settle();
    expect(auth.state()).toMatchObject({ isLoading: true, userId: "user2" });
    expect(auth._loadsUser).toBe(false);
    server.transition({ identity: 2, ts: 1 });
    expect(auth._loadsUser).toBe(true);

    await auth.signOut();
    expect(auth._loadsUser).toBe(false);
    await auth.signIn({ email: "b@b.co", password: "pw" });
    await settle();
    expect(auth.state().isLoading).toBe(true);
    expect(auth._loadsUser).toBe(true);
    expect(seen).toEqual([false, true, false, true, false, true]);
  });

  it("doesn't have the user loaded while the session waits for a token", async () => {
    // Queries run anonymously meanwhile: the user would be null.
    storage.setItem(KEY, stored("a", Date.now() - 1000));
    let refreshes = 0;
    const { fetch } = mockFetch({
      "/api/auth/refresh": () => (++refreshes === 1 ? authError(429, "rate_limited") : { status: 200, body: tokens("b") }),
    });
    const auth = new RxFerrixAuth(client, { storage, fetch, syncTabs: false });
    await openAndDrain();
    expect(refreshes).toBe(1);
    expect(auth.state().isLoading).toBe(true);
    expect(auth._loadsUser).toBe(false);
    vi.advanceTimersByTime(2_500); // the retry's backoff
    await settle();
    expect(server.drain().map((m) => m.type)).toEqual(["Authenticate"]);
    expect(auth._loadsUser).toBe(true);
  });

  it("warns when auth with a stored session is attached after queries went out anonymously", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    client.watchQuery(systemApi.auth.me).onUpdate(() => {});
    await openAndDrain();
    const { fetch } = mockFetch({});
    getAuth(client, { storage, fetch, syncTabs: false });
    await settle();
    expect(warn).toHaveBeenCalledWith(expect.stringMatching(/attached after queries were sent/));
  });

  it("doesn't warn when auth is attached first", async () => {
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
    const { fetch } = mockFetch({});
    getAuth(client, { storage, fetch, syncTabs: false });
    client.watchQuery(systemApi.auth.me).onUpdate(() => {});
    await openAndDrain();
    expect(warn).not.toHaveBeenCalled();
  });

  it("connects a lazy client for a stored session, so isLoading ends even with no query", async () => {
    // An app that renders its queries only once signed in must not wait forever for a socket nothing opens.
    const lazy = new FakeServer({ connect: "lazy" });
    const c = new RxFerrixClient(URL_BASE, { webSocketConstructor: lazy.WebSocket, unsavedChangesWarning: false });
    storage.setItem(KEY, stored("a", Date.now() + 600_000));
    const { fetch } = mockFetch({});
    const auth = new RxFerrixAuth(c, { storage, fetch, syncTabs: false });
    await settle();
    expect(lazy.sockets).toHaveLength(1);
    lazy.open();
    await settle();
    lazy.transition({ identity: 1, ts: 1 });
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: true });
    c.close();
  });

  it("opens no socket for a lazy client without a stored session", async () => {
    const lazy = new FakeServer({ connect: "lazy" });
    const c = new RxFerrixClient(URL_BASE, { webSocketConstructor: lazy.WebSocket, unsavedChangesWarning: false });
    const { fetch } = mockFetch({});
    const auth = new RxFerrixAuth(c, { storage, fetch, syncTabs: false });
    await settle();
    expect(auth.state()).toMatchObject({ isLoading: false, isAuthenticated: false });
    expect(lazy.sockets).toHaveLength(0);
    c.close();
  });

  it("getAuth returns one instance per client, and systemApi points at the built-in functions", () => {
    const { fetch } = mockFetch({});
    const a = getAuth(client, { storage, fetch, syncTabs: false });
    expect(getAuth(client)).toBe(a);
    expect(systemApi.auth.me._path).toBe("_system/auth:me");
    expect(systemApi.auth.updateProfile._path).toBe("_system/auth:update_profile");
  });
});
