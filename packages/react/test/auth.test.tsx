import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RxFerrixClient, MemoryAuthStorage, getAuth, makeFunctionReference } from "@rxferrix/client";
import { FakeServer, flushMicrotasks } from "@rxferrix/client/testing";
import { StrictMode, useEffect, useState } from "react";
import {
  RxFerrixProvider,
  useQuery,
  useAuthActions,
  useCurrentUser,
  useRxFerrixAuth,
  type AuthProviders,
  type AuthTokens,
  type CodeProof,
} from "../src/index.js";

let server: FakeServer;
let client: RxFerrixClient;

const tokens = { accessToken: "a.b.c", refreshToken: "r1", expiresIn: 900, userId: "u1" };

beforeEach(() => {
  server = new FakeServer();
  client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
  const fetch = vi.fn(async () => new Response(JSON.stringify(tokens), { status: 200 }));
  getAuth(client, { storage: new MemoryAuthStorage(), fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false });
});

afterEach(() => {
  cleanup();
  client.close();
});

async function settle() {
  await act(async () => {
    for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0));
    await flushMicrotasks();
  });
}

function Status() {
  const { isLoading, isAuthenticated } = useRxFerrixAuth();
  const user = useCurrentUser();
  const { signIn, signOut } = useAuthActions();
  return (
    <div>
      <p data-testid="status">{isLoading ? "loading" : isAuthenticated ? "in" : "out"}</p>
      <p data-testid="user">{user === undefined ? "?" : user === null ? "none" : user.email}</p>
      <button onClick={() => void signIn({ email: "a@b.co", password: "pw" })}>in</button>
      <button onClick={() => void signOut()}>out</button>
    </div>
  );
}

describe("auth hooks", () => {
  it("track sign-in, the current user and sign-out", async () => {
    render(
      <RxFerrixProvider client={client}>
        <Status />
      </RxFerrixProvider>,
    );
    server.open();
    await settle();
    server.drain();
    expect(screen.getByTestId("status").textContent).toBe("out");
    expect(screen.getByTestId("user").textContent).toBe("none");

    fireEvent.click(screen.getByText("in"));
    await settle();
    expect(screen.getByTestId("status").textContent).toBe("loading");
    // useCurrentUser subscribes to _system/auth:me right behind the token.
    expect(server.drain()).toMatchObject([
      { type: "Authenticate", baseVersion: 0, token: "a.b.c" },
      { type: "ModifyQuerySet", modifications: [{ type: "Add", udfPath: "_system/auth:me" }] },
    ]);
    expect(screen.getByTestId("user").textContent).toBe("?");
    act(() => server.transition({ identity: 1, ts: 1 }));
    await settle();
    expect(screen.getByTestId("status").textContent).toBe("in");
    expect(screen.getByTestId("user").textContent).toBe("?");
    expect(server.drain()).toEqual([]);
    act(() =>
      server.transition({ querySet: 1, ts: 2 }, [
        { type: "QueryUpdated", queryId: 0, value: { _id: "u1", email: "a@b.co", name: null } },
      ]),
    );
    expect(screen.getByTestId("user").textContent).toBe("a@b.co");

    fireEvent.click(screen.getByText("out"));
    await settle();
    expect(screen.getByTestId("status").textContent).toBe("out");
    expect(screen.getByTestId("user").textContent).toBe("none");
  });

  it("load the user of a stored session in one round trip, without showing it as signed out", async () => {
    const storage = new MemoryAuthStorage();
    const session = { accessToken: "stored.token.x", refreshToken: "r0", expiresAt: Date.now() + 600_000, userId: "u1" };
    storage.setItem("rxferrix.auth:http://localhost:3213", JSON.stringify(session));
    const fresh = new RxFerrixClient("http://localhost:3213", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const fetch = vi.fn(async () => new Response("{}", { status: 500 }));
    const shown = new Set<string>();
    function Me() {
      const user = useCurrentUser();
      shown.add(user === undefined ? "?" : user === null ? "none" : (user.email ?? ""));
      return null;
    }
    render(
      <StrictMode>
        <RxFerrixProvider client={fresh} auth={{ storage, fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false }}>
          <Me />
        </RxFerrixProvider>
      </StrictMode>,
    );
    server.open();
    await settle();
    await settle();
    expect(server.drain()).toMatchObject([
      { type: "Connect" },
      { type: "Authenticate", token: "stored.token.x" },
      { type: "ModifyQuerySet", newVersion: 1, modifications: [{ type: "Add", udfPath: "_system/auth:me" }] },
    ]);
    act(() => server.transition({ identity: 1, ts: 1 }));
    act(() =>
      server.transition({ querySet: 1, ts: 1 }, [
        { type: "QueryUpdated", queryId: 0, value: { _id: "u1", email: "a@b.co", name: null } },
      ]),
    );
    await settle();
    expect([...shown]).toEqual(["?", "a@b.co"]);
    expect(server.drain()).toEqual([]);
    fresh.close();
  });

  it("never show the previous user after signing in as another", async () => {
    let current = { ...tokens };
    const other = new RxFerrixClient("http://localhost:3214", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const fetch = vi.fn(async () => new Response(JSON.stringify(current), { status: 200 }));
    getAuth(other, { storage: new MemoryAuthStorage(), fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false });
    render(
      <RxFerrixProvider client={other}>
        <Status />
      </RxFerrixProvider>,
    );
    server.open();
    await settle();
    fireEvent.click(screen.getByRole("button", { name: "in" }));
    await settle();
    await settle();
    act(() =>
      server.transition({ identity: 1, querySet: 1, ts: 1 }, [
        { type: "QueryUpdated", queryId: 0, value: { _id: "u1", email: "a@b.co", name: null } },
      ]),
    );
    expect(screen.getByTestId("user").textContent).toBe("a@b.co");
    server.drain();

    current = { accessToken: "d.e.f", refreshToken: "r2", expiresIn: 900, userId: "u2" };
    fireEvent.click(screen.getByRole("button", { name: "in" }));
    await settle();
    await settle();
    expect(screen.getByTestId("user").textContent).toBe("?");
    // The first user's subscription ends; the next one starts from nothing once the server has confirmed who it is.
    const switched = server.drain();
    expect(switched.find((m) => m.type === "Authenticate")).toMatchObject({ baseVersion: 1, token: "d.e.f" });
    expect(switched.find((m) => m.type === "ModifyQuerySet")).toMatchObject({ modifications: [{ type: "Remove", queryId: 0 }] });
    act(() => server.transition({ identity: 2, querySet: 2, ts: 2 }));
    await settle();
    await settle();
    expect(screen.getByTestId("status").textContent).toBe("in");
    expect(screen.getByTestId("user").textContent).toBe("?");
    expect(server.drain()).toMatchObject([{ type: "ModifyQuerySet", modifications: [{ type: "Add", queryId: 1 }] }]);
    act(() =>
      server.transition({ querySet: 3, ts: 2 }, [
        { type: "QueryUpdated", queryId: 1, value: { _id: "u2", email: "b@b.co", name: null } },
      ]),
    );
    expect(screen.getByTestId("user").textContent).toBe("b@b.co");
    other.close();
  });

  it("list the server's sign-in methods", async () => {
    const providers: AuthProviders = { password: true, magicLink: true, signups: false, oauth: ["github"] };
    const other = new RxFerrixClient("http://localhost:3211", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const fetch = vi.fn(async (url: string) =>
      url.endsWith("/api/auth/providers")
        ? new Response(JSON.stringify(providers), { status: 200 })
        : new Response("not found", { status: 404 }),
    );
    getAuth(other, { storage: new MemoryAuthStorage(), fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false });
    function Methods() {
      const { providers: list } = useAuthActions();
      const [methods, setMethods] = useState<AuthProviders | null>(null);
      useEffect(() => {
        void list().then(setMethods);
      }, [list]);
      return <p data-testid="methods">{methods ? methods.oauth.join(",") + (methods.magicLink ? " +link" : "") : "…"}</p>;
    }
    render(
      <RxFerrixProvider client={other}>
        <Methods />
      </RxFerrixProvider>,
    );
    await settle();
    expect(screen.getByTestId("methods").textContent).toBe("github +link");
    expect(fetch.mock.calls.map((c) => String(c[0]))).toContain("http://localhost:3211/api/auth/providers");
    other.close();
    // The auth types are re-exported from @rxferrix/react.
    const proof: CodeProof = { email: "a@b.co", code: "123456" };
    const t: AuthTokens = tokens;
    void proof;
    void t;
  });

  it("attach auth at startup with the provider's `auth` prop, before any query goes out", async () => {
    const storage = new MemoryAuthStorage();
    const session = { accessToken: "stored.token.x", refreshToken: "r0", expiresAt: Date.now() + 600_000, userId: "u1" };
    storage.setItem("rxferrix.auth:http://localhost:3212", JSON.stringify(session));
    const fresh = new RxFerrixClient("http://localhost:3212", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const count = makeFunctionReference<"query", Record<string, never>, number>("query", "todos:count");
    // No auth hook anywhere in the tree: without the prop, this query would go out anonymously.
    function Count() {
      return <p>{useQuery(count) ?? "…"}</p>;
    }
    const fetch = vi.fn(async () => new Response("{}", { status: 500 }));
    render(
      <RxFerrixProvider client={fresh} auth={{ storage, fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false }}>
        <Count />
      </RxFerrixProvider>,
    );
    server.open();
    await settle();
    expect(server.drain().map((m) => (m.type === "Authenticate" ? `Authenticate ${m.token}` : m.type))).toEqual([
      "Connect",
      "Authenticate stored.token.x",
      "ModifyQuerySet",
    ]);
    expect(getAuth(fresh).state()).toMatchObject({ isLoading: true, userId: "u1" });
    fresh.close();
  });
});
