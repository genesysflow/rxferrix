import { flushSync, mount, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RxFerrixClient, MemoryAuthStorage, getAuth } from "@rxferrix/client";
import { FakeServer, flushMicrotasks } from "@rxferrix/client/testing";
import { useAuth, type AuthProviders } from "../src/lib/index.js";
import AuthView from "./AuthView.svelte";
import Root from "./Root.svelte";
import TodoList from "./TodoList.svelte";

let server: FakeServer;
let client: RxFerrixClient;
let target: HTMLElement;
let mounted: ReturnType<typeof mount> | null = null;

const tokens = { accessToken: "a.b.c", refreshToken: "r1", expiresIn: 900, userId: "u1" };

beforeEach(() => {
  server = new FakeServer();
  client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
  const fetch = vi.fn(async () => new Response(JSON.stringify(tokens), { status: 200 }));
  getAuth(client, { storage: new MemoryAuthStorage(), fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false });
  target = document.createElement("div");
  document.body.appendChild(target);
});

afterEach(() => {
  if (mounted) unmount(mounted);
  mounted = null;
  target.remove();
  client.close();
});

async function settle() {
  for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0));
  await flushMicrotasks();
  flushSync();
}

function text() {
  return target.querySelector("p")?.textContent?.replace(/\s+/g, " ").trim();
}

describe("useAuth / useCurrentUser", () => {
  it("track sign-in, the current user and sign-out", async () => {
    mounted = mount(Root, { target, props: { client, child: AuthView } });
    server.open();
    await settle();
    server.drain();
    expect(text()).toBe("out / none");

    target.querySelectorAll("button")[0]!.click();
    await settle();
    expect(text()).toBe("loading / ?");
    // useCurrentUser subscribes to _system/auth:me right behind the token.
    expect(server.drain()).toMatchObject([
      { type: "Authenticate", baseVersion: 0, token: "a.b.c" },
      { type: "ModifyQuerySet", modifications: [{ type: "Add", udfPath: "_system/auth:me" }] },
    ]);
    server.transition({ identity: 1, ts: 1 });
    await settle();
    expect(text()).toBe("in / ?");
    expect(server.drain()).toEqual([]);
    server.transition({ querySet: 1, ts: 2 }, [
      { type: "QueryUpdated", queryId: 0, value: { _id: "u1", email: "a@b.co", name: null } },
    ]);
    flushSync();
    expect(text()).toBe("in / a@b.co");

    target.querySelectorAll("button")[1]!.click();
    await settle();
    expect(text()).toBe("out / none");
  });

  it("loads the user of a stored session in one round trip, without showing it as signed out", async () => {
    const storage = new MemoryAuthStorage();
    const session = { accessToken: "stored.token.x", refreshToken: "r0", expiresAt: Date.now() + 600_000, userId: "u1" };
    storage.setItem("rxferrix.auth:http://localhost:3213", JSON.stringify(session));
    const fresh = new RxFerrixClient("http://localhost:3213", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const fetch = vi.fn(async () => new Response("{}", { status: 500 }));
    mounted = mount(Root, {
      target,
      props: {
        client: fresh,
        child: AuthView,
        options: { auth: { storage, fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false } },
      },
    });
    expect(text()).toBe("loading / ?");
    server.open();
    await settle();
    expect(text()).toBe("loading / ?");
    expect(server.drain()).toMatchObject([
      { type: "Connect" },
      { type: "Authenticate", token: "stored.token.x" },
      { type: "ModifyQuerySet", newVersion: 1, modifications: [{ type: "Add", udfPath: "_system/auth:me" }] },
    ]);
    server.transition({ identity: 1, ts: 1 });
    flushSync();
    expect(text()).toBe("in / ?");
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: 0, value: { _id: "u1", email: "a@b.co", name: null } },
    ]);
    flushSync();
    expect(text()).toBe("in / a@b.co");
    await settle();
    expect(server.drain()).toEqual([]);
    unmount(mounted);
    mounted = null;
    fresh.close();
  });

  it("lists the server's sign-in methods", async () => {
    const providers: AuthProviders = { password: true, magicLink: false, signups: true, oauth: ["github"] };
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
    expect(await useAuth({ client: other }).providers()).toEqual(providers);
    expect(fetch.mock.calls.map((c) => String(c[0]))).toContain("http://localhost:3211/api/auth/providers");
    other.close();
  });

  it("setupRxFerrix attaches auth at startup with the `auth` option, before any query goes out", async () => {
    const storage = new MemoryAuthStorage();
    const session = { accessToken: "stored.token.x", refreshToken: "r0", expiresAt: Date.now() + 600_000, userId: "u1" };
    storage.setItem("rxferrix.auth:http://localhost:3212", JSON.stringify(session));
    const fresh = new RxFerrixClient("http://localhost:3212", {
      webSocketConstructor: server.WebSocket,
      unsavedChangesWarning: false,
    });
    const fetch = vi.fn(async () => new Response("{}", { status: 500 }));
    mounted = mount(Root, {
      target,
      props: {
        client: fresh,
        child: TodoList,
        options: { auth: { storage, fetch: fetch as unknown as typeof globalThis.fetch, syncTabs: false } },
      },
    });
    server.open();
    await settle();
    expect(server.drain().map((m) => (m.type === "Authenticate" ? `Authenticate ${m.token}` : m.type))).toEqual([
      "Connect",
      "Authenticate stored.token.x",
      "ModifyQuerySet",
    ]);
    unmount(mounted);
    mounted = null;
    fresh.close();
  });
});
