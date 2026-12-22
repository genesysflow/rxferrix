import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { RxFerrixError, RxFerrixHttpClient, makeFunctionReference, preloadQuery, type Preloaded } from "../src/index.js";

type Todo = { _id: string; text: string };
const api = {
  todos: {
    list: makeFunctionReference<"query", { done?: boolean | null }, Todo[]>("query", "todos:list"),
    add: makeFunctionReference<"mutation", { text: string }, string>("mutation", "todos:add"),
  },
  ai: { run: makeFunctionReference<"action", Record<string, never>, string>("action", "ai:run") },
};

/** A fetch mock answering every request with `answer` and recording the requests. */
function mockFetch(answer: (path: string, body: unknown) => Response | Promise<Response>) {
  const calls: { url: string; headers: Record<string, string>; body: unknown }[] = [];
  const fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const body = JSON.parse(String(init?.body)) as unknown;
    calls.push({ url: String(input), headers: init?.headers as Record<string, string>, body });
    return answer(new URL(String(input)).pathname, body);
  });
  return { fetch: fetch as unknown as typeof globalThis.fetch, calls };
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

describe("RxFerrixHttpClient", () => {
  it("posts { path, args } to /api/query, /api/mutation and /api/action and returns the value", async () => {
    const { fetch, calls } = mockFetch((path) =>
      json(200, { status: "success", value: path.endsWith("/api/query") ? [{ _id: "1", text: "a" }] : "ok", logLines: [] }),
    );
    const http = new RxFerrixHttpClient("https://example.com/base/", { fetch });
    await expect(http.query(api.todos.list, { done: false })).resolves.toEqual([{ _id: "1", text: "a" }]);
    await expect(http.mutation(api.todos.add, { text: "x" })).resolves.toBe("ok");
    await expect(http.action(api.ai.run)).resolves.toBe("ok");
    expect(calls.map((c) => [c.url, c.body])).toEqual([
      ["https://example.com/base/api/query", { path: "todos:list", args: { done: false } }],
      ["https://example.com/base/api/mutation", { path: "todos:add", args: { text: "x" } }],
      ["https://example.com/base/api/action", { path: "ai:run", args: {} }],
    ]);
    expect(calls[0]!.headers).toEqual({ "Content-Type": "application/json" });
  });

  it("sends a bearer token, fixed or fetched per request", async () => {
    const { fetch, calls } = mockFetch(() => json(200, { status: "success", value: [] }));
    const http = new RxFerrixHttpClient("http://localhost:3210", { fetch, auth: "t1", headers: { "X-App": "1" } });
    await http.query(api.todos.list);
    let n = 0;
    http.setAuth(async () => `t${++n + 1}`);
    await http.query(api.todos.list);
    http.setAuth(null);
    await http.query(api.todos.list);
    expect(calls.map((c) => c.headers.Authorization)).toEqual(["Bearer t1", "Bearer t2", undefined]);
    expect(calls[0]!.headers["X-App"]).toBe("1");
  });

  it("rejects with the server's error code and data", async () => {
    const { fetch } = mockFetch(() =>
      json(400, { status: "error", errorMessage: "Not yours", errorData: { code: "forbidden", data: { id: 1 } }, logLines: [] }),
    );
    const http = new RxFerrixHttpClient("http://localhost:3210", { fetch });
    const error = await http.mutation(api.todos.add, { text: "x" }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(RxFerrixError);
    expect(error).toMatchObject({ message: "Not yours", code: "forbidden", data: { id: 1 } });
  });

  it("maps an invalid token, a non-API answer and an unreachable server", async () => {
    const answers = [
      json(401, { status: "error", errorMessage: "Invalid token", errorData: { code: "invalid_token", data: null } }),
      new Response("<html>Bad gateway</html>", { status: 502 }),
    ];
    const { fetch } = mockFetch(() => answers.shift()!);
    const http = new RxFerrixHttpClient("http://localhost:3210", { fetch, auth: "expired" });
    await expect(http.query(api.todos.list)).rejects.toMatchObject({ code: "invalid_token" });
    await expect(http.query(api.todos.list)).rejects.toMatchObject({ code: "http_error", data: { status: 502 } });
    const offline = new RxFerrixHttpClient("http://localhost:3210", {
      fetch: (async () => {
        throw new TypeError("fetch failed");
      }) as unknown as typeof globalThis.fetch,
    });
    await expect(offline.query(api.todos.list)).rejects.toMatchObject({ code: "network_error" });
  });

  it("refuses args that aren't JSON and URLs that aren't http(s)", async () => {
    const { fetch, calls } = mockFetch(() => json(200, { status: "success", value: null }));
    const http = new RxFerrixHttpClient("http://localhost:3210", { fetch });
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    await expect(http.query(api.todos.list, cyclic as never)).rejects.toMatchObject({ code: "invalid_args" });
    expect(calls).toEqual([]);
    expect(() => new RxFerrixHttpClient("ws://localhost:3210", { fetch })).toThrow(/unsupported URL protocol/);
  });
});

describe("preloadQuery", () => {
  it("returns the result with the query's path and a JSON copy of its args", async () => {
    const { fetch } = mockFetch(() => json(200, { status: "success", value: [{ _id: "1", text: "a" }] }));
    const http = new RxFerrixHttpClient("http://localhost:3210", { fetch });
    const args = { done: false as boolean | null, skipped: undefined };
    const preloaded = await preloadQuery(http, api.todos.list, args as { done: boolean | null });
    args.done = true;
    expect(preloaded).toEqual({ path: "todos:list", args: { done: false }, value: [{ _id: "1", text: "a" }] });
    expect(JSON.parse(JSON.stringify(preloaded))).toEqual(preloaded);
    expectTypeOf(preloaded).toEqualTypeOf<Preloaded<typeof api.todos.list>>();
    expectTypeOf(preloaded.value).toEqualTypeOf<Todo[]>();
  });
});
