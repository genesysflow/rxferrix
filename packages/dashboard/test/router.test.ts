import { describe, expect, it, vi } from "vitest";
import { href, orgOf, ORG, parseRoute, rootOf } from "../src/lib/router.svelte.js";

describe("router", () => {
  it("parses dashboard paths", () => {
    expect(parseRoute("/_/", "")).toMatchObject({ page: "overview", rest: [] });
    const r = parseRoute("/_/data/todos", "?doc=abc");
    expect(r.page).toBe("data");
    expect(r.rest).toEqual(["todos"]);
    expect(r.params.get("doc")).toBe("abc");
    expect(parseRoute("/_/setup", "").page).toBe("setup");
    const files = parseRoute("/_/files", "?file=abc");
    expect(files.page).toBe("files");
    expect(files.params.get("file")).toBe("abc");
    expect(href("files", [], { file: "abc" })).toBe("/_/files?file=abc");
    const s = parseRoute("/_/scheduler", "?state=failed");
    expect(s.page).toBe("scheduler");
    expect(s.params.get("state")).toBe("failed");
    expect(parseRoute("/_/nonsense", "").page).toBe("overview");
  });

  it("builds links", () => {
    expect(href("overview")).toBe("/_/");
    expect(href("data", ["my table"], { doc: "x", other: null })).toBe("/_/data/my%20table?doc=x");
    expect(href("functions", [], { fn: "todos:add" })).toBe("/_/functions?fn=todos%3Aadd");
  });
});

describe("parseRoute with a malformed path", () => {
  it("keeps a segment that isn't valid percent-encoding as typed instead of throwing", () => {
    expect(parseRoute("/_/data/50%off", "")).toMatchObject({ page: "data", rest: ["50%off"] });
  });
});


describe("an org's dashboard", () => {
  it("has the same routes below the org's name", () => {
    expect(ORG).toBeNull();
    expect(parseRoute("/_/orgs", "?q=ac")).toMatchObject({ page: "orgs", rest: [] });
    expect([orgOf("/_/orgs"), orgOf("/_/orgs/"), orgOf("/_/data/orgs/acme")]).toEqual([null, null, null]);
    for (const root of ["/_/orgs/acme", "/_/orgs/acme/"]) {
      expect(orgOf(root)).toBe("acme");
      expect(parseRoute(root, "")).toMatchObject({ page: "overview", rest: [] });
    }
    expect(parseRoute("/_/orgs/data/data/notes", "?doc=x")).toMatchObject({ page: "data", rest: ["notes"] });
    expect(rootOf("acme")).toBe("/_/orgs/acme/");
    expect(rootOf(null)).toBe("/_/");
  });

  it("asks the org's own API, with links that stay in it", async () => {
    history.replaceState(null, "", "/_/orgs/acme/logs");
    vi.resetModules();
    const router = await import("../src/lib/router.svelte.js");
    const admin = await import("../src/lib/admin.js");
    history.replaceState(null, "", "/_/");
    expect(router.href("data", ["notes"])).toBe("/_/orgs/acme/data/notes");
    const fetched = vi.fn(async (_path: string) => new Response(JSON.stringify({ documents: {} })));
    vi.stubGlobal("fetch", fetched);
    await admin.fetchTableDocuments({ getAccessToken: async () => "token" } as never);
    vi.unstubAllGlobals();
    expect(fetched.mock.calls[0]![0]).toBe("/api/orgs/acme/api/admin/stats/table-documents");
  });
});
