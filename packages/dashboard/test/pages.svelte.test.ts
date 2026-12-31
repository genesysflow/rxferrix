import { RxFerrixClient, RxFerrixError } from "@rxferrix/client";
import { FakeServer, flushMicrotasks } from "@rxferrix/client/testing";
import { flushSync, mount, unmount } from "svelte";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { MASK, type KeyIds, type KeyStanding, type SettingsView } from "../src/lib/api.js";
import { background } from "../src/lib/background.svelte.js";
import type { ChartPoint } from "../src/lib/chart.js";
import type { Command } from "../src/lib/commands.js";
import { DASHBOARD_CONTEXT, type DashboardContext } from "../src/lib/context.js";
import CommandPalette from "../src/components/CommandPalette.svelte";
import LineChart from "../src/components/LineChart.svelte";
import TimeChart from "../src/components/TimeChart.svelte";
import Account from "../src/pages/Account.svelte";
import Analytics from "../src/pages/Analytics.svelte";
import Audit from "../src/pages/Audit.svelte";
import Backups from "../src/pages/Backups.svelte";
import Functions from "../src/pages/Functions.svelte";
import Login from "../src/pages/Login.svelte";
import Logs from "../src/pages/Logs.svelte";
import Migrations from "../src/pages/Migrations.svelte";
import Orgs from "../src/pages/Orgs.svelte";
import Servers from "../src/pages/Servers.svelte";
import Overview from "../src/pages/Overview.svelte";
import Settings from "../src/pages/Settings.svelte";
import ServerKey from "../src/components/settings/ServerKey.svelte";
import UserSessions from "../src/pages/UserSessions.svelte";
import Workflows from "../src/pages/Workflows.svelte";

let target: HTMLElement;
let mounted: ReturnType<typeof mount> | null = null;

beforeEach(() => {
  target = document.createElement("div");
  document.body.appendChild(target);
  // jsdom has no layout: element size bindings and scrolling are no-ops.
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  Element.prototype.scrollIntoView ??= () => {};
});

afterEach(() => {
  if (mounted) unmount(mounted);
  mounted = null;
  target.remove();
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

async function settle() {
  for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0));
  await flushMicrotasks();
  flushSync();
}

function type(el: HTMLInputElement | HTMLTextAreaElement, value: string) {
  el.value = value;
  el.dispatchEvent(new Event("input", { bubbles: true }));
  flushSync();
}

function button(name: string | RegExp): HTMLButtonElement {
  const b = [...target.querySelectorAll("button")].find((x) =>
    typeof name === "string" ? x.textContent?.trim() === name : name.test(x.textContent ?? ""),
  );
  if (!b) throw new Error(`no button ${name}`);
  return b;
}

describe("Settings page", () => {
  let server: FakeServer;
  let client: RxFerrixClient;
  const toast = vi.fn();
  const ctx: DashboardContext = {
    auth: {} as DashboardContext["auth"],
    tables: [],
    documents: () => undefined,
    tableByNumber: () => undefined,
    toast,
  };
  const loaded: SettingsView = {
    oauth: [],
    smtp: { url: "smtps://me@mail.example.com:465", from: "App <a@example.com>", password: MASK },
    redirectUrls: null,
    signups: null,
    accessTokenTtlSecs: null,
    sessionTtlSecs: null,
    corsOrigins: null,
    backups: null,
    trustedProxy: null,
    rateLimits: null,
    emailTemplates: null,
    emailTemplateDefaults: {
      appName: null,
      verifyEmail: { subject: "Verify your email address", html: "<p>Please confirm your email address.</p>\n<p>Your code: <strong>{code}</strong></p>" },
      resetPassword: { subject: "Reset your password", html: "<p>Your code: <strong>{code}</strong></p>" },
      signIn: { subject: "Your sign-in link", html: "<p><a href=\"{link}\">Sign in</a></p>\n<p>Your code: <strong>{code}</strong></p>" },
    },
    locked: ["redirectUrls"],
    effective: {
      signups: true,
      accessTokenTtlSecs: 900,
      sessionTtlSecs: 2_592_000,
      redirectUrls: ["https://app.example.com/"],
      oauthProviders: [],
      emailConfigured: true,
      corsOrigins: null,
      backups: { target: "/data/backups", everySecs: null, keep: 7, includeAux: false, includeFiles: false, s3Available: true },
      trustedProxy: { headers: [], useLeftmostIp: false },
      appName: "",
    },
  };

  beforeEach(() => {
    server = new FakeServer();
    client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    toast.mockClear();
  });
  afterEach(() => client.close());

  /** Answers the pending action call to `path` with `result` (or an error); returns its args. */
  async function answer(path: string, result: unknown, error?: { message: string; code: string }) {
    await settle();
    const msg = server.drain().find((m) => m.type === "Action" && m.udfPath === path);
    if (!msg || msg.type !== "Action") throw new Error(`no call to ${path}`);
    server.push(
      error
        ? { type: "ActionResponse", requestId: msg.requestId, success: false, errorMessage: error.message, errorData: { code: error.code } }
        : { type: "ActionResponse", requestId: msg.requestId, success: true, result },
    );
    await settle();
    return msg.args;
  }

  it("jumps between settings sections without discarding unsaved edits or changing the route", async () => {
    mounted = mount(Settings, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await answer("_system/settings:get", loaded);
    const field = target.querySelector<HTMLInputElement>("#sessionTtlSecs")!;
    type(field, "7200");
    const url = location.href;
    const heading = target.querySelector("#s-smtp")!;
    const scroll = vi.spyOn(heading, "scrollIntoView");
    try {
      const nav = target.querySelector("nav[aria-label='Settings sections']")!;
      ([...nav.querySelectorAll("button")].find((b) => b.textContent?.trim() === "Email")!).click();
      flushSync();
      expect(scroll).toHaveBeenCalledWith({ block: "start" });
      expect(field.value).toBe("7200");
      expect(button("Save changes").disabled).toBe(false);
      expect(location.href).toBe(url);
      expect(server.drain().filter((m) => m.type === "Action")).toEqual([]);
    } finally {
      scroll.mockRestore();
    }
  });

  it("shows locked fields read-only, keeps secrets masked, validates inline and saves only what changed", async () => {
    mounted = mount(Settings, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await answer("_system/settings:get", loaded);

    // Locked by the configuration: an explanation and the effective value, no editor.
    const note = target.querySelector("[data-testid=locked-note]")!;
    expect(note.textContent).toContain("set by the server's configuration");
    expect(note.textContent).toContain("https://app.example.com/");
    expect(target.querySelector("textarea[aria-label='Redirect URLs']")).toBeNull();
    // The stored password is only a mask.
    const pw = target.querySelector<HTMLInputElement>("input[aria-label='SMTP password (stored, hidden)']")!;
    expect(pw.value).toBe(MASK);
    expect(pw.disabled).toBe(true);
    expect(button("Save changes").disabled).toBe(true);

    // Client-side validation, shown next to the field.
    const session = target.querySelector<HTMLInputElement>("#sessionTtlSecs")!;
    type(session, "5");
    button("Save changes").click();
    await settle();
    expect(target.querySelector("[role=alert]")?.textContent).toMatch(/from 60 to/);
    expect(server.drain().filter((m) => m.type === "Action")).toEqual([]);

    // A valid edit: only that field is sent.
    type(session, "7200");
    button("Save changes").click();
    const args = await answer("_system/settings:update", { ...loaded, sessionTtlSecs: 7200 });
    expect(args).toEqual({ sessionTtlSecs: 7200 });
    expect(toast).toHaveBeenCalledWith("Saved sessionTtlSecs; in effect now");
    expect(button("Save changes").disabled).toBe(true);

    // Replacing the password sends the new one with the other SMTP fields; a server rejection shows in the section.
    button("Replace").click();
    flushSync();
    type(target.querySelector<HTMLInputElement>("input[aria-label='SMTP password']")!, "new secret");
    button("Save changes").click();
    const sent = await answer("_system/settings:update", null, { message: "SMTP URL: relative URL without a base", code: "invalid_settings" });
    expect(sent).toEqual({ smtp: { url: "smtps://me@mail.example.com:465", from: "App <a@example.com>", password: "new secret" } });
    const smtpSection = target.querySelector("[aria-labelledby=s-smtp]")!;
    expect(smtpSection.querySelector("[role=alert]")?.textContent).toBe("SMTP URL: relative URL without a base");
    // Discard returns to the stored state (the mask).
    button("Discard").click();
    flushSync();
    expect(target.querySelector("input[aria-label='SMTP password (stored, hidden)']")).not.toBeNull();
  });

  it("shows the resolved client IP and edits the trusted proxy headers", async () => {
    const clientIp = { ip: "203.0.113.7", header: null, peer: "203.0.113.7", proxyHeaders: [{ name: "fly-client-ip", value: "198.51.100.9" }] };
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify(clientIp))));
    const auth = { getAccessToken: async () => "admin-token" } as unknown as DashboardContext["auth"];
    mounted = mount(Settings, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, { ...ctx, auth }],
      ]),
    });
    server.open();
    await answer("_system/settings:get", loaded);

    const resolved = target.querySelector("[data-testid=resolved-ip]")!;
    expect(resolved.textContent).toContain("203.0.113.7");
    expect(resolved.textContent).toContain("fly-client-ip: 198.51.100.9");
    // The header seen on this request is suggested first; a click adds it.
    button("Fly-Client-IP").click();
    flushSync();
    button("CF-Connecting-IP").click();
    flushSync();
    expect(target.querySelector<HTMLInputElement>("#proxy-headers")!.value).toBe("Fly-Client-IP, CF-Connecting-IP");
    button("Save changes").click();
    const args = await answer("_system/settings:update", {
      ...loaded,
      trustedProxy: { headers: ["Fly-Client-IP", "CF-Connecting-IP"], useLeftmostIp: false },
    });
    expect(args).toEqual({ trustedProxy: { headers: ["Fly-Client-IP", "CF-Connecting-IP"], useLeftmostIp: false } });
  });

  it("adds rate limit rules and shows the server's objections in the section", async () => {
    mounted = mount(Settings, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await answer("_system/settings:get", loaded);
    expect(target.querySelector("[data-testid=rate-limits-on]")).toBeNull();

    // The first rule comes filled in with a sensible default and turns limiting on.
    button("+ Add rate limit rule").click();
    flushSync();
    expect(target.querySelector<HTMLInputElement>("input[aria-label='Enable rate limiting']")!.checked).toBe(true);
    button("+ Add rate limit rule").click();
    flushSync();
    type(target.querySelector<HTMLInputElement>("input[aria-label='Rule 2 label']")!, "*:create");
    type(target.querySelector<HTMLInputElement>("input[aria-label='Rule 2 max requests']")!, "20");
    type(target.querySelector<HTMLInputElement>("input[aria-label='Rule 2 interval in seconds']")!, "5");
    const audience = target.querySelector<HTMLSelectElement>("select[aria-label='Rule 2 targeted users']")!;
    audience.value = "guest";
    audience.dispatchEvent(new Event("change"));
    flushSync();

    button("Save changes").click();
    const rateLimits = {
      enabled: true,
      rules: [
        { label: "/api/", maxRequests: 300, intervalSecs: 10, audience: "all" as const },
        { label: "*:create", maxRequests: 20, intervalSecs: 5, audience: "guest" as const },
      ],
    };
    const args = await answer("_system/settings:update", { ...loaded, rateLimits });
    expect(args).toEqual({ rateLimits });
    expect(target.querySelector("[data-testid=rate-limits-on]")?.textContent).toBe("Enabled");

    target.querySelector<HTMLButtonElement>("button[aria-label='Remove rule 1']")!.click();
    flushSync();
    button("Save changes").click();
    await answer("_system/settings:update", null, { message: "rate limit `*:create`: something", code: "invalid_settings" });
    const section = target.querySelector("[aria-labelledby=s-rate]")!;
    expect(section.querySelector("[role=alert]")?.textContent).toBe("rate limit `*:create`: something");
  });

  it("customizes an email template with placeholders and a preview", async () => {
    mounted = mount(Settings, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await answer("_system/settings:get", loaded);

    button(/^Sign-in link/).click();
    flushSync();
    expect(target.querySelector("[role=tabpanel]")!.textContent).toContain("Your sign-in link");
    button("Customize").click();
    flushSync();
    const subject = target.querySelector<HTMLInputElement>("#template-subject")!;
    const html = target.querySelector<HTMLTextAreaElement>("#template-html")!;
    expect(subject.value).toBe("Your sign-in link");
    expect(button(/^Sign-in link/).textContent).toContain("custom");

    type(target.querySelector<HTMLInputElement>("#app-name")!, "Acme <Shop>");
    type(subject, "Sign in to {app_name}");
    expect(target.querySelector("[data-testid=template-preview-subject]")!.textContent).toContain("Sign in to Acme <Shop>");
    expect(target.querySelector("iframe")!.getAttribute("sandbox")).toBe("");

    type(html, "<p>Hello</p>");
    button("{email}").click();
    flushSync();
    expect(html.value).toBe("<p>Hello</p>{email}");
    button("Save changes").click();
    flushSync();
    expect(target.textContent).toContain("Include {code} or {link}");

    type(html, "<p>Hello {email}: {code}</p>");
    expect(target.querySelector("iframe")!.getAttribute("srcdoc")).toBe("<p>Hello ana@example.com: 123456</p>");
    button("Save changes").click();
    const templates = { appName: "Acme <Shop>", verifyEmail: null, resetPassword: null, signIn: { subject: "Sign in to {app_name}", html: "<p>Hello {email}: {code}</p>" } };
    const args = await answer("_system/settings:update", { ...loaded, emailTemplates: templates });
    expect(args).toEqual({ emailTemplates: templates });

    // Back to the built-in email: the whole setting is cleared.
    button("Use the built-in email").click();
    type(target.querySelector<HTMLInputElement>("#app-name")!, "");
    button("Save changes").click();
    expect(await answer("_system/settings:update", loaded)).toEqual({ clear: ["emailTemplates"] });
  });
});

describe("Backups page", () => {
  let server: FakeServer;
  let client: RxFerrixClient;
  const toast = vi.fn();
  const ctx: DashboardContext = {
    auth: { getAccessToken: async () => "token" } as unknown as DashboardContext["auth"],
    tables: [],
    documents: () => undefined,
    tableByNumber: () => undefined,
    toast,
  };
  const replication = {
    target: "s3://bucket/replica",
    everyMs: 1000,
    jobsEveryMs: 60_000,
    snapshotEveryMs: 86_400_000,
    keepMs: 604_800_000,
    generation: "20261010T120000.000Z-0000beef",
    currentTs: 120,
    currentTime: Date.now(),
    shippedTs: 117,
    shippedTime: Date.now() - 2000,
    lagCommits: 3,
    lagMs: 2500,
    pendingBytes: 4096,
    maxPendingBytes: 1 << 30,
    journaling: true,
    lastSegment: { name: "x.zst", from: 110, to: 117, entries: 8, bytes: 900, shippedAt: Date.now() - 1000 },
    lastSnapshot: { name: "rxferrix-auto-20261010T120000.000Z-ts100.tar.zst", ts: 100, createdAt: Date.now() - 60_000, bytes: 2048 },
    nextSnapshotAt: Date.now() + 3_600_000,
    segmentsShipped: 4,
    snapshotsTaken: 1,
    lastSuccessAt: Date.now() - 1000,
    lastError: null,
    lastErrorAt: null,
    failures: 0,
    generations: [
      {
        id: "20261010T120000.000Z-0000beef",
        createdAt: Date.now() - 60_000,
        current: true,
        snapshots: [],
        segments: 4,
        fromTs: 100,
        toTs: 117,
        fromTime: Date.now() - 60_000,
        toTime: Date.now() - 2000,
      },
    ],
  };

  beforeEach(() => {
    server = new FakeServer();
    client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    toast.mockClear();
  });
  afterEach(() => client.close());

  it("shows the replication status and stages a point-in-time restore", async () => {
    const calls: { url: string; init?: RequestInit }[] = [];
    const pendingRestore = {
      source: "point in time: ts 110 of generation g",
      stagedAt: 1,
      stagedBy: null,
      backupCreatedAt: 1,
      ts: 110,
      rxferrixVersion: "0.1.0",
      includesAux: false,
      blobs: 0,
      bytes: 4096,
      secretIgnored: false,
      error: null,
      pointInTime: { generation: "g", snapshot: "s", snapshotTs: 100, requestedTs: 110, requestedTime: null, ts: 110, time: 5, replayed: 10, segments: 2, reached: true },
    };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        calls.push({ url, init });
        if (url === "/api/admin/restore/point-in-time") {
          return new Response(JSON.stringify({ pendingRestore, restart: { available: false, exitCode: null } }));
        }
        return new Response(JSON.stringify({ target: "/data/backups", backups: [], pendingRestore: null, restart: { available: false, exitCode: null }, replication }));
      }),
    );
    vi.stubGlobal("confirm", () => true);
    mounted = mount(Backups, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const text = (id: string) => target.querySelector(`[data-testid=${id}]`)?.textContent?.replace(/\s+/g, " ").trim() ?? "";
    expect(text("replication-target")).toBe("s3://bucket/replica");
    expect(text("replication-health")).toContain("healthy");
    expect(text("replication-lag")).toContain("3 commits behind");
    expect(text("replication-schedule")).toContain("the scheduler's own progress alone: every 1m");
    expect(text("replication-lag")).toContain("117");
    expect(text("replication-last-segment")).toContain("110–117");
    expect(text("replication-last-snapshot")).toContain("ts100.tar.zst");
    expect(text("replication-generations")).toContain("current");

    // By commit ts: the picker starts at the newest shipped ts.
    const byTs = [...target.querySelectorAll<HTMLInputElement>("[data-testid=pitr] input[type=radio]")].find((r) => r.value === "ts")!;
    byTs.click();
    flushSync();
    const ts = target.querySelector<HTMLInputElement>("input[aria-label='Restore commit ts']")!;
    expect(ts.value).toBe("117");
    type(ts, "110");
    button("Restore to this point").click();
    await settle();
    const staged = calls.find((c) => c.url === "/api/admin/restore/point-in-time")!;
    expect(JSON.parse(staged.init!.body as string)).toEqual({ toTs: 110 });
    expect(text("pending-restore")).toContain("plus 10 replayed commits");
    expect(button("Restore to this point").disabled).toBe(true);
  });
});

describe("Workflows page", () => {
  it("lists workflows, shows an open one's steps, and cancels it", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const toast = vi.fn();
    const ctx: DashboardContext = {
      auth: { getAccessToken: async () => "token" } as unknown as DashboardContext["auth"],
      tables: [],
      documents: () => undefined,
      tableByNumber: () => undefined,
      toast,
    };
    vi.stubGlobal("confirm", () => true);
    const now = Date.now();
    const wf = {
      _id: "w1",
      _creationTime: now - 7_200_000,
      name: "onboarding:onboard",
      args: { user: "u1" },
      state: "running",
      result: null,
      error: null,
      steps: 4,
      startedAt: now - 7_200_000,
      completedAt: null,
      origin: "users:sign_up",
      onComplete: { path: "onboarding:done", context: null },
      events: [{ name: "note", value: "early" }],
    };
    const step = (index: number, kind: string, name: string, state: string, extra: Record<string, unknown> = {}) => ({
      _id: `s${index}`,
      _creationTime: now,
      workflow: "w1",
      index,
      kind,
      name,
      args: {},
      state,
      result: null,
      error: null,
      job: null,
      startedAt: now - 7_000_000,
      completedAt: state === "running" ? null : now - 6_000_000,
      ...extra,
    });
    const steps = [
      step(0, "query", "users:email_of", "success", { result: "a@b.co" }),
      step(1, "action", "emails:send", "failed", { error: "SMTP said no", job: "j1" }),
      step(2, "sleep", "sleep", "success", { args: { ms: 3_600_000 } }),
      step(3, "event", "survey", "running", { args: null }),
    ];
    mounted = mount(Workflows, {
      target,
      props: { route: { page: "workflows", rest: [], params: new URLSearchParams("id=w1") } },
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const added = () =>
      server
        .drain()
        .flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []))
        .filter((m) => m.type === "Add");
    const listId = added().find((m) => m.udfPath === "_system/workflow:list")!.queryId;
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: listId, value: { page: [wf], isDone: true, continueCursor: "end" } },
    ]);
    await settle();
    // The open workflow's steps are subscribed once its row shows.
    const stepsAdd = added().find((m) => m.udfPath === "_system/workflow:steps")!;
    expect(stepsAdd.args).toEqual({ id: "w1" });
    server.transition({ querySet: 2 }, [{ type: "QueryUpdated", queryId: stepsAdd.queryId, value: steps }]);
    await settle();
    const text = (id: string) => target.querySelector(`[data-testid=${id}]`)?.textContent?.replace(/\s+/g, " ").trim() ?? "";
    expect(text("workflows")).toContain("onboarding:onboard");
    expect(text("workflows")).toContain("2h 00m"); // running for two hours
    expect(text("workflows")).toContain("note: \"early\"");
    const rows = [...target.querySelectorAll("[data-testid=workflow-steps] tbody tr")].map((r) => r.textContent!.replace(/\s+/g, " ").trim());
    expect(rows).toHaveLength(4);
    expect(rows[0]).toContain("users:email_of");
    expect(rows[0]).toContain("a@b.co");
    expect(rows[1]).toContain("SMTP said no");
    expect(rows[2]).toContain("for 1h 00m");
    expect(rows[3]).toContain("waiting for the event");

    button("Cancel").click();
    await settle();
    const cancel = server.drain().find((m) => m.type === "Mutation")!;
    expect(cancel).toMatchObject({ udfPath: "_system/workflow:cancel_workflow", args: { id: "w1" } });
    if (cancel.type !== "Mutation") throw new Error("unreachable");
    server.push({ type: "MutationResponse", requestId: cancel.requestId, success: true, result: "canceled", ts: 2 });
    server.transition({ ts: 2 });
    await settle();
    expect(toast).toHaveBeenCalledWith("Workflow canceled", "info");
    client.close();
  });
});

describe("Orgs page", () => {
  it("shows the servers, moves an org to another, and drains one", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const toast = vi.fn();
    const ctx: DashboardContext = {
      auth: { getAccessToken: async () => "token" } as unknown as DashboardContext["auth"],
      tables: [],
      documents: () => undefined,
      tableByNumber: () => undefined,
      toast,
    };
    const confirm = vi.fn(() => true);
    vi.stubGlobal("confirm", confirm);
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ enabled: true, open: 1, maxOpen: 1000 }))));
    const now = Date.now();
    const one = { group: "default", address: null, maxOrgs: null, draining: false, seen: now, cpu: 0.25, orgs: 1, open: 1, busiest: [] };
    const fleet = [
      { ...one, name: "main" },
      { ...one, name: "gone", orgs: 0, seen: now - 60_000 },
      { ...one, name: "quiet-1", group: "quiet", maxOrgs: 3, orgs: 1, busiest: [{ name: "globex", load: 0.2 }] },
    ];
    const org = { _creationTime: now, deleted: false, open: true, used: true, nextWake: null, group: "default", movingTo: null, moveError: null, standby: null, inSync: false };
    const orgs = [
      { ...org, name: "acme", server: "main" },
      { ...org, name: "globex", server: "quiet-1", group: "quiet", movingTo: "main" },
      { ...org, name: "hooli", server: "quiet-1", standby: "main", inSync: true },
      { ...org, name: "initech", server: "quiet-1", standby: "main" },
    ];
    mounted = mount(Orgs, {
      target,
      props: { route: { page: "orgs", rest: [], params: new URLSearchParams() } },
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const added = server
      .drain()
      .flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []))
      .filter((m) => m.type === "Add");
    const id = (path: string) => added.find((m) => m.udfPath === path)!.queryId;
    const answer = (value: unknown[]) => [
      { type: "QueryUpdated" as const, queryId: id("_system/orgs/servers:list_servers"), value: value as never },
      { type: "QueryUpdated" as const, queryId: id("_system/orgs:list"), value: { page: orgs, isDone: true, continueCursor: "end" } },
    ];
    server.transition({ querySet: 1, ts: 1 }, answer(fleet));
    await settle();
    const rows = (table: string) =>
      [...target.querySelectorAll(`[data-testid=${table}] tbody tr`)].map((r) => r.textContent!.replace(/\s+/g, " ").trim());
    expect(rows("servers")).toHaveLength(3);
    expect(rows("servers")[0]).toBe("maindefault1 25%upDrain");
    expect(rows("servers")[1]).toContain("not there");
    expect(rows("servers")[1]).toContain("Forget");
    expect(rows("servers")[2]).toContain("1 of at most 3");
    expect(rows("orgs")[1]).toContain("moving to main");
    expect(rows("orgs")[0]).not.toContain("cop");
    expect(rows("orgs")[2]).toContain("copy on main");
    expect(rows("orgs")[3]).toContain("copying to main");
    expect(target.querySelector("[data-testid=orgs-status]")!.textContent).toContain("open on this server");

    const mutation = async () => {
      await settle();
      const call = server.drain().find((m) => m.type === "Mutation");
      if (call?.type !== "Mutation") throw new Error("no mutation");
      server.push({ type: "MutationResponse", requestId: call.requestId, success: true, result: null, ts: 2 });
      server.transition({ ts: 2 });
      await settle();
      return call;
    };
    const select = target.querySelector<HTMLSelectElement>("select[aria-label='Move acme']")!;
    // Not where it is, and not to a server that is away.
    expect([...select.options].map((o) => [o.value, o.disabled])).toEqual([["", false], ["gone", true], ["quiet-1", false]]);
    select.value = "quiet-1";
    select.dispatchEvent(new Event("change", { bubbles: true }));
    expect(await mutation()).toMatchObject({ udfPath: "_system/orgs/servers:move_to", args: { name: "acme", to: "quiet-1" } });
    expect(toast).toHaveBeenLastCalledWith("Moving acme to quiet-1");

    button("Drain").click();
    expect(confirm).toHaveBeenCalledOnce();
    expect(await mutation()).toMatchObject({ udfPath: "_system/orgs/servers:drain", args: { name: "main", on: true } });
    client.close();
  });
});

describe("Servers page", () => {
  it("shows the servers, says how to add one, removes one and keeps it after all", async () => {
    const toast = vi.fn();
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], toast } as unknown as DashboardContext;
    const confirm = vi.fn((_: string) => true);
    vi.stubGlobal("confirm", confirm);
    const one = { part: "member", primary: false, connected: true, behind: 0, waits: null };
    let servers = [
      { ...one, name: "a", address: "a:8091", primary: true },
      { ...one, name: "b", address: "b:8091" },
      { ...one, name: "c", address: "c:8091", connected: false },
    ];
    const asked: string[] = [];
    let refuses = false;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        const method = init?.method ?? "GET";
        if (method === "GET") return new Response(JSON.stringify({ enabled: true, fewest: 3, servers }));
        asked.push(`${method} ${url}`);
        if (refuses) return new Response(JSON.stringify({ errorMessage: "Try again", errorData: { code: "primary_unavailable" } }), { status: 503 });
        const part = method === "DELETE" ? "leaving" : "member";
        servers = servers.map((s) => (url.includes("/b") ? (s.name === "b" ? { ...s, part, waits: part === "leaving" ? "orgs: 2" : null } : s) : s)) as typeof servers;
        return new Response(JSON.stringify({ done: true }));
      }),
    );
    mounted = mount(Servers, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const rows = () => [...target.querySelectorAll("[data-testid=servers] tbody tr")].map((r) => r.textContent!.replace(/\s+/g, " ").trim());
    const removing = () => [...target.querySelectorAll<HTMLButtonElement>("[data-testid=servers] button")];
    expect(rows()).toHaveLength(3);
    expect(rows()[0]).toContain("primary");
    expect(rows()[2]).toContain("not there");
    // Three have to stay.
    expect(removing().every((b) => b.disabled)).toBe(true);

    button("Add a server").click();
    await settle();
    const [name, address] = target.querySelectorAll<HTMLInputElement>("[data-testid=add-server] input");
    for (const [input, value] of [[name!, "b"], [address!, "d:8091"]] as const) {
      input.value = value;
      input.dispatchEvent(new Event("input", { bubbles: true }));
    }
    await settle();
    expect(target.textContent).toContain("There is a server with this name already");
    expect(target.querySelector("[data-testid=join-command]")!.textContent).toContain("--join a:8091,b:8091");

    servers = [...servers, { ...one, name: "d", address: "d:8091" }];
    await vi.waitFor(() => expect(rows()).toHaveLength(4), { timeout: 4000 });
    removing()[1]!.click();
    await vi.waitFor(() => expect(rows()[1]).toContain("Waiting: orgs: 2"));
    expect(confirm.mock.calls[0]![0]).not.toContain("primary");
    expect(toast).toHaveBeenLastCalledWith("b is leaving");
    button("Keep it").click();
    await vi.waitFor(() => expect(rows()[1]).not.toContain("leaving"));
    refuses = true;
    await vi.waitFor(() => expect(removing()[0]!.disabled).toBe(false));
    removing()[0]!.click();
    await vi.waitFor(() => expect(toast).toHaveBeenLastCalledWith(expect.stringContaining("Try again"), "error"));
    expect(confirm.mock.calls[1]![0]).toContain("It is the primary");
    expect(asked).toEqual(["DELETE /api/admin/servers/b", "POST /api/admin/servers/b/keep", "DELETE /api/admin/servers/a"]);
  });
});

describe("Server key", () => {
  const ids = (uses: string, accepts: string | null = null, stage: KeyIds["stage"] = "one"): KeyIds => ({ uses, accepts, stage });
  const own = (runs: KeyIds, file = runs) => ({ runs, file, path: "/data/auth_secret.key", fixed: null, restarts: true });
  const three = (runs: KeyIds, file = runs) =>
    ["a", "b", "c"].map((name) => ({ name, address: `${name}.internal:8091`, primary: name === "a", key: own(runs, file), waits: null }));
  const [old, added, done] = [ids("0ld"), ids("0ld", "4ew", "added"), ids("4ew")];

  async function open(first: KeyStanding, answers: (path: string, body: unknown) => Response | undefined) {
    const now = { standing: first };
    const asked: string[] = [];
    const toast = vi.fn();
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], toast } as unknown as DashboardContext;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        if ((init?.method ?? "GET") === "GET") return new Response(JSON.stringify(now.standing));
        asked.push(url);
        return answers(url, init?.body ? JSON.parse(String(init.body)) : null) ?? new Response(JSON.stringify(now.standing));
      }),
    );
    mounted = mount(ServerKey, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    return { now, asked, toast };
  }
  const text = () => target.querySelector("[data-testid=server-key]")!.textContent!.replace(/\s+/g, " ");
  async function ask(password: string) {
    const input = document.querySelector<HTMLInputElement>("input[type=password]")!;
    input.value = password;
    input.dispatchEvent(new Event("input", { bubbles: true }));
    await settle();
    document.querySelector<HTMLFormElement>("#replace-key")!.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await settle();
  }

  it("asks for the password, has a person copy the file, and goes on until it is done", async () => {
    const begin: KeyStanding = { several: true, servers: three(old), next: { do: "begin" } };
    const page = await open(begin, (path, body) => {
      if (path !== "/api/admin/key") return undefined;
      if ((body as { password: string }).password !== "right")
        return new Response(JSON.stringify({ errorMessage: "The password is not correct", errorData: { code: "invalid_current_password" } }), { status: 400 });
      page.now.standing = { several: true, servers: three(old, added), next: { do: "copy", from: "a", to: ["b", "c"] } };
      return undefined;
    });
    expect(text()).toContain("The key in use is 0ld");
    button("Replace the key…").click();
    await settle();
    await ask("wrong");
    expect(document.body.textContent).toContain("The password is not correct");
    await ask("right");
    expect(document.querySelector("input[type=password]")).toBeNull();
    expect(target.querySelector("[data-testid=copy-key]")!.textContent).toBe(
      "scp -3 -p a.internal:/data/auth_secret.key b.internal:/data/auth_secret.key\nscp -3 -p a.internal:/data/auth_secret.key c.internal:/data/auth_secret.key",
    );
    page.now.standing = { several: true, servers: three(old, added), next: { do: "restart", server: "b", itself: true } };
    await vi.waitFor(() => expect(page.asked.at(-1)).toBe("/api/admin/key/next"), { timeout: 4000 });
    expect(text()).toContain("b starts again");
    page.now.standing = { several: true, servers: three(done), next: { do: "begin" } };
    await vi.waitFor(() => expect(page.toast).toHaveBeenCalledWith(expect.stringContaining("The key was replaced")), { timeout: 4000 });
    expect(text()).toContain("The key in use is 4ew");
  });

  it("does nothing by itself that was begun elsewhere, and stops when a server refuses", async () => {
    const page = await open({ several: true, servers: three(added), next: { do: "write", step: "use", servers: ["a", "b", "c"] } }, () =>
      new Response(JSON.stringify({ errorMessage: "b: its key has changed meanwhile", errorData: { code: "key_step_refused" } }), { status: 400 }),
    );
    expect(text()).toContain("0ld, accepts the new one, 4ew");
    expect(page.asked).toEqual([]);
    button("Go on").click();
    await vi.waitFor(() => expect(text()).toContain("its key has changed meanwhile"), { timeout: 4000 });
    expect(button("Go on").disabled).toBe(false);
  });

  it("says what a person has to do", async () => {
    const one = [{ name: "this server", address: null, primary: true, key: { ...own(old, done), restarts: false }, waits: null }];
    const page = await open({ several: false, servers: one, next: { do: "restart", server: "this server", itself: false } }, () => undefined);
    expect(text()).toContain("Restart this server now. Until then the old key still works.");
    page.now.standing = { several: false, servers: one, next: { do: "hand", why: "a can't change its auth_secret.key" } };
    await vi.waitFor(() => expect(text()).toContain("This can't be done from here: a can't change"), { timeout: 4000 });
    expect(target.querySelectorAll("[data-testid=server-key] button")).toHaveLength(0);
  });
});

describe("TimeChart", () => {
  const points: ChartPoint[] = [
    { t: 0, calls: 3, errors: 2, userErrors: 1, serverErrors: 1, p50: 1, p95: 4 },
    { t: 60_000, calls: 0, errors: 0, userErrors: 0, serverErrors: 0, p50: null, p95: null },
    { t: 120_000, calls: 5, errors: 1, userErrors: 1, serverErrors: 0, p50: 2, p95: 3 },
    { t: 180_000, calls: 2, errors: 0, userErrors: 0, serverErrors: 0, p50: 1.5, p95: 2 },
  ];

  it("draws latency lines with gaps and a legend", () => {
    mounted = mount(TimeChart, { target, props: { points, bucket: 60_000, variant: "latency", label: "Latency" } });
    flushSync();
    const paths = [...target.querySelectorAll("path.series")].map((p) => p.getAttribute("d") ?? "");
    expect(paths).toHaveLength(2);
    // Two runs per series: the empty bucket breaks the line.
    for (const d of paths) expect(d.match(/M/g)).toHaveLength(2);
    // The first bucket is isolated (its neighbor is empty): drawn as dots too.
    expect(target.querySelectorAll("circle.dot")).toHaveLength(2);
    expect(target.querySelector("figcaption")?.textContent).toMatch(/Latency.*p50.*p95/s);
    expect(target.querySelector("svg")?.getAttribute("aria-label")).toBe("Latency");
  });

  it("stacks user errors, then server errors, on calls", () => {
    mounted = mount(TimeChart, { target, props: { points, bucket: 60_000, variant: "volume", label: "Calls" } });
    flushSync();
    expect(target.querySelectorAll("rect.bar.s1")).toHaveLength(3); // buckets with successful calls
    expect(target.querySelectorAll("rect.bar.warn")).toHaveLength(2);
    expect(target.querySelectorAll("rect.bar.err")).toHaveLength(1);
    // In the first bucket (1 ok, 1 user error, 1 server error): the server errors on top.
    const top = (cls: string) => Number(target.querySelector(`rect.bar.${cls}`)?.getAttribute("y"));
    expect(top("err")).toBeLessThan(top("warn"));
    expect(top("warn")).toBeLessThan(top("s1"));
    expect(target.querySelector("figcaption")?.textContent).toMatch(/calls.*user errors.*server errors/s);
    const ticks = [...target.querySelectorAll("text.axis")].map((t) => t.textContent);
    expect(ticks).toContain("0");
    expect(ticks).toContain("6");
  });
});

describe("LineChart", () => {
  const times = [0, 3000, 6000];
  const percent = (n: number) => `${n}%`;

  it("keeps a percentage axis at 0–100% for small values", () => {
    const series = [{ label: "Hit rate", color: "red", values: [0.2, 0.4, null] }];
    mounted = mount(LineChart, { target, props: { times, series, format: percent, min: 100, max: 100, label: "Hit rate" } });
    flushSync();
    const ticks = [...target.querySelectorAll("text.axis")].map((t) => t.textContent);
    expect(ticks).toContain("0%");
    expect(ticks).toContain("100%");
  });

  it("shows the empty message when every value is null", () => {
    const series = [{ label: "Hit rate", color: "red", values: [null, null, null] }];
    mounted = mount(LineChart, { target, props: { times, series, label: "Hit rate", empty: "No cache lookups." } });
    flushSync();
    expect(target.querySelector("svg")).toBeNull();
    expect(target.textContent).toContain("No cache lookups.");
  });
});

describe("CommandPalette", () => {
  it("filters as you type and runs the chosen command", () => {
    const ran: string[] = [];
    const commands: Command[] = ["Overview", "Data", "Audit log", "Settings"].map((label) => ({
      id: label,
      label,
      group: "Page",
      run: () => ran.push(label),
    }));
    const onclose = vi.fn();
    mounted = mount(CommandPalette, { target, props: { commands, onclose } });
    flushSync();
    const input = target.querySelector<HTMLInputElement>("input[role=combobox]")!;
    expect(target.querySelectorAll("[role=option]")).toHaveLength(4);
    type(input, "set");
    expect([...target.querySelectorAll("[role=option] .label")].map((l) => l.textContent)).toEqual(["Settings"]);
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true }));
    expect(ran).toEqual(["Settings"]);
    expect(onclose).toHaveBeenCalled();

    type(input, "a");
    expect(target.querySelector("[aria-selected=true]")?.textContent).toContain("Audit log"); // a prefix match first
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true }));
    flushSync();
    expect(target.querySelector("[aria-selected=true]")?.textContent).toContain("Data");
    input.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true }));
    expect(onclose).toHaveBeenCalledTimes(2);
  });
});

describe("Overview page", () => {
  it("shows the analytics copy when the server keeps one", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    const olap = {
      state: "ready", detail: null, appliedTs: 40, latestTs: 42, appliedTime: Date.now() - 300, lagMs: 300,
      tables: [{ name: "orders", rows: 1200, columns: [] }, { name: "_users", rows: 34, columns: [] }],
      sizeBytes: 3 << 20, rowsApplied: 1234, rebuilds: 1,
    };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.startsWith("/api/admin/stats?") || url === "/api/admin/stats"
          ? new Response(JSON.stringify({ since: 0, functions: [], overview, olap }))
          : new Response(JSON.stringify({ points: [] })),
      ),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const card = target.querySelector("[data-testid=stat-olap]")?.textContent?.replace(/\s+/g, " ").trim() ?? "";
    expect(card).toContain("Analytics copy");
    expect(card).toContain("ready");
    expect(card).toContain("2 commits behind (300ms)");
    expect(card).toContain("1234 rows");
    expect(card).toContain("3.0 MB");
  });

  it("lists the documents over 64 KiB", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    let large = {
      ts: 41,
      warnBytes: 65536,
      count: 3,
      largest: [
        { table: "pictures", id: "000001aaaaaaaaaaaaaaaaaaaa", bytes: 1_250_000 },
        { table: "notes", id: "000002aaaaaaaaaaaaaaaaaaaa", bytes: 70_000 },
      ],
    };
    const fetch = vi.fn(async (url: string) =>
      url.startsWith("/api/admin/stats/large-documents")
        ? new Response(JSON.stringify(large))
        : url.startsWith("/api/admin/stats?") || url === "/api/admin/stats"
          ? new Response(JSON.stringify({ since: 0, functions: [], overview }))
          : new Response(JSON.stringify({ points: [] })),
    );
    vi.stubGlobal("fetch", fetch);
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    // Read with the page, no button: it comes from an index.
    const panel = () => target.querySelector("[data-testid=large-documents]")!;
    expect(panel().textContent).toContain("Documents over 64 KB");
    const rows = [...panel().querySelectorAll("tbody tr")].map((r) => r.textContent?.replace(/\s+/g, " ").trim());
    expect(rows).toEqual(["pictures000001aaaaaaaaaaaaaaaaaaaa1.2 MB", "notes000002aaaaaaaaaaaaaaaaaaaa68 KB"]);
    expect(panel().textContent).toContain("The largest 2 of 3.");
    expect(panel().querySelectorAll("button")).toHaveLength(0);
    unmount(mounted);
    // None.
    large = { ts: 42, warnBytes: 65536, count: 0, largest: [] };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(panel().textContent).toContain("None.");
  });

  it("counts the cached queries apart from the shared ones serving subscriptions", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 4, subscriptions: 17, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
      sharedQueries: 25, cachedQueries: 10, queryReruns: 443, subscriptionRounds: 689, cacheHits: 2, cacheMisses: 3,
    };
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.startsWith("/api/admin/stats?") || url === "/api/admin/stats"
          ? new Response(JSON.stringify({ since: 0, functions: [], overview }))
          : new Response(JSON.stringify({ points: [] })),
      ),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const live = target.querySelector("[data-testid=live-stats]")?.textContent?.replace(/\s+/g, " ") ?? "";
    expect(live).toMatch(/15 ?shared queries serving 17 subscriptions · 10 cached/);
    expect(live).toContain("443 reruns in 689 rounds since start");
    expect(live).toMatch(/40% ?hit rate since start/);
  });

  it("scales the failure rate axis to small rates", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    const point = (t: number, calls: number, errors: number) => ({
      t, calls, errors, userErrors: errors, serverErrors: 0, p50Us: 500, p95Us: 900, maxUs: 1000,
    });
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        if (url.startsWith("/api/admin/stats/timeseries?")) {
          const q = new URLSearchParams(url.split("?")[1]);
          const bucket = Number(q.get("bucket"));
          const since = Number(q.get("since"));
          const until = Number(q.get("until"));
          // 0.5% and 2% of calls failed: the axis should end near 2%, not at 100%.
          const points = [point(since, 200, 1), point(since + bucket, 100, 2)];
          return new Response(JSON.stringify({ path: null, bucket, since, until, points }));
        }
        return new Response(JSON.stringify({ since: 0, functions: [], overview }));
      }),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const chart = target.querySelector("svg[aria-label='Failure rate']");
    const ticks = [...(chart?.querySelectorAll("text.axis") ?? [])].map((t) => t.textContent);
    expect(ticks).toContain("2%");
    expect(ticks).not.toContain("100%");
  });

  it("tells user errors from server errors, and ranks functions by server errors first", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    const fn = (path: string, userErrors: number, serverErrors: number) => ({
      path, kind: "mutation", calls: 100, errors: userErrors + serverErrors, userErrors, serverErrors, p50Us: 1, p95Us: 1, maxUs: 1,
    });
    const functions = [fn("gates:unlock", 40, 0), fn("orders:pay", 1, 2), fn("todos:add", 0, 0)];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        if (url.startsWith("/api/admin/stats/timeseries?")) {
          const q = new URLSearchParams(url.split("?")[1]);
          const bucket = Number(q.get("bucket"));
          const since = Number(q.get("since"));
          const until = Number(q.get("until"));
          // 200 calls: 8 user errors (4%), 1 server error (0.5%).
          const points = [{ t: since, calls: 200, errors: 9, userErrors: 8, serverErrors: 1, p50Us: 500, p95Us: 900, maxUs: 1000 }];
          return new Response(JSON.stringify({ path: null, bucket, since, until, points }));
        }
        return new Response(JSON.stringify({ since: 0, functions, overview }));
      }),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const rate = target.querySelector("[data-testid=failure-rate]");
    expect(rate?.textContent?.replace(/\s+/g, " ").trim()).toBe("0.5% server · 4% user");
    expect(rate?.querySelector(".error-text")?.textContent).toBe("0.5% server");
    // "Busiest functions" lists all three; "Most errors" only those that failed.
    const table = [...target.querySelectorAll("table")].find((t) => t.textContent?.includes("gates:unlock") && !t.textContent?.includes("todos:add"));
    expect(table).toBeDefined();
    const rows = [...table!.querySelectorAll("tbody tr")].map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent?.trim()));
    // orders:pay has fewer failures but a server error: listed first.
    expect(rows.map((r) => r[0])).toEqual(["orders:pay", "gates:unlock"]);
    expect(rows[0]!.slice(2, 4)).toEqual(["2", "1"]);
    // "Busiest functions" keeps one Errors column, red when some were server errors, amber when none were.
    const busiest = [...target.querySelectorAll("table")].find((t) => t.textContent?.includes("todos:add"))!;
    const errorsCell = (path: string) =>
      [...busiest.querySelectorAll("tbody tr")].find((r) => r.textContent?.includes(path))!.querySelectorAll("td")[2]!;
    expect(errorsCell("orders:pay").className).toContain("error-text");
    expect(errorsCell("gates:unlock").className).toContain("warn-text");
    expect(errorsCell("gates:unlock").getAttribute("title")).toBe("0 server errors · 40 user errors");
    const links = [...table!.querySelectorAll("a")].map((a) => a.getAttribute("href"));
    expect(links.some((h) => h?.endsWith("logs?fn=orders%3Apay&outcome=serverError"))).toBe(true);
    expect(links.some((h) => h?.endsWith("logs?fn=gates%3Aunlock&outcome=userError"))).toBe(true);
  });

  it("hides background jobs from the function charts and tables, and remembers it", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    const fn = (path: string, calls: number) => ({ path, kind: "mutation", calls, errors: 0, userErrors: 0, serverErrors: 0, p50Us: 1, p95Us: 1, maxUs: 1 });
    const urls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        urls.push(url);
        if (url.startsWith("/api/admin/stats/timeseries?")) return new Response(JSON.stringify({ points: [] }));
        const hidden = url.includes("excludeBackground=true");
        const functions = hidden ? [fn("todos:add", 3)] : [fn("todos:add", 4), fn("todos:cleanup", 9)];
        return new Response(JSON.stringify({ since: 0, functions, overview }));
      }),
    );
    localStorage.clear();
    background.hidden = false;
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(target.textContent).toContain("todos:cleanup");

    const toggle = target.querySelector<HTMLInputElement>("[data-testid=hide-background]")!;
    toggle.click();
    await settle();
    expect(target.textContent).not.toContain("todos:cleanup");
    expect(target.textContent).toContain("background jobs hidden");
    expect(urls.filter((u) => u.includes("excludeBackground=true")).map((u) => u.split("?")[0])).toEqual([
      "/api/admin/stats",
      "/api/admin/stats/timeseries",
    ]);
    expect(localStorage.getItem("rxferrix.dashboard.hideBackground")).toBe("1");
    background.hidden = false;
    expect(localStorage.getItem("rxferrix.dashboard.hideBackground")).toBeNull();
  });

  it("ranks the queries and mutations by p95 and links to their slow calls", async () => {
    const overview = {
      now: Date.now(), startedAt: Date.now() - 1000, version: "0.1.0", dev: false, ts: 42, commitTime: Date.now(),
      tables: 3, documents: 10, registeredFunctions: 5, sockets: 0, subscriptions: 0, droppedLogEntries: 0,
      files: [], commitsPerSecond: 0, queueDepth: 0, runningJobs: 0, metricsEnabled: false,
    };
    const fn = (path: string, kind: string, p95Us: number, maxUs: number) => ({
      path, kind, calls: 10, errors: 0, userErrors: 0, serverErrors: 0, p50Us: 100, p95Us, maxUs,
    });
    const functions = [
      fn("todos:list", "query", 2_000, 3_000),
      fn("todos:add", "mutation", 250_000, 1_200_000),
      fn("todos:search", "query", 2_000, 9_000),
      fn("mail:send", "action", 5_000_000, 6_000_000),
      fn("_system/tables:list", "query", 9_000_000, 9_000_000),
    ];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) =>
        url.startsWith("/api/admin/stats/timeseries?")
          ? new Response(JSON.stringify({ points: [] }))
          : new Response(JSON.stringify({ since: 0, functions, overview })),
      ),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Overview, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const table = target.querySelector("[data-testid=slowest-functions]")!;
    const rows = [...table.querySelectorAll("tbody tr")].map((r) => [...r.querySelectorAll("td")].map((td) => td.textContent?.trim()));
    // Actions and system functions are left out; ties on p95 go to the slower max.
    expect(rows).toEqual([
      ["todos:add", "mutation", "10", "100µs", "250ms", "1.20s", "", "Slow calls →"],
      ["todos:search", "query", "10", "100µs", "2.0ms", "9.0ms", "", "Slow calls →"],
      ["todos:list", "query", "10", "100µs", "2.0ms", "3.0ms", "", "Slow calls →"],
    ]);
    // The bars share one scale: the slowest p95 fills the track.
    const bars = [...table.querySelectorAll<HTMLElement>(".range .p95")].map((b) => b.style.width);
    expect(bars).toEqual(["100%", "0.8%", "0.8%"]);
    const slowCalls = table.querySelector("tbody tr td.action a")!.getAttribute("href");
    expect(slowCalls).toBe("/_/logs?fn=todos%3Aadd&minUs=250000");
  });
});

describe("Logs page", () => {
  it("shows only the calls at least as slow as asked", async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        urls.push(url);
        if (url.startsWith("/api/admin/logs/stream")) return new Response("event: ready\ndata: {}\n\n");
        return new Response(JSON.stringify({ entries: [] }));
      }),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    const route = { page: "logs" as const, rest: [], params: new URLSearchParams("fn=todos:add&minUs=250000") };
    mounted = mount(Logs, { target, props: { route }, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    const select = target.querySelector<HTMLSelectElement>("select[aria-label=Duration]")!;
    expect(select.selectedOptions[0]?.textContent).toBe("≥ 250ms");
    expect(target.textContent).toContain("No executions took 250ms or longer");
    const query = (u: string) => new URLSearchParams(u.split("?")[1]);
    const history = urls.find((u) => u.startsWith("/api/admin/logs?"))!;
    expect(query(history).get("minDurationUs")).toBe("250000");
    expect(query(history).get("path")).toBe("todos:add");
    expect(query(urls.find((u) => u.startsWith("/api/admin/logs/stream"))!).get("minDurationUs")).toBe("250000");

    select.value = "1000000";
    select.dispatchEvent(new Event("change", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 300));
    await settle();
    expect(query(urls.filter((u) => u.startsWith("/api/admin/logs?")).at(-1)!).get("minDurationUs")).toBe("1000000");
    select.value = "";
    select.dispatchEvent(new Event("change", { bubbles: true }));
    await new Promise((r) => setTimeout(r, 300));
    await settle();
    expect(query(urls.filter((u) => u.startsWith("/api/admin/logs?")).at(-1)!).has("minDurationUs")).toBe(false);
  });

  it("starts filtered to the outcome in ?outcome= (the Overview's error counts link here)", async () => {
    const urls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string) => {
        urls.push(url);
        if (url.startsWith("/api/admin/logs/stream")) return new Response("event: ready\ndata: {}\n\n");
        return new Response(JSON.stringify({ entries: [] }));
      }),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    const route = { page: "logs" as const, rest: [], params: new URLSearchParams("fn=orders:pay&outcome=serverError") };
    mounted = mount(Logs, { target, props: { route }, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(target.querySelector<HTMLSelectElement>("select[aria-label=Outcome]")!.value).toBe("serverError");
    const history = urls.find((u) => u.startsWith("/api/admin/logs?"))!;
    expect(new URLSearchParams(history.split("?")[1]).get("outcome")).toBe("serverError");
  });
});

describe("Clearing the logs", () => {
  const entry = {
    id: 1, timestamp: 1, path: "todos:add", kind: "mutation", identity: null, durationUs: 5, outcome: "success", error: null, logLines: [],
    args: "{}", argsTruncated: false,
  };
  let entries: unknown[];
  let deletes: string[];
  let deleted: number | null;
  let clearing: boolean;
  const toast = vi.fn();

  async function open(params: string) {
    entries = [entry];
    deletes = [];
    deleted = 1;
    clearing = false;
    toast.mockClear();
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        if (init?.method === "DELETE") {
          deletes.push(url);
          if (deleted !== null) entries = [];
          return new Response(JSON.stringify(deleted === null ? { deleted, upTo: 7 } : { deleted }));
        }
        if (url.startsWith("/api/admin/logs/stream")) return new Response("event: ready\ndata: {}\n\n");
        return new Response(JSON.stringify({ entries, clearing }));
      }),
    );
    const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast };
    const route = { page: "logs" as const, rest: [], params: new URLSearchParams(params) };
    mounted = mount(Logs, { target, props: { route }, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(target.querySelectorAll("[data-testid=logs] tbody tr")).toHaveLength(1);
  }

  it("deletes everything once confirmed, and empties the list", async () => {
    const confirm = vi.fn((_: string) => false);
    vi.stubGlobal("confirm", confirm);
    await open("outcome=success");
    button("Clear logs").click();
    await settle();
    expect(deletes).toEqual([]);
    expect(confirm.mock.calls[0]![0]).toContain("every function");

    confirm.mockReturnValue(true);
    button("Clear logs").click();
    await settle();
    expect(deletes).toEqual(["/api/admin/logs"]);
    expect(target.querySelector("[data-testid=logs]")).toBeNull();
    expect(toast).toHaveBeenCalledWith("Deleted 1 log entry");
  });

  it("deletes only the function shown", async () => {
    const confirm = vi.fn((_: string) => true);
    vi.stubGlobal("confirm", confirm);
    await open("fn=todos:add");
    button("Clear function logs").click();
    await settle();
    expect(confirm.mock.calls[0]![0]).toContain("every logged call of todos:add?");
    expect(deletes).toEqual(["/api/admin/logs?path=todos%3Aadd"]);
  });

  it("empties the list once the server has deleted in the background", async () => {
    vi.stubGlobal("confirm", vi.fn(() => true));
    await open("fn=todos:add");
    deleted = null;
    clearing = true;
    button("Clear function logs").click();
    await settle();
    expect(toast).toHaveBeenCalledWith(expect.stringContaining("Still deleting in the background"));
    expect(target.querySelectorAll("[data-testid=logs] tbody tr")).toHaveLength(1);
    expect(button("Clearing…").disabled).toBe(true);

    entries = [];
    await vi.waitFor(() => expect(toast).toHaveBeenCalledWith("Deleted the logged calls of todos:add"), { timeout: 4000 });
    await settle();
    expect(vi.mocked(fetch).mock.calls.some(([url]) => String(url).includes("beforeId=8"))).toBe(true);
    expect(target.querySelector("[data-testid=logs]")).toBeNull();
    expect(button("Clear function logs").disabled).toBe(false);
  });

  it("says when the server stopped deleting in the background", async () => {
    vi.stubGlobal("confirm", vi.fn(() => true));
    await open("fn=todos:add");
    deleted = null;
    button("Clear function logs").click();
    await vi.waitFor(() => expect(toast).toHaveBeenCalledWith(expect.stringContaining("Not all logged calls of todos:add"), "error"), {
      timeout: 4000,
    });
    await settle();
    expect(button("Clear function logs").disabled).toBe(false);
  });
});

describe("Analytics page", () => {
  const ctx = { auth: { getAccessToken: async () => "token" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
  const status = {
    enabled: true, state: "ready", detail: null, appliedTs: 9, latestTs: 9, appliedTime: 1, lagMs: 0, sizeBytes: 1 << 20, rowsApplied: 30, rebuilds: 1,
    tables: [{ name: "orders", rows: 30, columns: [{ name: "_id", typeName: "VARCHAR" }, { name: "amount", typeName: "DOUBLE" }], mismatches: { amount: 2 } }],
    rebuilding: { reason: "its shape changed", full: false, tables: ["orders"], documentsCopied: 12, frozen: false },
    queries: { queries: 5, failed: 1, timeouts: 0, unavailable: 0, exports: 2, exportsFailed: 0, slow: 1 },
  };

  beforeEach(() => localStorage.clear());

  it("says so when analytics are off", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ enabled: false }))));
    mounted = mount(Analytics, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(target.textContent).toContain("Analytics are off");
  });

  it("runs a query and shows the rows, or the error", async () => {
    const bodies: unknown[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        if (url === "/api/admin/olap") return new Response(JSON.stringify(status));
        const body = JSON.parse(init!.body as string) as { sql: string };
        bodies.push(body);
        if (body.sql.startsWith("DELETE")) {
          return new Response(JSON.stringify({ status: "error", errorMessage: "Analytics queries run exactly one SELECT statement", errorData: { code: "olap_query_failed" } }), { status: 400 });
        }
        return new Response(JSON.stringify({ columns: [{ name: "n", typeName: "BIGINT" }, { name: "tags", typeName: "LIST" }, { name: "note", typeName: "VARCHAR" }], rows: [{ n: 30, tags: ["a"], note: null }], asOfTs: 9 }));
      }),
    );
    mounted = mount(Analytics, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    await settle();
    expect(target.querySelector("[data-testid=olap-status]")?.textContent).toContain("ready");
    expect(target.querySelector("[data-testid=olap-queries]")?.textContent?.replace(/\s+/g, " ")).toContain("5 queries, 1 failed, 1 slow · 2 exports");
    const rebuilding = target.querySelector("[data-testid=olap-rebuilding]")?.textContent?.replace(/\s+/g, " ") ?? "";
    expect(rebuilding).toContain("Rebuilding orders (its shape changed): 12 documents copied.");
    expect(rebuilding).toContain("Queries read the current tables meanwhile.");
    expect(target.querySelector("[data-testid=olap-mismatches]")?.textContent).toContain("2");
    // A table's "query" link fills the editor.
    button("query").click();
    flushSync();
    const editor = target.querySelector<HTMLTextAreaElement>("textarea[aria-label=SQL]")!;
    expect(editor.value).toBe("SELECT * FROM orders LIMIT 100");
    type(editor, "SELECT count(*) AS n FROM orders");
    button("Run").click();
    await settle();
    expect(bodies.at(-1)).toEqual({ sql: "SELECT count(*) AS n FROM orders", params: [] });
    const results = target.querySelector("[data-testid=olap-results]")!;
    expect(results.querySelector("thead")?.textContent).toContain("BIGINT");
    expect([...results.querySelectorAll("tbody td")].map((td) => td.textContent)).toEqual(["30", '["a"]', "null"]);
    expect(target.querySelector("[data-testid=olap-summary]")?.textContent).toContain("1 rows · as of commit 9");
    expect(localStorage.getItem("rxferrix.analytics.sql")).toBe("SELECT count(*) AS n FROM orders");

    type(editor, "DELETE FROM orders");
    button("Run").click();
    await settle();
    expect(target.querySelector("[data-testid=olap-error]")?.textContent).toContain("exactly one SELECT");
  });
});

describe("Login page", () => {
  it("asks for a code when the administrator has two-factor authentication", async () => {
    const signInAsAdmin = vi.fn(async () => ({ mfaRequired: true as const, mfaToken: "mfa-1", methods: ["totp"] }));
    const verifyMfa = vi.fn(async (_token: string, code: string) => {
      if (code !== "123456") throw new RxFerrixError("The code is not valid", { code: "invalid_mfa_code" });
    });
    const ctx = { auth: { signInAsAdmin, verifyMfa }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Login, { target, context: new Map<unknown, unknown>([[DASHBOARD_CONTEXT, ctx]]) });
    type(target.querySelector<HTMLInputElement>("input[type=email]")!, "admin@example.com");
    type(target.querySelector<HTMLInputElement>("input[type=password]")!, "pw");
    target.querySelector("form")!.requestSubmit();
    await settle();
    expect(signInAsAdmin).toHaveBeenCalledWith({ email: "admin@example.com", password: "pw" });
    expect(target.textContent).toContain("Two-factor authentication");
    expect(target.querySelector("input[type=password]")).toBeNull();

    const codeInput = target.querySelector<HTMLInputElement>("input[autocomplete=one-time-code]")!;
    type(codeInput, "000000");
    target.querySelector("form")!.requestSubmit();
    await settle();
    expect(verifyMfa).toHaveBeenCalledWith("mfa-1", "000000");
    expect(target.querySelector("[role=alert]")?.textContent).toBe("The code is not valid");

    type(codeInput, "123456");
    target.querySelector("form")!.requestSubmit();
    await settle();
    expect(verifyMfa).toHaveBeenLastCalledWith("mfa-1", "123456");
    expect(target.querySelector("[role=alert]")).toBeNull();

    // "Start over" returns to the password form.
    button("Start over").click();
    flushSync();
    expect(target.querySelector("input[type=password]")).not.toBeNull();
  });
});

describe("Account page", () => {
  it("walks through enabling two-factor authentication and shows the recovery codes once", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const status = { enabled: false, pending: false, recoveryCodesLeft: 0, methods: [] as string[] };
    const auth = {
      getMfaStatus: vi.fn(async () => ({ ...status })),
      setupTotp: vi.fn(async ({ password }: { password?: string }) => {
        if (password !== "pw") throw new RxFerrixError("The password is not correct", { code: "invalid_current_password" });
        return { secret: "JBSWY3DPEHPK3PXP", uri: "otpauth://totp/x", qrSvg: "<svg data-testid='qr'></svg>" };
      }),
      confirmTotp: vi.fn(async (code: string) => {
        if (code !== "123456") throw new RxFerrixError("The code is not valid", { code: "invalid_mfa_code" });
        Object.assign(status, { enabled: true, recoveryCodesLeft: 8, methods: ["totp"] });
        return { recoveryCodes: ["aaaaa-bbbbb", "ccccc-ddddd"] };
      }),
      disableMfa: vi.fn(async () => {
        Object.assign(status, { enabled: false, recoveryCodesLeft: 0, methods: [] });
      }),
      regenerateRecoveryCodes: vi.fn(),
    };
    const toast = vi.fn();
    const ctx = { auth, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast };
    mounted = mount(Account, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    await settle();
    const mfa = () => target.querySelector("[data-testid=mfa]")!.textContent?.replace(/\s+/g, " ") ?? "";
    expect(mfa()).toContain("off");

    button("Turn on…").click();
    await settle();
    const dialog = () => document.querySelector("dialog")!;
    type(dialog().querySelector<HTMLInputElement>("input[type=password]")!, "wrong");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.trim() === "Continue")!.click();
    await settle();
    expect(dialog().querySelector("[role=alert]")?.textContent).toBe("The password is not correct");
    type(dialog().querySelector<HTMLInputElement>("input[type=password]")!, "pw");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.trim() === "Continue")!.click();
    await settle();
    expect(auth.setupTotp).toHaveBeenLastCalledWith({ password: "pw" });
    expect(dialog().querySelector("[data-testid=qr]")).not.toBeNull();
    expect(dialog().textContent).not.toContain("JBSWY3DPEHPK3PXP");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.includes("Show the key"))!.click();
    flushSync();
    expect(dialog().textContent).toContain("JBSWY3DPEHPK3PXP");

    type(dialog().querySelector<HTMLInputElement>("input[autocomplete=one-time-code]")!, "123456");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.trim() === "Turn on")!.click();
    await settle();
    expect(auth.confirmTotp).toHaveBeenCalledWith("123456");
    const codes = [...dialog().querySelectorAll("[data-testid=recovery-codes] li")].map((li) => li.textContent);
    expect(codes).toEqual(["aaaaa-bbbbb", "ccccc-ddddd"]);
    expect(toast).toHaveBeenCalledWith("Two-factor authentication is on: your next sign-in needs a code");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.trim() === "I saved them")!.click();
    await settle();
    expect(document.querySelector("dialog")).toBeNull();
    expect(mfa()).toContain("on");
    expect(mfa()).toContain("Recovery codes left: 8");

    // Turning off asks for a code.
    button("Turn off…").click();
    await settle();
    type(dialog().querySelector<HTMLInputElement>("input[autocomplete=one-time-code]")!, "aaaaa-bbbbb");
    [...dialog().querySelectorAll("button")].find((b) => b.textContent?.trim() === "Turn off")!.click();
    await settle();
    expect(auth.disableMfa).toHaveBeenCalledWith("aaaaa-bbbbb");
    expect(mfa()).toContain("off");
    client.close();
  });
});

describe("Account sessions", () => {
  it("lists the administrator's sessions and revokes another one", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const toast = vi.fn();
    const auth = { getMfaStatus: vi.fn(async () => ({ enabled: false, pending: false, recoveryCodesLeft: 0, methods: [] })) };
    const ctx = { auth, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast };
    vi.stubGlobal("confirm", () => true);
    // The page's clock ticks with setInterval; fake it (and Date) but not setTimeout, which `settle` uses.
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "Date"] });
    mounted = mount(Account, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const added = server
      .drain()
      .flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []))
      .filter((m) => m.type === "Add");
    const listId = added.find((m) => m.udfPath === "_system/dashboard:my_sessions")!.queryId;
    const now = Date.now();
    const session = (id: string, current: boolean, userAgent: string | null) => ({
      _id: id,
      _creationTime: now - 3_600_000,
      expiresAt: now + 86_400_000,
      lastUsedAt: now - 60_000,
      userAgent,
      ip: "203.0.113.7",
      expired: false,
      current,
    });
    server.transition({ querySet: 1, ts: 1 }, [
      {
        type: "QueryUpdated",
        queryId: listId,
        value: [
          session("s-here", true, "Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0"),
          session("s-other", false, "curl/8.10.1"),
        ],
      },
    ]);
    await settle();
    const rows = [...target.querySelectorAll("[data-testid=account-sessions] li")];
    expect(rows.map((r) => r.querySelector(".client")!.textContent!.replace(/\s+/g, " ").trim())).toEqual([
      "Firefox on Linux this browser",
      "curl/8.10.1",
    ]);
    // This browser's own session has no Revoke button: signing out ends it.
    expect(rows[0]!.querySelector("button")).toBeNull();
    expect(rows[1]!.textContent).toContain("203.0.113.7");

    rows[1]!.querySelector("button")!.click();
    await settle();
    const revoke = server.drain().find((m) => m.type === "Mutation")!;
    expect(revoke).toMatchObject({ udfPath: "_system/dashboard:revoke_session", args: { session: "s-other" } });
    if (revoke.type !== "Mutation") throw new Error("unreachable");
    server.push({ type: "MutationResponse", requestId: revoke.requestId, success: true, result: null, ts: 2 });
    server.transition({ ts: 2 });
    await settle();
    expect(toast).toHaveBeenCalledWith("Session revoked: that browser was signed out");
    // The live list drops the revoked session.
    server.transition({ querySet: 1, ts: 3 }, [
      { type: "QueryUpdated", queryId: listId, value: [session("s-here", true, null)] },
    ]);
    await settle();
    const left = [...target.querySelectorAll("[data-testid=account-sessions] li")];
    expect(left).toHaveLength(1);
    expect(left[0]!.textContent).toContain("this browser");
    expect(target.querySelector("[data-testid=account-sessions] li button")).toBeNull();

    // A session whose expiry passes while the page is open shows as expired without the query rerunning.
    {
      server.transition({ querySet: 1, ts: 4 }, [
        {
          type: "QueryUpdated",
          queryId: listId,
          value: [session("s-here", true, null), { ...session("s-old", false, null), expiresAt: Date.now() + 10_000 }],
        },
      ]);
      await settle();
      const old = () => target.querySelectorAll("[data-testid=account-sessions] li")[1]!;
      expect(old().textContent).not.toContain("expired");
      vi.advanceTimersByTime(30_000);
      flushSync();
      expect(old().classList.contains("expired")).toBe(true);
      expect(old().textContent).toContain("expired");
    }
    client.close();
  });
});

describe("User sessions", () => {
  it("shows a session as expired once its expiry passes, without the query rerunning", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const ctx = { auth: {}, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    // The clock ticks with setInterval; fake it (and Date) but not setTimeout, which `settle` uses.
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval", "Date"] });
    mounted = mount(UserSessions, {
      target,
      props: { user: "u1" },
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const add = server
      .drain()
      .flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []))
      .find((m) => m.type === "Add" && m.udfPath === "_system/dashboard:user_sessions")!;
    if (add.type !== "Add") throw new Error("unreachable");
    expect(add.args).toEqual({ user: "u1" });
    const now = Date.now();
    const session = (id: string, expiresAt: number) => ({
      _id: id,
      _creationTime: now - 3_600_000,
      expiresAt,
      lastUsedAt: now - 60_000,
      userAgent: null,
      ip: null,
      expired: false,
      impersonatedBy: null,
    });
    server.transition({ querySet: 1, ts: 1 }, [
      { type: "QueryUpdated", queryId: add.queryId, value: [session("s-long", now + 86_400_000), session("s-soon", now + 10_000)] },
    ]);
    await settle();
    const rows = () => [...target.querySelectorAll("[data-testid=sessions] tbody tr")];
    expect(rows().map((r) => r.classList.contains("expired"))).toEqual([false, false]);
    expect(rows()[1]!.textContent).not.toContain("expired");

    vi.advanceTimersByTime(30_000);
    flushSync();
    expect(rows().map((r) => r.classList.contains("expired"))).toEqual([false, true]);
    expect(rows()[1]!.textContent).toContain("expired");
    client.close();
  });
});

describe("Functions page", () => {
  const MODULES = 200;
  const COUNT = 3000;
  const summary = (path: string, system = false) => ({
    path, kind: "query", visibility: "public", system, argsTs: `Args of ${path}`, outputTs: "null",
  });
  const pathOf = (i: number) => `mod${String(Math.floor(i / (COUNT / MODULES))).padStart(3, "0")}:fn${String(i).padStart(4, "0")}`;
  let client: RxFerrixClient;

  // jsdom has no layout: every element would be 0px high.
  beforeEach(() => void vi.spyOn(Element.prototype, "clientHeight", "get").mockReturnValue(800));
  afterEach(() => {
    vi.restoreAllMocks();
    client.close();
  });

  /** The page with `COUNT` functions in `MODULES` modules and a system one; `fn` selected. */
  async function open(fn?: string) {
    const server = new FakeServer();
    client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    vi.stubGlobal("fetch", vi.fn(async () => new Response("{}", { status: 500 })));
    const ctx = { auth: { getAccessToken: async () => "t" }, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Functions, {
      target,
      props: { route: { page: "functions", segments: [], params: new URLSearchParams(fn ? { fn } : {}) } as never },
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const added = server.drain().flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []));
    const query = added.find((m) => m.type === "Add" && m.udfPath === "_system/dashboard:functions")!;
    const functions = [summary("_system/dashboard:me", true), ...Array.from({ length: COUNT }, (_, i) => summary(pathOf(i)))];
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: query.queryId, value: functions, logLines: [] }]);
    await settle();
  }

  const names = () => [...target.querySelectorAll("aside li a .fname")].map((e) => e.textContent);
  const scroller = () => target.querySelector<HTMLElement>("aside .scroller")!;
  function scrollTo(top: number) {
    scroller().scrollTop = top;
    scroller().dispatchEvent(new Event("scroll"));
    flushSync();
  }

  it("renders only the functions in view of a long list, and keeps the list's height", async () => {
    await open();
    expect(target.querySelector(".library-head .badge")!.textContent).toBe(String(COUNT));
    const rows = () => target.querySelectorAll("aside li").length;
    expect(rows()).toBeGreaterThan(800 / 36);
    expect(rows()).toBeLessThan(60);
    expect(names()[0]).toBe("fn0000");
    expect(target.querySelector("aside h3")!.textContent).toBe("mod000");

    const height = () => {
      const ul = target.querySelector<HTMLElement>("aside ul")!;
      return parseFloat(ul.style.paddingTop) + parseFloat(ul.style.paddingBottom) + rows() * 36;
    };
    expect(height()).toBe((COUNT + MODULES) * 36);
    scrollTo((COUNT + MODULES) * 36);
    expect(names().at(-1)).toBe("fn2999");
    expect(names()).not.toContain("fn0000");
    expect(rows()).toBeLessThan(60);
    expect(height()).toBe((COUNT + MODULES) * 36);
  });

  it("finds a function far down the list, from its top", async () => {
    await open();
    scrollTo(50_000);
    type(target.querySelector<HTMLInputElement>("aside input")!, "FN2500");
    await settle();
    expect(scroller().scrollTop).toBe(0);
    expect(names()).toEqual(["fn2500"]);
    expect(target.querySelector("aside h3")!.textContent).toBe("mod166");
  });

  it("shows the top of the list again after a search without matches", async () => {
    await open();
    scrollTo(50_000);
    const search = target.querySelector<HTMLInputElement>("aside input")!;
    type(search, "nothing like it");
    await settle();
    expect(target.textContent).toContain("Nothing matches the search.");
    type(search, "");
    await settle();
    expect(names()[0]).toBe("fn0000");
  });

  it("opens a function that is not in view", async () => {
    await open(pathOf(2500));
    expect(names()).not.toContain("fn2500");
    expect(target.querySelector("h1")!.textContent).toBe(pathOf(2500));
    expect(target.querySelector("pre.ts")!.textContent).toBe(`Args of ${pathOf(2500)}`);
  });
});

describe("Audit page", () => {
  let server: FakeServer;
  let client: RxFerrixClient;
  let ts = 0;
  let querySet = 0;

  beforeEach(async () => {
    server = new FakeServer();
    ts = 0;
    client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const ctx = { auth: {}, tables: [], documents: () => undefined, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Audit, {
      target,
      props: { route: { page: "audit", rest: [], params: new URLSearchParams({ admin: "adm1", action: "settings_update" }) } as never },
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
  });
  afterEach(() => client.close());

  /** Answer the audit queries sent since the last call with `page`; returns how many asked for a new page. */
  async function answer(page: unknown[], isDone = false): Promise<number> {
    let asked = 0;
    const updates = [];
    for (const m of server.drain()) {
      if (m.type !== "ModifyQuerySet") continue;
      querySet = m.newVersion;
      for (const q of m.modifications) {
        if (q.type !== "Add" || q.udfPath !== "_system/audit:list") continue;
        const { cursor, endCursor } = (q.args as unknown as { paginationOpts: { cursor: string | null; endCursor?: string | null } }).paginationOpts;
        // With an end: a page that is shown already, subscribed again up to where its successor starts.
        const pinned = endCursor != null;
        if (!pinned) asked++;
        const value = { page: pinned ? [] : page, isDone: !pinned && isDone, continueCursor: endCursor ?? `after-${cursor ?? "start"}` };
        updates.push({ type: "QueryUpdated" as const, queryId: q.queryId, value: value as never, logLines: [] });
      }
    }
    if (updates.length > 0) server.transition({ querySet, ts: ++ts }, updates);
    await settle();
    return asked;
  }
  const rows = () => target.querySelectorAll("[data-testid=audit] tbody tr").length;
  const entry = {
    _id: "e1", _creationTime: 1, admin: "adm1", adminEmail: null, action: "settings_update", targetTable: null, targetId: null,
    before: null, after: null, details: null, at: 1,
  };

  it("looks further back when a page has no match, and shows what it finds", async () => {
    for (let i = 0; i < 3; i++) {
      expect(await answer([])).toBe(1);
      expect(target.textContent).toContain("Searching older entries…");
      expect(target.textContent).not.toContain("No entries match");
    }
    expect(await answer([entry], true)).toBe(1);
    expect(rows()).toBe(1);
  });

  it("says there is no match only at the end of the log", async () => {
    await answer([]);
    await answer([], true);
    expect(target.textContent).toContain("No entries match these filters");
  });

  it("stops after a while and goes on when asked", async () => {
    let asked = 0;
    for (let n = await answer([]); n > 0; n = await answer([])) asked += n;
    expect(asked).toBe(21); // the first page and 20 more
    expect(target.textContent).toContain("No matches so far");
    button("Keep searching").click();
    await settle();
    expect(await answer([entry], true)).toBe(1);
    expect(rows()).toBe(1);
  });
});

describe("Migrations page", () => {
  it("shows progress against the polled document count, once there is one", async () => {
    const server = new FakeServer();
    const client = new RxFerrixClient("http://localhost:3210", { webSocketConstructor: server.WebSocket, unsavedChangesWarning: false });
    const documents = (table: string) => (table === "todos" ? 200 : undefined);
    const ctx = { auth: {}, tables: [], documents, tableByNumber: () => undefined, toast: vi.fn() };
    mounted = mount(Migrations, {
      target,
      context: new Map<unknown, unknown>([
        [Symbol.for("@rxferrix/svelte:client"), client],
        [DASHBOARD_CONTEXT, ctx],
      ]),
    });
    server.open();
    await settle();
    const added = server.drain().flatMap((m) => (m.type === "ModifyQuerySet" ? m.modifications : []));
    const query = added.find((m) => m.type === "Add" && m.udfPath === "_system/dashboard:migrations")!;
    const migration = (name: string, table: string) => ({
      name, table, declared: true, batchSize: 50, after: [], state: "running", processed: 50, changed: 50, startedAt: 1, finishedAt: null,
      error: null, failedDocument: null, schemaCheck: null, tableMigrating: false, onRead: false, validated: null,
    });
    const value = [migration("0001_a", "todos"), migration("0002_b", "uncounted")];
    server.transition({ querySet: 1, ts: 1 }, [{ type: "QueryUpdated", queryId: query.queryId, value, logLines: [] }]);
    await settle();
    const progress = [...target.querySelectorAll("tbody td.prog")].map((td) => td.textContent?.trim());
    expect(progress).toEqual(["50 / 200 documents · 25%", "50 documents"]);
    client.close();
  });
});
