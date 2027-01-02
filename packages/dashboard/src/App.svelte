<script lang="ts">
  import { RxFerrixClient, getAuth } from "@rxferrix/client";
  import { setupRxFerrix, useAuth, useConnectionState, useQuery } from "@rxferrix/svelte";
  import { API_ROOT, fetchOrgsStatus, fetchServers, fetchTableDocuments } from "./lib/admin.js";
  import { dashboard, type TableSummary } from "./lib/api.js";
  import { poll } from "./lib/clock.svelte.js";
  import { setDashboard } from "./lib/context.js";
  import { BASE, href, link, ORG, rootOf, router, type Page } from "./lib/router.svelte.js";
  import { theme } from "./lib/theme.svelte.js";
  import { type Command } from "./lib/commands.js";
  import CommandPalette from "./components/CommandPalette.svelte";
  import Icon, { type IconName } from "./components/Icon.svelte";
  import Audit from "./pages/Audit.svelte";
  import Analytics from "./pages/Analytics.svelte";
  import Backups from "./pages/Backups.svelte";
  import Data from "./pages/Data.svelte";
  import Files from "./pages/Files.svelte";
  import Functions from "./pages/Functions.svelte";
  import Login from "./pages/Login.svelte";
  import Logs from "./pages/Logs.svelte";
  import Migrations from "./pages/Migrations.svelte";
  import Orgs from "./pages/Orgs.svelte";
  import Overview from "./pages/Overview.svelte";
  import Scheduler from "./pages/Scheduler.svelte";
  import Workflows from "./pages/Workflows.svelte";
  import Servers from "./pages/Servers.svelte";
  import Settings from "./pages/Settings.svelte";
  import Account from "./pages/Account.svelte";
  import Environment from "./pages/Environment.svelte";
  import Setup from "./pages/Setup.svelte";
  import Users from "./pages/Users.svelte";

  // Same origin: the dashboard is served by the rxferrix server at /_/. An org's database has its own URL there, with
  // the main one's sign-in.
  const client = new RxFerrixClient(location.origin + API_ROOT, { unsavedChangesWarning: false });
  setupRxFerrix(client);
  // Its own storage key, so an app served from the same origin keeps its user session separate.
  const rxferrixAuth = getAuth(client, { storageKey: `rxferrix.dashboard.auth:${location.origin}` });
  const auth = useAuth();
  const connection = useConnectionState();
  const isAdmin = $derived(auth.isAuthenticated && auth.isAdmin);
  const tables = useQuery(dashboard.tables, () => (isAdmin ? { counts: false } : "skip"));
  const me = useQuery(dashboard.me, () => (isAdmin && !ORG ? {} : "skip"));
  /** The app has a database per org. */
  let hasOrgs = $state(false);
  /** It is one of several servers that elect their primary. */
  let hasServers = $state(false);
  let noSuchOrg = $state(false);
  // A connection to an org that doesn't exist is refused without saying why, before anyone could sign in.
  if (ORG) fetch(`${API_ROOT}/api/health`).then((r) => (noSuchOrg = r.status === 404), () => {});
  $effect(() => {
    if (isAdmin && !ORG) fetchOrgsStatus(rxferrixAuth).then((status) => (hasOrgs = status !== null), () => {});
    if (isAdmin && !ORG) fetchServers(rxferrixAuth).then((status) => (hasServers = status !== null), () => {});
  });
  // Keep the tables subscribed on every page: the command palette lists them the moment it opens (a fresh
  // subscription would have none until its first result, and a table typed quickly would open another match).
  $effect(() => {
    void tables.data;
  });

  /** The pages that show document counts (Backups: in its table export and import). */
  const COUNT_PAGES: Page[] = ["overview", "data", "migrations", "backups"];
  let documents = $state.raw<Record<string, number>>({});
  const showsCounts = $derived(isAdmin && COUNT_PAGES.includes(router.route.page));
  $effect(() => {
    if (!showsCounts) return;
    return poll(5000, async (stopped) => {
      try {
        const next = await fetchTableDocuments(rxferrixAuth);
        if (!stopped() && next.documents) documents = next.documents;
      } catch {
        // The counts keep their last value; the connection dot shows a server that is gone.
      }
    });
  });

  let toasts = $state<{ id: number; message: string; kind: "info" | "error" }[]>([]);
  let nextToast = 0;

  setDashboard({
    auth: rxferrixAuth,
    get tables() {
      return tables.data;
    },
    documents: (table) => documents[table],
    tableByNumber(n: number): TableSummary | undefined {
      return tables.data?.find((t) => t.number === n);
    },
    toast(message, kind = "info") {
      const id = nextToast++;
      // At most 4 at a time: the oldest go first.
      toasts = [...toasts.slice(-3), { id, message, kind }];
      setTimeout(() => (toasts = toasts.filter((t) => t.id !== id)), kind === "error" ? 8000 : 3500);
    },
  });

  interface NavItem {
    page: Page;
    label: string;
    icon: IconName;
    /** Words the command palette also matches. */
    keywords?: string;
  }
  const allGroups: { label: string | null; items: NavItem[] }[] = [
    { label: null, items: [{ page: "overview", label: "Overview", icon: "overview", keywords: "stats home" }] },
    {
      label: "Build",
      items: [
        { page: "data", label: "Data", icon: "data", keywords: "tables documents" },
        { page: "functions", label: "Functions", icon: "functions", keywords: "runner latency charts" },
        { page: "logs", label: "Logs", icon: "logs", keywords: "executions tail" },
      ],
    },
    {
      label: "Manage",
      items: [
        { page: "users", label: "Users", icon: "users", keywords: "sessions auth impersonate" },
        { page: "orgs", label: "Orgs", icon: "orgs", keywords: "organizations tenants databases customers" },
        { page: "files", label: "Files", icon: "files", keywords: "storage uploads" },
        { page: "scheduler", label: "Scheduler", icon: "scheduler", keywords: "crons jobs workpools" },
        { page: "workflows", label: "Workflows", icon: "workflows", keywords: "steps durable events" },
      ],
    },
    {
      label: "Operate",
      items: [
        { page: "servers", label: "Servers", icon: "servers", keywords: "scale cluster machines add remove primary failover" },
        { page: "migrations", label: "Migrations", icon: "migrations", keywords: "schema" },
        { page: "backups", label: "Backups", icon: "backups", keywords: "export import restore" },
        { page: "analytics", label: "Analytics", icon: "analytics", keywords: "olap sql duckdb parquet csv" },
      ],
    },
    {
      label: "Admin",
      items: [
        { page: "environment", label: "Environment", icon: "environment", keywords: "env variables secrets api keys config" },
        { page: "settings", label: "Settings", icon: "settings", keywords: "smtp oauth cors redirect signups tokens" },
        { page: "audit", label: "Audit log", icon: "audit", keywords: "history changes" },
        { page: "account", label: "Account", icon: "account", keywords: "two-factor 2fa mfa authenticator totp recovery codes security sessions revoke devices" },
      ],
    },
  ];
  /** What only the main database has: accounts, settings, the analytics copy and the list of orgs. */
  const MAIN_PAGES: Page[] = ["users", "orgs", "servers", "analytics", "environment", "settings", "account"];
  const shown = (page: Page) => {
    if (ORG) return !MAIN_PAGES.includes(page);
    return (page !== "orgs" || hasOrgs) && (page !== "servers" || hasServers);
  };
  const groups = $derived(allGroups.map((g) => ({ ...g, items: g.items.filter((item) => shown(item.page)) })));
  const nav = $derived(groups.flatMap((g) => g.items));
  /** Alt+1…9, then Alt+0, open the pages in sidebar order. */
  const shortcutOf = (i: number) => (i < 9 ? `Alt+${i + 1}` : i === 9 ? "Alt+0" : undefined);

  const route = $derived(router.route);
  const live = $derived(connection.current.isWebSocketConnected);
  let palette = $state(false);
  /** On narrow screens the sidebar is a drawer behind the top bar's menu button; it closes on navigation. */
  let menu = $state(false);
  const current = $derived(nav.find((item) => item.page === route.page));
  $effect(() => {
    void route.page;
    menu = false;
  });

  const commands = $derived<Command[]>([
    ...nav.map((item, i) => ({
      id: `page:${item.page}`,
      label: item.label,
      group: "Page",
      keywords: item.keywords,
      shortcut: shortcutOf(i),
      run: () => router.navigate(href(item.page)),
    })),
    ...(tables.data ?? []).map((t) => ({
      id: `table:${t.name}`,
      label: t.name,
      group: t.system ? "System table" : "Table",
      keywords: `data ${t.name}`,
      run: () => router.navigate(href("data", [t.name])),
    })),
    ...(ORG
      ? [{ id: "cmd:orgs", label: "All orgs", group: "Command", keywords: "main database switch organization", run: () => location.assign(`${BASE}orgs`) }]
      : []),
    { id: "cmd:theme", label: "Switch theme (light, dark, system)", group: "Command", keywords: "dark mode", run: () => theme.cycle() },
    { id: "cmd:signout", label: "Sign out", group: "Command", keywords: "logout", run: () => void signOut() },
  ]);

  function onkeydown(e: KeyboardEvent) {
    if (!isAdmin) return;
    if ((e.ctrlKey || e.metaKey) && !e.altKey && e.key.toLowerCase() === "k") {
      e.preventDefault();
      palette = !palette;
      return;
    }
    // Alt+1…9 and Alt+0 switch pages (e.code: Alt+digit types other characters on some layouts).
    const digit = /^Digit(\d)$/.exec(e.code)?.[1] ?? (/^\d$/.test(e.key) ? e.key : null);
    if (e.altKey && !e.ctrlKey && !e.metaKey && digit !== null) {
      const item = nav[digit === "0" ? 9 : Number(digit) - 1];
      if (item) {
        e.preventDefault();
        router.navigate(href(item.page));
      }
    }
  }

  async function signOut() {
    await rxferrixAuth.signOut();
    router.navigate(href("overview"));
  }
</script>

<svelte:window {onkeydown} />

{#if route.page === "setup"}
  <Setup />
{:else if noSuchOrg}
  <div class="splash">
    <p>There is no org <strong>{ORG}</strong>.</p>
    <a href={`${BASE}orgs`}>All orgs</a>
  </div>
{:else if auth.isLoading}
  <div class="splash muted">Connecting…</div>
{:else if !auth.isAuthenticated}
  <Login />
{:else if !auth.isAdmin}
  <div class="splash">
    <p>This session is not an administrator session.</p>
    <button onclick={signOut}>Sign out</button>
  </div>
{:else}
  <div class="shell" class:menu-open={menu}>
    <header class="topbar">
      <button class="ghost menu-button" aria-label="Menu" aria-expanded={menu} onclick={() => (menu = !menu)}><Icon name="menu" size={20} /></button>
      <a class="brand" href={href("overview")} onclick={link} aria-label="RxFerrix overview"><span class="logo">F</span></a>
      <span class="topbar-title">{ORG ? `${ORG} · ` : ""}{current?.label ?? ""}</span>
      <span class="dot" class:on={live} title={live ? "Connected: views update live" : "Reconnecting…"}></span>
      <button class="ghost menu-button" aria-label="Go to…" onclick={() => (palette = true)}><Icon name="search" size={18} /></button>
    </header>
    <button class="scrim" aria-label="Close menu" tabindex="-1" onclick={() => (menu = false)}></button>
    <nav class="sidebar" aria-label="Dashboard">
      <a class="brand" href={href("overview")} onclick={link}><span class="logo">F</span><span>rxferrix<span class="brand-caption">Developer console</span></span></a>
{#if ORG}
        <div class="org" data-testid="org">
          <Icon name="orgs" size={14} /><a class="org-name" href={rootOf(ORG)} onclick={link} title={`The database of ${ORG}`}>{ORG}</a>
          <a class="org-all" href={`${BASE}orgs`}>All orgs</a>
        </div>
      {/if}
      <button class="palette-button" onclick={() => (palette = true)} title="Command palette">
        <span class="palette-label"><Icon name="search" size={14} />Go to…</span><kbd>Ctrl K</kbd>
      </button>
      <div class="groups">
        {#each groups as g, gi (gi)}
          {#if g.label}<div class="group-label" aria-hidden="true">{g.label}</div>{/if}
          <ul aria-label={g.label ?? "Home"}>
            {#each g.items as item (item.page)}
              {@const i = nav.indexOf(item)}
              <li>
                <a
                  href={href(item.page)}
                  onclick={link}
                  class:active={route.page === item.page}
                  aria-current={route.page === item.page ? "page" : undefined}
                  title={shortcutOf(i) ? `${item.label} (${shortcutOf(i)})` : item.label}
                >
                  <span class="icon"><Icon name={item.icon} /></span>{item.label}
                </a>
              </li>
            {/each}
          </ul>
        {/each}
      </div>
      <div class="foot">
        <div class="conn" title={live ? "Connected: views update live" : "Reconnecting…"}>
          <span class="dot" class:on={live}></span>{live ? "live" : "offline"}
        </div>
        {#if !ORG}
          <a class="who mono" href={href("account")} onclick={link} title="Signed in administrator: your account">
            {me.data?.email ?? ""}{#if me.data?.mfaEnabled}<span class="mfa" title="Two-factor authentication is on" aria-label="two-factor authentication on"> ⚿</span>{/if}
          </a>
        {/if}
        <div class="foot-actions">
          <button class="small theme" onclick={() => theme.cycle()} title="Theme: light, dark or system">
            <Icon name={theme.current === "system" ? "system" : theme.current === "dark" ? "moon" : "sun"} size={14} />{theme.current}
          </button>
          <button class="small" onclick={signOut}>Sign out</button>
        </div>
      </div>
    </nav>
    <main>
      {#if !shown(route.page) && ORG}
        <Overview />
      {:else if route.page === "data"}
        <Data {route} />
      {:else if route.page === "functions"}
        <Functions {route} />
      {:else if route.page === "logs"}
        <Logs {route} />
      {:else if route.page === "scheduler"}
        <Scheduler {route} />
      {:else if route.page === "workflows"}
        <Workflows {route} />
      {:else if route.page === "users"}
        <Users />
      {:else if route.page === "orgs"}
        <Orgs {route} />
      {:else if route.page === "servers"}
        <Servers />
      {:else if route.page === "files"}
        <Files {route} />
      {:else if route.page === "migrations"}
        <Migrations />
      {:else if route.page === "backups"}
        <Backups />
      {:else if route.page === "analytics"}
        <Analytics />
      {:else if route.page === "environment"}
        <Environment />
      {:else if route.page === "settings"}
        <Settings />
      {:else if route.page === "audit"}
        <Audit {route} />
      {:else if route.page === "account"}
        <Account />
      {:else}
        <Overview />
      {/if}
    </main>
  </div>
{/if}

{#if palette && isAdmin}
  <CommandPalette {commands} onclose={() => (palette = false)} />
{/if}

<div class="toasts" aria-live="polite">
  {#each toasts as t (t.id)}
    <div class="toast" class:error={t.kind === "error"} role={t.kind === "error" ? "alert" : "status"}><span class="toast-dot" aria-hidden="true"></span>{t.message}</div>
  {/each}
</div>

<style>
  .splash {
    height: 100%;
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 8px;
  }
  .shell {
    display: grid;
    grid-template-columns: 224px minmax(0, 1fr);
    height: 100%;
  }
  main {
    min-width: 0;
    height: 100%;
    overflow: hidden;
  }
  .sidebar {
    display: flex;
    flex-direction: column;
    border-right: 1px solid var(--border);
    background: var(--panel);
    padding: 20px 14px 14px;
    gap: 16px;
    min-height: 0;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 8px;
    font-weight: 700;
    font-size: 18px;
    letter-spacing: -0.035em;
    color: var(--text);
    padding: 4px 6px 8px;
    text-decoration: none;
  }
  .logo {
    display: inline-grid;
    place-items: center;
    width: 32px;
    height: 32px;
    border-radius: 9px;
    background: linear-gradient(160deg, color-mix(in srgb, var(--accent) 80%, white), var(--accent));
    box-shadow: inset 0 0 0 1px rgb(0 0 0 / 0.08);
    color: white;
    font-size: 17px;
  }
  .brand-caption {
    display: block;
    margin-top: 1px;
    color: var(--muted);
    font-size: 11px;
    font-weight: 400;
    letter-spacing: 0;
  }
  ul {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 1px;
  }
  .groups {
    display: flex;
    flex-direction: column;
    gap: 2px;
    overflow: auto;
    min-height: 0;
  }
  .group-label {
    font-size: 10.5px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    color: var(--faint);
    padding: 13px 10px 5px;
  }
  .org {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 8px 10px;
    border-radius: var(--radius);
    background: var(--accent-soft);
    color: var(--accent-text);
    font-size: 13px;
  }
  .org-name {
    flex: 1;
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    color: inherit;
    font-weight: 600;
  }
  .org-all {
    flex: none;
    color: inherit;
    font-size: 12px;
    text-decoration: underline;
  }
  .palette-button {
    justify-content: space-between;
    color: var(--muted);
    background: var(--panel-2);
    border-color: var(--border);
    font-size: 13px;
    padding-left: 10px;
    padding-right: 6px;
  }
  .palette-label {
    display: inline-flex;
    align-items: center;
    gap: 8px;
  }
  ul a {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 7px 10px;
    border-radius: var(--radius);
    color: var(--muted);
    text-decoration: none;
    font-size: 13px;
  }
  ul a:hover {
    background: var(--panel-2);
    text-decoration: none;
  }
  ul a.active {
    box-shadow: inset 3px 0 var(--accent);
    background: var(--accent-soft);
    color: var(--accent-text);
    font-weight: 600;
  }
  .icon {
    display: inline-flex;
    color: var(--muted);
  }
  a.active .icon {
    color: inherit;
  }
  .foot {
    margin-top: auto;
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding: 14px 4px 0;
    border-top: 1px solid var(--border);
    font-size: 12.5px;
  }
  .foot-actions {
    display: flex;
    gap: 6px;
  }
  .foot-actions button {
    flex: 1;
    min-width: 0;
    justify-content: center;
    color: var(--muted);
  }
  .foot-actions .theme {
    text-transform: capitalize;
  }
  .foot-actions button:hover:not(:disabled) {
    color: var(--text);
  }
  .conn {
    display: flex;
    align-items: center;
    gap: 6px;
    color: var(--muted);
  }
  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    background: var(--faint);
  }
  .dot.on {
    background: var(--ok);
  }
  .who {
    color: var(--muted);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    text-decoration: none;
  }
  .who:hover {
    color: var(--text);
  }
  .who .mfa {
    color: var(--ok);
  }
  .topbar,
  .scrim {
    display: none;
  }
  /* Phones and narrow windows: a top bar, and the sidebar slides in over the page. */
  @media (max-width: 760px) {
    .shell {
      grid-template-columns: 1fr;
      grid-template-rows: auto 1fr;
    }
    .topbar {
      display: flex;
      align-items: center;
      gap: 8px;
      padding: 6px 10px;
      border-bottom: 1px solid var(--border);
      background: var(--panel);
    }
    .topbar .brand {
      padding: 0;
    }
    .topbar-title {
      flex: 1;
      font-weight: 600;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .menu-button {
      font-size: 18px;
      width: 40px;
      height: 40px;
      justify-content: center;
      padding: 0;
    }
    .sidebar {
      position: fixed;
      inset: 0 auto 0 0;
      width: min(280px, 85vw);
      z-index: 50;
      transform: translateX(-100%);
      /* Hidden when closed, so its links are out of the tab order (after the slide-out finishes). */
      visibility: hidden;
      transition:
        transform 0.18s ease,
        visibility 0s 0.18s;
      box-shadow: var(--shadow);
      padding-bottom: max(12px, env(safe-area-inset-bottom));
    }
    .menu-open .sidebar {
      transform: none;
      visibility: visible;
      transition: transform 0.18s ease;
    }
    .menu-open .scrim {
      display: block;
      position: fixed;
      inset: 0;
      z-index: 40;
      border: 0;
      border-radius: 0;
      background: rgb(0 0 0 / 0.35);
    }
    .palette-button kbd {
      display: none;
    }
    ul a {
      padding: 9px 8px;
    }
    main {
      min-height: 0;
    }
  }
  .toasts {
    position: fixed;
    bottom: 16px;
    right: 16px;
    display: flex;
    flex-direction: column;
    align-items: flex-end;
    gap: 8px;
    max-width: min(360px, calc(100vw - 32px));
    z-index: 100;
    pointer-events: none;
  }
  .toast {
    display: flex;
    align-items: baseline;
    gap: 10px;
    background: var(--panel);
    border: 1px solid var(--border);
    box-shadow: var(--shadow);
    border-radius: 8px;
    padding: 9px 14px;
    max-width: 100%;
    font-size: 13px;
    pointer-events: auto;
    animation: toast-in 0.16s ease-out;
  }
  .toast-dot {
    flex: none;
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--ok);
    transform: translateY(-1px);
  }
  .toast.error {
    background: var(--err-soft);
    border-color: color-mix(in srgb, var(--err) 35%, var(--border));
    color: var(--err);
  }
  .toast.error .toast-dot {
    background: var(--err);
  }
  @keyframes toast-in {
    from {
      opacity: 0;
      transform: translateY(6px);
    }
  }
  @media (max-width: 760px) {
    .toasts {
      left: 12px;
      right: 12px;
      bottom: 12px;
      max-width: none;
      align-items: stretch;
      gap: 6px;
    }
    /* A phone shows the newest two: four would cover most of the screen. */
    .toast:nth-last-child(n + 3) {
      display: none;
    }
  }
  @media (prefers-reduced-motion: reduce) {
    .toast {
      animation: none;
    }
  }
</style>
