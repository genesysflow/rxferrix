<script lang="ts">
  import { useMutation, usePaginatedQuery, useQuery } from "@rxferrix/svelte";
  import { orgs, servers, type OrgsStatus, type OrgSummary, type ServerSummary } from "../lib/api.js";
  import { fetchOrgsStatus } from "../lib/admin.js";
  import { poll, ticking } from "../lib/clock.svelte.js";
  import { dashboardContext } from "../lib/context.js";
  import { errorText, formatRelative, formatTime } from "../lib/format.js";
  import { href, rootOf, router, type Route } from "../lib/router.svelte.js";
  import PageHeading from "../components/PageHeading.svelte";
  import Empty from "../components/Empty.svelte";

  /** The orgs of an app with a database per org (`_system/orgs:list`): each opens in a dashboard of its own. */
  let { route }: { route: Route } = $props();
  const ctx = dashboardContext();
  const search = $derived(route.params.get("q") ?? "");
  const list = usePaginatedQuery(orgs.list, () => ({ search: search || null }), { initialNumItems: 50 });
  let status = $state<OrgsStatus | null>(null);
  $effect(() =>
    poll(5000, async (stopped) => {
      const next = await fetchOrgsStatus(ctx.auth).catch(() => status);
      if (!stopped()) status = next;
    }),
  );
  const clock = ticking(1000);

  let typing: ReturnType<typeof setTimeout> | undefined;
  function onSearch(text: string) {
    clearTimeout(typing);
    typing = setTimeout(() => router.navigate(href("orgs", [], { q: text.trim() }), { replace: true }), 200);
  }
  $effect(() => () => clearTimeout(typing));

  // Only with several servers: which has what, and moving orgs between them.
  const fleet = useQuery(servers.list, () => ({}));
  const several = $derived((fleet.data?.length ?? 0) > 1);
  const moveTo = useMutation(servers.moveTo);
  const drain = useMutation(servers.drain);
  const removeServer = useMutation(servers.remove);
  /** A server that hasn't been heard of for this long gets no orgs (`SILENT_MS`). */
  const SILENT_MS = 30_000;
  const silent = (server: ServerSummary) => clock.now - server.seen > SILENT_MS;

  async function run(work: Promise<unknown>, done: string) {
    try {
      await work;
      ctx.toast(done);
    } catch (e) {
      ctx.toast(errorText(e), "error");
    }
  }

  function toggleDrain(server: ServerSummary) {
    const { name, orgs, draining } = server;
    if (!draining && !confirm(`Move all ${orgs} orgs off ${name}? They stay in use meanwhile.`)) return;
    void run(drain({ name, on: !draining }), draining ? `${name} may have orgs again` : `Moving the orgs off ${name}`);
  }

  function serverState(server: ServerSummary): { label: string; tone: string; help: string } {
    if (silent(server))
      return { label: "not there", tone: "serverError", help: `Last heard of ${formatRelative(server.seen, clock.now)}. Its orgs can't be used until it is back.` };
    if (server.draining)
      return { label: server.orgs ? "draining" : "drained", tone: "userError", help: "Its orgs are moved to others of its group, and it gets none." };
    return { label: "up", tone: "success", help: server.address ? `Other servers reach it at ${server.address}` : "The primary: it has the main database." };
  }

  function move(org: OrgSummary, select: HTMLSelectElement) {
    const to = select.value;
    select.value = "";
    if (to) void run(moveTo({ name: org.name, to }), `Moving ${org.name} to ${to}`);
  }

  function stateOf(org: OrgSummary): { label: string; help: string } {
    if (org.deleted) return { label: "deleting", help: "Its connections end, then its database and files are deleted." };
    if (org.open) return { label: "open", help: "In use, or used within the last few minutes." };
    if (org.used) return { label: "closed", help: "Opened again when it is used, or for its next job." };
    return { label: "new", help: "Its database is made when it is first used." };
  }
</script>

<div class="page">
  <header class="page-header">
    <PageHeading title="Orgs" description="Each org has a database of its own: its data, files, jobs, logs and backups." icon="orgs" />
    <input class="search" placeholder="Search by name" aria-label="Search orgs" value={search} oninput={(e) => onSearch(e.currentTarget.value)} />
  </header>
  <div class="body">
    {#if status}
      <p class="muted" data-testid="orgs-status">{status.open} of at most {status.maxOpen} databases open{several ? " on this server" : ""}</p>
    {/if}
    {#if several}
      <table class="grid collection servers" data-testid="servers">
        <thead>
          <tr><th>Server</th><th>Group</th><th>Orgs</th><th>Processors</th><th>State</th><th></th></tr>
        </thead>
        <tbody>
          {#each fleet.data ?? [] as server (server.name)}
            {@const state = serverState(server)}
            <tr>
              <td class="mono">{server.name}</td>
              <td>{server.group}</td>
              <td title={`${server.open} open`}>{server.orgs}{server.maxOrgs === null ? "" : ` of at most ${server.maxOrgs}`}</td>
              <td title={server.busiest.map((o) => `${o.name}: ${Math.round(o.load * 100)}%`).join("\n") || undefined}>
                <meter min="0" max="1" low="0.7" high="0.9" optimum="0" value={server.cpu} aria-label={`Processors of ${server.name}`}></meter>
                {Math.round(server.cpu * 100)}%
              </td>
              <td><span class={`badge ${state.tone}`} title={state.help}>{state.label}</span></td>
              <td class="actions">
                <button class="small" onclick={() => toggleDrain(server)}>{server.draining ? "Use again" : "Drain"}</button>
                {#if silent(server) && server.orgs === 0}
                  <button class="small" onclick={() => run(removeServer({ name: server.name }), `Forgot ${server.name}`)}>Forget</button>
                {/if}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    {/if}
    {#if list.error}
      <div class="alert" role="alert">{list.error.message}</div>
    {:else if list.isLoading && list.results.length === 0}
      <Empty title="Loading…" />
    {:else if list.results.length === 0}
      <Empty
        icon="orgs"
        title={search ? "No orgs match" : "No orgs yet"}
        hint={search ? "Search matches the start of the name." : "The app creates them with ctx.orgs.create(name)."}
      />
    {:else}
      <table class="grid collection" data-testid="orgs">
        <thead>
          <tr><th>Org</th><th>Database</th>{#if several}<th>Server</th>{/if}<th>Next job</th><th>Created</th></tr>
        </thead>
        <tbody>
          {#each list.results as org (org.name)}
            {@const state = stateOf(org)}
            <tr>
              <td class="mono">{#if org.deleted}{org.name}{:else}<a href={rootOf(org.name)}>{org.name}</a>{/if}</td>
              <td><span class="badge" class:success={org.open && !org.deleted} title={state.help}>{state.label}</span></td>
              {#if several}
                <td class="server">
                  <span class="mono">{org.server}</span>
                  {#if org.standby}
                    <span
                      class="badge"
                      title={org.inSync
                        ? `${org.standby} has every write, and gets the org if ${org.server} is gone.`
                        : `${org.standby} is getting a copy. Until it has everything, the org is down if ${org.server} is.`}
                    >{org.inSync ? `copy on ${org.standby}` : `copying to ${org.standby}`}</span>
                    {#if org.nextStandby}
                      <span class="badge" title={`${org.nextStandby} is getting the copy. ${org.standby} keeps it until then.`}>next on {org.nextStandby}</span>
                    {/if}
                  {/if}
                  {#if org.movingTo}
                    <span class="badge" title="It stays in use, but for a moment at the end.">moving to {org.movingTo}</span>
                  {:else}
                    {#if org.moveError}<span class="badge serverError" title={org.moveError}>not moved</span>{/if}
                    {#if !org.deleted}
                      <select aria-label={`Move ${org.name}`} onchange={(e) => move(org, e.currentTarget)}>
                        <option value="">Move to…</option>
                        {#each (fleet.data ?? []).filter((s) => s.name !== org.server) as server (server.name)}
                          <option value={server.name} disabled={silent(server)}>{server.name}{server.group === org.group ? "" : ` (${server.group})`}</option>
                        {/each}
                      </select>
                    {/if}
                  {/if}
                </td>
              {/if}
              <td title={org.nextWake ? formatTime(org.nextWake) : undefined}>{org.nextWake ? formatRelative(org.nextWake, clock.now) : ""}</td>
              <td title={formatTime(org._creationTime)}>{formatRelative(org._creationTime, clock.now)}</td>
            </tr>
          {/each}
        </tbody>
      </table>
      <div class="more">
        {#if list.status === "CanLoadMore"}<button onclick={() => list.loadMore(50)}>Load more</button>{/if}
      </div>
    {/if}
  </div>
</div>

<style>
  .body {
    padding: 24px 28px;
    min-height: 0;
    flex: 1;
    overflow: auto;
  }
  .search {
    width: 240px;
  }
  .grid tbody tr {
    cursor: default;
  }
  .servers {
    margin-bottom: 24px;
  }
  .servers meter {
    width: 80px;
    vertical-align: middle;
  }
  .actions {
    text-align: right;
  }
  .server select {
    margin-left: 8px;
  }
  .more {
    padding: 12px 20px;
  }
  @media (max-width: 760px) {
    .body {
      padding: 12px;
    }
  }
</style>
