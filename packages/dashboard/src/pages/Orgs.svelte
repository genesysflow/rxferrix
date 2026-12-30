<script lang="ts">
  import { usePaginatedQuery } from "@rxferrix/svelte";
  import { orgs, type OrgsStatus, type OrgSummary } from "../lib/api.js";
  import { fetchOrgsStatus } from "../lib/admin.js";
  import { poll, ticking } from "../lib/clock.svelte.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatRelative, formatTime } from "../lib/format.js";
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
      <p class="muted" data-testid="orgs-status">{status.open} of at most {status.maxOpen} databases open</p>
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
          <tr><th>Org</th><th>Database</th><th>Next job</th><th>Created</th></tr>
        </thead>
        <tbody>
          {#each list.results as org (org.name)}
            {@const state = stateOf(org)}
            <tr>
              <td class="mono">{#if org.deleted}{org.name}{:else}<a href={rootOf(org.name)}>{org.name}</a>{/if}</td>
              <td><span class="badge" class:success={org.open && !org.deleted} title={state.help}>{state.label}</span></td>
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
  .more {
    padding: 12px 20px;
  }
  @media (max-width: 760px) {
    .body {
      padding: 12px;
    }
  }
</style>
