<script lang="ts">
  import type { ClusterServer, ClusterStatus } from "../lib/api.js";
  import { fetchServers, keepServer, removeServer } from "../lib/admin.js";
  import { poll } from "../lib/clock.svelte.js";
  import { dashboardContext } from "../lib/context.js";
  import { errorText } from "../lib/format.js";
  import { href, link } from "../lib/router.svelte.js";
  import { joinCommand, serverState } from "../lib/servers.js";
  import PageHeading from "../components/PageHeading.svelte";
  import Empty from "../components/Empty.svelte";

  /** The servers that run the app together (`GET /api/admin/servers`): which there are, adding one, removing one. */
  const ctx = dashboardContext();
  const DOCS = "https://genesysflow.github.io/rxferrix/operations/several-servers";
  /** Undefined until it is known, null on a server of its own. */
  let status = $state<ClusterStatus | null | undefined>(undefined);
  /** The last look failed: another server is becoming the primary, or this one can't be reached. */
  let stale = $state<string | null>(null);
  let busy = $state<string | null>(null);

  async function look(stopped: () => boolean = () => false) {
    try {
      const next = await fetchServers(ctx.auth);
      if (!stopped()) [status, stale] = [next, null];
    } catch (e) {
      if (!stopped()) stale = errorText(e);
    }
  }
  $effect(() => poll(1500, look));

  const members = $derived((status?.servers ?? []).filter((s) => s.part === "member"));
  const mayGo = (server: ClusterServer) => server.part === "joining" || members.length > (status?.fewest ?? 3);

  async function change(server: ClusterServer, work: Promise<void>, done: string) {
    busy = server.name;
    try {
      await work;
      ctx.toast(done);
    } catch (e) {
      ctx.toast(errorText(e), "error");
    } finally {
      busy = null;
      await look();
    }
  }

  function remove(server: ClusterServer) {
    const pause = server.primary ? " It is the primary: writes pause for a moment while another server takes over." : "";
    if (!confirm(`Remove ${server.name}? What only it has moves to other servers first, then it stops by itself.${pause}`)) return;
    void change(server, removeServer(ctx.auth, server.name), `${server.name} is leaving`);
  }
  const keep = (server: ClusterServer) => change(server, keepServer(ctx.auth, server.name), `${server.name} stays`);

  // Adding: the command to run on the new machine.
  let adding = $state(false);
  let name = $state("");
  let address = $state("");
  const command = $derived(joinCommand({ name: name.trim(), address: address.trim(), publicUrl: location.origin, servers: status?.servers ?? [] }));
  const taken = $derived((status?.servers ?? []).some((s) => s.name === name.trim()));

  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      ctx.toast("Command copied");
    } catch {
      ctx.toast("Couldn't copy: select the command instead", "error");
    }
  }
</script>

<div class="page">
  <header class="page-header">
    <PageHeading title="Servers" description="The servers that run this app together. Each has a copy of everything, and they elect the one that writes." icon="servers" />
    {#if status}
      <button class="primary" onclick={() => (adding = !adding)} aria-expanded={adding}>{adding ? "Close" : "Add a server"}</button>
    {/if}
  </header>
  <div class="body">
    {#if stale}
      <div class="alert" role="alert" data-testid="servers-stale">{status ? `This list may be out of date: ${stale}` : stale}</div>
    {/if}
    {#if status === undefined}
      {#if !stale}<Empty title="Loading…" />{/if}
    {:else if status === null}
      <Empty icon="servers" title="This app runs on one server" hint="With three or more, it goes on when one of them fails, and you can add and remove servers while it runs.">
        <a href={DOCS} target="_blank" rel="noreferrer">How to run several servers</a>
      </Empty>
    {:else}
      {#if adding}
        <section class="card section" aria-labelledby="add-head" data-testid="add-server">
          <h2 id="add-head">Add a server</h2>
          <p class="muted">
            Copy <code>auth_secret.key</code> from the data directory of a server you have into an empty one on the new machine. Then run the same
            version of the app there:
          </p>
          <div class="row fields">
            <label>Name <input placeholder="d" bind:value={name} /></label>
            <label>Its address for the other servers <input class="wide" placeholder="d.internal:8091" bind:value={address} /></label>
          </div>
          {#if taken}<p class="error-text">There is a server with this name already.</p>{/if}
          <pre data-testid="join-command">{command}</pre>
          <div class="row">
            <button onclick={copy}>Copy command</button>
            <span class="muted small-text">It appears here once it has started. The others go on meanwhile.</span>
          </div>
        </section>
      {/if}
      <table class="grid collection" data-testid="servers">
        <thead><tr><th>Server</th><th>Address</th><th>State</th><th></th></tr></thead>
        <tbody>
          {#each status.servers as server (server.name)}
            {@const state = serverState(server)}
            <tr>
              <td class="mono">{server.name}</td>
              <td class="mono">{server.address}</td>
              <td>
                <span class={`badge ${state.tone}`} title={state.help}>{state.label}</span>
                {#if server.part !== "member"}
                  <span class="badge userError">{server.part}</span>
                  {#if server.waits}<span class="muted waits">Waiting: {server.waits}</span>{/if}
                {/if}
              </td>
              <td class="actions">
                {#if server.part === "leaving"}
                  <button class="small" disabled={busy !== null} onclick={() => keep(server)}>Keep it</button>
                {:else}
                  <button
                    class="small"
                    disabled={busy !== null || !mayGo(server)}
                    title={mayGo(server) ? undefined : `At least ${status.fewest} servers have to stay: add another one first`}
                    onclick={() => remove(server)}>Remove</button>
                {/if}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
      <p class="muted" data-testid="servers-summary">
        {members.length} servers count for writes, and {Math.floor(members.length / 2) + 1} of them have to be there.
        <a href={DOCS} target="_blank" rel="noreferrer">How this works</a>
      </p>
      <p class="muted">
        They know each other by the server key. If someone else may have it, <a href={href("settings")} onclick={link}>replace it in Settings</a>.
      </p>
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
  .grid tbody tr {
    cursor: default;
  }
  .section {
    margin-bottom: 24px;
    padding: 16px 20px;
  }
  h2 {
    margin: 0 0 8px;
    font-size: 15px;
  }
  .fields {
    gap: 16px;
    flex-wrap: wrap;
  }
  .fields label {
    display: flex;
    flex-direction: column;
    gap: 4px;
    font-size: 12.5px;
  }
  .wide {
    width: 260px;
  }
  pre {
    margin: 14px 0;
    padding: 10px 12px;
    background: var(--panel);
    border-radius: var(--radius);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    user-select: all;
  }
  .small-text {
    font-size: 12.5px;
  }
  .waits {
    margin-left: 6px;
    font-size: 12.5px;
    white-space: normal;
  }
  .actions {
    text-align: right;
  }
  @media (max-width: 760px) {
    .body {
      padding: 12px;
    }
  }
</style>
