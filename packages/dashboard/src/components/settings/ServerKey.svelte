<script lang="ts">
  import type { KeyStanding } from "../../lib/api.js";
  import { fetchKey, nextKeyStep, replaceKey } from "../../lib/admin.js";
  import { poll } from "../../lib/clock.svelte.js";
  import { dashboardContext } from "../../lib/context.js";
  import { errorText } from "../../lib/format.js";
  import { copyKeyCommand, keyLabel } from "../../lib/servers.js";
  import Modal from "../Modal.svelte";

  /**
   * Replacing the server's key (`/api/admin/key`). The servers say what there is to do next; this page has them do it,
   * one thing after another, for as long as it is open. Nothing is lost when it is closed: they work together at any
   * point, and any administrator can go on.
   */
  const ctx = dashboardContext();
  const DOCS = "https://genesysflow.github.io/rxferrix/operations/server-key";
  let standing = $state<KeyStanding | null>(null);
  /** The last look failed: a server that starts again can't answer. */
  let stale = $state<string | null>(null);
  /** This page goes on by itself. */
  let going = $state(false);
  let problem = $state<string | null>(null);

  const next = $derived(standing?.next ?? null);
  const settled = $derived(next?.do === "begin" && !going);
  /** The servers do it, and needn't be asked by a person each time. */
  const theirs = $derived(next?.do === "write" || (next?.do === "restart" && next.itself));

  async function look(stopped: () => boolean = () => false) {
    if (settled) return;
    try {
      const now = await fetchKey(ctx.auth);
      if (stopped()) return;
      [standing, stale] = [now, null];
      if (going && now.next.do === "begin") {
        going = false;
        ctx.toast("The key was replaced: the old one is of no use any more");
      }
    } catch (e) {
      if (!stopped()) stale = errorText(e);
      return;
    }
    if (!going || !theirs) return;
    try {
      await nextKeyStep(ctx.auth);
    } catch (e) {
      // (A server that starts again, or another primary, passes. Being refused doesn't.)
      const code = (e as { code?: string }).code;
      if (stopped() || (code !== "key_step_refused" && code !== "server_error")) return;
      [going, problem] = [false, errorText(e)];
    }
  }
  $effect(() => poll(1500, look));

  let asking = $state(false);
  let password = $state("");
  let busy = $state(false);
  let refused = $state<string | null>(null);

  async function begin(e: SubmitEvent) {
    e.preventDefault();
    [busy, refused] = [true, null];
    try {
      standing = await replaceKey(ctx.auth, password);
      [going, asking, problem] = [true, false, null];
    } catch (e) {
      refused = errorText(e);
    } finally {
      [busy, password] = [false, ""];
    }
  }

  function goOn() {
    [going, problem] = [true, null];
  }

  const command = $derived(next?.do === "copy" ? copyKeyCommand(standing?.servers ?? [], next.from, next.to) : "");
  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      ctx.toast("Command copied");
    } catch {
      ctx.toast("Couldn't copy: select the command instead", "error");
    }
  }
</script>

<section class="card section" aria-labelledby="s-key" data-testid="server-key">
  <h2 id="s-key">Server key</h2>
  <p class="muted">
    <code>auth_secret.key</code> signs sessions and file links and encrypts stored secrets. Replace it if someone else may have it. Nobody is
    signed out. <a href={DOCS} target="_blank" rel="noreferrer">What it can't undo</a>
  </p>
  {#if problem}<div class="alert" role="alert">{problem}</div>{/if}
  {#if !standing || !next}
    <p class="faint">{stale ?? "Loading…"}</p>
  {:else}
    {#if !settled && standing.several}
      <table class="grid collection" data-testid="server-keys">
        <thead><tr><th>Server</th><th>Its key</th><th></th></tr></thead>
        <tbody>
          {#each standing.servers as server (server.name)}
            {@const key = server.key}
            <tr>
              <td class="mono">{server.name}</td>
              <td class="mono">{key ? keyLabel(key.runs) : "?"}</td>
              <td>
                {#if server.waits || !key}<span class="badge userError">{server.waits ?? "no answer"}</span>
                {:else if keyLabel(key.runs) !== keyLabel(key.file)}<span class="badge">has its next file</span>{/if}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    {/if}
    <div role="status" data-testid="key-next">
      {#if next.do === "begin"}
        <p>The key in use is <code>{standing.servers[0]?.key?.runs.uses}</code> (its id, not the key).</p>
      {:else if next.do === "copy"}
        <p>
          <strong>Copy the file from {next.from} to {next.to.join(" and ")}.</strong> It has the new key now. The servers don't send it to each
          other: whoever has the old key could ask for it too. For example, from a machine that reaches them:
        </p>
        <pre data-testid="copy-key">{command}</pre>
        <p class="muted">The app's user has to be able to read it. This page goes on once the file is there.</p>
      {:else if next.do === "write"}
        <p>{next.step === "use" ? "All servers accept the new key. Next, they use it." : "All servers use the new key. Next, they refuse the old one."}</p>
      {:else if next.do === "restart" && next.itself}
        <p>{standing.several ? `${next.server} starts again with its new file. The others go on meanwhile.` : "The server starts again with the new key."}</p>
      {:else if next.do === "restart"}
        <p>
          <strong>Restart {next.server} now.</strong> Until then the old key still works.
          {#if !standing.several}(Started with <code>--restart-exit-code 75</code> under systemd or Docker, it can do that from here.){/if}
        </p>
      {:else if next.do === "wait"}
        <p>Waiting: {next.why}.</p>
      {:else}
        <p>This can't be done from here: {next.why}. <a href={DOCS} target="_blank" rel="noreferrer">Do it by hand</a></p>
      {/if}
      {#if stale && !settled}<p class="faint">A server is starting again… ({stale})</p>{/if}
    </div>
    <div class="row">
      {#if next.do === "begin" && !going}
        <button onclick={() => ([asking, refused] = [true, null])}>Replace the key…</button>
      {:else if next.do === "copy"}
        <button onclick={copy}>Copy command</button>
      {/if}
      {#if !going && (theirs || next.do === "copy")}
        <button class="primary" onclick={goOn}>Go on</button>
      {:else if going}
        <span class="muted small">Keep this page open. If it is closed, go on here later.</span>
      {/if}
    </div>
  {/if}
</section>

{#if asking}
  <Modal title="Replace the server key" onclose={() => ((asking = false), (password = ""))}>
    <form id="replace-key" onsubmit={begin}>
      <p>
        {#if standing?.several}
          The servers start again one after another, three times. The app goes on meanwhile. You copy one file between them.
        {:else}
          The server has to start again, which disconnects everyone for a moment.
        {/if}
        Links to files that were made before stop working at the end.
      </p>
      <p>RxFerrix 0.28 and older can't read the new key: you can't go back to them after this.</p>
      <label>Your password <input type="password" autocomplete="current-password" bind:value={password} required /></label>
      {#if refused}<p class="error-text" role="alert">{refused}</p>{/if}
    </form>
    {#snippet actions()}
      <button onclick={() => ((asking = false), (password = ""))}>Cancel</button>
      <button class="primary" type="submit" form="replace-key" disabled={busy || !password}>{busy ? "Replacing…" : "Replace the key"}</button>
    {/snippet}
  </Modal>
{/if}

<style>
  pre {
    margin: 10px 0;
    padding: 10px 12px;
    background: var(--panel);
    border-radius: var(--radius);
    white-space: pre-wrap;
    overflow-wrap: anywhere;
    user-select: all;
  }
  label {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .grid {
    margin-top: 12px;
  }
  .grid tbody tr {
    cursor: default;
  }
</style>
