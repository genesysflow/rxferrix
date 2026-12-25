<script lang="ts">
  import type { ClientIp, SettingsKey, SettingsView } from "../../lib/api.js";
  import { addHeader, COMMON_PROXY_HEADERS, isLocked, type SettingsForm } from "../../lib/settings.js";
  import FieldError from "./FieldError.svelte";
  import LockedNote from "./LockedNote.svelte";

  /** The trusted proxy headers, and what the server makes of this browser's request. */
  let {
    form = $bindable(),
    view,
    clientIp,
    err,
    sectionError,
  }: {
    form: SettingsForm;
    view: SettingsView;
    clientIp: ClientIp | null;
    err: (key: string) => string | undefined;
    sectionError: (section: SettingsKey) => string | null;
  } = $props();

  // Headers to offer: those on this very request first (they reached the server), then the common ones.
  const headerSuggestions = $derived.by(() => {
    const seen = (clientIp?.proxyHeaders ?? []).map((h) => COMMON_PROXY_HEADERS.find((c) => c.toLowerCase() === h.name) ?? h.name);
    return [...new Set([...seen, ...COMMON_PROXY_HEADERS])];
  });
</script>

<section class="card section" aria-labelledby="s-proxy">
  <h2 id="s-proxy">IP proxy headers</h2>
  <p class="muted small">
    Behind a reverse proxy, load balancer or CDN (NGINX, Caddy, Cloudflare, Fly, …) every request reaches the server
    from the proxy's address. To see the real client IP (for rate limits, sessions and the audit log), list the
    headers your proxy puts it in. The first header present wins.
  </p>
  <div class="resolved" data-testid="resolved-ip" role="status">
    {#if clientIp}
      <div>Your IP, as the server sees it: <strong class="mono">{clientIp.ip ?? "unknown"}</strong></div>
      <div>
        Taken from:
        {#if clientIp.header}<strong class="mono">{clientIp.header}</strong>
        {:else}<strong>the connection</strong> <span class="faint">(no trusted header)</span>{/if}
      </div>
      {#if clientIp.proxyHeaders.length}
        <div class="faint">
          Proxy headers on this request: {#each clientIp.proxyHeaders as h, i (h.name)}{i ? ", " : ""}<span class="mono">{h.name}: {h.value}</span>{/each}
        </div>
      {/if}
    {:else}
      <div class="faint">Checking your IP…</div>
    {/if}
  </div>
  <p class="muted small">
    If that isn't your real IP, set the header your proxy uses. To keep clients from forging their IP, trust only
    headers the proxy always sets (overwriting what the client sent), and either list the proxy's addresses or
    make sure the server can only be reached through the proxy. Leave the field empty when there is no proxy.
  </p>
  {#if isLocked(view, "trustedProxy")}
    <LockedNote what="The trusted proxy header" effective={`${view.effective.trustedProxy.headers.join(", ")} (rightmost IP)${view.effective.trustedProxy.proxies?.length ? `, from ${view.effective.trustedProxy.proxies.join(", ")}` : ""}`} />
  {:else}
    <div class="field">
      <label for="proxy-headers">Trusted headers</label>
      <div>
        <div class="row">
          <input
            id="proxy-headers"
            class="mono wide"
            placeholder="none: not behind a proxy"
            bind:value={form.proxyHeaders}
            aria-invalid={err("trustedProxy") ? "true" : undefined}
          />
          <button class="small ghost" type="button" onclick={() => (form.proxyHeaders = "")} disabled={form.proxyHeaders === ""}>Clear</button>
        </div>
        <div class="chips faint small">
          Comma-separated, such as:
          {#each headerSuggestions as h (h)}
            <button class="chip mono" type="button" onclick={() => (form.proxyHeaders = addHeader(form.proxyHeaders, h))}>{h}</button>
          {/each}
        </div>
        <FieldError message={err("trustedProxy") ?? sectionError("trustedProxy")} />
      </div>
      <label for="proxy-priority">IP priority</label>
      <div>
        <select id="proxy-priority" bind:value={form.useLeftmostIp}>
          <option value={false}>Use rightmost IP</option>
          <option value={true}>Use leftmost IP</option>
        </select>
        <div class="faint small">
          For lists such as <span class="mono">X-Forwarded-For: client, proxy1, proxy2</span>. The rightmost entry was
          added by your proxy and can't be forged; the leftmost is the original client only if every proxy on the
          way can be trusted.
        </div>
      </div>
      {#if isLocked(view, "trustedProxy.proxies")}
        <span>Proxy addresses</span>
        <div><LockedNote what="The proxy address list" effective={(view.effective.trustedProxy.proxies ?? []).join(", ")} /></div>
      {:else}
      <label for="proxy-addresses">Proxy addresses</label>
      <div>
        <input
          id="proxy-addresses"
          class="mono wide"
          placeholder="loopback and private addresses"
          bind:value={form.proxyAddresses}
          aria-invalid={err("proxyAddresses") ? "true" : undefined}
        />
        <div class="faint small">
          Comma-separated IPs or CIDR ranges, such as <span class="mono">10.0.0.0/8, 127.0.0.1</span>. The headers
          count only on requests from these addresses: list the proxy that connects to this server (not a CDN in
          front of it), if it does so from a public address. Any other client is seen at its own address.
        </div>
        <FieldError message={err("proxyAddresses")} />
      </div>
      {/if}
    </div>
  {/if}
</section>

<style>
  .resolved {
    margin: 0 0 10px;
    padding: 8px 12px;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--panel-2);
    font-size: 13px;
    display: flex;
    flex-direction: column;
    gap: 2px;
    overflow-wrap: anywhere;
  }
</style>
