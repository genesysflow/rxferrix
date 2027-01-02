<script lang="ts">
  import { RxFerrixError } from "@rxferrix/client";
  import { useAction } from "@rxferrix/svelte";
  import { onMount } from "svelte";
  import { fetchClientIp } from "../lib/admin.js";
  import { settings, type ClientIp, type SettingsKey, type SettingsView } from "../lib/api.js";
  import { dashboardContext } from "../lib/context.js";
  import { formatSeconds, errorText } from "../lib/format.js";
  import {
    ACCESS_TTL_RANGE,
    buildUpdate,
    formFromView,
    isLocked,
    sectionOfError,
    SESSION_TTL_RANGE,
    validate,
    type SettingsForm,
  } from "../lib/settings.js";
  import EmailTemplates from "../components/settings/EmailTemplates.svelte";
  import FieldError from "../components/settings/FieldError.svelte";
  import LockedNote from "../components/settings/LockedNote.svelte";
  import OAuthProviders from "../components/settings/OAuthProviders.svelte";
  import ProxyHeaders from "../components/settings/ProxyHeaders.svelte";
  import RateLimits from "../components/settings/RateLimits.svelte";
  import SecretInput from "../components/settings/SecretInput.svelte";
  import ServerKey from "../components/settings/ServerKey.svelte";
  import PageHeading from "../components/PageHeading.svelte";
  import Empty from "../components/Empty.svelte";

  /**
   * Runtime settings (`_system/settings:*`, actions): sign-ups, token lifetimes, redirect URLs, CORS origins, trusted
   * proxy headers, rate limits, SMTP, the auth email templates and OAuth providers. Fields the configuration fixes are
   * read-only; secrets are write-only.
   */
  const settingsSections = [
    ["s-signups", "Sign-ups"],
    ["s-ttl", "Sessions"],
    ["s-redirects", "Redirects"],
    ["s-cors", "CORS"],
    ["s-proxy", "Proxy"],
    ["s-rate", "Rate limits"],
    ["s-smtp", "Email"],
    ["s-templates", "Templates"],
    ["s-oauth", "OAuth"],
    ["s-key", "Server key"],
  ] as const;

  const ctx = dashboardContext();
  const get = useAction(settings.get);
  const update = useAction(settings.update);
  const sendTestEmail = useAction(settings.sendTestEmail);

  let view = $state<SettingsView | null>(null);
  let form = $state<SettingsForm | null>(null);
  let loadError = $state<string | null>(null);
  let saving = $state(false);
  let showErrors = $state(false);
  let serverError = $state<{ section: SettingsKey | "general"; message: string } | null>(null);
  let testTo = $state("");
  let testing = $state(false);
  let testResult = $state<{ ok: boolean; message: string } | null>(null);
  let clientIp = $state<ClientIp | null>(null);

  // How the server sees this browser's IP with the trusted proxy headers in effect (refreshed after a save).
  async function loadClientIp() {
    try {
      clientIp = await fetchClientIp(ctx.auth);
    } catch {
      clientIp = null;
    }
  }

  async function load() {
    loadError = null;
    try {
      const v = await get({});
      view = v;
      form = formFromView(v);
      showErrors = false;
      serverError = null;
    } catch (e) {
      loadError = errorText(e);
    }
  }
  onMount(() => {
    void load();
    void loadClientIp();
  });

  const errors = $derived(form && view ? validate(form, view) : {});
  const pending = $derived(form && view ? buildUpdate(view, form) : null);
  const dirty = $derived((pending?.changed.length ?? 0) > 0);
  const err = (key: string) => (showErrors ? errors[key] : undefined);
  const sectionError = (section: SettingsKey) => (serverError?.section === section ? serverError.message : null);

  async function save() {
    if (!form || !view || !pending) return;
    showErrors = true;
    serverError = null;
    if (Object.keys(errors).length > 0) {
      ctx.toast("Fix the highlighted fields first", "error");
      return;
    }
    if (!dirty) return;
    saving = true;
    const { update: changes, changed } = pending;
    try {
      const v = await update(changes);
      view = v;
      form = formFromView(v);
      showErrors = false;
      ctx.toast(`Saved ${changed.join(", ")}; in effect now`);
      if (changed.includes("trustedProxy")) void loadClientIp();
    } catch (e) {
      const message = errorText(e);
      if (e instanceof RxFerrixError && e.code === "invalid_settings") serverError = { section: sectionOfError(message), message };
      else serverError = { section: "general", message };
    } finally {
      saving = false;
    }
  }

  function discard() {
    if (view) form = formFromView(view);
    showErrors = false;
    serverError = null;
  }

  async function testEmail() {
    if (!form || !view || !testTo.trim()) return;
    testing = true;
    testResult = null;
    try {
      // Unsaved SMTP changes are tested as typed (a kept password means the stored one).
      const smtpChanged = pending?.changed.includes("smtp") && pending.update.smtp;
      await sendTestEmail({ to: testTo.trim(), smtp: smtpChanged ? pending!.update.smtp! : null });
      testResult = { ok: true, message: `Sent to ${testTo.trim()}${smtpChanged ? " with the unsaved SMTP settings" : ""}` };
    } catch (e) {
      testResult = { ok: false, message: errorText(e) };
    } finally {
      testing = false;
    }
  }

  const ttlHint = (text: string, effective: number) => {
    const n = Number(text);
    return text.trim() === "" ? `default: ${formatSeconds(effective)}` : Number.isFinite(n) && n > 0 ? `= ${formatSeconds(n)}` : "";
  };
</script>

<div class="page">
  <header class="page-header">
    <PageHeading title="Settings" description="Changes apply without a restart. Server configuration takes precedence." icon="settings" />
    {#if form}
      {#if dirty}<span class="badge userError" data-testid="unsaved">unsaved changes</span>{/if}
      <button onclick={discard} disabled={!dirty || saving}>Discard</button>
      <button class="primary" onclick={save} disabled={!dirty || saving}>{saving ? "Saving…" : "Save changes"}</button>
    {/if}
  </header>
  {#if form}
    <nav class="section-nav" aria-label="Settings sections">
      {#each settingsSections as [id, label] (id)}
        <button class="small ghost" onclick={() => document.getElementById(id)?.scrollIntoView({ block: "start" })}>{label}</button>
      {/each}
    </nav>
  {/if}
  <div class="page-body">
    {#if loadError}
      <div class="alert" role="alert">{loadError}</div>
      <button onclick={load}>Retry</button>
    {:else if !form || !view}
      <Empty title="Loading settings…" />
    {:else}
      {@const v = view}
      {#if serverError?.section === "general"}<div class="alert" role="alert">{serverError.message}</div>{/if}

      <section class="card section" aria-labelledby="s-signups">
        <h2 id="s-signups">Sign-ups</h2>
        {#if isLocked(v, "signups")}
          <LockedNote what="Sign-ups" effective={v.effective.signups ? "allowed" : "disabled"} />
        {:else}
          <div class="field">
            <label for="signups">New accounts</label>
            <select id="signups" bind:value={form.signups}>
              <option value="default">Default{v.signups === null ? ` (${v.effective.signups ? "allowed" : "disabled"})` : ""}</option>
              <option value="on">Allowed</option>
              <option value="off">Disabled: only existing users can sign in</option>
            </select>
          </div>
          <FieldError message={sectionError("signups")} />
        {/if}
      </section>

      <section class="card section" aria-labelledby="s-ttl">
        <h2 id="s-ttl">Token lifetimes</h2>
        <p class="muted small">Apply to tokens and sessions issued from now on.</p>
        {#each [{ key: "accessTokenTtlSecs", label: "Access token", range: ACCESS_TTL_RANGE, effective: v.effective.accessTokenTtlSecs }, { key: "sessionTtlSecs", label: "Session", range: SESSION_TTL_RANGE, effective: v.effective.sessionTtlSecs }] as const as t (t.key)}
          {#if isLocked(v, t.key)}
            <LockedNote what={`The ${t.label.toLowerCase()} lifetime`} effective={formatSeconds(t.effective)} />
          {:else}
            <div class="field">
              <label for={t.key}>{t.label} lifetime (seconds)</label>
              <div>
                <input
                  id={t.key}
                  class="num"
                  inputmode="numeric"
                  placeholder={String(t.effective)}
                  bind:value={form[t.key]}
                  aria-invalid={err(t.key) ? "true" : undefined}
                />
                <span class="faint small">{ttlHint(form[t.key], t.effective)} · {formatSeconds(t.range[0])} to {formatSeconds(t.range[1])}</span>
                <FieldError message={err(t.key) ?? sectionError(t.key)} />
              </div>
            </div>
          {/if}
        {/each}
      </section>

      <section class="card section" aria-labelledby="s-redirects">
        <h2 id="s-redirects">Redirect URLs</h2>
        <p class="muted small">
          Where OAuth, magic links, email verification and "open app as user" may send people: one URL (or prefix) per line.
        </p>
        {#if isLocked(v, "redirectUrls")}
          <LockedNote what="The redirect allowlist" effective={v.effective.redirectUrls.join(", ") || "(none)"} />
        {:else}
          <textarea
            rows="3"
            aria-label="Redirect URLs"
            placeholder="https://app.example.com/"
            bind:value={form.redirectUrls}
            aria-invalid={err("redirectUrls") ? "true" : undefined}
          ></textarea>
          <FieldError message={err("redirectUrls") ?? sectionError("redirectUrls")} />
        {/if}
      </section>

      <section class="card section" aria-labelledby="s-cors">
        <h2 id="s-cors">CORS origins</h2>
        <p class="muted small">
          Browser origins allowed to call the API from another site, one per line (<code>*</code> for any). Empty: any
          origin{v.effective.corsOrigins ? "" : " (in effect now)"}.
        </p>
        <textarea
          rows="3"
          aria-label="CORS origins"
          placeholder="https://app.example.com"
          bind:value={form.corsOrigins}
          aria-invalid={err("corsOrigins") ? "true" : undefined}
        ></textarea>
        <FieldError message={err("corsOrigins") ?? sectionError("corsOrigins")} />
      </section>

      <ProxyHeaders bind:form view={v} {clientIp} {err} {sectionError} />

      <RateLimits bind:form view={v} {err} {sectionError} />

      <section class="card section" aria-labelledby="s-smtp">
        <h2 id="s-smtp">Email (SMTP)</h2>
        <p class="muted small">
          Used for verification codes, magic links and password resets. {v.effective.emailConfigured ? "Email is configured." : "Email is not configured."}
        </p>
        {#if isLocked(v, "smtp")}
          <LockedNote what="Email delivery" effective={"a mailer configured on the server"} />
        {:else}
          <div class="field">
            <label for="smtp-url">SMTP URL</label>
            <div>
              <input
                id="smtp-url"
                class="mono wide"
                placeholder="smtps://user@smtp.example.com:465"
                bind:value={form.smtp.url}
                aria-invalid={err("smtp.url") ? "true" : undefined}
              />
              <FieldError message={err("smtp.url")} />
            </div>
            <label for="smtp-from">From</label>
            <div>
              <input
                id="smtp-from"
                class="wide"
                placeholder="My App <noreply@example.com>"
                bind:value={form.smtp.from}
                aria-invalid={err("smtp.from") ? "true" : undefined}
              />
              <FieldError message={err("smtp.from")} />
            </div>
            <label for="smtp-password">Password</label>
            <div>
              <SecretInput bind:value={form.smtp.password} label="SMTP password" id="smtp-password" allowNone />
              <FieldError message={err("smtp.password")} />
            </div>
          </div>
          <FieldError message={sectionError("smtp")} />
        {/if}
        <div class="test row">
          <input type="email" placeholder="you@example.com" aria-label="Test email recipient" bind:value={testTo} />
          <button onclick={testEmail} disabled={testing || !testTo.trim()}>{testing ? "Sending…" : "Send test email"}</button>
          {#if testResult}
            <span class:error-text={!testResult.ok} class:ok-text={testResult.ok} role="status">{testResult.message}</span>
          {/if}
        </div>
      </section>

      <EmailTemplates bind:form view={v} {err} {sectionError} />

      <OAuthProviders bind:form view={v} {err} {sectionError} />

      <ServerKey />
    {/if}
  </div>
</div>

<style>
  /* `:global`: shared with the sections in components/settings. */
  .section-nav {
    display: flex;
    flex: none;
    gap: 4px;
    padding: 10px 28px;
    border-bottom: 1px solid var(--border);
    background: var(--panel);
    overflow-x: auto;
  }
  .section-nav button {
    flex: none;
    color: var(--muted);
  }
  .page-body :global(.section h2) {
    scroll-margin-top: 24px;
  }

  .page-body :global(.small) {
    font-size: 12.5px;
  }
  .page-body {
    display: flex;
    flex-direction: column;
    gap: 14px;
    max-width: 1060px;
  }
  .page-body :global(.section) {
    padding: 22px 24px;
    flex-shrink: 0;
  }
  .page-body :global(.section h2) {
    margin-bottom: 4px;
  }
  .page-body :global(.section > p) {
    margin: 0 0 12px;
    line-height: 1.5;
  }
  .page-body :global(.field) {
    display: grid;
    grid-template-columns: 180px minmax(0, 1fr);
    gap: 8px 16px;
    align-items: start;
    margin: 10px 0;
  }
  .page-body :global(.field > label) {
    padding-top: 7px;
    color: var(--muted);
    font-size: 13px;
  }
  .page-body :global(.field select) {
    justify-self: start;
  }
  .page-body :global(input.num) {
    width: 120px;
    margin-right: 8px;
  }
  .page-body :global(input.wide) {
    width: min(100%, 440px);
  }
  .page-body :global(textarea) {
    width: 100%;
    font-family: var(--mono);
    font-variant-ligatures: none;
  }
  .page-body :global([aria-invalid="true"]) {
    border-color: var(--err);
  }
  .test {
    margin-top: 10px;
    padding-top: 10px;
    border-top: 1px dashed var(--border);
  }
  .test input {
    width: 240px;
  }
  .page-body :global(.chips) {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
    align-items: center;
    margin-top: 4px;
  }
  .page-body :global(.chip) {
    padding: 1px 6px;
    font-size: 11.5px;
  }
  .ok-text {
    color: var(--ok);
  }

  @media (max-width: 760px) {
    .page-body :global(.field) {
      grid-template-columns: 1fr;
      gap: 4px;
    }
    .test {
      width: 100%;
    }
  }
  .page-body :global(.field > *) {
    min-width: 0;
    max-width: 100%;
  }
  @media (max-width: 760px) {
    .section-nav {
      padding: 8px 12px;
    }
    .page-body :global(.section) {
      padding: 16px;
    }
  }
</style>
