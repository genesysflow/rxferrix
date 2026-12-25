<script lang="ts">
  import type { OAuthKind, SettingsKey, SettingsView } from "../../lib/api.js";
  import { newProvider, type SettingsForm } from "../../lib/settings.js";
  import FieldError from "./FieldError.svelte";
  import SecretInput from "./SecretInput.svelte";

  /** The OAuth providers. */
  let {
    form = $bindable(),
    view,
    err,
    sectionError,
  }: {
    form: SettingsForm;
    view: SettingsView;
    err: (key: string) => string | undefined;
    sectionError: (section: SettingsKey) => string | null;
  } = $props();
  let newKind = $state<OAuthKind>("github");

  function addProvider() {
    const p = newProvider(newKind);
    if (form.oauth.some((x) => x.id === p.id)) p.id = "";
    form.oauth = [...form.oauth, p];
  }
</script>

<section class="card section" aria-labelledby="s-oauth">
  <h2 id="s-oauth">OAuth providers</h2>
  <p class="muted small">
    In effect: {view.effective.oauthProviders.length ? view.effective.oauthProviders.join(", ") : "none"}. Client secrets are
    encrypted at rest and never shown again.
  </p>
  {#each form.oauth as p, i (p.key)}
    <fieldset class="provider" class:locked-provider={p.locked}>
      <legend>
        <span class="mono">{p.id || "new provider"}</span>
        <span class="badge">{p.kind}</span>
        {#if p.locked}<span class="badge" title="A provider with this id is configured in code: the code wins and this entry is ignored">🔒 configured in code</span>{/if}
      </legend>
      <div class="field">
        <label for={`p${p.key}-id`}>Id</label>
        <div>
          <input id={`p${p.key}-id`} class="mono" bind:value={p.id} aria-invalid={err(`oauth.${i}.id`) ? "true" : undefined} />
          <FieldError message={err(`oauth.${i}.id`)} />
        </div>
        <label for={`p${p.key}-kind`}>Kind</label>
        <select id={`p${p.key}-kind`} bind:value={p.kind}>
          <option value="github">GitHub</option>
          <option value="google">Google</option>
          <option value="discord">Discord</option>
          <option value="apple">Sign in with Apple</option>
          <option value="oidc">OpenID Connect</option>
        </select>
        {#if p.kind === "apple"}
          <label for={`p${p.key}-team`}>Team id</label>
          <div>
            <input id={`p${p.key}-team`} class="mono" placeholder="ABCDE12345" bind:value={p.teamId} />
            <FieldError message={err(`oauth.${i}.teamId`)} />
          </div>
          <label for={`p${p.key}-keyid`}>Key id</label>
          <div>
            <input id={`p${p.key}-keyid`} class="mono" placeholder="the Sign in with Apple key's id" bind:value={p.keyId} />
            <FieldError message={err(`oauth.${i}.keyId`)} />
          </div>
        {/if}
        {#if p.kind === "oidc"}
          <label for={`p${p.key}-issuer`}>Issuer</label>
          <div>
            <input id={`p${p.key}-issuer`} class="mono wide" placeholder="https://accounts.example.com" bind:value={p.issuer} />
            <FieldError message={err(`oauth.${i}.issuer`)} />
          </div>
        {/if}
        <label for={`p${p.key}-client`}>{p.kind === "apple" ? "Services ID" : "Client id"}</label>
        <div>
          <input id={`p${p.key}-client`} class="mono wide" placeholder={p.kind === "apple" ? "com.example.web" : ""} bind:value={p.clientId} />
          <FieldError message={err(`oauth.${i}.clientId`)} />
        </div>
        <label for={`p${p.key}-secret`}>{p.kind === "apple" ? "Private key (.p8)" : "Client secret"}</label>
        <div>
          {#if p.kind === "apple"}
            <SecretInput bind:value={p.secret} label="Private key" id={`p${p.key}-secret`} multiline />
            <div class="faint small">It signs a short-lived client secret; stored encrypted, never shown again.</div>
          {:else}
            <SecretInput bind:value={p.secret} label="Client secret" id={`p${p.key}-secret`} />
          {/if}
          <FieldError message={err(`oauth.${i}.secret`)} />
        </div>
        <label for={`p${p.key}-scopes`}>Scopes</label>
        <input id={`p${p.key}-scopes`} class="mono wide" placeholder="the preset's defaults" bind:value={p.scopes} />
        <span></span>
        <div class="row">
          <label class="inline"><input type="checkbox" bind:checked={p.enabled} /> enabled</label>
          <span class="spacer"></span>
          <button class="small danger" type="button" onclick={() => (form.oauth = form.oauth.filter((x) => x.key !== p.key))}>Remove</button>
        </div>
      </div>
    </fieldset>
  {/each}
  <FieldError message={err("oauth") ?? sectionError("oauth")} />
  <div class="row">
    <select aria-label="New provider kind" bind:value={newKind}>
      <option value="github">GitHub</option>
      <option value="google">Google</option>
      <option value="discord">Discord</option>
      <option value="apple">Sign in with Apple</option>
      <option value="oidc">OpenID Connect</option>
    </select>
    <button onclick={addProvider}>+ Add provider</button>
  </div>
</section>

<style>
  .provider {
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 6px 12px 10px;
    margin: 0 0 10px;
  }
  .provider legend {
    display: flex;
    gap: 6px;
    align-items: center;
    padding: 0 4px;
  }
  .locked-provider {
    background: var(--panel-2);
  }
</style>
