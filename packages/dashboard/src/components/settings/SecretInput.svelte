<script lang="ts">
  import type { SecretField } from "../../lib/settings.js";

  /** A secret that is stored but never shown: kept, replaced or (`allowNone`) removed. */
  let {
    value = $bindable(),
    label,
    id,
    allowNone = false,
    multiline = false,
  }: { value: SecretField; label: string; id: string; allowNone?: boolean; multiline?: boolean } = $props();
  const set = (mode: SecretField["mode"]) => (value = { ...value, mode, value: "" });
</script>

<div class="secret">
  {#if value.mode === "keep" && value.stored}
    <input {id} class="mono" value="••••" readonly aria-label={`${label} (stored, hidden)`} disabled />
    <span class="faint small">stored, never shown</span>
    <button class="small" type="button" onclick={() => set("replace")}>Replace</button>
    {#if allowNone}<button class="small danger" type="button" onclick={() => set("none")}>Remove</button>{/if}
  {:else if value.mode === "none"}
    <span class="muted small">No {label.toLowerCase()} will be stored.</span>
    <button class="small" type="button" onclick={() => set("keep")}>Undo</button>
  {:else if value.mode === "keep"}
    <span class="faint small">Not set</span>
    <button class="small" type="button" onclick={() => set("replace")}>Set {label.toLowerCase()}</button>
  {:else if multiline}
    <!-- A PEM file keeps its line breaks; the text is masked with CSS where supported. -->
    <textarea
      {id}
      class="mono pem"
      rows="5"
      spellcheck="false"
      autocomplete="off"
      aria-label={label}
      placeholder="-----BEGIN PRIVATE KEY-----"
      value={value.value}
      oninput={(e) => (value = { ...value, value: e.currentTarget.value })}
    ></textarea>
    {#if value.stored}<button class="small ghost" type="button" onclick={() => set("keep")}>Keep current</button>{/if}
  {:else}
    <input
      {id}
      type="password"
      autocomplete="new-password"
      aria-label={label}
      value={value.value}
      oninput={(e) => (value = { ...value, value: e.currentTarget.value })}
    />
    {#if value.stored}<button class="small ghost" type="button" onclick={() => set("keep")}>Keep current</button>{/if}
  {/if}
</div>

<style>
  .secret textarea.pem {
    width: min(100%, 520px);
    font-size: 12px;
    -webkit-text-security: disc;
  }
  .secret {
    display: flex;
    gap: 8px;
    align-items: center;
    flex-wrap: wrap;
  }
  .secret input {
    width: 220px;
  }
  @media (max-width: 760px) {
    .secret {
      width: 100%;
    }
  }
</style>
