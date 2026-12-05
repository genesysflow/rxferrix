<script lang="ts">
  import type { Snippet } from "svelte";
  import Icon, { type IconName } from "./Icon.svelte";

  let {
    title,
    icon,
    hint = "",
    compact = false,
    children,
  }: { title: string; icon?: IconName; hint?: string; /** Inside a card: less padding. */ compact?: boolean; children?: Snippet } = $props();
</script>

<div class="empty" class:compact class:illustrated={!!icon} role="status">
  {#if icon}<span class="symbol"><Icon name={icon} size={24} /></span>{/if}
  <div class="title">{title}</div>
  {#if hint}<div class="hint">{hint}</div>{/if}
  {#if children}<div class="actions">{@render children()}</div>{/if}
</div>

<style>
  .empty {
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 6px;
    padding: 48px 16px;
    text-align: center;
    color: var(--muted);
  }
  .empty.illustrated:not(.compact) {
    margin: 28px auto;
    width: min(100%, 560px);
    min-height: 240px;
    padding: 36px 24px;
    border: 1px dashed var(--border-strong);
    border-radius: 12px;
    background: var(--panel);
  }
  .symbol {
    display: grid;
    place-items: center;
    width: 48px;
    height: 48px;
    margin-bottom: 10px;
    border: 1px solid var(--border);
    border-radius: 14px;
    background: var(--bg);
    color: var(--muted);
  }
  .illustrated .title {
    font-size: 15px;
  }
  .empty.compact {
    padding: 24px 16px;
  }
  .title {
    font-weight: 600;
    color: var(--text);
  }
  .hint {
    max-width: 440px;
    font-size: 13px;
    line-height: 1.5;
  }
  .actions {
    margin-top: 8px;
  }
</style>
