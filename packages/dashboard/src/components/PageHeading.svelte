<script lang="ts">
  import Icon, { type IconName } from "./Icon.svelte";
  let { title, description, icon }: { title: string; description: string; icon: IconName } = $props();
</script>

<div class="heading">
  <span class="symbol"><Icon name={icon} size={20} /></span>
  <div class="text"><h1>{title}</h1><p>{description}</p></div>
</div>

<style>
  .heading {
    display: flex;
    align-items: center;
    gap: 12px;
    min-width: 0;
    flex: 1 1 260px;
  }
  .symbol {
    display: grid;
    place-items: center;
    flex: none;
    width: 40px;
    height: 40px;
    border: 1px solid var(--border);
    border-radius: 10px;
    background: var(--bg);
    color: var(--muted);
  }
  .text {
    min-width: 0;
  }
  p {
    margin: 3px 0 0;
    color: var(--muted);
    font-size: 12.5px;
    line-height: 1.5;
    text-wrap: pretty;
  }
  @media (max-width: 760px) {
    .heading {
      flex-basis: 100%;
    }
    .symbol {
      width: 36px;
      height: 36px;
    }
  }
</style>
