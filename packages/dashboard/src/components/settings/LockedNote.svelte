<script lang="ts">
  /** Shown instead of a field the server's configuration fixes. */
  let { what, effective }: { what: string; effective: string } = $props();
</script>

<p class="locked" data-testid="locked-note">
  <span aria-hidden="true">🔒</span>
  <span
    ><strong>{what} is set by the server's configuration</strong> (in code, a command-line flag or an environment
    variable), which takes precedence over settings, so it can't be changed here. In effect: <span class="mono">{effective}</span></span
  >
</p>

<style>
  .locked {
    display: flex;
    gap: 8px;
    margin: 4px 0;
    padding: 8px 10px;
    background: var(--panel-2);
    border-radius: var(--radius);
    font-size: 13px;
    color: var(--muted);
  }
  .locked strong {
    color: var(--text);
  }
</style>
