<script lang="ts">
  let { message }: { message: string | null | undefined } = $props();
</script>

{#if message}<div class="field-error" role="alert">{message}</div>{/if}

<style>
  .field-error {
    color: var(--err);
    font-size: 12.5px;
    margin-top: 3px;
  }
</style>
