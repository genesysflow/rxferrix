<script lang="ts">
  import type { Preloaded } from "@rxferrix/client";
  import { setupRxFerrix } from "../src/lib/index.js";
  import PreloadedView from "./PreloadedView.svelte";
  import type { api } from "./api.js";

  let { data }: { data: Preloaded<typeof api.todos.get> } = $props();

  // What a SvelteKit root layout does: a client per server render, from a URL.
  setupRxFerrix("http://localhost:3210", { unsavedChangesWarning: false });
</script>

<PreloadedView {data} />
