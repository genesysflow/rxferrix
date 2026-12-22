<script lang="ts">
  import type { Component } from "svelte";
  import { setupRxFerrix } from "../src/lib/index.js";
  import type { RxFerrixClient } from "@rxferrix/client";
  import type { SetupRxFerrixOptions } from "../src/lib/index.js";

  let {
    client,
    child,
    props = {},
    options,
  }: { client: RxFerrixClient; child: Component<any>; props?: Record<string, unknown>; options?: SetupRxFerrixOptions } =
    $props();

  // svelte-ignore state_referenced_locally
  setupRxFerrix(client, options);
  const Child = $derived(child);
</script>

<Child {...props} />
