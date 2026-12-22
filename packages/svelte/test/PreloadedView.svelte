<script lang="ts">
  import { usePreloadedQuery, type Preloaded } from "../src/lib/index.js";
  import { api } from "./api.js";

  let { data }: { data: Preloaded<typeof api.todos.get> } = $props();

  const todo = usePreloadedQuery(() => data);
</script>

<p>todo: {todo.data?.text ?? "null"}</p>
