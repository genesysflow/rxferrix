import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vitest/config";

const clientSrc = (file: string) => decodeURIComponent(new URL(`../client/src/${file}`, import.meta.url).pathname);

/** Server rendering: Svelte's server build, components compiled for the server, no DOM. */
export default defineConfig({
  plugins: [svelte()],
  resolve: {
    alias: [
      { find: /^@rxferrix\/client$/, replacement: clientSrc("index.ts") },
      { find: /^@rxferrix\/client\/testing$/, replacement: clientSrc("testing.ts") },
    ],
  },
  test: {
    include: ["test/**/*.ssr.ts"],
    environment: "node",
  },
});
