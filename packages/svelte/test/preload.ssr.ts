import { render } from "svelte/server";
import { afterEach, expect, it, vi } from "vitest";
import type { Preloaded } from "@rxferrix/client";
import type { api } from "./api.js";
import SsrPage from "./SsrPage.svelte";

const preloaded = (text: string) =>
  ({ path: "todos:get", args: { id: "a" }, value: { _id: "a", text } }) as Preloaded<typeof api.todos.get>;

afterEach(() => vi.unstubAllGlobals());

it("server-renders preloaded data with setupRxFerrix, without a WebSocket", () => {
  const constructed = vi.fn();
  vi.stubGlobal(
    "WebSocket",
    class {
      constructor() {
        constructed();
      }
    },
  );
  const { body } = render(SsrPage, {
    props: { data: preloaded("from the server") },
  });
  expect(body).toContain("todo: from the server");
  expect(constructed).not.toHaveBeenCalled(); // no socket per server render
  // And with no WebSocket at all (older Node):
  vi.stubGlobal("WebSocket", undefined);
  expect(
    render(SsrPage, { props: { data: preloaded("x") } }).body,
  ).toContain("todo: x");
});
