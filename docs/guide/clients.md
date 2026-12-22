# Connect a client

`@rxferrix/client` handles subscriptions, reconnects, and requests. `@rxferrix/react` and `@rxferrix/svelte` add framework bindings. All use the function references generated from your backend.

The examples use a `tasks` module with `list`, `add`, and `set_done` functions. The [functions guide](/guide/functions) defines those functions; the project generator includes a simpler unfiltered `list`.

## Set up React

Install `@rxferrix/react` and create one client outside component rendering:

```tsx
import { createRoot } from "react-dom/client";
import { RxFerrixClient, RxFerrixProvider } from "@rxferrix/react";
import { App } from "./App";

const client = new RxFerrixClient(window.location.origin);

createRoot(document.getElementById("root")!).render(
  <RxFerrixProvider client={client}>
    <App />
  </RxFerrixProvider>,
);
```

The generated app already does this. `window.location.origin` works when Vite proxies `/api` during development and when the backend serves the built frontend. For a separate backend origin, pass that URL and configure the server's CORS origins.

The provider makes the client available to descendant hooks. If you own the client lifetime, call `client.close()` when the app no longer needs it.

A client opens its WebSocket lazily: on the first subscription, mutation or action, or once it has an auth token for the server to confirm. Creating one is cheap and opens nothing, also during server rendering, where there may be no `WebSocket` at all. Pass `{ connect: "eager" }` to connect in the constructor instead.

## Read data in React

```tsx
import { useQuery, useQueryWithStatus } from "@rxferrix/react";
import { api } from "./rxferrix";

const tasks = useQuery(api.tasks.list, { done: false });
const { data, error, isLoading } = useQueryWithStatus(api.tasks.list, {});
```

Use one of these hooks for a given view. `useQuery` returns `undefined` while loading and throws a query error for an error boundary. `useQueryWithStatus` returns the error as a value for inline rendering.

Arguments are compared by value, so a fresh inline object does not resubscribe. Pass `"skip"` as the arguments when required inputs are unavailable. Changing arguments normally shows loading until the new result arrives. `useQueryKeepingPrevious` retains the previous result and marks it with `isStale` while the next result loads.

`useSuspenseQuery` suspends for the nearest `<Suspense>` boundary until the first result arrives, so its value is never `undefined`; errors go to the error boundary. It holds the subscription while the component is suspended, and later updates re-render without suspending. New arguments suspend again; wrap the change in `startTransition` to keep the old value on screen meanwhile. It runs in the browser only: for server rendering, see [Server rendering](#server-rendering-and-http).

```tsx
function TaskList() {
  const tasks = useSuspenseQuery(api.tasks.list, {});
  return <ul>{tasks.map((task) => <li key={task._id}>{task.text}</li>)}</ul>;
}

<Suspense fallback={<p>Loading…</p>}>
  <TaskList />
</Suspense>
```

`useQueries` subscribes to a set of queries that changes between renders, such as one query per item of a list, where calling a hook in a loop would break the rules of hooks. It takes an object of `{ query, args }` entries (`args` may be `"skip"`) and returns `{ data, error, isLoading }` per key. The returned object and each entry stay the same while their results don't change.

```tsx
const users = useQueries(
  Object.fromEntries(ids.map((id) => [id, { query: api.users.get, args: { id } }])),
);
const first = users[ids[0]]?.data;
```

## Set up Svelte 5

Install `@rxferrix/svelte`. Call `setupRxFerrix` during component initialization, usually in the root component:

```svelte
<script lang="ts">
  import { setupRxFerrix } from "@rxferrix/svelte";
  setupRxFerrix(window.location.origin);
</script>
```

A URL creates a client that closes when the component is destroyed. Passing an existing client leaves its lifetime to you. The client connects lazily, so creating it during server rendering opens no socket; with SvelteKit, pass the backend URL from your configuration instead of `window.location.origin` (which only exists in the browser), and see [Server rendering](#server-rendering-and-http) for data in the server-rendered HTML.

In a component using the client:

```svelte
<script lang="ts">
  import { useQuery } from "@rxferrix/svelte";
  import { api } from "./rxferrix";

  let done = $state(false);
  const tasks = useQuery(api.tasks.list, () => ({ done }));
</script>

{#if tasks.isLoading}
  <p>Loading…</p>
{:else if tasks.error}
  <p>{tasks.error.message}</p>
{:else}
  <ul>
    {#each tasks.data ?? [] as task (task._id)}
      <li>{task.text}</li>
    {/each}
  </ul>
{/if}
```

Svelte arguments are a function so reactive inputs are tracked. Return `"skip"` to disable the subscription. Read `tasks.data`, `tasks.error`, `tasks.isLoading`, and `tasks.isStale` directly in reactive code; destructuring their current values loses that reactive access. Use `{ keepPreviousData: true }` as the third argument to retain previous results while arguments change.

## Call mutations and actions

React and Svelte expose `useMutation` and `useAction`:

```ts
const add = useMutation(api.tasks.add);
await add({ text: "Buy milk" });
```

Call the hook where your framework expects it, then invoke the returned function from an event handler. Catch rejected promises to display failures. A mutation promise resolves after the client's subscribed results reach the mutation's commit. Actions resolve when their work finishes.

Subscriptions update automatically after a mutation. You do not call a refetch method. Results are read-only: use a copy before sorting or changing an array.

## Add an optimistic update

Show a change before the server confirms it by updating matching local query results. For example, inside a React component:

```tsx
const setDone = useMutation(api.tasks.set_done, {
  optimisticUpdate: (store, args) => {
    const current = store.getQuery(api.tasks.list, {});
    if (current !== undefined) {
      store.setQuery(api.tasks.list, {}, current.map((task) =>
        task._id === args.id ? { ...task, done: args.done } : task
      ));
    }
  },
});
```

The returned function is stable across renders, and each call uses the update from the latest render, so an inline update may read props and state. Svelte's `useMutation` takes the same option. `useMutation(ref).withOptimisticUpdate(update)` still works, but in React it returns a new function on every render: avoid it where the function is an effect or memo dependency.

This updates the unfiltered `list` subscription with `{}` arguments. If you show filtered lists too, update those matching cached queries with the appropriate membership rules.

The client replays optimistic updates over every server result until the mutation is visible or fails. The update receives the client's frozen copy of the arguments as they were sent (changing your object after the call changes nothing). Build new arrays and objects. For optimistic inserts, generate temporary IDs and timestamps once per invocation, outside the replayed closure.

## Paginate a list

For the `page` query in the [functions guide](/guide/functions#paginate-a-growing-list), a React component can use:

```tsx
const { results, status, loadMore } = usePaginatedQuery(
  api.tasks.page,
  {},
  { initialNumItems: 20 },
);

// In the component's returned JSX:
<button disabled={status !== "CanLoadMore"} onClick={() => loadMore(20)}>
  Load more
</button>
```

Import `usePaginatedQuery` from your binding. React also has `usePaginatedQueryWithStatus` for inline page errors. Svelte's hook returns a reactive object with `results`, `status`, `error`, `loadMore`, and `reset`; pass its arguments as a function and read its fields directly. With `keepPreviousData: true` in the options, changing the arguments keeps the previous list in `results`, with `isStale` true, while the new first page loads.

Loaded pages remain live. Once a page has a successor, it is pinned to the cursor where the successor starts, so items inserted into its span make it grow instead of pushing items into the next page. A pinned page that grows past twice its size (page 0 of a newest-first list gets every new item) is split in two: the client asks for its first items to find a cut, subscribes both halves, and swaps them in together once both have results, without a visible change.

`reset()` on the result drops the loaded pages and starts over from the first one. The client does that by itself when the server answers a page with `invalid_cursor` (its cursors no longer belong to the query, for example after the index changed), instead of showing an error.

`insertAtTop` and `getAllPages` support optimistic changes to paginated results; the [chat example](https://github.com/genesysflow/rxferrix/tree/master/examples/chat-react) uses both.

Each loaded page is a separate query in the optimistic store. `getAllPages(store, ref, argsToMatch?)` returns `{ args, value }` for each loaded page whose arguments match, where `value` is the page result with its items in `page`. To change an item wherever it appears, write each page back with `store.setQuery`:

```tsx
import { getAllPages, useMutation } from "@rxferrix/react";

const setDone = useMutation(api.tasks.set_done, {
  optimisticUpdate: (store, args) => {
    for (const { args: pageArgs, value } of getAllPages(store, api.tasks.page)) {
      const page = value.page.map((task) => (task._id === args.id ? { ...task, done: args.done } : task));
      store.setQuery(api.tasks.page, pageArgs, { ...value, page });
    }
  },
});
```

For a query with its own arguments, pass them as `argsToMatch` (for example `{ channel }`) to change only those lists.

## Use the core client

Without React or Svelte, install `@rxferrix/client`. It also runs outside a browser, in a script or a Node service: it needs a global `fetch` and `WebSocket`, which Node 22 and later provide. On older versions, pass `webSocketConstructor` (for example from the `ws` package) in the client's options. The generated API is TypeScript with extensionless imports (`./rxferrix` is a folder): run scripts with Bun or `tsx`, or bundle them, rather than with plain `node`.

```ts
import { RxFerrixClient } from "@rxferrix/client";
import { api } from "./rxferrix";

const client = new RxFerrixClient("http://127.0.0.1:8090");
const watch = client.watchQuery(api.tasks.list, {});
const unsubscribe = watch.onUpdate(() => {
  const state = watch.localQueryState();
  if (state.status === "success") console.log(state.value);
  if (state.status === "error") console.error(state.error.message);
});

await client.mutation(api.tasks.add, { text: "Buy milk" });
const tasks = await client.query(api.tasks.list, {});

unsubscribe();
client.close();
```

`watchQuery` follows a query: it subscribes when you register a callback with `onUpdate` and stays subscribed while one is registered. `localQueryState()` never throws. It returns `{ status: "loading" }`, `{ status: "success", value }`, or `{ status: "error", error }`, where `error` is an `RxFerrixError`. `localQueryResult()` returns the value, `undefined` while loading, or throws the error. `query` is for a one-off read: it waits for the first result, unsubscribes, and resolves with the value or rejects with the error.

A paginated query has a different shape. `client.paginatedQuery(api.tasks.page, {}, { initialNumItems: 20 })` returns an object with `subscribe(callback)`, which returns the unsubscribe function, and `getCurrent()`, which returns `{ results, status, isLoading, error, loadMore, reset }`. Pages stay subscribed while a callback is registered.

The core client uses a WebSocket even for one-shot `query` calls. For one request per call, use `RxFerrixHttpClient` ([below](#server-rendering-and-http)).

## Server rendering and HTTP

`RxFerrixHttpClient` calls functions with the [HTTP API](/PROTOCOL#http-api-non-realtime) (`POST /api/query`, `/api/mutation`, `/api/action`): no WebSocket, no subscriptions, the same typed references. Use it in server code (a SvelteKit `load`, a Next.js server component, a loader), edge functions, webhooks and scripts:

```ts
import { RxFerrixHttpClient } from "@rxferrix/client";

const http = new RxFerrixHttpClient("http://127.0.0.1:8090", { auth: accessToken });
const tasks = await http.query(api.tasks.list, { done: false });
await http.mutation(api.tasks.add, { text: "Buy milk" });
```

Calls are anonymous unless you pass `auth`: an access token, or a function returning one for each request (`() => auth.getAccessToken()`, or a token read from the request's cookies). `setAuth` changes it later. Results are not live, there are no optimistic updates, and HTTP mutations are not deduplicated: retrying after a lost answer may run a mutation twice. Failures reject with an `RxFerrixError` carrying the server's `code` and `data`, `invalid_token` for a token the server refuses, `http_error` (with `data.status`) for an answer that isn't the API's, or `network_error`.

To render data on the server and keep it live in the browser, fetch it with `preloadQuery` and render it with `usePreloadedQuery`. `preloadQuery(http, ref, args)` returns `{ path, args, value }`, plain JSON that can travel as page data or component props. `usePreloadedQuery` shows `value` at once, during the server render and the hydration, subscribes to the query with the same arguments, and shows the live result once it arrives. In React:

Server code imports from `@rxferrix/client`: `@rxferrix/react` and `@rxferrix/svelte` are for components (React's context, for one, can't load in a Next.js server component).

```tsx
// A Next.js server component
import { preloadQuery } from "@rxferrix/client";

const tasks = await preloadQuery(http, api.tasks.list, {});
return <TaskList preloaded={tasks} />;

// TaskList.tsx ("use client")
import { usePreloadedQuery, type Preloaded } from "@rxferrix/react";

export function TaskList({ preloaded }: { preloaded: Preloaded<typeof api.tasks.list> }) {
  const tasks = usePreloadedQuery(preloaded);
  return <ul>{tasks.map((task) => <li key={task._id}>{task.text}</li>)}</ul>;
}
```

In SvelteKit, preload in `+page.server.ts` and pass a function to `usePreloadedQuery`, so it follows the data of the next page:

```ts
// +page.server.ts
import { preloadQuery } from "@rxferrix/client";

export const load = async () => ({ tasks: await preloadQuery(http, api.tasks.list, {}) });
```

```svelte
<script lang="ts">
  import { usePreloadedQuery } from "@rxferrix/svelte";

  let { data } = $props();
  const tasks = usePreloadedQuery(() => data.tasks);
</script>

{#each tasks.data as task (task._id)}
  <li>{task.text}</li>
{/each}
```

The preloaded value is only a starting point for that one hook: it isn't put into the client's cache, so other components reading the same query load it as usual. A preload runs as whoever the HTTP client is authenticated as. To preload a signed-in user's data, the server needs their access token, which the built-in auth keeps in the browser's `localStorage`; without one, preload only public data and let the browser load the rest.

### Sign in from a script

`getAuth(client)` keeps tokens in `localStorage` where one is available (Node can provide one when configured to), otherwise in memory; `storage: new MemoryAuthStorage()` keeps them in memory either way. To choose, pass options on the first call; later calls return the same instance and ignore them:

```ts
import { getAuth, MemoryAuthStorage } from "@rxferrix/client";

const auth = getAuth(client, { storage: new MemoryAuthStorage() });
await auth.signIn({ email: "ann@example.com", password: "correct horse battery" });
```

`signUp({ email, password, name? })` creates a password account and resolves `{ verificationRequired }`. For an email code, `requestMagicLink({ email })` sends one (in `--dev` without SMTP it appears in the backend log), and `verifyCode({ email, code })` signs in. `signIn` and `verifyCode` resolve `{ mfaRequired: false }`, or `{ mfaRequired: true, mfaToken }` for an account with [two-factor authentication](/guide/auth#add-two-factor-authentication). Once signed in, the client's calls run as that user.

To keep a script signed in between runs, pass your own `storage`. It implements `AuthStorage`: `getItem(key)`, `setItem(key, value)` and `removeItem(key)`, each either synchronous or returning a promise. `getAuth` reads the stored tokens when it is created and authenticates the client's socket with them, refreshing them as needed and saving each new pair through `setItem`. A file-backed store:

```ts
import { chmodSync, readFileSync, writeFileSync } from "node:fs";
import { getAuth, type AuthStorage } from "@rxferrix/client";

const path = "auth.json";
const read = (): Record<string, string> => {
  try { return JSON.parse(readFileSync(path, "utf8")); } catch { return {}; }
};
// Only the owner can read it: it holds a refresh token.
const write = (data: Record<string, string>) => {
  writeFileSync(path, JSON.stringify(data), { mode: 0o600 });
  chmodSync(path, 0o600);
};
const fileStorage: AuthStorage = {
  getItem: (key) => read()[key] ?? null,
  setItem: (key, value) => write({ ...read(), [key]: value }),
  removeItem: (key) => {
    const { [key]: _, ...rest } = read();
    write(rest);
  },
};

const auth = getAuth(client, { storage: fileStorage });
if ((await auth.getAccessToken()) === null) {
  await auth.signIn({ email: "bot@example.com", password: process.env.BOT_PASSWORD! });
}
```

`getAccessToken()` waits for the stored tokens, refreshes them when they are about to expire, and resolves `null` when there is no session. The file holds a refresh token: keep it private.

### Upload a file from a script

[`uploadFile`](/guide/file-storage) takes any `Blob`. In `--dev`, upload URLs are root-relative (`/api/storage/upload?...`) unless the server has a `--public-url`. A browser resolves them against the page; elsewhere, pass the server's address as `baseUrl`:

```ts
import { readFile } from "node:fs/promises";
import { uploadFile } from "@rxferrix/client";

const url = await client.mutation(api.files.generate_upload_url, {});
const blob = new Blob([await readFile("photo.png")], { type: "image/png" });
const storageId = await uploadFile(url, blob, { baseUrl: "http://127.0.0.1:8090", filename: "photo.png" });
```

A `Blob` has no name, so pass `filename` to store one. Without `XMLHttpRequest`, the upload uses `fetch`, and `onProgress` reports only the start and the end.

## Use the client in another project

The client packages are on npm: `@rxferrix/client`, `@rxferrix/react`, and `@rxferrix/svelte`. The generated API files import from `@rxferrix/client`, so add it to any project that uses them. From the backend's directory, write the generated files into that project:

```sh
cargo run -- codegen --out ../my-script/src/rxferrix
```

To regenerate on every development start instead, run `cargo run -- serve --dev --codegen-out DIR`, or set `RXFERRIX_CODEGEN_OUT=DIR`. Without either, `serve --dev` writes no files. A web app made by `rxferrix new` sets `RXFERRIX_CODEGEN_OUT` in its `.cargo/config.toml`, which `cargo run` and `rxferrix dev` apply; a binary started directly does not read that file. `codegen` without `--out` also uses `RXFERRIX_CODEGEN_OUT`, else `rxferrix-generated`.

## Auth, connection state, and retries

React has `useRxFerrixAuth`, `useAuthActions`, and `useCurrentUser`; Svelte has `useAuth` and `useCurrentUser`. See [Auth](/guide/auth) for setup, a React sign-in form, and external token providers.

With the built-in auth, attach it when the app starts so a stored session is sent before the first query: `<RxFerrixProvider client={client} auth>` in React, `setupRxFerrix(url, { auth: true })` in Svelte. Either also takes the `getAuth` options in place of `true` (for example `auth={{ storage }}`). Without it, auth is attached by the first component that uses an auth hook, and queries rendered before that run anonymously; the client logs a warning when that happens with a stored session. Leave it out with an external token provider (`client.setAuth`).

Svelte's `useAuth()` returns the state fields `isLoading`, `isAuthenticated`, `userId`, and `isAdmin`, which are reactive, together with the auth actions (`signIn`, `signUp`, `signOut`, `requestMagicLink`, `verifyCode`, `verifyMfa`, and the rest) and the underlying manager as `auth`. Call it during component initialization:

```svelte
<script lang="ts">
  import { useAuth } from "@rxferrix/svelte";

  const auth = useAuth();
  let email = $state("");
  let password = $state("");

  async function signIn(event: SubmitEvent) {
    event.preventDefault();
    await auth.signIn({ email, password });
  }
</script>

{#if auth.isLoading}
  <p>Loading…</p>
{:else if auth.isAuthenticated}
  <button onclick={() => auth.signOut()}>Sign out</button>
{:else}
  <form onsubmit={signIn}>
    <input type="email" bind:value={email} />
    <input type="password" bind:value={password} />
    <button>Sign in</button>
  </form>
{/if}
```

Catch the rejection in `signIn` to show errors such as `invalid_credentials`. `signIn` resolves `{ mfaRequired: true, mfaToken }` instead of signing in for an account with two-factor authentication; finish with `auth.verifyMfa(mfaToken, code)`. Svelte's `useCurrentUser()` returns `{ data, isLoading }`, where `data` is the user's document, or `null` when signed out.

`useConnectionState()` returns connection/request state in React. Svelte returns an object whose `.current` is reactive. Use this to show connection loss or pending work. With the core client, `client.connectionState()` returns the current state, and `client.subscribeToConnectionState(callback)` calls back with each change and returns the unsubscribe function. The state has `isWebSocketConnected`, `hasEverConnected`, `connectionCount`, `connectionRetries`, `hasInflightRequests`, `inflightMutations`, `inflightActions`, `timeOfOldestInflightRequest` (a `Date` or `null`), and `isAuthenticated` (the server accepted the current token).

Request failures are `RxFerrixError` objects. Expected server errors preserve the `UserError` code, message, and data. Client errors include `ConnectionLost`, `ClientClosed`, `OutcomeUnknown`, `too_many_queries`, and `args_too_large` (arguments that do not fit in one 2 MiB message; the call is refused before anything is sent).

Unanswered mutations are retried only within the supported window and identity. An `OutcomeUnknown` means the mutation may already have committed. Actions interrupted by connection loss reject with `ConnectionLost` and are not automatically retried. See [reconnect behavior](/guide/things-to-know#reconnects-and-retries) before adding application retries.
