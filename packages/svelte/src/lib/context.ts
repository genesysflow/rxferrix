import { getContext, hasContext, onDestroy, setContext } from "svelte";
import { RxFerrixClient, getAuth, type RxFerrixAuthOptions, type RxFerrixClientOptions } from "@rxferrix/client";

const CLIENT_KEY = Symbol.for("@rxferrix/svelte:client");

export interface SetupRxFerrixOptions extends RxFerrixClientOptions {
  /**
   * Attach the built-in auth (`getAuth(client, options)`) right away, so the stored session is sent before any
   * query: `true`, or the {@link RxFerrixAuthOptions} to create it with. Without it, auth is attached by the first
   * `useAuth()` / `useCurrentUser()`, and queries that start before that run anonymously. Leave it out when you use
   * another auth provider (`client.setAuth`) or none.
   */
  auth?: boolean | RxFerrixAuthOptions;
}

/**
 * Puts a RxFerrix client into Svelte context for this component and its descendants. Call it during component
 * initialization (typically in the root layout).
 *
 * Given a URL, a new client is created and closed again when the component is destroyed. Given a client, it is used
 * as is and its lifetime is the caller's responsibility (the client options are then ignored, `auth` is not).
 */
export function setupRxFerrix(urlOrClient: string | RxFerrixClient, options: SetupRxFerrixOptions = {}): RxFerrixClient {
  const { auth, ...clientOptions } = options;
  const client = typeof urlOrClient === "string" ? new RxFerrixClient(urlOrClient, clientOptions) : urlOrClient;
  if (auth !== undefined && auth !== false) getAuth(client, auth === true ? undefined : auth);
  setContext(CLIENT_KEY, client);
  if (typeof urlOrClient === "string") onDestroy(() => client.close());
  return client;
}

/** The client set up by {@link setupRxFerrix} in an ancestor component. Must be called during component init. */
export function getRxFerrixClient(): RxFerrixClient {
  if (!hasContext(CLIENT_KEY)) {
    throw new Error("No RxFerrix client found in context. Call setupRxFerrix(url) in a parent component.");
  }
  return getContext<RxFerrixClient>(CLIENT_KEY);
}
