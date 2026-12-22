import { createContext, createElement, useContext, useMemo, type ReactNode } from "react";
import { getAuth, type RxFerrixAuthOptions, type RxFerrixClient } from "@rxferrix/client";

const RxFerrixContext = createContext<RxFerrixClient | null>(null);
RxFerrixContext.displayName = "RxFerrixContext";

export interface RxFerrixProviderProps {
  client: RxFerrixClient;
  /**
   * Attach the built-in auth (`getAuth(client, options)`) when the provider first renders, so the stored session is
   * sent before any query: `true`, or the {@link RxFerrixAuthOptions} to create it with. Without it, auth is attached
   * by the first component that uses an auth hook, and queries rendered before that run anonymously. Leave it out
   * when you use another auth provider (`client.setAuth`) or none.
   */
  auth?: boolean | RxFerrixAuthOptions;
  children?: ReactNode;
}

/** Makes a {@link RxFerrixClient} available to the RxFerrix hooks below it. */
export function RxFerrixProvider({ client, auth, children }: RxFerrixProviderProps): ReactNode {
  const withAuth = auth !== undefined && auth !== false;
  // During render, before any child subscribes (effects run child-first). `getAuth` creates one auth per client and
  // returns it on every later call, so rendering twice (StrictMode, a discarded concurrent render) is harmless.
  useMemo(() => {
    if (withAuth) getAuth(client, auth === true ? undefined : auth);
    // The options are only read when the auth is created.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, withAuth]);
  return createElement(RxFerrixContext.Provider, { value: client }, children);
}

/** The client from the nearest {@link RxFerrixProvider}. Throws if there is none. */
export function useRxFerrix(): RxFerrixClient {
  const client = useContext(RxFerrixContext);
  if (client === null) {
    throw new Error(
      "Could not find a RxFerrixClient. Wrap your component tree in <RxFerrixProvider client={new RxFerrixClient(url)}>.",
    );
  }
  return client;
}
