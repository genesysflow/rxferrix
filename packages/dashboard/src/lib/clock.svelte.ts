/**
 * A clock that ticks while the calling component is mounted (call it during component setup). Queries compute
 * time-derived values such as a session's `expired` when they run, and a live query reruns when its data changes,
 * not when time passes: check against `now` too so such values don't go stale while a page stays open.
 */
export function ticking(intervalMs = 30_000): { readonly now: number } {
  let now = $state(Date.now());
  $effect(() => {
    const timer = setInterval(() => (now = Date.now()), intervalMs);
    return () => clearInterval(timer);
  });
  return {
    get now() {
      return now;
    },
  };
}

/**
 * Run `task` now and again `everyMs` after each run ended, until the returned function is called. `task` asks
 * `stopped()` after each await, to leave the state of a component (or an effect run) that is gone alone.
 */
export function poll(everyMs: number, task: (stopped: () => boolean) => Promise<void>): () => void {
  let stopped = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  async function run() {
    await task(() => stopped);
    if (!stopped) timer = setTimeout(run, everyMs);
  }
  void run();
  return () => {
    stopped = true;
    clearTimeout(timer);
  };
}

/** A session is expired if the query said so or its expiry has passed since. */
export function sessionExpired(s: { expired: boolean; expiresAt: number }, now: number): boolean {
  return s.expired || s.expiresAt <= now;
}
