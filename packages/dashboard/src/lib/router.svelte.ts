/**
 * A tiny path router under `/_/` (the server answers every `/_/…` path with index.html).
 *
 * Routes: `/_/` overview, `/_/data[/<table>][?doc=<id>]`, `/_/functions[?fn=<path>]`, `/_/logs[?fn=<path>&minUs=<µs>]`, `/_/users`,
 * `/_/files[?file=<id>]`, `/_/scheduler[?state=<state>]`, `/_/workflows[?state=<state>&id=<id>]`, `/_/migrations`, `/_/backups`, `/_/analytics`, `/_/environment`, `/_/settings`,
 * `/_/orgs[?q=<name>]`, `/_/servers`, `/_/audit[?action=…&table=…&target=…&admin=…]`, `/_/account`, `/_/setup#token=…`.
 *
 * `/_/orgs/<name>/<route>` is the same dashboard for the database of one org ({@link ORG}).
 */
export const BASE = "/_/";

/** The org a path is about, or null for the main database. */
export function orgOf(pathname: string): string | null {
  return /^\/_\/orgs\/([a-z0-9-]+)(\/|$)/.exec(pathname)?.[1] ?? null;
}

/** The dashboard's root for an org's database, or for the main one. */
export function rootOf(org: string | null): string {
  return org ? `${BASE}orgs/${org}/` : BASE;
}

/**
 * The org this page is about, for as long as it is loaded: another one, or the main database, is another connection
 * to the server, so links there load the page anew.
 */
export const ORG = orgOf(location.pathname);
const ROOT = rootOf(ORG);

export type Page =
  | "overview"
  | "data"
  | "functions"
  | "logs"
  | "users"
  | "orgs"
  | "servers"
  | "files"
  | "scheduler"
  | "workflows"
  | "migrations"
  | "backups"
  | "analytics"
  | "environment"
  | "settings"
  | "audit"
  | "account"
  | "setup";

export interface Route {
  page: Page;
  /** Path segments after the page (e.g. the table name). */
  rest: string[];
  params: URLSearchParams;
}

/** A path segment, decoded; as typed when it isn't valid percent-encoding (a stray `%` must not blank the dashboard). */
function decodeSegment(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return segment;
  }
}

export function parseRoute(pathname: string, search: string): Route {
  const root = rootOf(orgOf(pathname));
  const path = pathname.startsWith(root) ? pathname.slice(root.length) : pathname === root.slice(0, -1) ? "" : pathname.replace(/^\/+/, "");
  const [first = "", ...rest] = path.split("/").filter(Boolean).map(decodeSegment);
  const pages: Page[] = [
    "data",
    "functions",
    "logs",
    "users",
    "orgs",
    "servers",
    "files",
    "scheduler",
    "workflows",
    "migrations",
    "backups",
    "analytics",
    "environment",
    "settings",
    "audit",
    "account",
    "setup",
  ];
  const page = (pages as string[]).includes(first) ? (first as Page) : "overview";
  return { page, rest, params: new URLSearchParams(search) };
}

export function href(page: Page, rest: string[] = [], params: Record<string, string | null | undefined> = {}): string {
  const path = page === "overview" ? "" : [page, ...rest].map(encodeURIComponent).join("/");
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v) p.set(k, v);
  const qs = p.toString();
  return `${ROOT}${path}${qs ? `?${qs}` : ""}`;
}

class Router {
  url = $state({ pathname: location.pathname, search: location.search });
  route = $derived(parseRoute(this.url.pathname, this.url.search));

  constructor() {
    addEventListener("popstate", () => this.sync());
  }

  private sync() {
    // Back or forward to another database's pages.
    if (orgOf(location.pathname) !== ORG) return location.reload();
    this.url = { pathname: location.pathname, search: location.search };
  }

  navigate(to: string, options: { replace?: boolean } = {}) {
    if (to === location.pathname + location.search) return;
    if (options.replace) history.replaceState(null, "", to);
    else history.pushState(null, "", to);
    this.sync();
  }
}

export const router = new Router();

/** onclick for `<a href>`: client-side navigation unless a modifier key asks for a new tab. */
export function link(e: MouseEvent) {
  const a = e.currentTarget as HTMLAnchorElement;
  if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
  e.preventDefault();
  router.navigate(a.getAttribute("href")!);
}
