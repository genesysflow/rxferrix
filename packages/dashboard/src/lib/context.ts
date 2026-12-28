/** Shared dashboard state: the table list (for following ids) and the auth instance. */
import { getContext, setContext } from "svelte";
import type { RxFerrixAuth } from "@rxferrix/client";
import type { TableSummary } from "./api.js";

/** The context key (exported for component tests). */
export const DASHBOARD_CONTEXT = Symbol("rxferrix-dashboard");

export interface DashboardContext {
  auth: RxFerrixAuth;
  /** The live table list (undefined while loading). */
  readonly tables: TableSummary[] | undefined;
  /**
   * How many documents a table has: polled, so up to a few seconds old, and only on the pages that show counts (a
   * live count would make the server count every table again on every write). Undefined until the first answer.
   */
  documents(table: string): number | undefined;
  /** Table name for a table number (from an id). */
  tableByNumber(n: number): TableSummary | undefined;
  /** Show a transient message. */
  toast(message: string, kind?: "info" | "error"): void;
}

export function setDashboard(ctx: DashboardContext): void {
  setContext(DASHBOARD_CONTEXT, ctx);
}

export function dashboardContext(): DashboardContext {
  return getContext<DashboardContext>(DASHBOARD_CONTEXT);
}
