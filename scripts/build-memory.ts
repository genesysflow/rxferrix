// How much memory the compiler takes for a large app. Apps grow until a build no longer fits their CI: most of what
// rustc keeps in memory is the code the macros write for each table, type and function, and the framework's generic
// code compiled again for each of an app's types.
//
//   bun scripts/build-memory.ts                 # a debug build of 60 modules: peak memory and time
//   bun scripts/build-memory.ts --max-mb 2000   # fails above this peak (`scripts/ci.sh build-memory`, every night)
//   bun scripts/build-memory.ts --modules 100 --release --keep
//
// The app has what real ones have, not only plain structs: `#[serde(default)]` and renamed fields, structs of more
// than 16 fields, enums, tagged enums, flattened documents, and tests that call the functions (`--test` builds those).
// Only the app's own crate counts: what it depends on is built first. Builds into target/, like `scripts/ci.sh new`.
// Linux and macOS.

import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";

const ROOT = join(import.meta.dir, "..");
const APP = join(ROOT, "target/build-memory-app");

const { values } = parseArgs({
  options: {
    modules: { type: "string", default: "60" },
    "max-mb": { type: "string" },
    release: { type: "boolean", default: false },
    test: { type: "boolean", default: false },
    keep: { type: "boolean", default: false },
  },
});
const modules = Number(values.modules);

/** One feature: two tables, five types and eight functions, with tests of them. */
function module(n: number): string {
  const wide = Array.from({ length: 20 }, (_, i) => `    pub total_${i}: ${i % 3 ? "f64" : "Option<String>"},`).join("\n");
  return `//! Feature ${n}.
use rxferrix::prelude::*;

/// How far an order is.
#[object]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Stage${n} {
    #[default]
    Draft,
    InProgress,
    #[serde(rename = "finished")]
    Done,
}

/// An order.
#[table(name = "orders_${n}")]
#[index(by_stage = [stage])]
pub struct Order${n} {
    pub title: String,
    pub stage: Stage${n},
    pub quantity: f64,
    pub customer: Option<String>,
    #[serde(default)]
    pub urgent: bool,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[table(name = "lines_${n}")]
#[index(by_order = [order])]
pub struct Line${n} {
    pub order: Id<Order${n}>,
    pub name: String,
    pub price: f64,
    pub note: Option<String>,
}

/// What happened to an order.
#[object]
#[serde(tag = "kind")]
#[derive(Clone, Debug, PartialEq)]
pub enum Change${n} {
    Renamed { title: String },
    Moved { stage: Stage${n}, by: Option<String> },
    Removed,
}

/// A new line.
#[object]
#[derive(Clone, Debug, PartialEq)]
pub struct NewLine${n} {
    pub name: String,
    /// In lei.
    pub price: f64,
    #[serde(default)]
    pub note: Option<String>,
}

/// An order with its lines.
#[object]
#[derive(Clone, Debug)]
pub struct OrderView${n} {
    #[serde(flatten)]
    pub order: Doc<Order${n}>,
    pub lines: Vec<Doc<Line${n}>>,
    pub changes: Vec<Change${n}>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<Stage${n}>,
}

/// The totals of a stage.
#[object]
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Report${n} {
    pub stage: Stage${n},
${wide}
}

/// The orders of a stage.
#[query]
pub async fn list(ctx: &QueryCtx, stage: Option<Stage${n}>) -> Result<Vec<Doc<Order${n}>>> {
    match stage {
        Some(stage) => ctx.db.query::<Order${n}>().by(Order${n}::by_stage, stage).take(100).await,
        None => ctx.db.query::<Order${n}>().take(100).await,
    }
}

#[query]
pub async fn get(ctx: &QueryCtx, id: Id<Order${n}>) -> Result<Option<OrderView${n}>> {
    let Some(order) = ctx.db.get(id).await? else { return Ok(None) };
    let lines = ctx.db.query::<Line${n}>().by(Line${n}::by_order, id).collect().await?;
    let changes = vec![Change${n}::Moved { stage: order.stage, by: None }, Change${n}::Removed];
    Ok(Some(OrderView${n} { order, lines, changes, next: None }))
}

#[query]
pub async fn report(ctx: &QueryCtx, stage: Stage${n}) -> Result<Report${n}> {
    let orders = list(ctx, Some(stage)).await?;
    Ok(Report${n} { stage, total_1: orders.iter().map(|o| o.quantity).sum(), ..Default::default() })
}

#[mutation]
pub async fn create(
    ctx: &MutationCtx,
    #[validate(trim, non_empty)] title: String,
    quantity: f64,
    #[serde(default)] tags: Vec<String>,
    lines: Vec<NewLine${n}>,
) -> Result<Id<Order${n}>> {
    let stage = Stage${n}::Draft;
    let order =
        ctx.db.insert(Order${n} { title, stage, quantity, customer: None, urgent: false, tags }).await?;
    for NewLine${n} { name, price, note } in lines {
        ctx.db.insert(Line${n} { order, name, price, note }).await?;
    }
    Ok(order)
}

#[mutation]
pub async fn apply(ctx: &MutationCtx, id: Id<Order${n}>, change: Change${n}) -> Result<()> {
    match change {
        Change${n}::Renamed { title } => ctx.db.patch(id, patch!(Order${n} { title })).await,
        Change${n}::Moved { stage, .. } => ctx.db.patch(id, patch!(Order${n} { stage })).await,
        Change${n}::Removed => ctx.db.delete(id).await,
    }
}

#[mutation]
pub async fn mark_urgent(ctx: &MutationCtx, id: Id<Order${n}>, urgent: bool, customer: Option<String>) -> Result<()> {
    ctx.db.patch(id, patch!(Order${n} { urgent, customer })).await
}

#[internal_mutation]
pub async fn clear(ctx: &MutationCtx, stage: Stage${n}) -> Result<u32> {
    let orders = ctx.db.query::<Order${n}>().by(Order${n}::by_stage, stage).take(100).await?;
    for order in &orders {
        ctx.db.delete(order.id).await?;
    }
    Ok(orders.len() as u32)
}

#[action]
pub async fn tidy(ctx: &ActionCtx) -> Result<u32> {
    ctx.run_mutation::<clear>(Stage${n}::Done).await?;
    Ok(ctx.run_query::<list>(None).await?.len() as u32)
}

#[cfg(test)]
mod tests {
    use rxferrix::testing::TestApp;

    use super::*;

    #[rxferrix::test]
    async fn an_order_moves_on(t: TestApp) {
        let line = NewLine${n} { name: "a".into(), price: 2.0, note: None };
        let id = t.mutation::<create>(("one".to_string(), 3.0, vec![], vec![line])).await.unwrap();
        t.mutation::<apply>((id, Change${n}::Moved { stage: Stage${n}::Done, by: None })).await.unwrap();
        t.mutation::<mark_urgent>((id, true, None)).await.unwrap();
        let view = t.query::<get>(id).await.unwrap().unwrap();
        assert_eq!((view.order.stage, view.order.urgent, view.lines.len()), (Stage${n}::Done, true, 1));
        assert_eq!(t.query::<report>(Stage${n}::Done).await.unwrap().total_1, 3.0);
        assert_eq!(t.query::<list>(Some(Stage${n}::Done)).await.unwrap().len(), 1);
        assert_eq!(t.action::<tidy>(()).await.unwrap(), 0);
    }
}
`;
}

function write() {
  rmSync(APP, { recursive: true, force: true });
  mkdirSync(join(APP, "src"), { recursive: true });
  // Debug info as in the apps \`rxferrix new\` creates.
  writeFileSync(
    join(APP, "Cargo.toml"),
    `[package]
name = "build-memory-app"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

[dependencies]
rxferrix = { path = "../../crates/rxferrix" }

[profile.dev]
debug = "line-tables-only"

[profile.dev.package."*"]
debug = false
`,
  );
  writeFileSync(join(APP, "Cargo.lock"), Bun.spawnSync(["cat", join(ROOT, "Cargo.lock")]).stdout);
  const names = Array.from({ length: modules }, (_, i) => `feature_${i}`);
  names.forEach((name, i) => writeFileSync(join(APP, `src/${name}.rs`), module(i)));
  writeFileSync(
    join(APP, "src/lib.rs"),
    `${names.map((n) => `pub mod ${n};`).join("\n")}

#[rxferrix::app]
pub fn configure() -> rxferrix::RxFerrix {
    rxferrix::RxFerrix::new()
}
`,
  );
}

/** Runs cargo in the app; the peak memory of the largest process it started, in MB. */
function cargo(args: string[], env: Record<string, string> = {}): number {
  const run = Bun.spawnSync(["cargo", ...args], {
    cwd: APP,
    stdout: "inherit",
    stderr: "inherit",
    env: { ...process.env, CARGO_INCREMENTAL: "0", CARGO_TARGET_DIR: join(ROOT, "target"), ...env },
  });
  if (run.exitCode !== 0) process.exit(run.exitCode ?? 1);
  return run.resourceUsage.maxRSS / 1e6;
}

write();
const profile = values.release ? ["--release"] : [];
const what = values.test ? ["test", "--no-run", "--lib"] : ["build", "--lib"];
// The dependencies: an app without modules.
const lib = join(APP, "src/lib.rs");
const full = await Bun.file(lib).text();
writeFileSync(lib, "");
cargo([...what, ...profile]);
writeFileSync(lib, full);
const start = performance.now();
const peak = Math.round(cargo([...what, ...profile]));
const secs = ((performance.now() - start) / 1000).toFixed(0);
const kind = `${values.release ? "release" : "debug"} ${values.test ? "test " : ""}build`;
console.log(`${modules} modules, ${kind}: ${peak} MB at the peak, ${secs} s`);
if (!values.keep) rmSync(APP, { recursive: true, force: true });
const max = values["max-mb"] === undefined ? Infinity : Number(values["max-mb"]);
if (peak > max) {
  console.error(`more than ${max} MB: something the macros write, or that is compiled per type, has grown`);
  process.exit(1);
}
