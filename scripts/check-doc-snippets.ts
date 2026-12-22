// Compile the Rust snippets of the documentation, so that a renamed method or a changed signature fails a check
// instead of a reader (the nightly workflow runs this).
//
//   bun scripts/check-doc-snippets.ts              # every page: docs/**/*.md and README.md
//   bun scripts/check-doc-snippets.ts docs/guide/functions.md
//   bun scripts/check-doc-snippets.ts --list       # which blocks are checked and which aren't, and why
//
// What is checked: each ```rust block made of whole items only (`use`, `#[...]` attributes, `pub fn`, `struct`,
// `impl`, `mod`, ...). Blocks with statements or expressions at the top (`ctx.db.patch(..).await?;`, a field list)
// are fragments of something larger and are left out. The blocks of one page go into one module, in order, after
// `use rxferrix::prelude::*;`, so a block can use the table an earlier block on the page defined; pages don't see
// each other. They are built as a crate of their own (target/doc-snippets, sharing this repository's target directory
// and Cargo.lock) with `cargo check --tests`, and the errors point at the Markdown lines.
//
// In the Markdown, an HTML comment on the line before a block (invisible on the site) changes what is checked:
//
//   <!-- snippet: skip -->          leave this block out (say why next to it, e.g. "needs the app's own types")
//   <!-- snippet: check -->         check it although it doesn't look complete; fragments then need a context:
//   <!-- snippet: context
//   #[table(name = "tasks")] pub struct Task { pub owner: Id<User> }
//   -->                             Rust code for this page's module, before its blocks (types the page assumes)
//
// Environment: FEATURES (rxferrix features to build with; default "chrono,uuid,olap", as the docs describe them all).
// `olap` compiles DuckDB on a cold target directory.

import { mkdirSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join, relative, resolve } from "node:path";

const root = resolve(import.meta.dir, "..");
const args = process.argv.slice(2);
const list = args.includes("--list");
const files = args.filter((a) => !a.startsWith("--")).map((f) => resolve(f));
const features = process.env.FEATURES ?? "chrono,uuid,olap";

function markdownFiles(dir: string): string[] {
  return readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (name === "node_modules" || name.startsWith(".")) return [];
    if (statSync(path).isDirectory()) return markdownFiles(path);
    return name.endsWith(".md") ? [path] : [];
  });
}

type Block = { file: string; line: number; code: string[]; mode: "auto" | "skip" | "check" };
type Page = { file: string; context: { line: number; code: string[] }[]; blocks: Block[] };

function parse(file: string): Page {
  const lines = readFileSync(file, "utf8").split("\n");
  const page: Page = { file, context: [], blocks: [] };
  let mode: Block["mode"] = "auto";
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const marker = line.match(/^<!--\s*snippet:\s*(skip|check|context)\b/);
    if (marker) {
      if (marker[1] === "context") {
        const code: string[] = [];
        const start = i + 2;
        for (i++; i < lines.length && !lines[i].startsWith("-->"); i++) code.push(lines[i]);
        page.context.push({ line: start, code });
      } else {
        mode = marker[1] as Block["mode"];
      }
      continue;
    }
    if (/^```rust\b/.test(line)) {
      const start = i + 2;
      const code: string[] = [];
      for (i++; i < lines.length && !lines[i].startsWith("```"); i++) code.push(lines[i]);
      page.blocks.push({ file, line: start, code, mode });
    }
    if (line.trim() !== "") mode = "auto";
  }
  return page;
}

// Whether a block is whole items: every line at nesting depth 0 starts an item, an attribute or a comment, or closes
// one. Strings and comments are stripped first, roughly (enough for documentation snippets).
const ITEM =
  /^(#!?\[|\/\/|\/\*|\*|pub\b|pub\(|use\b|fn\b|async\s+fn\b|const\b|static\b|struct\b|enum\b|union\b|impl\b|trait\b|type\b|mod\b|extern\b|unsafe\s+(impl|fn|trait)\b|[\])}]|\.\.\.$)/;
function complete(code: string[]): boolean {
  let depth = 0;
  let any = false;
  for (const raw of code) {
    const line = raw.replace(/"(\\.|[^"\\])*"/g, '""').replace(/'(\\.|[^'\\])'/g, "' '").replace(/\/\/.*$/, "");
    const trimmed = raw.trim();
    if (depth === 0 && trimmed !== "") {
      if (!ITEM.test(trimmed)) return false;
      if (!trimmed.startsWith("//")) any = true;
    }
    for (const c of line) {
      if ("{([".includes(c)) depth++;
      else if ("})]".includes(c)) depth--;
    }
    if (depth < 0) return false;
  }
  return any && depth === 0;
}

const pages = (files.length ? files : [...markdownFiles(join(root, "docs")), join(root, "README.md")])
  .sort()
  .map(parse)
  .filter((p) => p.blocks.length > 0);

let checked = 0;
let skipped = 0;
let fragments = 0;
// Generated line (per module file) -> Markdown line.
const origin = new Map<string, Map<number, string>>();
const modules: string[] = [];
const dir = join(root, "target/doc-snippets");
mkdirSync(join(dir, "src"), { recursive: true });

for (const page of pages) {
  const rel = relative(root, page.file);
  const name = rel.replace(/\.md$/, "").replace(/[^A-Za-z0-9]+/g, "_").toLowerCase();
  const out: string[] = [
    `// Generated by scripts/check-doc-snippets.ts from ${rel}.`,
    "#![allow(unused, dead_code, unreachable_code, clippy::all)]",
    "use rxferrix::prelude::*;",
  ];
  const map = new Map<number, string>();
  const add = (code: string[], line: number) => {
    out.push(`// ${rel}:${line}`);
    code.forEach((l, k) => {
      out.push(l);
      map.set(out.length, `${rel}:${line + k}`);
    });
  };
  for (const c of page.context) add(c.code, c.line);
  let used = 0;
  for (const block of page.blocks) {
    const ok = block.mode === "check" || (block.mode === "auto" && complete(block.code));
    const why = block.mode === "skip" ? "skipped (marker)" : ok ? "checked" : "fragment";
    if (list) console.log(`${why.padEnd(16)} ${rel}:${block.line}`);
    if (block.mode === "skip") skipped++;
    else if (!ok) fragments++;
    else {
      checked++;
      used++;
      add(block.code, block.line);
    }
  }
  if (used === 0) continue;
  writeFileSync(join(dir, "src", `${name}.rs`), out.join("\n") + "\n");
  origin.set(`src/${name}.rs`, map);
  modules.push(name);
}

console.log(`${checked} blocks checked, ${fragments} fragments left out, ${skipped} skipped by a marker`);
if (list) process.exit(0);

const version = (path: string, dep: string) => {
  const m = readFileSync(join(root, path), "utf8").match(new RegExp(`^${dep} = (\\{[^\\n]*\\}|"[^"]*")`, "m"));
  if (!m) throw new Error(`no ${dep} in ${path}`);
  return m[1];
};
writeFileSync(
  join(dir, "Cargo.toml"),
  `# Generated by scripts/check-doc-snippets.ts.
[package]
name = "doc-snippets"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
rxferrix = { path = "../../crates/rxferrix", features = [${features
    .split(",")
    .filter(Boolean)
    .map((f) => JSON.stringify(f))
    .join(", ")}] }
serde = ${version("crates/rxferrix/Cargo.toml", "serde")}
serde_json = ${version("crates/rxferrix/Cargo.toml", "serde_json")}
reqwest = ${version("crates/rxferrix/Cargo.toml", "reqwest")}
tokio = ${version("crates/rxferrix/Cargo.toml", "tokio")}
anyhow = ${version("crates/rxferrix/Cargo.toml", "anyhow")}

[workspace]
`,
);
writeFileSync(join(dir, "src/lib.rs"), modules.map((m) => `mod ${m};`).join("\n") + "\n");
writeFileSync(join(dir, "Cargo.lock"), readFileSync(join(root, "Cargo.lock")));

// The repository's .cargo/config.toml applies (it is found from target/doc-snippets upwards): the same SQLite flags,
// so the build reuses what the workspace compiled.
const cargo = Bun.spawn(["cargo", "check", "--tests", "--message-format", "short"], {
  cwd: dir,
  env: { ...process.env, CARGO_TARGET_DIR: process.env.CARGO_TARGET_DIR ?? join(root, "target") },
  stdout: "pipe",
  stderr: "pipe",
});
const [stdout, stderr] = await Promise.all([new Response(cargo.stdout).text(), new Response(cargo.stderr).text()]);
const code = await cargo.exited;
let errors = 0;
for (const line of (stdout + stderr).split("\n")) {
  const m = line.match(/^(src\/[^:]+\.rs):(\d+):(\d+): (error|warning)(.*)$/);
  if (m) {
    const at = origin.get(m[1])?.get(Number(m[2])) ?? `target/doc-snippets/${m[1]}:${m[2]}`;
    if (m[4] === "error") errors++;
    if (m[4] === "error") console.log(`${at}: ${m[4]}${m[5]}`);
  } else if (/^error/.test(line) && !/could not compile/.test(line)) {
    console.log(line);
  }
}
if (code !== 0) {
  console.log(`\n${errors} errors (generated code in ${relative(root, dir)}/src)`);
  process.exit(1);
}
console.log("every checked block compiles");
