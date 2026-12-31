// End-to-end test of several servers on Kubernetes (deploy/k8s-servers/rxferrix.yaml), under write load, in a k3s
// cluster that runs in a Docker container (one node, so without the rule of one server per node):
//
//   docker build -t todo-server . && bun scripts/k3s-servers-e2e.ts
//
// Needs a Docker daemon you can use (the k3s container is privileged). Removes the cluster at the end. On failure the
// pods' logs go to /tmp/k3s-servers-e2e.log. With NEXT_IMAGE, a build of the app that has other tables, it also
// replaces all servers at once with that.
//
// 1. Three pods elect a primary and answer. 2. `kubectl scale` to 5: the new ones join. 3. A pod is killed.
// 4. A rollout of a version with the same tables. 5. `servers remove` and `kubectl scale` down to 3.
// Every acknowledged write is on every server afterwards, once, and writes are only refused as the client library
// expects it (`primary_unavailable`, `primary_lost`, or a connection that broke).

import { join } from "node:path";

const K3S = process.env.K3S_IMAGE ?? "rancher/k3s:v1.33.5-k3s1";
const NEXT = process.env.NEXT_IMAGE;
const NAME = "rxferrix-k3s-servers-e2e";
const PORT = 18082;
const BASE = `http://127.0.0.1:${PORT}`;
const MANIFEST = join(import.meta.dir, "../deploy/k8s-servers/rxferrix.yaml");
const failures: string[] = [];

async function run(cmd: string[], stdin?: string | ReadableStream): Promise<{ code: number; out: string }> {
  const p = Bun.spawn(cmd, { stdin: typeof stdin === "string" ? new Blob([stdin]) : (stdin ?? "ignore"), stdout: "pipe", stderr: "pipe" });
  const [out, err] = await Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text()]);
  return { code: await p.exited, out: out + err };
}
const kubectl = (args: string[], stdin?: string) => run(["docker", "exec", "-i", NAME, "kubectl", ...args], stdin);
async function must(args: string[], stdin?: string): Promise<string> {
  const { code, out } = await kubectl(args, stdin);
  if (code !== 0) throw new Error(`kubectl ${args.join(" ")}: ${out}`);
  return out;
}
const app = (pod: number, ...args: string[]) => kubectl(["exec", `rxferrix-${pod}`, "--", "/app", ...args, "--dir", "/data"]);

async function until(what: string, ms: number, f: () => Promise<boolean>) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    if (await f().catch(() => false)) return;
    await Bun.sleep(500);
  }
  throw new Error(`timed out waiting for ${what}`);
}

function check(name: string, cond: boolean, detail = "") {
  console.log(`${cond ? "✓" : "✗"} ${name}${detail ? `: ${detail}` : ""}`);
  if (!cond) failures.push(`${name}: ${detail}`);
}

async function call(kind: string, path: string, args: unknown): Promise<unknown> {
  const r = await fetch(`${BASE}/api/${kind}`, {
    method: "POST",
    // A connection of its own for each, so that they go to all pods.
    headers: { "content-type": "application/json", connection: "close" },
    body: JSON.stringify({ path, args }),
    signal: AbortSignal.timeout(20_000),
  });
  const body = await r.text();
  if (!r.ok) throw new Error(`${r.status} ${body.slice(0, 200)}`);
  return (JSON.parse(body) as { value: unknown }).value;
}

/** What was written and answered since everyone had all (`todos:list` gives the newest 500). */
const written = new Set<string>();
let ready = false;
let calls = 0;
let [stopped, refused, longest, last] = [false, 0, 0, Date.now()];
const odd = new Set<string>();
const EXPECTED = /primary_unavailable|primary_lost|^50[234]|closed|reset|refused|timed out|Unable to connect|ConnectionRefused|ECONN/i;
const writers = Array.from({ length: 3 }, async (_, w) => {
  for (let n = 0; !stopped; n++) {
    const text = `w${w}-${n}`;
    if (!ready) {
      await Bun.sleep(100);
      continue;
    }
    calls++;
    try {
      // (Not again if it fails: it may have run.)
      await call("mutation", "todos:add", { text });
      written.add(text);
      longest = Math.max(longest, Date.now() - last);
      last = Date.now();
    } catch (e) {
      refused++;
      if (!EXPECTED.test(String(e))) odd.add(String(e));
    } finally {
      calls--;
    }
    await Bun.sleep(400);
  }
});
/** How the last step went for the writers. */
async function step(name: string) {
  const from = Date.now();
  // (A request to a pod that is gone hangs until the client gives up.)
  await until("a write", 30_000, async () => last > from).catch(() => {});
  check(`${name}: writes go on`, last > from, `${written.size} written, ${refused} refused, the longest pause ${longest} ms`);
  [refused, longest, last] = [0, 0, Date.now()];
}

/** Every server has every write, once: each is asked by itself. */
async function everyoneHasAll(name: string, pods: number) {
  ready = false;
  await until("the last writes", 30_000, async () => calls === 0);
  check(`${name}: few enough writes to look at`, written.size < 450, String(written.size));
  for (let i = 0; i < pods; i++) {
    let missing = -1;
    await until(`rxferrix-${i} to have all`, 30_000, async () => {
      const ip = (await must(["get", "pod", `rxferrix-${i}`, "-o", "jsonpath={.status.podIP}"])).trim();
      const body = JSON.stringify({ path: "todos:list", args: {} });
      const got = await run(["docker", "exec", NAME, "wget", "-qO-", "--header", "content-type: application/json", "--post-data", body, `http://${ip}:8090/api/query`]);
      const texts = (JSON.parse(got.out) as { value: { text: string }[] }).value.map((t) => t.text);
      const has = new Set(texts);
      if (has.size !== texts.length) throw new Error("a write is there twice");
      missing = [...written].filter((t) => !has.has(t)).length;
      return missing === 0;
    }).catch(() => {});
    check(`${name}: rxferrix-${i} has every write`, missing === 0, missing ? `${missing} missing` : "");
  }
  written.clear();
  [ready, last] = [true, Date.now()];
}

const list = async () => (await app(0, "servers", "list")).out;
const allUpToDate = async (n: number) => {
  const lines = (await list()).trim().split("\n");
  return lines.length === n && lines.every((l) => /(primary|up to date)$/.test(l.trim()));
};
const rolledOut = (ms: number) => kubectl(["rollout", "status", "statefulset/rxferrix", `--timeout=${ms}ms`]);

try {
  await run(["docker", "rm", "-f", NAME]);
  const started = await run(["docker", "run", "-d", "--privileged", "--name", NAME, "-p", `${PORT}:30080`, K3S, "server", "--disable=metrics-server,traefik"]);
  if (started.code !== 0) throw new Error(`starting k3s failed: ${started.out}`);
  const tags = ["todo-server:v1", "todo-server:v2", ...(NEXT ? [NEXT] : [])];
  for (const tag of ["v1", "v2"]) await run(["docker", "tag", "todo-server:latest", `todo-server:${tag}`]);
  await until("the node", 120_000, async () => (await kubectl(["get", "nodes"])).out.includes(" Ready"));
  const save = Bun.spawn(["docker", "save", ...tags], { stdout: "pipe" });
  const imported = await run(["docker", "exec", "-i", NAME, "ctr", "images", "import", "-"], save.stdout);
  if (imported.code !== 0) throw new Error(`importing the image failed: ${imported.out}`);

  // 1. As the manifest says.
  const key = Buffer.from(crypto.getRandomValues(new Uint8Array(64))).toString("hex");
  await must(["create", "secret", "generic", "rxferrix-key", `--from-literal=auth_secret.key=${key}`]);
  const manifest = (await Bun.file(MANIFEST).text())
    .replace("image: rxferrix-app", "image: todo-server:v1")
    .replace(/requiredDuringSchedulingIgnoredDuringExecution:\n\s+- labelSelector:[\s\S]*?topologyKey: \S+\n/, "{}\n")
    .replace("podAntiAffinity:\n", "podAntiAffinity: # (one node)\n");
  await must(["apply", "-f", "-"], manifest);
  await must(["patch", "service", "rxferrix", "-p", '{"spec":{"type":"NodePort","ports":[{"port":80,"nodePort":30080}]}}']);
  await until("three servers", 180_000, () => allUpToDate(3));
  await until("the service", 60_000, async () => (await fetch(`${BASE}/api/health`)).ok);
  check("three servers have elected a primary", true);
  [ready, last] = [true, Date.now()];
  await Bun.sleep(3000);
  await step("three servers");

  // 2. More.
  await must(["scale", "statefulset", "rxferrix", "--replicas=5"]);
  await until("five servers", 120_000, () => allUpToDate(5));
  await rolledOut(60_000);
  await step("scaled to five");
  await everyoneHasAll("scaled to five", 5);

  // 3. The primary's pod is killed.
  const primary = (await list()).split("\n").find((l) => l.trim().endsWith("primary"))!.split(/\s+/)[0]!;
  await must(["delete", "pod", primary, "--grace-period=0", "--force"]);
  await until("five servers again", 120_000, () => allUpToDate(5));
  await step(`${primary}, the primary, is killed`);
  await everyoneHasAll("killed", 5);

  // 4. Another version.
  await must(["set", "image", "statefulset/rxferrix", "app=todo-server:v2"]);
  const rollout = await rolledOut(240_000);
  check("rollout: finished", rollout.code === 0, rollout.out.trim().split("\n").at(-1));
  await until("five servers after the rollout", 60_000, () => allUpToDate(5));
  await step("rollout");
  await everyoneHasAll("rollout", 5);

  // 5. Fewer, the last first.
  for (const n of [4, 3]) {
    const removed = await app(0, "servers", "remove", `rxferrix-${n}`);
    check(`rxferrix-${n} is removed`, removed.code === 0, removed.code ? removed.out : "");
    await must(["scale", "statefulset", "rxferrix", `--replicas=${n}`]);
    await must(["delete", "pvc", `data-rxferrix-${n}`, "--wait=false"]);
  }
  await until("three servers are left", 60_000, () => allUpToDate(3));
  const less = await app(0, "servers", "remove", "rxferrix-2");
  check("three have to stay", less.code !== 0, less.out.trim());
  await step("scaled to three");

  // One that comes back has another disk, and joins again.
  await until("the disk is gone", 60_000, async () => !(await must(["get", "pvc"])).includes("data-rxferrix-3"));
  await must(["scale", "statefulset", "rxferrix", "--replicas=4"]);
  await until("four servers", 120_000, () => allUpToDate(4));
  await step("scaled to four");
  await everyoneHasAll("scaled to four", 4);

  if (NEXT) {
    // Other tables: the rollout stops after the first server, and the others go on. Then all at once.
    await must(["set", "image", "statefulset/rxferrix", `app=${NEXT}`]);
    const stuck = await rolledOut(20_000);
    check("other tables: the rollout waits", stuck.code !== 0);
    await step("other tables: one server has them");
    await must(["delete", "pod", "-l", "app=rxferrix"]);
    const done = await rolledOut(120_000);
    check("other tables: all have them", done.code === 0, done.out.trim().split("\n").at(-1));
    await until("four servers", 60_000, () => allUpToDate(4));
    await step("other tables: all at once");
    await everyoneHasAll("other tables", 4);
  }
  check("only expected errors", odd.size === 0, [...odd].slice(0, 5).join("; "));
} catch (e) {
  failures.push(e instanceof Error ? (e.stack ?? e.message) : String(e));
} finally {
  stopped = true;
  await Promise.all(writers);
  if (failures.length) {
    const about = [await kubectl(["get", "pods", "-A", "-o", "wide"]), await kubectl(["exec", "rxferrix-0", "--", "/app", "servers", "list", "--dir", "/data"])];
    console.error(about.map((a) => a.out).join("\n"));
    const logs = await kubectl(["logs", "-l", "app=rxferrix", "--tail", "-1", "--prefix"]);
    const events = await kubectl(["get", "events", "-A"]);
    await Bun.write("/tmp/k3s-servers-e2e.log", `${logs.out}\n--- events:\n${events.out}`);
    console.error("logs: /tmp/k3s-servers-e2e.log");
  }
  if (!process.env.KEEP) {
    await run(["docker", "rm", "-f", "-v", NAME]);
    await run(["docker", "image", "rm", "todo-server:v1", "todo-server:v2"]);
  }
}
if (failures.length) {
  console.error(`FAILED:\n${failures.join("\n")}`);
  process.exit(1);
}
console.log("PASS: k3s servers e2e");
