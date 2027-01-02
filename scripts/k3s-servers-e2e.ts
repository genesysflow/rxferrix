// End-to-end test of several servers on Kubernetes (deploy/k8s-servers/rxferrix.yaml), under write load, in a k3s
// cluster that runs in a Docker container (one node, so without the rule of one server per node):
//
//   docker build -t todo-server . && bun scripts/k3s-servers-e2e.ts
//
// Needs a Docker daemon you can use (the k3s container is privileged). Removes the cluster at the end. On failure the
// pods' logs go to /tmp/k3s-servers-e2e.log. With NEXT_IMAGE, a build of the app that has other tables, it also
// replaces all servers at once with that.
//
// 1. Three pods elect a primary and answer. 2. `kubectl scale` to 5: the new ones join. 3. The primary crashes, and its
// pod is deleted. 4. A rollout of a version with the same tables. 5. `servers remove` and `kubectl scale` down to 3, another key,
// and up to 4.
// 6. A pod and its volume are gone for good. 7. A backup is restored from the dashboard's API.
// Every acknowledged write is on every server afterwards, once, and writes are only refused as the client library
// expects it (`primary_unavailable`, `primary_lost`, or a connection that broke).

import { join } from "node:path";

const K3S = process.env.K3S_IMAGE ?? "rancher/k3s:v1.33.5-k3s1";
const NEXT = process.env.NEXT_IMAGE;
const NAME = "rxferrix-k3s-servers-e2e";
const PORT = 18082;
const BASE = `http://127.0.0.1:${PORT}`;
const MANIFEST = join(import.meta.dir, "../deploy/k8s-servers/rxferrix.yaml");
const LIMIT = 300_000;
const failures: string[] = [];

/** `out`: also what it says on stderr. */
async function run(cmd: string[], stdin?: string | ReadableStream): Promise<{ code: number; out: string; stdout: string }> {
  const p = Bun.spawn(cmd, { stdin: typeof stdin === "string" ? new Blob([stdin]) : (stdin ?? "ignore"), stdout: "pipe", stderr: "pipe" });
  const ends = Promise.all([new Response(p.stdout).text(), new Response(p.stderr).text(), p.exited]);
  // (None takes this long.)
  const ended = await Promise.race([ends, Bun.sleep(LIMIT).then(() => null)]);
  if (!ended) {
    p.kill("SIGKILL");
    throw new Error(`no end after ${LIMIT / 1000} s: ${cmd.join(" ")}`);
  }
  const [out, err, code] = ended;
  return { code, out: out + err, stdout: out };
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
    signal: AbortSignal.timeout(patience),
  });
  const body = await r.text();
  if (!r.ok) throw new Error(`${r.status} ${body.slice(0, 200)}`);
  return (JSON.parse(body) as { value: unknown }).value;
}

/** What was written and answered since everyone had all (`todos:list` gives the newest 500). */
const written = new Set<string>();
let ready = false;
let calls = 0;
/** How long a request may take. (One waits 5 s for a primary.) */
let patience = 10_000;
let timedOut = 0;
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
      if (/timed out/i.test(String(e))) timedOut++;
      if (!EXPECTED.test(String(e))) odd.add(String(e));
    } finally {
      calls--;
    }
    await Bun.sleep(600);
  }
});
/** How the last step went for the writers. `pause`: the longest, in ms; `hangs`: requests may have got no answer. */
async function step(name: string, pause: number, hangs = false) {
  const from = Date.now();
  await until("a write", 60_000, async () => last > from).catch(() => {});
  const how = `${written.size} written, ${refused} refused, ${timedOut} without an answer, the longest pause ${longest} ms`;
  check(`${name}: writes go on`, last > from && longest <= pause && refused <= 6 && (hangs || timedOut === 0), how);
  [refused, timedOut, longest, last] = [0, 0, 0, Date.now()];
}

/** A pod with another UID runs as `pod`, and is Ready. */
async function replaced(pod: string, uid: string) {
  await until(`another ${pod}`, 90_000, async () => (await uidOf(pod)) !== uid);
  await must(["wait", `pod/${pod}`, "--for=condition=Ready", "--timeout=120s"]);
}
const uidOf = (pod: string) => must(["get", "pod", pod, "-o", "jsonpath={.metadata.uid}"]);

/** What the server itself answers, by its address. */
async function todosOf(pod: number): Promise<string[]> {
  const ip = (await must(["get", "pod", `rxferrix-${pod}`, "-o", "jsonpath={.status.podIP}"])).trim();
  const body = JSON.stringify({ path: "todos:list", args: {} });
  const got = await run(["docker", "exec", NAME, "wget", "-qO-", "--header", "content-type: application/json", "--post-data", body, `http://${ip}:8090/api/query`]);
  return (JSON.parse(got.out) as { value: { text: string }[] }).value.map((t) => t.text);
}

/**
 * Every server has every write that was answered, once, and all have the same, also from earlier steps. (Not at once:
 * a write whose client gave up can still come.)
 */
async function everyoneHasAll(name: string, pods: number) {
  ready = false;
  await until("the last writes", 30_000, async () => calls === 0);
  check(`${name}: few enough writes to look at`, written.size < 450, String(written.size));
  let wrong: string[] = [];
  const from = Date.now();
  await until("all to have the same", 30_000, async () => {
    const all = await Promise.all(Array.from({ length: pods }, (_, i) => todosOf(i)));
    wrong = all.flatMap((texts, i) => {
      const [has, first] = [new Set(texts), new Set(all[0])];
      const missing = [...written].filter((t) => !has.has(t));
      const others = [...texts.filter((t) => !first.has(t)), ...all[0]!.filter((t) => !has.has(t))];
      const said = [
        has.size !== texts.length && "has a write twice",
        missing.length && `misses ${missing.length}: ${missing.slice(0, 5)}`,
        others.length && `differs from the first one in ${others.length}: ${others.slice(0, 5)}`,
      ].filter(Boolean);
      return said.length ? [`rxferrix-${i} ${said.join(", ")}`] : [];
    });
    if (wrong.length) console.log(`  ${name}, after ${Date.now() - from} ms: ${wrong.join("; ")}`);
    return wrong.length === 0;
  }).catch(() => {});
  check(`${name}: every server has every write`, wrong.length === 0, wrong.join("; "));
  written.clear();
  [ready, last] = [true, Date.now()];
}

const list = async () => {
  const { code, out } = await app(0, "servers", "list");
  return code === 0 ? out : "";
};
const allUpToDate = async (n: number) => {
  // (While the key is being replaced, it says more after them.)
  const lines = (await list()).split("\n").filter((l) => l.includes(":8091 "));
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
  await step("three servers", 5000);

  // 2. More.
  await must(["scale", "statefulset", "rxferrix", "--replicas=5"]);
  await until("five servers", 120_000, () => allUpToDate(5));
  await rolledOut(60_000);
  await step("scaled to five", 5000);
  await everyoneHasAll("scaled to five", 5);

  // 3. The primary crashes, and then its pod is deleted with no time to end. (Requests on the way get no answer.)
  const primary = async () => (await list()).split("\n").find((l) => l.trim().endsWith("primary"))!.split(/\s+/)[0]!;
  const crashes = await primary();
  const container = await must(["get", "pod", crashes, "-o", "jsonpath={.status.containerStatuses[0].containerID}"]);
  const killed = await run(["docker", "exec", NAME, "ctr", "-n", "k8s.io", "tasks", "kill", "-s", "SIGKILL", container.replace("containerd://", "")]);
  check(`${crashes}, the primary, crashes`, killed.code === 0, killed.out);
  await until("it to start again", 60_000, async () => (await must(["get", "pod", crashes, "-o", "jsonpath={.status.containerStatuses[0].restartCount}"])) === "1");
  await must(["wait", `pod/${crashes}`, "--for=condition=Ready", "--timeout=60s"]);
  await until("five servers again", 120_000, () => allUpToDate(5));
  await step("the primary crashed", 15_000, true);
  await everyoneHasAll("crashed", 5);
  const goes = await primary();
  const uid = await uidOf(goes);
  await must(["delete", "pod", goes, "--grace-period=0", "--force", "--wait=false"]);
  await replaced(goes, uid);
  await until("five servers again", 120_000, () => allUpToDate(5));
  await step(`${goes}, the primary, is deleted`, 15_000, true);
  await everyoneHasAll("deleted", 5);

  // 4. Another version.
  await must(["set", "image", "statefulset/rxferrix", "app=todo-server:v2"]);
  const rollout = await rolledOut(240_000);
  check("rollout: finished", rollout.code === 0, rollout.out.trim().split("\n").at(-1));
  await until("five servers after the rollout", 60_000, () => allUpToDate(5));
  await step("rollout", 5000);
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
  await step("scaled to three", 5000);

  // Another key, as docs/operations/server-key.md has it: a rollout after each step.
  const early = await app(0, "key", "finish", "--print");
  check("no key is being replaced yet", early.code !== 0 && early.out.includes("no key is being replaced"), early.out.trim());
  for (const how of ["new", "use", "finish"]) {
    // (What it says besides goes to stderr.)
    const { code, out, stdout: next } = await app(0, "key", how, "--print");
    // (What it says besides goes to stderr, without the key.)
    check(`key ${how}`, code === 0, code ? out : out.slice(next.length).split("\n")[0]);
    const secret = await must(["create", "secret", "generic", "rxferrix-key", `--from-literal=auth_secret.key=${next}`, "--dry-run=client", "-o", "yaml"]);
    await must(["replace", "-f", "-"], secret);
    await must(["rollout", "restart", "statefulset/rxferrix"]);
    const done = await rolledOut(120_000);
    check(`key ${how}: all have it`, done.code === 0, done.out.trim().split("\n").at(-1));
    await until("three servers", 60_000, () => allUpToDate(3));
    check(`key ${how}: the old one is ${how === "finish" ? "gone" : "there"}`, next.includes(key) === (how !== "finish"));
    await step(`key ${how}`, 5000);
    await everyoneHasAll(`key ${how}`, 3);
  }

  // One that comes back has another disk, and joins again.
  await until("the disk is gone", 60_000, async () => !(await must(["get", "pvc"])).includes("data-rxferrix-3"));
  await must(["scale", "statefulset", "rxferrix", "--replicas=4"]);
  await until("four servers", 120_000, () => allUpToDate(4));
  await step("scaled to four", 5000);
  await everyoneHasAll("scaled to four", 4);

  // 6. A disk that is lost: the pod gets another volume, and copies everything.
  await must(["delete", "pvc", "data-rxferrix-1", "--wait=false"]);
  const volume = await must(["get", "pvc", "data-rxferrix-1", "-o", "jsonpath={.metadata.uid}"]);
  const lost = await uidOf("rxferrix-1");
  await must(["delete", "pod", "rxferrix-1", "--grace-period=0", "--force", "--wait=false"]);
  await until("a new volume", 60_000, async () => {
    const now = await kubectl(["get", "pvc", "data-rxferrix-1", "-o", "jsonpath={.metadata.uid}"]);
    return now.code === 0 && now.out !== volume;
  });
  await replaced("rxferrix-1", lost);
  await until("four servers again", 120_000, () => allUpToDate(4));
  await step("a lost disk", 15_000, true);
  await everyoneHasAll("a lost disk", 4);

  // 7. A backup, and a write after it, which is gone once it is restored.
  const logs = (await Promise.all([0, 1, 2, 3].map((i) => kubectl(["logs", `rxferrix-${i}`, "--tail=-1"])))).map((l) => l.out).join("\n");
  const setup = /\/_\/setup#token=([\w-]+)/g;
  let admin = "";
  for (const [, token] of logs.matchAll(setup)) {
    const made = await fetch(`${BASE}/api/auth/admin/setup`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ token, email: "admin@example.com", password: "a long enough password" }),
    });
    const body = (await made.json()) as { accessToken?: string; tokens?: { accessToken: string } };
    admin ||= body.accessToken ?? body.tokens?.accessToken ?? "";
  }
  check("an administrator, with the link in a log", admin !== "");
  const asAdmin = (path: string, init: RequestInit = {}) =>
    fetch(`${BASE}/api/admin${path}`, { ...init, headers: { authorization: `Bearer ${admin}`, connection: "close" } });
  // The key comes from a secret here: the dashboard says so, and leaves the servers alone.
  let stands = "";
  await until("how the key stands", 60_000, async () => {
    stands = await (await asAdmin("/key")).text();
    return stands.includes('"do":"hand"');
  }).catch(() => {});
  check("the dashboard can't replace the key here", /"why":"\S+ can't change its auth_secret.key/.test(stands), stands);
  const body = JSON.stringify({ password: "a long enough password" });
  const asked = await asAdmin("/key", { method: "POST", body });
  check("it doesn't begin to", asked.status === 409, await asked.text());
  ready = false;
  await until("the last writes", 30_000, async () => calls === 0);
  const kept = `kept ${Date.now()}`;
  await call("mutation", "todos:add", { text: kept });
  const { name } = (await (await asAdmin("/backups", { method: "POST" })).json()) as { name: string };
  const archive = await (await asAdmin(`/backups/${name}`)).arrayBuffer();
  await call("mutation", "todos:add", { text: "after the backup" });
  const staged = await asAdmin("/restore?name=uploaded", { method: "POST", body: archive });
  check("a backup is uploaded", staged.ok, staged.ok ? "" : await staged.text());
  const begun = await asAdmin("/restore/restart", { method: "POST" });
  check("its restore begins", begun.status === 202, begun.ok ? "" : await begun.text());
  await until("the backup's data", 90_000, async () => {
    const texts = ((await call("query", "todos:list", {})) as { text: string }[]).map((t) => t.text);
    return texts.includes(kept) && !texts.includes("after the backup");
  });
  await until("four servers with it", 90_000, () => allUpToDate(4));
  written.clear();
  written.add(kept);
  await everyoneHasAll("the restored backup", 4);
  await step("after the restore", 5000);

  if (NEXT) {
    // Other tables: the rollout stops after the first server, and the others go on. Then all at once.
    await must(["set", "image", "statefulset/rxferrix", `app=${NEXT}`]);
    const stuck = await rolledOut(20_000);
    check("other tables: the rollout waits", stuck.code !== 0);
    await step("other tables: one server has them", 5000);
    // (So that a request that hangs doesn't count as a long pause.)
    patience = 1000;
    // (Without `--wait=false`, kubectl 1.33 sometimes waits for ever, long after the pods are others.)
    await must(["delete", "pod", "-l", "app=rxferrix", "--wait=false"]);
    const done = await rolledOut(120_000);
    check("other tables: all have them", done.code === 0, done.out.trim().split("\n").at(-1));
    await until("four servers", 60_000, () => allUpToDate(4));
    const paused = Math.max(longest, Date.now() - last);
    await until("a write", 60_000, async () => Date.now() - last < 500);
    check("other tables: all at once: writes go on", true, `after ${Math.max(paused, longest)} ms`);
    patience = 10_000;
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
process.exit(0);
