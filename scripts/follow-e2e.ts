// End-to-end test of followers (`serve --followers`, `serve --follow`) with the real binary, on two "machines": two
// network namespaces, each with its own address, joined by one link that is slowed down and cut (`tc netem`).
//
//   cargo build -p todo-server && bun scripts/follow-e2e.ts [todo-server binary]
//
// Needs Linux with unprivileged user namespaces (or root), `ip`, `tc`, `unshare` and `nsenter`; no other privileges, and
// nothing outside the namespaces changes. Takes about half a minute, half of it waiting for a dead link to be noticed.
//
// 1. An empty directory with the primary's key becomes a follower; it serves the primary's data, and its clients' writes.
//    How long a commit takes to a follower's subscriber, and a write or a refresh through it, on a LAN and on a WAN.
// 2. The link is cut without a word (packets vanish), while the primary commits: the follower goes on answering, says
//    that it is stale, and catches up when the link is back. So it does when the link is up but too slow.
// 3. The primary is killed; the follower is killed, and the primary hands over to a new process while it is away: no new
//    copy is needed.
//    Once more with the follower there, while its clients refresh their sessions: each gets its answer.
// 4. The primary commits without keeping a journal for followers: the follower gets a new copy by itself.
// 5. Another key: refused, and the process ends.
// 6. The primary is gone for good: the follower is started as the primary, and has a follower of its own.

import { copyFileSync, existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const [PRIMARY_IP, FOLLOWER_IP] = ["10.77.0.1", "10.77.0.2"];
const PRIMARY = `http://${PRIMARY_IP}:8090`;
const FOLLOWER = `http://${FOLLOWER_IP}:8090`;
const now = () => performance.timeOrigin + performance.now();
const percentile = (all: number[], p: number) => [...all].sort((a, b) => a - b)[Math.floor((all.length - 1) * p)]!;

/** A socket that watches `todos:remaining`; `onUpdate` gets the ts of every update. */
async function connect(base: string, onUpdate: (ts: number) => void) {
  const ws = new WebSocket(`${base.replace("http", "ws")}/api/sync`);
  const answers = new Map<number, (m: { success: boolean; ts: number }) => void>();
  await new Promise((ok, err) => ((ws.onopen = ok), (ws.onerror = err)));
  let next = 0;
  const first = new Promise<void>((ready) => {
    ws.onmessage = (e) => {
      const m = JSON.parse(String(e.data));
      if (m.type === "MutationResponse") answers.get(m.requestId)?.(m);
      if (m.type === "Transition") {
        onUpdate(m.endVersion.ts);
        ready();
      }
    };
  });
  const sessionId = crypto.randomUUID();
  ws.send(JSON.stringify({ type: "Connect", sessionId, connectionCount: 0, lastCloseReason: null }));
  const add = { type: "Add", queryId: 0, udfPath: "todos:remaining", args: {} };
  ws.send(JSON.stringify({ type: "ModifyQuerySet", baseVersion: 0, newVersion: 1, modifications: [add] }));
  await first;
  return {
    close: () => ws.close(),
    add: (text: string) =>
      new Promise<number>((ok, err) => {
        const requestId = next++;
        answers.set(requestId, (m) => (m.success ? ok(m.ts) : err(new Error(JSON.stringify(m)))));
        ws.send(JSON.stringify({ type: "Mutation", requestId, udfPath: "todos:add", args: { text } }));
      }),
  };
}

// ---------------------------------------------------------------------------------------------------------------------
// Clients on the follower's machine: this script again, in its namespace.
// ---------------------------------------------------------------------------------------------------------------------

if (process.argv[2] === "watch") {
  // Until stdin closes: `[ts, when it came]` of every update.
  const seen: [number, number][] = [];
  await connect(process.argv[3]!, (ts) => seen.push([ts, now()]));
  console.log("ready");
  await Bun.stdin.text();
  console.log(JSON.stringify(seen));
  process.exit(0);
}
if (process.argv[2] === "write") {
  // One write after another: how long until each is answered, and until the writer's own query shows it.
  let [at, wake] = [0, () => {}];
  const c = await connect(process.argv[3]!, (ts) => ((at = ts), wake()));
  const [answered, shown]: [number[], number[]] = [[], []];
  for (let i = 0; i < Number(process.argv[4]); i++) {
    const sent = now();
    const ts = await c.add(`through ${i}`);
    answered.push(now() - sent);
    while (at < ts) await new Promise<void>((r) => (wake = r));
    shown.push(now() - sent);
  }
  console.log(JSON.stringify({ answered: percentile(answered, 0.5), shown: percentile(shown, 0.5) }));
  process.exit(0);
}

// ---------------------------------------------------------------------------------------------------------------------
// The two machines
// ---------------------------------------------------------------------------------------------------------------------

const BIN = resolve(process.argv[2] ?? join(import.meta.dir, "../target/debug/todo-server"));
if (!process.env.FOLLOW_E2E_INSIDE) {
  const p = Bun.spawn(["unshare", "--user", "--map-root-user", "--net", process.execPath, import.meta.path, BIN], {
    env: { ...process.env, FOLLOW_E2E_INSIDE: "1" },
    stdio: ["inherit", "inherit", "inherit"],
  });
  process.exit(await p.exited);
}

async function sh(cmd: string) {
  const p = Bun.spawn(["sh", "-c", cmd], { stdout: "pipe", stderr: "pipe" });
  const [out, err] = [await new Response(p.stdout).text(), await new Response(p.stderr).text()];
  if ((await p.exited) !== 0) throw new Error(`${cmd}: ${err}${out}`);
}

const machine = Bun.spawn(["unshare", "--net", "sleep", "infinity"]);
const there = ["nsenter", `--target=${machine.pid}`, "--net"];
const enter = there.join(" ");
await Bun.sleep(200); // (`unshare` has made the namespace.)
await sh(`ip link set lo up; ip link add va type veth peer name vb netns ${machine.pid}`);
await sh(`ip addr add ${PRIMARY_IP}/24 dev va; ip link set va up`);
await sh(`${enter} ip link set lo up; ${enter} ip addr add ${FOLLOWER_IP}/24 dev vb; ${enter} ip link set vb up`);

/** What the link does to packets, each way. */
async function link(netem: string) {
  // (`replace` would keep a rate that was set before.)
  for (const [where, dev] of [["", "va"], [enter, "vb"]]) {
    await sh(`${where} tc qdisc del dev ${dev} root 2>/dev/null; ${where} tc qdisc add dev ${dev} root netem ${netem}`);
  }
}

const failures: string[] = [];
const servers: Server[] = [];
const root = mkdtempSync(join(tmpdir(), "rxferrix-follow-"));

function check(name: string, cond: boolean, detail = "") {
  console.log(`${cond ? "✓" : "✗"} ${name}${detail ? ` (${detail})` : ""}`);
  if (!cond) failures.push(name);
}

class Server {
  log = "";
  p: ReturnType<typeof Bun.spawn>;
  constructor(where: string[], dir: string, ...args: string[]) {
    const env = { ...process.env, RUST_LOG: "info", NO_COLOR: "1" };
    const cmd = [...where, BIN, "serve", "--dir", dir, "--log-format", "compact", ...args];
    this.p = Bun.spawn(cmd, { env, stdout: "pipe", stderr: "pipe" });
    servers.push(this);
    for (const stream of [this.p.stdout, this.p.stderr]) {
      void (async () => {
        const dec = new TextDecoder();
        for await (const chunk of stream as ReadableStream<Uint8Array>) this.log += dec.decode(chunk);
      })();
    }
  }
  copies() {
    return this.log.split("copying the primary's database").length - 1;
  }
  async end(signal: "SIGTERM" | "SIGKILL") {
    this.p.kill(signal);
    return await this.p.exited;
  }
}

const [primaryDir, followerDir] = [join(root, "primary"), join(root, "follower")];
const primary = (...args: string[]) =>
  new Server([], primaryDir, "--http", `${PRIMARY_IP}:8090`, ...args);
const withFollowers = ["--followers", `${PRIMARY_IP}:8091`];
const follower = (dir = followerDir) =>
  new Server(there, dir, "--http", `${FOLLOWER_IP}:8090`, "--follow", `${PRIMARY_IP}:8091`, "--follow-stale-after", "5s");

async function until(what: string, cond: () => Promise<boolean> | boolean, ms = 30_000) {
  const started = Date.now();
  while (Date.now() - started < ms) {
    if (await Promise.resolve(cond()).catch(() => false)) return Date.now() - started;
    await Bun.sleep(25);
  }
  throw new Error(`never: ${what}`);
}

/** From the follower's own machine (what its load balancer or clients there would get). */
async function getThere(path: string): Promise<string> {
  const cmd = [...there, "curl", "-s", "-m", "3", "-w", "\n%{http_code}", `${FOLLOWER}${path}`];
  return await new Response(Bun.spawn(cmd, { stdout: "pipe" }).stdout).text();
}
const health = async (code: number) => (await getThere("/api/health")).endsWith(`\n${code}`);

async function remaining(where: string[], base: string): Promise<number> {
  const body = JSON.stringify({ path: "todos:remaining", args: {} });
  const cmd = [...where, "curl", "-s", "-m", "3", "-H", "content-type: application/json", "-d", body];
  const out = await new Response(Bun.spawn([...cmd, `${base}/api/query`], { stdout: "pipe" }).stdout).text();
  return JSON.parse(out).value;
}

/** A request with a JSON body from the follower's machine: status, body, and how long it took. */
async function postThere(base: string, path: string, body: unknown) {
  const timing = "\n%{http_code} %{time_starttransfer}";
  const cmd = [...there, "curl", "-s", "-m", "15", "-w", timing, "-H", "content-type: application/json"];
  const p = Bun.spawn([...cmd, "-d", JSON.stringify(body), `${base}${path}`], { stdout: "pipe" });
  const [answer, end] = (await new Response(p.stdout).text()).split("\n");
  const [status, took] = end!.split(" ").map(Number);
  return { status, took: took! * 1000, body: answer ? JSON.parse(answer) : null };
}
const ADMIN = { email: "root@example.com", password: "correct horse battery" };
/** Sign in and refresh the session, `everyMs`, while `more` (the server allows 30 at once, then one a second): the
 * answers' times. */
async function refreshing(base: string, everyMs: number, more: () => boolean) {
  let last = await postThere(base, "/api/auth/admin/signin", ADMIN);
  const took: number[] = [];
  while (last.status === 200 && more()) {
    await Bun.sleep(everyMs);
    last = await postThere(base, "/api/auth/refresh", { refreshToken: last.body.refreshToken });
    took.push(last.took);
  }
  return { ok: last.status === 200, took, last: `${last.status} ${JSON.stringify(last.body)}` };
}

/** Commits on the primary, one every `everyMs`: `[ts, when it was answered]`. */
async function commits(n: number, everyMs: number, more = "") {
  const c = await connect(PRIMARY, () => {});
  const made: [number, number][] = [];
  for (let i = 0; i < n; i++) {
    made.push([await c.add(`direct ${i}${more}`), now()]);
    await Bun.sleep(everyMs);
  }
  c.close();
  return made;
}

async function same(what: string) {
  const all = await remaining([], PRIMARY);
  await until(`${what}: the follower has everything`, async () => (await remaining(there, FOLLOWER)) === all);
  check(what, true, `${all} documents`);
}

async function run() {
  mkdirSync(followerDir, { recursive: true });
  let p = primary(...withFollowers);
  await until("the primary serves", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await commits(200, 0);
  copyFileSync(join(primaryDir, "auth_secret.key"), join(followerDir, "auth_secret.key"));

  let f = follower();
  const took = await until("the follower serves", () => health(200));
  check("an empty directory becomes a follower", f.copies() === 1, `${took} ms`);
  await same("it has the primary's data");
  // (The example app has administrators only.)
  const token = p.log.match(/setup#token=(\S+)/)![1];
  const setup = await postThere(FOLLOWER, "/api/auth/admin/setup", { token, ...ADMIN });
  check("the administrator is set up through the follower", setup.status === 200, `${setup.status}`);

  for (const [name, netem] of [["no delay", "delay 0ms"], ["LAN, 0.5 ms round trip", "delay 0.25ms"], ["WAN, 40 ms round trip", "delay 20ms"]] as const) {
    await link(netem);
    const watcher = Bun.spawn([...there, process.execPath, import.meta.path, "watch", FOLLOWER], { stdin: "pipe", stdout: "pipe" });
    await Bun.sleep(700);
    const made = await commits(100, 10);
    await Bun.sleep(300);
    watcher.stdin.end();
    const seen: [number, number][] = JSON.parse((await new Response(watcher.stdout).text()).split("\n")[1]!);
    const lags = made.map(([ts, at]) => (seen.find(([t]) => t >= ts)?.[1] ?? Infinity) - at);
    const write = async (base: string) => {
      const p = Bun.spawn([...there, process.execPath, import.meta.path, "write", base, "50"], { stdout: "pipe" });
      return JSON.parse(await new Response(p.stdout).text()) as { answered: number; shown: number };
    };
    const [through, direct] = [await write(FOLLOWER), await write(PRIMARY)];
    const ms = (n: number) => `${n.toFixed(1)} ms`;
    check(`${name}: every commit reaches a subscriber of the follower`, Math.max(...lags) < Infinity,
      `after the primary answered: p50 ${ms(percentile(lags, 0.5))}, p99 ${ms(percentile(lags, 0.99))}`);
    const refreshes = async (base: string, who: string) => {
      let left = 4;
      const r = await refreshing(base, 0, () => left-- > 0);
      check(`${name}: a client signs in at the ${who} and refreshes its session`, r.ok, r.ok ? `p50 ${ms(percentile(r.took, 0.5))}` : r.last);
    };
    await refreshes(FOLLOWER, "follower");
    await refreshes(PRIMARY, "primary");
    console.log(`    a client there writes and sees it: ${ms(through.shown)} through the follower, ${ms(direct.shown)} on the primary`);
  }
  await link("delay 0.25ms");
  await same("the follower has its clients' writes");

  await link("loss 100%");
  const cut = Date.now();
  const before = await remaining(there, FOLLOWER);
  await commits(100, 5);
  await until("stale", () => health(503));
  check("the link is cut: the follower says that it is stale", true, `after ${((Date.now() - cut) / 1000).toFixed(1)} s`);
  check("and still answers what it has", (await remaining(there, FOLLOWER)) === before);
  await until("both notice", () => f.log.includes("nothing heard for") && p.log.includes("nothing heard for"));
  check("both sides give the connection up", true, `after ${((Date.now() - cut) / 1000).toFixed(1)} s`);
  await link("delay 0.25ms");
  const back = await until("healthy again", () => health(200));
  check("the link is back: it is up to date again", true, `${back} ms`);
  await same("with what was committed meanwhile");

  const connected = () => f.log.split(" following the primary").length - 1;
  const connections = connected();
  await link("delay 0.25ms rate 4mbit");
  await commits(3000, 0, "x".repeat(3000));
  const slow = Date.now();
  await until("stale", () => health(503));
  check("the link is too slow: the follower says that it is behind", true, `after ${((Date.now() - slow) / 1000).toFixed(1)} s`);
  await link("delay 0.25ms");
  await until("healthy again", () => health(200));
  await same("faster again: it has everything");
  check("over the same connection", connected() === connections);

  await p.end("SIGKILL");
  p = primary(...withFollowers);
  await until("the primary serves again", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await commits(50, 0);
  await same("the primary was killed and restarted");
  await f.end("SIGKILL");
  await commits(50, 0);
  check("(one copy so far)", f.copies() === 1);
  // (The commits it lacks are in the journal of the process that hands over.)
  const next = primary(...withFollowers, "--takeover");
  await p.p.exited;
  p = next;
  await until("the new process serves", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await commits(50, 0);
  f = follower();
  await until("the follower serves again", () => health(200));
  await same("the follower was killed, and the primary handed over to a new process meanwhile");
  check("without a new copy", f.copies() === 0 && f.log.includes(" following the primary"));

  let handedOver = false;
  const session = refreshing(FOLLOWER, 100, () => !handedOver);
  await Bun.sleep(300);
  const third = primary(...withFollowers, "--takeover");
  await p.p.exited;
  p = third;
  await until("the third process serves", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await Bun.sleep(300);
  handedOver = true;
  const r = await session;
  check("a handover with the follower there: its client's session goes on", r.ok && r.took.length > 5,
    r.ok ? `${r.took.length} refreshes, the longest ${Math.max(...r.took).toFixed(0)} ms` : r.last);

  check("the primary stops", (await p.end("SIGTERM")) === 0);
  p = primary();
  await until("the primary serves alone", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await commits(50, 0);
  await p.end("SIGTERM");
  p = primary(...withFollowers);
  await until("the follower has a new copy", () => f.copies() === 1);
  await until("the follower serves the new copy", () => health(200));
  await same("commits that weren't journaled: the follower got a new copy by itself");
  await commits(20, 0);
  await same("and follows");
  check("in the same process", f.p.exitCode === null);
  check("the follower stops", (await f.end("SIGTERM")) === 0);

  const strange = join(root, "strange");
  mkdirSync(strange);
  const key = new Uint8Array(await Bun.file(join(primaryDir, "auth_secret.key")).arrayBuffer());
  key[0] = key[0] === 0x61 ? 0x62 : 0x61;
  await Bun.write(join(strange, "auth_secret.key"), key);
  const s = follower(strange);
  const code = await s.p.exited;
  await Bun.sleep(100);
  check("another key: refused, and it ends", code !== 0 && s.log.includes("has another auth_secret.key"), `exit code ${code}`);
  check("with nothing copied", !existsSync(join(strange, "data.db")));

  f = follower();
  await until("the follower serves", () => health(200));
  await same("(a follower again)");
  const had = await remaining([], PRIMARY);
  await p.end("SIGKILL");
  await f.end("SIGTERM");
  // The machines swap roles: what was the primary's gets a new directory.
  const promoted = new Server(there, followerDir, "--http", `${FOLLOWER_IP}:8090`, "--followers", `${FOLLOWER_IP}:8091`);
  await until("the promoted follower serves", () => health(200));
  check("a follower becomes the primary", promoted.log.includes("from now on it is a database of its own"));
  const anotherDir = join(root, "another");
  mkdirSync(anotherDir);
  copyFileSync(join(followerDir, "auth_secret.key"), join(anotherDir, "auth_secret.key"));
  const another = new Server([], anotherDir, "--http", `${PRIMARY_IP}:8090`, "--follow", `${FOLLOWER_IP}:8091`);
  await until("its follower serves", async () => (await fetch(`${PRIMARY}/api/health`)).ok);
  await commits(20, 0); // through the new follower, which has the address of the old primary
  check("with a follower of its own, which writes through it", (await remaining(there, FOLLOWER)) === had + 20);
  await same("and has everything");
  check("both stop", (await another.end("SIGTERM")) === 0 && (await promoted.end("SIGTERM")) === 0);
}

try {
  await run();
} catch (e) {
  failures.push(String(e));
  console.log(`✗ ${e}`);
}
if (failures.length > 0) for (const s of servers) console.log(`\n--- ${s.p.spawnargs?.join(" ") ?? s.p.pid}\n${s.log.split("\n").filter((l) => !l.includes("todo_server::")).slice(-30).join("\n")}`);
for (const s of servers) s.p.kill("SIGKILL");
machine.kill("SIGKILL");
rmSync(root, { recursive: true, force: true });
console.log(failures.length === 0 ? "\nall passed" : `\n${failures.length} failed: ${failures.join("; ")}`);
process.exit(failures.length === 0 ? 0 : 1);
