import type { ClusterServer } from "./api.js";

/** What a server's row says of it. */
export function serverState(server: ClusterServer): { label: string; tone: string; help: string } {
  if (server.primary) return { label: "primary", tone: "success", help: "It does the writing." };
  if (!server.connected) return { label: "not there", tone: "serverError", help: "The primary has no connection to it." };
  if (server.behind === null) return { label: "getting its copy", tone: "userError", help: "It is there, without everything yet." };
  if (server.behind === 0) return { label: "up to date", tone: "success", help: "It has every commit." };
  const commits = `${server.behind.toLocaleString("en")} commit${server.behind === 1 ? "" : "s"} behind`;
  return { label: commits, tone: "", help: "It is getting the commits it doesn't have yet." };
}

/** An argument as a POSIX shell takes it, whatever is in it. */
function quoted(arg: string): string {
  return /^[A-Za-z0-9_@%+=:,./<>[\]-]*$/.test(arg) && !/[<>[\]]/.test(arg) ? arg : `'${arg.replaceAll("'", "'\\''")}'`;
}

/** The command that starts one more server. */
export function joinCommand(options: { name: string; address: string; publicUrl: string; servers: ClusterServer[] }): string {
  // (Several, should one of them be gone when it is started.)
  const there = options.servers.filter((s) => s.part === "member" && (s.primary || s.connected)).map((s) => s.address);
  const args = [
    `--dir /var/lib/my-app --http 0.0.0.0:8090`,
    `--public-url ${quoted(options.publicUrl)}`,
    `--join ${quoted(there.slice(0, 3).join(","))}`,
    `--server-name ${quoted(options.name || "NAME")}`,
    `--server-address ${quoted(options.address || "HOST:PORT")}`,
  ];
  return `./my-app serve ${args.join(" \\\n  ")}`;
}
