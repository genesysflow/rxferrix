import { describe, expect, it } from "vitest";
import type { ClusterServer } from "../src/lib/api.js";
import { joinCommand, serverState } from "../src/lib/servers.js";

const server = (over: Partial<ClusterServer>): ClusterServer => ({
  name: "a",
  address: "a.internal:8091",
  part: "member",
  primary: false,
  connected: true,
  behind: 0,
  waits: null,
  ...over,
});

describe("serverState", () => {
  it("says what a server is up to", () => {
    const label = (over: Partial<ClusterServer>) => serverState(server(over)).label;
    expect(label({ primary: true })).toBe("primary");
    expect(label({})).toBe("up to date");
    expect(label({ behind: 1 })).toBe("1 commit behind");
    expect(label({ behind: 1200 })).toBe("1,200 commits behind");
    expect(label({ behind: null })).toBe("getting its copy");
    expect(label({ connected: false, behind: 3 })).toBe("not there");
  });
});

describe("joinCommand", () => {
  it("names servers that are there, and quotes what a shell would take apart", () => {
    const servers = [
      server({ primary: true }),
      server({ name: "b", address: "b.internal:8091" }),
      server({ name: "c", address: "c.internal:8091", connected: false }),
      server({ name: "d", address: "d.internal:8091", part: "joining" }),
    ];
    const command = joinCommand({ name: "e", address: "e.internal:8091", publicUrl: "https://app.example.com", servers });
    expect(command).toContain("--join a.internal:8091,b.internal:8091 \\\n");
    expect(command).toContain("--server-name e \\\n  --server-address e.internal:8091");
    const odd = joinCommand({ name: "x; rm -rf ~", address: "it's", publicUrl: "https://app.example.com", servers });
    expect(odd).toContain("--server-name 'x; rm -rf ~'");
    expect(odd).toContain("--server-address 'it'\\''s'");
    expect(joinCommand({ name: "", address: "", publicUrl: "https://x", servers })).toContain("--server-name NAME");
  });
});
