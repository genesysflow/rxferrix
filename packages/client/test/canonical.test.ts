import { describe, expect, it } from "vitest";
import { canonicalJSON, queryToken } from "../src/index.js";

describe("canonicalJSON", () => {
  it("sorts keys recursively and drops undefined values", () => {
    expect(canonicalJSON({ b: 1, a: { d: [1, { z: 1, y: 2 }], c: undefined } })).toBe('{"a":{"d":[1,{"y":2,"z":1}]},"b":1}');
  });

  it("keeps an own __proto__ key as data, so different args never share a token", () => {
    const withProto = JSON.parse('{"__proto__":{"a":1}}') as Record<string, unknown>;
    expect(canonicalJSON(withProto)).toBe('{"__proto__":{"a":1}}');
    expect(queryToken("f", withProto)).not.toBe(queryToken("f", {}));
    const nested = JSON.parse('{"x":{"__proto__":{"admin":true}}}') as Record<string, unknown>;
    expect(canonicalJSON(nested)).toBe('{"x":{"__proto__":{"admin":true}}}');
  });
});
