import { describe, expect, it } from "vitest";
import type { TransitionMessage } from "../src/protocol.js";
import { deepFreeze, RemoteQuerySet, reuseEqualParts } from "../src/remote_query_set.js";

const doc = (id: string, fields: object = {}) => ({ _id: id, tags: ["a", "b"], meta: { x: 1 }, ...fields });
const copy = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

describe("reuseEqualParts", () => {
  it("returns the previous value when nothing changed", () => {
    for (const value of [[doc("a"), doc("b")], { list: [doc("a")], n: null }, [], {}, [[1, 2], [3]]]) {
      expect(reuseEqualParts(value, copy(value))).toBe(value);
    }
  });

  it("keeps the unchanged documents of a list, wherever they moved", () => {
    const previous = [doc("a"), doc("b"), doc("c")];
    const next = copy([doc("new"), doc("a"), doc("c", { meta: { x: 2 } })]);
    const expected = copy(next);
    const value = reuseEqualParts(previous, next) as typeof previous;
    expect(value).toEqual(expected);
    expect(value[1]).toBe(previous[0]);
    expect(value[2]).not.toBe(previous[2]);
    expect(value[2]!.tags).toBe(previous[2]!.tags);
  });

  it("gives exactly the next value", () => {
    const own = JSON.parse('{"__proto__": {"a": [1]}, "b": 1}') as object;
    const cases: [unknown, unknown][] = [
      [{ a: 1, b: 2 }, { a: 1 }],
      [{ a: 1 }, { a: 1, b: undefined }],
      [[1, 2, 3], [1, 2]],
      [[], {}],
      [{}, { toString: 1 }],
      [own, { ...copy(own), b: 2 }],
      [null, { a: 1 }],
      [[doc("a"), doc("a", { n: 1 })], [doc("a", { n: 1 }), doc("a")]],
    ];
    for (const [previous, next] of cases) {
      const expected = JSON.stringify(next);
      const value = reuseEqualParts(deepFreeze(previous), next);
      expect(JSON.stringify(value)).toBe(expected);
    }
    const reused = reuseEqualParts(own, JSON.parse('{"__proto__": {"a": [1]}, "b": 2}')) as object;
    expect(Object.getPrototypeOf(reused)).toBe(Object.prototype);
  });
});

describe("RemoteQuerySet", () => {
  it("keeps documents the server sends again after a reconnect", () => {
    const set = new RemoteQuerySet();
    const version = (querySet: number, ts: number) => ({ querySet, identity: 0, ts });
    const send = (value: unknown) => {
      set.resetVersion();
      const message = {
        type: "Transition",
        startVersion: version(0, 0),
        endVersion: version(1, 1),
        modifications: [{ type: "QueryUpdated", queryId: 1, value }],
      };
      set.transition(message as unknown as TransitionMessage, () => true);
      return (set.result(1) as { value: unknown[] }).value;
    };
    const first = send([doc("a"), doc("b")]);
    expect(send([doc("a"), doc("b")])).toBe(first);
    const third = send([doc("a"), doc("b", { n: 1 })]);
    expect(third[0]).toBe(first[0]);
    expect(third[1]).toEqual(doc("b", { n: 1 }));
    expect(Object.isFrozen(third) && Object.isFrozen(third[1])).toBe(true);
  });
});
