// What a layer passes on, in all the forms that an export can have. The rest of the check
// is tested in src/e2e/layers.test.ts.

import assert from "node:assert/strict";
import { test } from "node:test";
import { check } from "./layers.mjs";

const imports = `import * as w from "../wire/index.js";
import type * as t from "../wire/index.js";
import { Conn, type Selector as Sel } from "../wire/index.js";
`;

for (const [name, code] of Object.entries({
  "a local type in braces": `type A = t.B;\nexport type { A };`,
  "a local type in braces, further down": `export { type A as C };\ntype A = t.B;`,
  "a local value in braces": `const C = Conn;\nexport { C as Conn };`,
  "a local value of a local value": `const a = w.x;\nconst b = a;\nexport { b };`,
  "a local interface": `interface A extends t.B {}\nexport type { A };`,
  "a local class": `class A extends Conn {}\nexport { A };`,
  "an import that is renamed": `import C = w.Conn;\nexport { C };`,
  "a local value as the default": `const c = Conn;\nexport default c;`,
  "a type made of a local one": `type A = t.B;\nexport type C = A[];`,

  "an array": `export type A = t.B[];`,
  "a readonly array": `export type A = readonly t.B[];`,
  "a type argument": `export type A = Readonly<t.B>;`,
  "a union": `export type A = t.B | undefined;`,
  "a union over lines": `export type A =\n  | undefined // it's one\n  | t.B;`,
  "an intersection with a type of its own": `export type A = { a: string } & t.B;`,
  "parentheses": `export type A = (undefined | t.B)[];`,
  "a member": `export type A = t.B["thread"];`,
  "keyof": `export type A = keyof t.B;`,
  "a generic type": `export type A<T> = t.B<T>;`,
  "a type parameter": `export type A<T extends t.B = t.B> = T;`,
  "a renamed import": `export type A = Sel[];`,
  "typeof": `export type A = typeof w.isRetryable;`,
  "typeof import": `export type A = typeof import("../wire/index.js");`,
  "a member of typeof import": `export type A = typeof import("../wire/index.js").isRetryable;`,
  "an import in a type": `export type A = import("../wire/index.js").B[];`,
  "no semicolons": `export type A = t.B[]\nexport const a = 1`,

  "an interface": `export interface A extends t.B {}`,
  "an interface with a second base": `export interface A<T> extends Base<T>, t.B { a: string }`,
  "a class": `export class A extends Conn {}`,
  "an abstract class": `export abstract class A extends w.Conn {\n  a = 1;\n}`,

  "a part of a module": `export const { isRetryable } = w;`,
  "a renamed part of a module": `export const { isRetryable: again, ...rest } = w;`,
  "the second of two": `export const a = 1, b = w.x;`,
  "a value with an assertion": `export const b = w.x as never;`,
  "satisfies": `export const b = w.x satisfies unknown;`,
  "not null": `export const b = w.x!;`,
  "a value in parentheses": `export const b = (w.x as any).y;`,
  "a name in brackets": `export const b = w["isRetryable"];`,
  "a value in an object": `export const b = { again: w.isRetryable, other: 1 };`,
  "a short name in an object": `export const b = { Conn };`,
  "a value in an array": `export const b = [1, w.x];`,
  "the type of a value": `export const b: t.B | undefined = make();`,
  "a type argument in the type of a value": `export const b: Map<string, t.B> = make();`,
  "a value after one with type arguments": `export const a = new Map<string, string>(), b = w.x;`,
  "a type argument after a function": `export type A = Map<() => string, t.B>;`,
  "a type in an assertion": `export const b = make() as t.B;`,
  "a module that is loaded": `export const b = await import("../wire/index.js");`,
  "a part of a module that is loaded": `export const { x } = await import("../wire/index.js");`,
  "no semicolons after a value": `export const a = w.x\nexport const b = 1`,
  "after a function": `function f() { return \`}\${"}"}\`; } export const a = w.x;`,

  "a class as the default": `export default class extends Conn {}`,
  "an object as the default": `export default { ...w };`,
  "an assertion as the default": `export default w.x as never;`,

  // The first script saw these too.
  "all as a namespace": `export * as ns from "../wire/index.js";`,
  "a namespace": `export { w };`,
})) {
  test(`passes on: ${name}`, () => {
    assert.deepEqual(check({ "client/a.ts": imports + code }), [
      "src/client/a.ts: passes on names of ../wire/index.js: client may pass on only core",
    ]);
  });
}

for (const [name, code] of Object.entries({
  "a value made from one": `export const urls = w.conns.map((c) => c.url);\nexport const first = w.conns[0];`,
  "the result of a call": `export const c = w.make({ Conn });`,
  "type arguments of a call": `export const c = new Map<string, Set<Conn>>();\nexport type A = Set<string>;`,
  "a new one behind a type of its own": `export const c: Client = new Conn();`,
  "a function of its own": `export const again = (e: unknown) => w.isRetryable(e);`,
  "a function over lines": `export const again = (e: unknown) =>\n  w.isRetryable(e);`,
  "a function": `export function again(e: unknown) {\n  const a = w.x;\n  return a;\n}`,
  "a private field": `export class Client {\n  readonly #conn: Conn;\n  type = w.x;\n}`,
  "what a class implements": `export class Client implements t.B {}`,
  "a name that is only the same": `export type A = Mine.Conn;\nexport interface Config { Conn: string }\nexport const o = { Conn: 1, t: "w.x" };`,
  "a local that isn't exported": `type A = t.B;\nconst b = w.x;\nexport type C = string;`,
  "a local of a function": `function f() {\n  const a = w.x;\n  return a;\n}\nconst a = 1;\nexport { a };`,
  "text": `// export const a = w.x;\n/* export type A = t.B; */\nconst a = "export default Conn;";\nconst r = /export default Conn;"/;`,
  "what follows without semicolons": `export const a = 1\nconst b = w.x\nexport type C = string\ntype D = t.B`,
  "its own": `export * from "./b.js";\nexport type A = import("./b.js").B[];`,
})) {
  test(`its own: ${name}`, () => assert.deepEqual(check({ "client/a.ts": imports + code }), []));
}

test("a barrel two levels deep is found where it names the other layer", () => {
  const files = {
    "client/index.ts": `import "../guard/client.js";\nexport * from "./a.js";`,
    "client/a.ts": `export * from "./b.js";`,
    "client/b.ts": `export * from "../wire/index.js";`,
  };
  assert.deepEqual(check(files), ["src/client/b.ts: passes on names of ../wire/index.js: client may pass on only core"]);
});

// The spec says that these aren't seen, because the check doesn't work out types. Take one out
// of there when it is.
for (const [name, code] of Object.entries({
  "a field": `export interface A { b: t.B }`,
  "a field of an object type": `export type A = { b: t.B };`,
  "a parameter": `export type A = (b: t.B) => void;`,
  "a result": `export function a(): t.B { return w.b(); }`,
  "a member of a class": `export class A { static readonly b = w.x; }`,
  "a value by way of a call": `export const a = Object.assign({}, w);`,
  "a value by way of a condition": `export const a = process.env.A ? w.x : w.y;`,
  "a value that is set later": `export let a: unknown;\na = w.x;`,
  "a member of a namespace": `export namespace A { export type B = t.B }`,
})) {
  test(`a known gap: ${name}`, () => assert.deepEqual(check({ "client/a.ts": imports + code }), []));
}
