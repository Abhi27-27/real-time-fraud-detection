import { test } from "node:test";
import assert from "node:assert/strict";
import { kahanAdd, npRound, pyFloatStr } from "../src/pyformat.js";

test("floats are written like Python's str()", () => {
  assert.equal(pyFloatStr(315), "315.0");
  assert.equal(pyFloatStr(-13), "-13.0");
  assert.equal(pyFloatStr(72.5), "72.5");
  assert.equal(pyFloatStr(0.1 + 0.2), "0.30000000000000004");
  assert.equal(pyFloatStr(0.00001), "1e-05");
  assert.equal(pyFloatStr(NaN), "nan");
});

test("rounding sends halves to the even number, like NumPy", () => {
  assert.equal(npRound(0.0625, 3), 0.062); // 62.5 -> 62
  assert.equal(npRound(0.0635, 3), 0.064); // 63.5 -> 64
  assert.equal(npRound(0.257, 3), 0.257);
});

test("Kahan sum keeps the error a plain sum loses", () => {
  let k = { sum: 0, comp: 0 };
  let plain = 0;
  for (let i = 0; i < 10; i++) {
    k = kahanAdd(k, 0.1);
    plain += 0.1;
  }
  assert.equal(k.sum, 1);
  assert.notEqual(plain, 1);
});
