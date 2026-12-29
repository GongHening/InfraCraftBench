// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
declare const require: any;
const test = require("node:test");
const assert = require("node:assert/strict");

import { classify, fingerprint, LanternfishError } from "../src/client";

test("classify maps HTTP statuses to SDK error codes", () => {
  assert.equal(classify(400), "invalid_request");
  assert.equal(classify(401), "authentication");
  assert.equal(classify(403), "permission");
  assert.equal(classify(503), "overloaded");
  assert.equal(classify(502), "internal");
});

test("fingerprint agrees with the Python SDK", () => {
  assert.equal(fingerprint(""), "811c9dc5");
  assert.equal(fingerprint("a"), "e40c292c");
});

test("errors carry their classification", () => {
  const error = new LanternfishError("rate_limited", "slow down", 429, true, 2);
  assert.equal(error.code, "rate_limited");
  assert.equal(error.attempts, 2);
  assert.ok(error instanceof Error);
});
