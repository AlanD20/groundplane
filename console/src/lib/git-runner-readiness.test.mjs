import assert from "node:assert/strict";
import test from "node:test";
import {
  runnerPoolCanQueue,
  runnerSelectorReadiness,
} from "../features/git-delivery/runner-readiness.ts";

test("Runner pool readiness distinguishes ready, busy, offline, and ineligible pools", () => {
  const cases = [
    [{ matching: 3, online: 2, available: 1 }, "ready", true],
    [{ matching: 3, online: 2, available: 0 }, "busy", true],
    [{ matching: 3, online: 0, available: 0 }, "offline", false],
    [{ matching: 0, online: 0, available: 0 }, "ineligible", false],
  ];
  for (const [counts, status, canQueue] of cases) {
    const readiness = runnerSelectorReadiness(counts);
    assert.equal(readiness.status, status);
    assert.equal(runnerPoolCanQueue(readiness.status), canQueue);
  }
});
