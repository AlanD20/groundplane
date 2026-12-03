import assert from "node:assert/strict";
import test from "node:test";
import { groupToolActivity } from "../features/operator-chat/tool-activity.ts";

test("repeated tool calls keep their own results and stable keys during streaming", () => {
  const prompt = { sequence: 1, kind: "user", text: "Check resources" };
  const first = {
    sequence: 2,
    kind: "tool_started",
    tool: "list_projects",
    target: "tenant-a",
  };
  const completed = {
    ...first,
    sequence: 3,
    kind: "tool_result",
    status: "completed",
  };
  const second = { ...first, sequence: 4, target: "tenant-b" };
  const denied = {
    sequence: 5,
    kind: "tool_result",
    tool: first.tool,
    status: "denied",
  };
  const answer = {
    sequence: 6,
    kind: "text",
    text: "One tenant needs attention.",
  };
  const streaming = groupToolActivity([prompt, first, completed, second]);
  const replay = groupToolActivity([
    prompt,
    first,
    completed,
    second,
    denied,
    answer,
  ]);

  assert.equal(streaming[1].sequence, first.sequence);
  assert.deepEqual(streaming[1].calls, [
    { start: first, result: completed },
    { start: second },
  ]);
  assert.equal(replay[1].sequence, first.sequence);
  assert.deepEqual(replay[1].calls, [
    { start: first, result: completed },
    { start: second, result: denied },
  ]);
  assert.equal(replay[2].entry, answer);
});

test("approved task links and standalone results survive replay", () => {
  const proposal = {
    sequence: 1,
    kind: "approval",
    tool: "deploy_service",
    approval_id: "proposal",
  };
  const started = { ...proposal, sequence: 2, kind: "tool_started" };
  const task = {
    ...proposal,
    sequence: 3,
    kind: "tool_result",
    task_id: "task-1",
  };
  const standalone = {
    sequence: 4,
    kind: "tool_result",
    tool: "list_tenants",
    status: "denied",
  };
  const items = groupToolActivity([proposal, started, task, standalone]);

  assert.equal(items[0].entry, proposal);
  assert.equal(items[1].approval, true);
  assert.deepEqual(items[1].calls, [{ start: started, result: task }]);
  assert.deepEqual(items[2].calls, [{ result: standalone }]);
});
