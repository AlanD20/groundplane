import assert from "node:assert/strict";
import test from "node:test";
import {
  commandRuleDraft,
  resolveCommandPolicy,
} from "../features/operator-chat/host-command-policy-model.ts";

const controller = { id: "controller", name: "Local", kind: "controller" };
const remote = { id: "hst_example", name: "Remote", kind: "agent" };

test("an exact rule keeps literal arguments and rejects an out-of-scope host", () => {
  const rule = {
    host_id: controller.id,
    executable: "/bin/echo",
    args: [" leading and trailing ", "", "one\ntwo", "雪"],
  };
  const draft = commandRuleDraft(0, rule);

  assert.deepEqual(resolveCommandPolicy("auto", [draft], [controller]), {
    policy: { mode: "auto", rules: [rule] },
    invalid: false,
  });
  assert.deepEqual(resolveCommandPolicy("auto", [draft], [remote]), {
    invalid: true,
  });
  assert.deepEqual(resolveCommandPolicy("ask", [draft], [remote]), {
    invalid: false,
  });
  assert.deepEqual(resolveCommandPolicy("no_approval", [draft], [remote]), {
    policy: { mode: "no_approval" },
    invalid: false,
  });
  assert.deepEqual(resolveCommandPolicy("no_approval", [], []), {
    invalid: true,
  });
});

test("script bytes survive editing and command forms reject invalid inputs", () => {
  const rule = { host_id: remote.id, script: "  printf ok\r\n\n" };
  const script = commandRuleDraft(1, rule);
  assert.deepEqual(resolveCommandPolicy("auto", [script], [remote]), {
    policy: { mode: "auto", rules: [rule] },
    invalid: false,
  });
  assert.equal(
    resolveCommandPolicy(
      "auto",
      [{ ...script, script: "雪".repeat(683) }],
      [remote],
    ).invalid,
    true,
  );

  const command = commandRuleDraft(2, {
    host_id: remote.id,
    executable: "/bin/echo",
  });
  assert.equal(
    resolveCommandPolicy(
      "auto",
      [{ ...command, argumentsJSON: '["ok", 2]' }],
      [remote],
    ).invalid,
    true,
  );
  assert.equal(
    resolveCommandPolicy(
      "auto",
      [{ ...command, executable: "/bin/../bin/echo" }],
      [remote],
    ).invalid,
    true,
  );
});
