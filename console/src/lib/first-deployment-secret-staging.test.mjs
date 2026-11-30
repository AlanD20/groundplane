import assert from "node:assert/strict";
import test from "node:test";
import { parseDocument } from "yaml";
import {
  firstDeploymentBlueprint,
  firstDeploymentHasOtherServices,
} from "../features/public-ingress/first-deployment-model.ts";
import {
  firstDeploymentConfigurationReady,
  newFirstDeploymentStaging,
  stageFirstDeploymentConfiguration,
} from "../features/public-ingress/first-deployment-secret-staging.ts";

const environment = "env_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const service = "svc_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const draft = {
  service: "web",
  image: "example/web:1",
  newService: true,
  port: "8080",
  healthPath: "/ready",
  zone: "application",
  subnet: "10.20.0.16/28",
  newZone: true,
  entries: [
    {
      id: "local",
      key: "TOKEN",
      source: "new_secret",
      value: "fixture-secret",
    },
  ],
  volumes: [],
};

test("review only authors the key and exact exposure, and stages against the new authoring head", () => {
  const proposed = firstDeploymentBlueprint("services: {}\n", draft);
  assert.equal(proposed.includes(draft.entries[0].value), false);
  assert.deepEqual(
    parseDocument(proposed).getIn(["x-gp-entry", "TOKEN"], false).toJSON(),
    {
      kind: "env",
      source: { literal: "" },
      exposure: ["web"],
      secret: true,
      encryption: "age",
    },
  );
  assert.equal(firstDeploymentHasOtherServices(proposed, "web"), false);
  assert.equal(
    firstDeploymentHasOtherServices(
      "services:\n  web: {}\n  worker: {}",
      "web",
    ),
    true,
  );
  assert.equal(
    firstDeploymentBlueprint(proposed, draft, [], true).includes(
      draft.entries[0].value,
    ),
    false,
  );
  const canonical = parseDocument(proposed);
  canonical.setIn(["x-gp-entry", "TOKEN", "source"], {});
  assert.doesNotThrow(() =>
    firstDeploymentBlueprint(canonical.toString(), draft, [], true),
  );
  canonical.setIn(["x-gp-entry", "TOKEN", "source"], {
    literal: "should-not-export",
  });
  assert.throws(
    () => firstDeploymentBlueprint(canonical.toString(), draft, [], true),
    /Saved secret/,
  );
  assert.throws(
    () => firstDeploymentBlueprint("services: { web: {} }", draft, [], true),
    /Saved secret/,
  );
});

test("ambiguous Entry acceptance retries the exact key and final review waits for saved scoped state", async () => {
  let counter = 0;
  const stage = newFirstDeploymentStaging(
    draft,
    environment,
    undefined,
    () => `intent-${++counter}`,
  );
  const calls = { zone: 0, service: 0, entries: [], accepted: [] };
  let status = "running";
  let exposure = ["web"];
  const serviceRecord = {
    id: service,
    environment_id: environment,
    name: "web",
  };
  const actions = {
    createZone: async (input) => {
      calls.zone++;
      return input;
    },
    createService: async () => {
      calls.service++;
      return serviceRecord;
    },
    getService: async () => serviceRecord,
    createEntry: async (input, key) => {
      assert.equal(input.source.literal, "fixture-secret");
      assert.equal(input.expected_exposure_service_id, service);
      assert.deepEqual(input.exposure, ["web"]);
      assert.equal(input.encryption, "age");
      calls.entries.push(key);
      if (calls.entries.length === 1) throw new Error("response lost");
      return { task_id: "accepted-task" };
    },
    getTask: async () => ({
      task: {
        id: "accepted-task",
        status,
        target_id: "secret-entry",
        scope: { environment_id: environment },
      },
    }),
    listEntries: async () => [
      {
        id: "secret-entry",
        type: "env",
        key: "TOKEN",
        source: { kind: "literal" },
        secret: true,
        encryption: "age",
        exposure,
      },
    ],
  };
  const signal = new AbortController().signal;
  const submit = () =>
    stageFirstDeploymentConfiguration(
      actions,
      stage,
      draft,
      (entry, task) => calls.accepted.push([entry, task]),
      signal,
    );
  await assert.rejects(submit, /Could not confirm TOKEN/);
  await submit();
  await submit();
  assert.deepEqual(calls, {
    zone: 1,
    service: 1,
    entries: ["intent-3", "intent-3"],
    accepted: [["local", "accepted-task"]],
  });
  assert.doesNotMatch(JSON.stringify(stage), /fixture-secret/);
  assert.equal(
    await firstDeploymentConfigurationReady(actions, stage, signal),
    false,
  );
  status = "succeeded";
  assert.equal(
    await firstDeploymentConfigurationReady(actions, stage, signal),
    true,
  );
  exposure = ["all"];
  await assert.rejects(
    () => firstDeploymentConfigurationReady(actions, stage, signal),
    /saved secret changed/,
  );
});
