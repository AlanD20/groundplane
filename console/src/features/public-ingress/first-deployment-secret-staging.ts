import type { EntryCreateRequest } from "@/features/entry/api";
import type {
  ZoneCreateRequest,
  ZoneCreateResponse,
} from "@/features/environment/network-api";
import type {
  ServiceCreateRequest,
  ServiceCreateResponse,
  ServiceShowResponse,
} from "@/features/service/api";
import type { TaskResponse } from "@/features/task/api";
import type { EnvironmentEntry } from "@/lib/types";
import type { FirstDeploymentDraft } from "./first-deployment-model";

type GuardedEntry = EntryCreateRequest & {
  expected_exposure_service_id: string;
};

export type FirstDeploymentStagingActions = {
  createZone: (
    input: ZoneCreateRequest,
    idempotencyKey: string,
  ) => Promise<ZoneCreateResponse>;
  createService: (
    input: ServiceCreateRequest,
    idempotencyKey: string,
  ) => Promise<ServiceCreateResponse>;
  getService: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<ServiceShowResponse>;
  createEntry: (
    input: GuardedEntry,
    idempotencyKey: string,
  ) => Promise<{ task_id: string }>;
  getTask: (id: string, signal?: AbortSignal) => Promise<TaskResponse>;
  listEntries: (
    id: string,
    signal?: AbortSignal,
  ) => Promise<EnvironmentEntry[]>;
};

type SecretRequest = { id: string; name: string; key: string; taskId?: string };

export type FirstDeploymentStaging = {
  environmentId: string;
  serviceName: string;
  newService: boolean;
  serviceId?: string;
  serviceKey: string;
  zoneKey: string;
  zoneSaved: boolean;
  secrets: SecretRequest[];
};

export function newFirstDeploymentStaging(
  draft: FirstDeploymentDraft,
  environmentId: string,
  existingServiceId: string | undefined,
  newKey: () => string,
): FirstDeploymentStaging {
  const secrets = draft.entries.filter(({ source }) => source === "new_secret");
  if (
    secrets.some(
      ({ value }) =>
        !value.length || new TextEncoder().encode(value).length > 256 * 1024,
    )
  )
    throw new Error("Enter a value of at most 256 KiB for each new secret.");
  if (!draft.newService && !existingServiceId)
    throw new Error(
      "The selected Service is unavailable. Refresh its Environment.",
    );
  return {
    environmentId,
    serviceName: draft.service.trim(),
    newService: draft.newService,
    serviceId: draft.newService ? undefined : existingServiceId,
    serviceKey: newKey(),
    zoneKey: newKey(),
    zoneSaved: false,
    secrets: secrets.map(({ id, key }) => ({
      id,
      name: key.trim(),
      key: newKey(),
    })),
  };
}

function validateService(
  response: ServiceCreateResponse | ServiceShowResponse,
  staging: FirstDeploymentStaging,
) {
  if (
    !response.id ||
    response.environment_id !== staging.environmentId ||
    response.name !== staging.serviceName ||
    (staging.serviceId && staging.serviceId !== response.id) ||
    (staging.newService && response.serving_release_id)
  )
    throw new Error(
      "The reviewed Service changed. Inspect the saved configuration before deploying.",
    );
}

async function prepareService(
  actions: FirstDeploymentStagingActions,
  staging: FirstDeploymentStaging,
  draft: FirstDeploymentDraft,
  signal: AbortSignal,
) {
  if (staging.serviceId) return;
  const zone = draft.zone.trim();
  if (draft.newZone && !staging.zoneSaved) {
    const saved = await actions.createZone(
      {
        environment_id: staging.environmentId,
        name: zone,
        subnet: draft.subnet.trim(),
        internal: true,
        allow_gp_dns: false,
      },
      staging.zoneKey,
    );
    if (
      saved.environment_id !== staging.environmentId ||
      saved.name !== zone ||
      !saved.internal
    )
      throw new Error("Controller did not confirm the reviewed private Zone.");
    staging.zoneSaved = true;
  }
  signal.throwIfAborted();
  const service = await actions.createService(
    {
      environment_id: staging.environmentId,
      name: staging.serviceName,
      image: draft.image.trim(),
      zones: [zone],
      strategy: "recreate",
      on_failure: "switch_back",
      expose: [String(Number(draft.port))],
      resources: {},
      restart: "",
      replicas: 1,
      healthcheck: {
        test: [
          "CMD",
          "curl",
          "-fsS",
          "--",
          new URL(`http://127.0.0.1:${Number(draft.port)}${draft.healthPath}`)
            .href,
        ],
        interval: "10s",
        timeout: "3s",
        retries: 5,
      },
    },
    staging.serviceKey,
  );
  validateService(service, staging);
  staging.serviceId = service.id;
}

export async function stageFirstDeploymentConfiguration(
  actions: FirstDeploymentStagingActions,
  staging: FirstDeploymentStaging,
  draft: FirstDeploymentDraft,
  accepted: (id: string, taskId: string) => void,
  signal: AbortSignal,
) {
  signal.throwIfAborted();
  await prepareService(actions, staging, draft, signal);
  const serviceId = staging.serviceId!;
  validateService(await actions.getService(serviceId, signal), staging);
  for (const secret of staging.secrets) {
    if (secret.taskId) continue;
    signal.throwIfAborted();
    const value = draft.entries.find(({ id }) => id === secret.id)?.value;
    if (!value) throw new Error("Re-enter the unsaved secret to continue.");
    try {
      const task = await actions.createEntry(
        {
          environment_id: staging.environmentId,
          type: "env",
          key: secret.name,
          exposure: [staging.serviceName],
          secret: true,
          encryption: "age",
          source: { kind: "literal", literal: value },
          expected_exposure_service_id: serviceId,
        },
        secret.key,
      );
      if (!task.task_id) throw new Error("Missing Task ID");
      secret.taskId = task.task_id;
    } catch {
      throw new Error(
        `Could not confirm ${secret.name}. Retry the same save to resolve the result.`,
      );
    }
    accepted(secret.id, secret.taskId);
  }
}

export async function firstDeploymentConfigurationReady(
  actions: FirstDeploymentStagingActions,
  staging: FirstDeploymentStaging,
  signal: AbortSignal,
): Promise<boolean> {
  if (!staging.serviceId || staging.secrets.some(({ taskId }) => !taskId))
    return false;
  validateService(await actions.getService(staging.serviceId, signal), staging);
  const results = await Promise.all(
    staging.secrets.map(({ taskId }) => actions.getTask(taskId!, signal)),
  );
  for (const [index, { task }] of results.entries()) {
    const secret = staging.secrets[index];
    if (
      task.id !== secret.taskId ||
      task.scope.environment_id !== staging.environmentId
    )
      throw new Error("Controller returned a different secret save Task.");
    if (task.status !== "succeeded" && task.finished_at)
      throw new Error(
        `Saving ${secret.name} needs attention. Open its Task before continuing.`,
      );
  }
  if (results.some(({ task }) => task.status !== "succeeded")) return false;
  const entries = await actions.listEntries(staging.environmentId, signal);
  if (
    results.some(
      ({ task }, index) =>
        !entries.some(
          (entry) =>
            entry.id === task.target_id &&
            entry.type === "env" &&
            entry.key === staging.secrets[index].name &&
            entry.source.kind === "literal" &&
            entry.secret &&
            entry.encryption === "age" &&
            !entry.emptySecretValue &&
            entry.exposure.length === 1 &&
            entry.exposure[0] === staging.serviceName,
        ),
    )
  )
    throw new Error(
      "A saved secret changed. Review its Environment settings before deploying.",
    );
  return true;
}
