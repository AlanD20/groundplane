import { controllerRequest } from "@/lib/controller-json-request";
import type { components, operations } from "@/lib/api.generated";
import type { DeployRecord, Service } from "@/lib/types";
import { serviceObservationFromAPI } from "./service-observation";

type ServiceDocument =
  components["schemas"]["Service"] | components["schemas"]["ServiceDetail"];
type ServiceWorkloadDocument = ServiceDocument & {
  entrypoint?: string[] | null;
  working_dir?: string;
  user?: string;
};
type ReleasePageResponse =
  operations["release.list"]["responses"][200]["content"]["application/json"];
type ReleasePageItem = NonNullable<ReleasePageResponse["items"]>[number];

export type ServiceMoveReview = {
  sourceHostId: string;
  sourceReleaseId: string;
  edgeHostId: string;
};

export type ServiceMutationInput = Pick<
  Service,
  | "name"
  | "image"
  | "zones"
  | "strategy"
  | "onFailure"
  | "rollingReplicaTimeoutSeconds"
  | "healthcheck"
  | "resources"
  | "expose"
  | "restart"
  | "replicas"
  | "hooks"
> &
  Partial<
    Pick<
      Service,
      | "command"
      | "entrypoint"
      | "workingDir"
      | "user"
      | "aliasesByZone"
      | "dependencies"
      | "logging"
    >
  > & { volumeMounts?: { volume: string; mount: string; ro: boolean }[] };

export function serviceFromAPI(service: ServiceDocument): Service {
  const workload = service as ServiceWorkloadDocument;
  if (
    service.runtime_intent !== "running" &&
    service.runtime_intent !== "stopped" &&
    service.runtime_intent !== "absent"
  ) {
    throw new Error(
      `Controller returned unknown Service runtime intent ${service.runtime_intent}`,
    );
  }
  const strategy = service.strategy || "recreate";
  if (
    strategy !== "blue-green" &&
    strategy !== "recreate" &&
    strategy !== "rolling"
  ) {
    throw new Error(`Controller returned unknown Service strategy ${strategy}`);
  }
  const onFailure = service.on_failure ?? "switch_back";
  if (onFailure !== "switch_back" && onFailure !== "leave_active") {
    throw new Error(
      `Controller returned unknown Service failure policy ${onFailure}`,
    );
  }
  const healthcheck = service.healthcheck
    ? {
        test: [...(service.healthcheck.test ?? [])],
        disable: service.healthcheck.disable ?? false,
        interval: service.healthcheck.interval ?? "",
        timeout: service.healthcheck.timeout ?? "",
        startPeriod: service.healthcheck.start_period ?? "",
        startInterval: service.healthcheck.start_interval ?? "",
        retries: service.healthcheck.retries ?? 0,
      }
    : null;
  const restart =
    service.restart === "always" || service.restart === "unless-stopped"
      ? service.restart
      : "no";
  return {
    id: service.id,
    name: service.name,
    image: service.image,
    role: service.label ?? "",
    zones: [...(service.zones ?? [])],
    strategy,
    onFailure,
    rollingReplicaTimeoutSeconds: service.rolling_replica_timeout_seconds ?? 0,
    healthcheck,
    resources: {
      mem: service.resources?.mem ?? "",
      cpus: String(service.resources?.cpus ?? 0),
    },
    command: [...(service.command ?? [])],
    entrypoint: [...(workload.entrypoint ?? [])],
    workingDir: workload.working_dir ?? "",
    user: workload.user ?? "",
    mounts: (service.mounts ?? []).map((mount) =>
      mount.volume
        ? {
            type: "volume" as const,
            volume: mount.volume,
            mount: mount.mount,
            ro: mount.ro ?? false,
          }
        : {
            type: "file" as const,
            file: mount.file ?? "",
            mount: mount.mount,
            ro: mount.ro ?? false,
          },
    ),
    envFiles: [],
    environment: [],
    aliases: Object.values(service.aliases ?? {}).flatMap(
      (values) => values ?? [],
    ),
    aliasesByZone: Object.fromEntries(
      Object.entries(service.aliases ?? {}).map(([zone, values]) => [
        zone,
        [...(values ?? [])],
      ]),
    ),
    dependsOn: Object.keys(service.depends_on ?? {}),
    dependencies: serviceDependenciesFromAPI(service.depends_on),
    logging: {
      maxSize: service.logging?.max_size ?? "",
      maxFile: service.logging?.max_file ?? 0,
    },
    expose: [...(service.expose ?? [])],
    restart,
    replicas: service.replicas ?? 1,
    runtimeIntent: service.runtime_intent,
    observation: serviceObservationFromAPI(service.observation),
    move:
      "move" in service && service.move
        ? {
            sourceHostId: service.move.source_host_id,
            sourceReleaseId: service.move.source_release_id,
            edgeHostId: service.move.edge_host_id,
          }
        : undefined,
    adapter: service.adapter,
    adapterVersion: service.adapter_version,
    hooks: service.hooks,
    serviceName: service.name,
    prefix: service.facts_prefix?.replace(/_$/, ""),
    nativeCompose:
      "native_compose" in service ? service.native_compose : undefined,
    releaseLedger:
      "release_ledger" in service
        ? (service.release_ledger.items ?? []).map((release) =>
            releaseForServiceName(release, service.name),
          )
        : undefined,
  };
}

function serviceDependenciesFromAPI(
  dependencies: ServiceDocument["depends_on"],
): Service["dependencies"] {
  const result: Service["dependencies"] = {};
  for (const [name, dependency] of Object.entries(dependencies ?? {})) {
    const condition = dependency.condition;
    if (
      condition !== "service_started" &&
      condition !== "service_healthy" &&
      condition !== "service_completed_successfully"
    ) {
      throw new Error(
        `Controller returned unknown dependency condition ${condition}`,
      );
    }
    const phases = (dependency.phases ?? []).map((phase) => {
      if (
        phase !== "start" &&
        phase !== "deploy" &&
        phase !== "rollback" &&
        phase !== "always"
      ) {
        throw new Error(
          `Controller returned unknown dependency phase ${phase}`,
        );
      }
      return phase;
    });
    result[name] = { condition, phases };
  }
  return result;
}

export function serviceMutationBody(input: ServiceMutationInput) {
  const healthcheck = input.healthcheck
    ? {
        test: input.healthcheck.test,
        disable: input.healthcheck.disable,
        interval: input.healthcheck.interval,
        timeout: input.healthcheck.timeout,
        start_period: input.healthcheck.startPeriod,
        start_interval: input.healthcheck.startInterval,
        retries: input.healthcheck.retries,
      }
    : {};
  return {
    image: input.image,
    zones: input.zones,
    strategy: input.strategy,
    on_failure: input.onFailure ?? "switch_back",
    rolling_replica_timeout_seconds: input.rollingReplicaTimeoutSeconds,
    healthcheck,
    resources: { mem: input.resources.mem, cpus: Number(input.resources.cpus) },
    expose: input.expose,
    restart: input.restart,
    replicas: input.replicas,
    hooks: input.hooks,
    volume_mounts: input.volumeMounts,
    ...(input.command !== undefined ? { command: input.command } : {}),
    ...(input.entrypoint !== undefined ? { entrypoint: input.entrypoint } : {}),
    ...(input.workingDir !== undefined
      ? { working_dir: input.workingDir }
      : {}),
    ...(input.user !== undefined ? { user: input.user } : {}),
    ...(input.aliasesByZone !== undefined
      ? { aliases: input.aliasesByZone }
      : {}),
    ...(input.dependencies !== undefined
      ? {
          depends_on: Object.fromEntries(
            Object.entries(input.dependencies).map(([name, dependency]) => [
              name,
              {
                condition: dependency.condition,
                ...(dependency.phases.length > 0
                  ? { phases: dependency.phases }
                  : {}),
              },
            ]),
          ),
        }
      : {}),
    ...(input.logging !== undefined
      ? {
          logging: {
            ...(input.logging.maxSize
              ? { max_size: input.logging.maxSize }
              : {}),
            ...(input.logging.maxFile > 0
              ? { max_file: input.logging.maxFile }
              : {}),
          },
        }
      : {}),
  };
}

export function releaseFromAPI(
  release: ReleasePageItem,
  services: readonly Service[],
): DeployRecord {
  return releaseForServiceName(
    release,
    services.find((service) => service.id === release.service_id)?.name ??
      release.service_id,
  );
}

export function releaseForServiceName(
  release: ReleasePageItem,
  serviceName: string,
): DeployRecord {
  const strategy =
    release.strategy === "blue-green"
      ? "blue-green"
      : release.strategy === "rolling"
        ? "rolling"
        : "recreate";
  return {
    id: release.id,
    serviceId: release.service_id,
    taskId: release.originating_task_id,
    operationKind: release.operation_kind,
    service: serviceName,
    image: release.image,
    tag: release.tag,
    digest: release.digest ?? "",
    strategy,
    when: release.created_at,
    state: release.state,
    status: release.serving ? "active" : "superseded",
  };
}

export type ServicePageResponse =
  operations["service.list"]["responses"][200]["content"]["application/json"];
export type ServiceCreateRequest =
  operations["service.create"]["requestBody"]["content"]["application/json"];
export type ServiceCreateResponse =
  operations["service.create"]["responses"][201]["content"]["application/json"];
export type ServiceEditRequest =
  operations["service.edit"]["requestBody"]["content"]["application/json"];
export type ServiceEditResponse =
  operations["service.edit"]["responses"][200]["content"]["application/json"];
export type ServiceShowResponse =
  operations["service.show"]["responses"][200]["content"]["application/json"];
export type ServiceMoveRequest =
  operations["service.move"]["requestBody"]["content"]["application/json"];
export type ServiceMoveReceipt =
  operations["service.move"]["responses"][202]["content"]["application/json"];
export type ServiceRuntimeTaskAccepted =
  operations["service.start"]["responses"][202]["content"]["application/json"];

export async function listAllServices(
  environmentId: string,
  signal?: AbortSignal,
): Promise<Service[]> {
  const services: Service[] = [];
  let cursor = "";
  do {
    const query = new URLSearchParams({
      environment: environmentId,
      limit: "200",
    });
    if (cursor) query.set("cursor", cursor);
    const page = await controllerRequest<ServicePageResponse>(
      `/services?${query}`,
      200,
      { signal },
    );
    services.push(...(page.items ?? []).map(serviceFromAPI));
    cursor = page.next_cursor ?? "";
  } while (cursor);
  return services;
}
