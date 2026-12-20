import type { operations } from "@/lib/api.generated";
import type { Project, Tenant } from "@/lib/types";
import {
  projectFromAPI,
  type ProjectShowResponse,
} from "@/features/project/api";
import { environmentFromAPI } from "@/features/environment/projection";
import {
  serviceFromAPI,
  type ServiceShowResponse,
} from "@/features/service/api";
import { listAllZones } from "@/features/environment/network-api";
import { listAllEntries } from "@/features/entry/api";
import { listAllVolumes } from "@/features/volume/api";
import { backingConsumers } from "./consumer-projection";
import { controllerRequest } from "@/lib/controller-json-request";
type EnvironmentResponse =
  operations["environment.show"]["responses"][200]["content"]["application/json"];
type BackingServicePageResponse =
  operations["backing-service.list"]["responses"][200]["content"]["application/json"];
type BackingServiceResponse =
  operations["backing-service.show"]["responses"][200]["content"]["application/json"];

export async function readBackingProject(
  projectId: string,
  signal?: AbortSignal,
): Promise<Project> {
  const facade = await controllerRequest<BackingServiceResponse>(
    `/backing-services/${encodeURIComponent(projectId)}`,
    200,
    { signal },
  );
  if (facade.project_id !== projectId) {
    throw new Error("The Controller returned a different Backing Service.");
  }
  return readBackingProjectResources(facade, signal);
}
export async function listAllBackingProjects(
  tenantProjects: Project[],
  tenants: Tenant[],
  signal: AbortSignal,
): Promise<Project[]> {
  const facades: BackingServiceResponse[] = [];
  let cursor = "";
  do {
    const query = new URLSearchParams({ limit: "200" });
    if (cursor) query.set("cursor", cursor);
    const page = await controllerRequest<BackingServicePageResponse>(
      `/backing-services?${query}`,
      200,
      { signal },
    );
    facades.push(...(page.items ?? []));
    cursor = page.next_cursor ?? "";
  } while (cursor);
  return Promise.all(
    facades.map(async (facade) => ({
      ...(await readBackingProjectResources(facade, signal)),
      consumers: backingConsumers(facade.project_id, tenantProjects, tenants),
    })),
  );
}

async function readBackingProjectResources(
  facade: BackingServiceResponse,
  signal?: AbortSignal,
): Promise<Project> {
  const [
    projectResponse,
    environmentResponse,
    serviceResponse,
    zones,
    entries,
    volumes,
  ] = await Promise.all([
    controllerRequest<ProjectShowResponse>(
      `/projects/${encodeURIComponent(facade.project_id)}`,
      200,
      { signal },
    ),
    controllerRequest<EnvironmentResponse>(
      `/environments/${encodeURIComponent(facade.environment_id)}`,
      200,
      { signal },
    ),
    controllerRequest<ServiceShowResponse>(
      `/services/${encodeURIComponent(facade.service_id)}`,
      200,
      { signal },
    ),
    listAllZones(facade.environment_id, signal),
    listAllEntries(facade.environment_id, signal),
    listAllVolumes(controllerRequest, facade.environment_id, signal),
  ]);
  const service = {
    ...serviceFromAPI(serviceResponse),
    authentication: facade.authentication,
  };
  const environment = {
    ...environmentFromAPI(environmentResponse),
    zones,
    services: [service],
    entries,
    volumes,
    routes: [],
    attaches: [],
    components: [],
    backup: undefined,
  };
  const project = projectFromAPI(projectResponse);
  return {
    ...project,
    environments: [environment],
    status: environment.status,
    backingNetworkId: facade.backing_network_id,
    backingConnectionMode: facade.connection_mode,
  };
}
