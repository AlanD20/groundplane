import { useCallback } from "react";
import type { Service } from "@/lib/types";
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import {
  findEnvironment,
  type EnvironmentRemovalDraft,
} from "@/features/environment/environment-removal-model";
import { listAllReleaseGroups } from "@/features/release-group/api";
import { refreshReleaseGroupTags } from "@/features/release-group/projection";
import { listAllReleases, projectReleaseSummary } from "./api";

type DeployInput =
  | {
      image: string;
      strategy: Service["strategy"];
      onFailure: Service["onFailure"];
      hostId?: string;
    }
  | { sourceReleaseId: string };

export type ReleaseActions = {
  commitDeploy: (
    envId: string,
    serviceId: string,
    input: DeployInput,
    after?: string[],
  ) => Promise<string>;
  commitRollback: (
    envId: string,
    service: string,
    tag: string,
    after?: string[],
  ) => Promise<string>;
};
export function createReleaseActions(
  state: EnvironmentRemovalDraft,
  assertEnvironmentMutable: (environmentId: string, operation: string) => void,
): ReleaseActions {
  return {
    commitDeploy: async (envId, serviceId, input, after = []) => {
      assertEnvironmentMutable(envId, "deployment");
      const target = findEnvironment(state, envId)?.services.find(
        (candidate) => candidate.id === serviceId,
      );
      if (!target) throw new Error("The destination Service no longer exists");
      const body: operations["service.deploy"]["requestBody"]["content"]["application/json"] =
        {
          ...("sourceReleaseId" in input
            ? { source_release_id: input.sourceReleaseId }
            : {
                image: input.image,
                strategy: input.strategy,
                on_failure: input.onFailure,
                ...(input.hostId ? { host_id: input.hostId } : {}),
              }),
          ...(after.length ? { after } : {}),
        };
      const accepted = await controllerRequest<
        operations["service.deploy"]["responses"][202]["content"]["application/json"]
      >(`/services/${encodeURIComponent(target.id)}/deploy`, 202, {
        method: "POST",
        body,
      });
      if (!accepted.task_id)
        throw new Error("Controller response is missing deploy task_id");
      return accepted.task_id;
    },
    commitRollback: async (envId, service, tag, after = []) => {
      assertEnvironmentMutable(envId, "rollback");
      const target = findEnvironment(state, envId)?.services.find(
        (candidate) => candidate.name === service,
      );
      if (!target) throw new Error(`Service ${service} no longer exists`);
      const body: operations["service.rollback"]["requestBody"]["content"]["application/json"] =
        { tag, ...(after.length ? { after } : {}) };
      const accepted = await controllerRequest<
        operations["service.rollback"]["responses"][202]["content"]["application/json"]
      >(`/services/${encodeURIComponent(target.id)}/rollback`, 202, {
        method: "POST",
        body,
      });
      if (!accepted.task_id)
        throw new Error("Controller response is missing rollback task_id");
      return accepted.task_id;
    },
  };
}
export function useReleaseRefresh(
  state: EnvironmentRemovalDraft,
  update: (
    change: (
      draft: EnvironmentRemovalDraft & { projectError: string | null },
    ) => void,
  ) => void,
) {
  const refreshEnvironmentReleases = useCallback(
    async (environmentId: string, signal?: AbortSignal) => {
      const environment = findEnvironment(state, environmentId);
      if (!environment)
        throw new Error(`Environment ${environmentId} is not loaded`);
      try {
        const [deploys, releaseGroups] = await Promise.all([
          listAllReleases(environmentId, environment.services, signal),
          listAllReleaseGroups(environmentId, environment.services, signal),
        ]);
        if (signal?.aborted) return;
        update((draft) => {
          const current = findEnvironment(draft, environmentId);
          if (!current) return;
          Object.assign(current, projectReleaseSummary(deploys));
          current.deploys = deploys;
          current.releaseGroups = releaseGroups;
          refreshReleaseGroupTags(current);
        });
      } catch (error) {
        if (signal?.aborted) return;
        update((draft) => {
          draft.projectError =
            error instanceof Error
              ? error.message
              : "Unable to refresh release state";
        });
        throw error;
      }
    },
    [state, update],
  );

  return refreshEnvironmentReleases;
}
