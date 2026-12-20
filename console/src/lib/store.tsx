import { useWorkspaceResourceRefresh } from "@/features/environment/use-workspace-resource-refresh";
import { useVisibleWorkspaceRefresh } from "@/features/environment/use-visible-workspace-refresh";
import {
  useTenantLoading,
  useBackingProjectLoading,
  useTenantProjectLoading,
} from "./use-workspace-loading";
("use client");

import {
  createReleaseActions,
  useReleaseRefresh,
} from "@/features/release/actions";
import { createEnvironmentActions } from "@/features/environment/actions";
import { useEnvironmentMutationIntents } from "@/features/environment/use-mutation-intents";
import { useTaskJournal } from "@/features/task/use-task-journal";
import { useTaskEventStreams } from "@/features/task/use-task-event-streams";
import { createTaskActions } from "@/features/task/actions";
import {
  createAgentActions,
  useAgentRefresh,
  useAgentLoading,
} from "@/features/agent/agent-store";
import { createBackingServiceActions } from "@/features/backing-service/actions";
import { readBackingProject } from "@/features/backing-service/workspace-read";

import { backingConsumerRevision } from "@/features/backing-service/consumer-projection";
import { createTenantActions } from "@/features/tenant/actions";

import { createProjectActions } from "@/features/project/actions";

import { listAllEnvironments } from "@/features/environment/workspace-read";
import { createComponentActions } from "@/features/component/actions";
import { useComponentRefresh } from "@/features/component/use-component-refresh";
import { createAttachActions } from "@/features/attach/actions";
import { createEntryActions } from "@/features/entry/actions";
import { listAllEntries } from "@/features/entry/api";
import { createReleaseGroupActions } from "@/features/release-group/actions";
import { createScriptActions } from "@/features/script/actions";
import { listAllScripts } from "@/features/script/api";
import { createVolumeActions } from "@/features/volume/actions";
import { useNetworkActions } from "@/features/environment/use-network-actions";
import { createServiceActions } from "@/features/service/actions";
import { useRunnerStore } from "@/features/runner/use-runner-store";
import { listAllRoutes } from "@/features/environment/network-api";
import { useConnectorStore } from "@/features/connectors/use-connector-store";
import { controllerRequest } from "./controller-json-request";
import { useBackupStore } from "@/features/backup/use-backup-store";
import {
  createSecretActions,
  useSecretRefresh,
} from "@/features/secrets/secret-store";
import { controllerUpdateRejected } from "./controller-request-errors";
import { applyServiceObservations } from "@/features/service/service-observation";
import { listAllServices } from "@/features/service/api";
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import { watchTransientLogs } from "./transient-logs";
import { useControllerPlatform } from "@/features/platform-controller/use-controller-platform";
import { createBlueprintActions } from "@/features/blueprint/api";
import { adapters as seedAdapters } from "./workspace-seed";
import { useEnvironmentLifecycle } from "@/features/environment/use-environment-lifecycle";
import { environmentDeletionGuard } from "@/features/environment/mutation-guard";
import { seed, type State, type StoreContext } from "./store-model";

const Ctx = createContext<StoreContext | null>(null);

export function StoreProvider({ children }: { children: React.ReactNode }) {
  const controllerPlatform = useControllerPlatform(
    controllerRequest,
    controllerUpdateRejected,
  );
  const providerActive = useRef(true);
  const [state, setState] = useState<State>(seed);
  const { watchTaskEvents, closeTaskStreams } = useTaskEventStreams();

  const update = useCallback((fn: (draft: State) => void) => {
    if (!providerActive.current) return;
    setState((prev) => {
      if (!providerActive.current) return prev;
      const next = structuredClone(prev);
      fn(next);
      return next;
    });
  }, []);
  const refreshEnvironmentServices = useCallback(
    async (environmentId: string, signal?: AbortSignal) => {
      const refreshed = await listAllServices(environmentId, signal);
      if (signal?.aborted) return;
      update((draft) => {
        applyServiceObservations(
          [...draft.tenantProjects, ...draft.backingProjects],
          environmentId,
          refreshed,
        );
      });
    },
    [update],
  );
  const environmentMutations = useEnvironmentMutationIntents();

  const {
    refreshRunners,
    createRunner,
    editRunner,
    retryRunner,
    removeRunner,
  } = useRunnerStore(update);

  const environmentLifecycle = useEnvironmentLifecycle<State>({
    active: providerActive,
    update,
    listEnvironments: listAllEnvironments,
    listServices: listAllServices,
    listRoutes: listAllRoutes,
    listEntries: listAllEntries,
    listScripts: listAllScripts,
  });
  const {
    isResourceRemovalTask,
    requestResourceRemovalTask,
    monitorResourceRemoval,
    reconcileResourceRemoval,
    dispatchResourceRemoval,
    retryResourceRemoval,
    waitForResourceRemoval,
    nextEnvironmentGeneration,
    settleEnvironmentMutation,
    shouldPreserveEnvironmentOnLoad,
    getEnvironmentDeletionFailure,
    refreshEnvironmentDeletion,
    isEnvironmentDeletionPending,
    observeEnvironmentDeletionTasks,
    environmentGenerations,
  } = environmentLifecycle;

  const refreshBackingService = useCallback(
    async (projectId: string, environmentId: string) => {
      const generation = nextEnvironmentGeneration(environmentId);
      try {
        const loaded = await readBackingProject(projectId);
        if (loaded.environments?.[0]?.id !== environmentId) {
          throw new Error(
            "The Backing Service environment changed during refresh.",
          );
        }
        update((draft) => {
          if (environmentGenerations.current.get(environmentId) !== generation)
            return;
          const current = draft.backingProjects.find(
            (project) => project.id === projectId,
          );
          if (current?.environments?.[0]?.id !== environmentId) return;
          Object.assign(current, loaded);
        });
        settleEnvironmentMutation(environmentId, generation, "succeeded");
      } catch (error) {
        settleEnvironmentMutation(environmentId, generation, "failed");
        throw error;
      }
    },
    [
      environmentGenerations,
      nextEnvironmentGeneration,
      settleEnvironmentMutation,
      update,
    ],
  );

  const assertEnvironmentMutable = useCallback(
    (environmentId: string, action: string) => {
      if (
        environmentDeletionGuard(
          [...state.tenantProjects, ...state.backingProjects],
          environmentId,
          isEnvironmentDeletionPending,
        )
      ) {
        throw new Error(
          `Environment ${environmentId} deletion is in progress; ${action} is disabled`,
        );
      }
    },
    [isEnvironmentDeletionPending, state.backingProjects, state.tenantProjects],
  );

  const { actions: networkActions, reconcileZoneRemoval } = useNetworkActions({
    update,
    assertEnvironmentMutable,
    dispatchResourceRemoval,
  });

  const backupStore = useBackupStore({
    active: providerActive,
    request: controllerRequest,
    assertEnvironmentMutable,
  });

  useEffect(
    () => () => {
      closeTaskStreams();
    },
    [],
  );

  const {
    refreshPlatformComponents,
    refreshComponentConfig,
    refreshEnvironmentComponents,
  } = useComponentRefresh(update);

  const refreshEnvironmentReleases = useReleaseRefresh(state, update);

  const refreshAgents = useAgentRefresh(update);

  const reusableSecretProjectIds = useMemo(
    () =>
      state.tenantProjects
        .map((project) => project.id)
        .sort()
        .join(","),
    [state.tenantProjects],
  );

  const refreshReusableSecrets = useSecretRefresh(
    reusableSecretProjectIds,
    update,
  );

  const connectorEnvironmentIds = useMemo(
    () =>
      [...state.tenantProjects, ...state.backingProjects]
        .flatMap((project) => project.environments ?? [])
        .map((environment) => environment.id)
        .sort()
        .join(","),
    [state.backingProjects, state.tenantProjects],
  );

  const backingConsumerStateRevision = backingConsumerRevision(
    state.tenantProjects,
    state.tenants,
  );
  const backingConsumerInput = useMemo(
    () => ({
      projects: state.tenantProjects,
      tenants: state.tenants,
    }),
    [backingConsumerStateRevision],
  );

  useEffect(() => {
    const controller = new AbortController();
    void refreshPlatformComponents(controller.signal).catch(
      (error: unknown) => {
        if (controller.signal.aborted) return;
        update((draft) => {
          draft.platformComponentsLoading = false;
          draft.platformComponentError =
            error instanceof Error
              ? error.message
              : "Unable to load Platform Components";
        });
      },
    );
    return () => controller.abort();
  }, [refreshPlatformComponents, update]);

  useTenantLoading(update);

  useBackingProjectLoading({
    state,
    backingConsumerInput,
    environmentGenerations,
    observeEnvironmentDeletionTasks,
    shouldPreserveEnvironmentOnLoad,
    update,
  });

  useAgentLoading(state, update, refreshAgents);

  useTenantProjectLoading({
    environmentGenerations,
    observeEnvironmentDeletionTasks,
    shouldPreserveEnvironmentOnLoad,
    getEnvironmentDeletionFailure,
    update,
  });

  useEffect(() => {
    if (state.projectsLoading || state.backingProjectsLoading) return;
    const controller = new AbortController();
    void refreshReusableSecrets(controller.signal).catch(() => undefined);
    return () => controller.abort();
  }, [
    refreshReusableSecrets,
    state.backingProjectsLoading,
    state.projectsLoading,
  ]);

  const {
    actions: connectorActions,
    reconcileConnectorRemoval,
    refreshConnectorEnvironment,
  } = useConnectorStore(state, update, connectorEnvironmentIds);

  useVisibleWorkspaceRefresh({
    state,
    update,
    environmentGenerations,
    shouldPreserveEnvironmentOnLoad,
    observeEnvironmentDeletionTasks,
    refreshAgents,
    refreshPlatformComponents,
    refreshReusableSecrets,
    refreshRunners,
    refreshHost: controllerPlatform.refreshHost,
    refreshConnectors: refreshConnectorEnvironment,
  });

  const resourceRefresh = useWorkspaceResourceRefresh({
    environmentGenerations,
    shouldPreserveEnvironmentOnLoad,
    update,
    refreshAgents,
    refreshPlatformComponents,
    refreshRunners,
    refreshReusableSecrets,
    controllerPlatform,
    backupStore,
  });

  const taskJournalActions = useTaskJournal(state, update);
  const taskActions = useMemo(
    () =>
      createTaskActions({
        isResourceRemovalTask,
        requestResourceRemovalTask,
        monitorResourceRemoval,
        reconcileResourceRemoval,
        retryResourceRemoval,
        reconcileZoneRemoval,
        reconcileConnectorRemoval,
      }),
    [
      isResourceRemovalTask,
      monitorResourceRemoval,
      reconcileConnectorRemoval,
      reconcileResourceRemoval,
      reconcileZoneRemoval,
      requestResourceRemovalTask,
      retryResourceRemoval,
    ],
  );

  const value = useMemo<StoreContext>(() => {
    return {
      ...state,
      ...resourceRefresh,
      ...controllerPlatform,
      ...backupStore,
      adapters: seedAdapters,
      platform: state.platform,
      watchLogs: watchTransientLogs,
      setRequireRevealConfirm: (v) => {
        update((d) => {
          d.requireRevealConfirm = v;
        });
        try {
          localStorage.setItem("groundplane-reveal-confirm", v ? "1" : "0");
        } catch {
          /* private mode */
        }
      },
      setShowEmptySecretBadges: (v) => {
        update((d) => {
          d.showEmptySecretBadges = v;
        });
        try {
          localStorage.setItem(
            "groundplane-show-empty-secret-badges",
            v ? "1" : "0",
          );
        } catch {
          /* private mode */
        }
      },
      setDefaultTablePageSize: (v) => {
        update((d) => {
          d.defaultTablePageSize = v;
        });
        try {
          localStorage.setItem(
            "groundplane-default-table-page-size",
            String(v),
          );
        } catch {
          /* private mode */
        }
      },
      refreshPlatformComponents,
      refreshComponentConfig,
      refreshEnvironmentComponents,
      refreshEnvironmentReleases,
      refreshEnvironmentServices,
      refreshBackingService,
      refreshAgents,
      ...createAgentActions(update, refreshAgents),
      getTenant: (slug) => state.tenants.find((t) => t.slug === slug),
      getProject: (tenantSlug, slug) => {
        const tenantId = state.tenants.find(
          (tenant) => tenant.slug === tenantSlug,
        )?.id;
        return state.tenantProjects.find(
          (project) => project.tenantId === tenantId && project.slug === slug,
        );
      },
      getProjectById: (id) => state.tenantProjects.find((p) => p.id === id),
      getBackingProject: (id) => state.backingProjects.find((p) => p.id === id),
      getEnvironment: (tenantSlug, projectSlug, envName) => {
        const tenantId = state.tenants.find(
          (tenant) => tenant.slug === tenantSlug,
        )?.id;
        return state.tenantProjects
          .find(
            (project) =>
              project.tenantId === tenantId && project.slug === projectSlug,
          )
          ?.environments?.find((environment) => environment.name === envName);
      },
      getEnvironmentDeletionFailure,
      refreshEnvironmentDeletion,
      isEnvironmentDeletionPending,
      ...taskJournalActions,
      ...taskActions,
      ...createReleaseActions(state, assertEnvironmentMutable),
      ...createTenantActions(state, update),
      ...createProjectActions(update),
      ...createEnvironmentActions({
        state,
        update,
        lifecycle: environmentLifecycle,
        assertEnvironmentMutable,
        mutations: environmentMutations,
      }),
      watchTaskEvents,
      ...createBlueprintActions(assertEnvironmentMutable),
      ...networkActions,
      ...createServiceActions(
        update,
        assertEnvironmentMutable,
        dispatchResourceRemoval,
      ),
      ...createVolumeActions(update, assertEnvironmentMutable),
      ...createScriptActions(
        update,
        assertEnvironmentMutable,
        nextEnvironmentGeneration,
        environmentGenerations,
        dispatchResourceRemoval,
      ),
      ...createReleaseGroupActions(state, update, assertEnvironmentMutable),
      ...createAttachActions(update, assertEnvironmentMutable),
      ...createEntryActions(assertEnvironmentMutable, dispatchResourceRemoval),
      ...createSecretActions(state, update, refreshReusableSecrets),
      ...connectorActions,
      refreshRunners,
      createRunner,
      editRunner,
      retryRunner,
      removeRunner,
      ...createBackingServiceActions(),
      ...createComponentActions(),
    };
  }, [
    state,
    resourceRefresh,
    controllerPlatform,
    backupStore,
    update,
    taskJournalActions,
    taskActions,
    watchTaskEvents,
    refreshPlatformComponents,
    refreshComponentConfig,
    refreshEnvironmentComponents,
    refreshEnvironmentReleases,
    refreshEnvironmentServices,
    refreshBackingService,
    refreshAgents,
    dispatchResourceRemoval,
    nextEnvironmentGeneration,
    settleEnvironmentMutation,
    shouldPreserveEnvironmentOnLoad,
    getEnvironmentDeletionFailure,
    refreshEnvironmentDeletion,
    isEnvironmentDeletionPending,
    waitForResourceRemoval,
    observeEnvironmentDeletionTasks,
    environmentGenerations,
    assertEnvironmentMutable,
  ]);

  return <Ctx.Provider value={value}>{children}</Ctx.Provider>;
}

export function useStore() {
  const ctx = useContext(Ctx);
  if (!ctx) throw new Error("useStore must be used within StoreProvider");
  return ctx;
}
