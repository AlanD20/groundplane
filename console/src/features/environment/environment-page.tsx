import {
  deploymentReleaseParam,
  deploymentRunParam,
} from "@/features/release/deployment-run-navigation";
import { formatCount } from "@/lib/format-count";
import { EnvironmentMonitoring } from "@/features/monitoring/environment-monitoring";
import { CreationButton } from "@/components/common/creation-button";
import RunnerManager from "@/features/runners/runner-manager";
import { EmptyState } from "@/components/common/empty-state";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { PageHeader } from "@/components/common/page-header";
import { StatusBadge } from "@/components/common/status-badge";
import { Button } from "@/components/ui/button";
import { AttachesCard } from "@/features/attach/environment-attaches";
import { FactsCard } from "@/features/attach/environment-facts";
import { BackupsCard } from "@/features/backup/environment-backups";
import { controllerDatabaseReplacement } from "@/features/backup/database-replacement";
import { EnvironmentConnectorManager } from "@/features/connectors/environment-connector-manager";
import { EnvironmentDNSPanel } from "@/features/environment-dns/environment-dns";
import { BlueprintState } from "@/features/blueprint/environment-blueprint-state";
import { ConnectedFirstDeployment } from "@/features/public-ingress/connected-first-deployment";
import { EnvVarsCard } from "@/features/entry/environment-entries";
import { LogViewer, LogStream } from "@/features/logs/log-viewer";
import { ReleaseGroupsPanel } from "@/features/release-group/release-group-surface";
import { useState } from "react";
import {
  DeployControls,
  DeployDialog,
  RollbackDialog,
} from "@/features/release/environment-deploy-controls";
import { ReleasesCard } from "@/features/release/environment-releases-card";
import { ScriptsCard } from "@/features/script/scripts-card";
import { EnvironmentServiceForm } from "@/features/service/environment-service-form";
import { environmentRuntimeState } from "@/features/service/service-observation";
import { useVisibleServiceObservations } from "@/features/service/use-service-observation-refresh";
import { TasksCard } from "@/features/task/environment-tasks-card";
import { EnvironmentVolumeManager } from "@/features/volume/environment-volume-manager";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import {
  AlertTriangle,
  ArrowLeft,
  Box,
  Boxes,
  Layers,
  Network,
  Plug,
  Plus,
} from "lucide-react";
import { Link, Navigate, useSearchParams } from "react-router-dom";
import { EnvironmentDeletionFence } from "./deletion-fence";
import { SettingsCard } from "./environment-settings";
import { GitHubConnectionSettings } from "@/features/git-delivery/github-connection-settings";
import { githubRegistrationContinuation } from "@/features/git-delivery/github-app-registration-gateway";
import { Topology } from "./network-topology";
import { RouterCard } from "./router-card";
import { RoutesCard } from "./routes-card";
import { environmentNavigation } from "./workspace-navigation";
import { EnvironmentOverview } from "./environment-overview";
import { ServiceWorkspace } from "./service-workspace";

export default function EnvironmentPage() {
  const params = useRequiredParams("tenant", "project", "env");
  const store = useStore();
  const env = store.getEnvironment(params.tenant, params.project, params.env);
  const project = store.getProject(params.tenant, params.project);
  const tenantId = store.getTenant(params.tenant)?.id;
  const [search, setSearch] = useSearchParams();
  const [releaseAction, setReleaseAction] = useState<
    "deploy" | "rollback" | null
  >(null);
  function setCreation(action: "service" | "image", open: boolean) {
    setSearch((current) => {
      const next = new URLSearchParams(current);
      if (open) {
        next.set("view", "overview");
        next.set("panel", "overview");
        next.set("create", action);
        next.delete("service");
        next.delete("serviceTab");
        next.delete(deploymentRunParam);
        next.delete(deploymentReleaseParam);
      } else if (next.get("create") === action) next.delete("create");
      return next;
    });
  }
  const { section, panel } = environmentNavigation(search);
  const showingRun = panel.key === "releases" && search.has(deploymentRunParam);
  const showingMonitoring =
    panel.key === "monitoring" && !search.has("service");
  const backingEnvironments = store.backingProjects.flatMap(
    (backing) => backing.environments?.slice(0, 1) ?? [],
  );
  const observation = useVisibleServiceObservations({
    environmentIds: showingMonitoring
      ? []
      : [
          ...(env && !env.resourceLoadError ? [env.id] : []),
          ...backingEnvironments.map((environment) => environment.id),
        ],
    observations: [
      ...(env?.services.map((service) => service.observation) ?? []),
      ...backingEnvironments.flatMap((environment) =>
        environment.services.map((service) => service.observation),
      ),
    ],
    refreshEnvironment: async (id, signal) => {
      await store.refreshEnvironmentServices(id, signal);
      if (id === env?.id) await store.refreshEnvironmentReleases(id, signal);
    },
  });
  if (panel.key !== "github" && githubRegistrationContinuation(search)) {
    const destination = new URLSearchParams(search);
    destination.set("view", "integrations");
    destination.set("panel", "github");
    return <Navigate replace to={{ search: `?${destination}` }} />;
  }
  if (!env || !project)
    return (
      <ResourceLookupState
        icon={<Layers />}
        resource="Environment"
        loading={store.tenantsLoading || store.projectsLoading}
        error={store.tenantError ?? store.projectError}
        description={`${params.tenant} / ${params.project} / ${params.env}`}
        action={
          <Link to={`/t/${params.tenant}`}>
            <Button variant="outline">
              <ArrowLeft />
              Back to Tenant
            </Button>
          </Link>
        }
      />
    );

  if (env.resourceLoadError)
    return (
      <div role="alert">
        <EmptyState
          icon={<AlertTriangle />}
          title={`Unable to load ${env.name} resources`}
          description={env.resourceLoadError}
          action={
            <Button variant="outline" onClick={() => window.location.reload()}>
              Retry
            </Button>
          }
        />
      </div>
    );

  const runtime = environmentRuntimeState(env.services, observation.now);
  const deleting =
    env.deletionTaskId !== null || store.isEnvironmentDeletionPending(env.id);
  const deletionFailure = store.getEnvironmentDeletionFailure(env.id);
  const deletionNotice = (
    <EnvironmentDeletionFence
      inProgress={deleting}
      failure={deletionFailure}
      onRetry={async () => {
        if (deletionFailure?.kind === "task") {
          setSearch((current) => {
            const next = new URLSearchParams(current);
            next.set("task", deletionFailure.taskId);
            return next;
          });
        } else await store.refreshEnvironmentDeletion(env.id);
      }}
      retryLabel={
        deletionFailure?.kind === "task"
          ? "Inspect deletion Task"
          : "Retry refresh"
      }
    />
  );
  const refreshNotice = env.resourceRefreshError && (
    <p
      role="alert"
      className="rounded-lg border border-warning/30 bg-warning/5 p-3 text-xs text-warning"
    >
      Showing the last loaded Environment resources. Refresh failed:{" "}
      {env.resourceRefreshError}
    </p>
  );
  const panels: Record<string, React.ReactNode> = {
    runners: (
      <RunnerManager
        key={env.id}
        embedded
        scope={{ kind: "Environment", id: env.id, name: env.name }}
      />
    ),
    overview: <EnvironmentOverview env={env} now={observation.now} />,
    monitoring: <EnvironmentMonitoring env={env} />,
    logs: <LogStream target={{ kind: "environment", id: env.id }} />,
    zones: <Topology env={env} now={observation.now} />,
    routes: <RoutesCard env={env} />,
    dns: <EnvironmentDNSPanel key={env.id} env={env} />,
    attaches: <AttachesCard env={env} />,
    router: <RouterCard env={env} />,
    blueprint: <BlueprintState env={env} />,
    entries: <EnvVarsCard env={env} />,
    facts: <FactsCard env={env} />,
    volumes: <EnvironmentVolumeManager env={env} />,
    scripts: <ScriptsCard env={env} />,
    tasks: <TasksCard env={env} />,
    releases: <ReleasesCard env={env} />,
    "release-groups": <ReleaseGroupsPanel env={env} />,
    backups: (
      <BackupsCard
        env={env}
        databaseReplacement={controllerDatabaseReplacement}
      />
    ),
    connectors: <EnvironmentConnectorManager env={env} />,
    github: (
      <GitHubConnectionSettings
        key={env.id}
        scope={{ kind: "environment", id: env.id }}
        scopeName={env.name}
        ancestorScopes={[
          { kind: "project", id: env.projectId },
          ...(tenantId ? ([{ kind: "tenant", id: tenantId }] as const) : []),
        ]}
      />
    ),
    settings: <SettingsCard env={env} />,
  };
  const selected = env.services.find((s) => s.id === search.get("service"));
  if (selected)
    return (
      <div className="flex min-w-0 flex-col gap-5">
        {deletionNotice}
        {refreshNotice}
        <fieldset
          key={deleting ? "deletion-fenced" : "editable"}
          disabled={deleting}
          className="min-w-0"
          aria-label={
            deleting ? "Environment deletion in progress" : selected.name
          }
        >
          <ServiceWorkspace
            key={selected.id}
            env={env}
            service={selected}
            now={observation.now}
            onBack={() =>
              setSearch((current) => {
                const next = new URLSearchParams(current);
                next.delete("service");
                next.delete("serviceTab");
                next.delete(deploymentRunParam);
                next.delete(deploymentReleaseParam);
                return next;
              })
            }
          />
        </fieldset>
      </div>
    );
  return (
    <div className="flex min-w-0 flex-col gap-6">
      {!showingRun && (
        <PageHeader
          title={
            showingMonitoring ? (
              "Monitoring"
            ) : (
              <span className="flex flex-wrap items-center gap-3">
                {env.name}
                {env.services.length > 0 && (
                  <StatusBadge
                    status={runtime}
                    label={runtime === "healthy" ? "Operational" : runtime}
                  />
                )}
              </span>
            )
          }
          eyebrow={
            showingMonitoring
              ? `Environment · ${env.name}`
              : `${params.tenant} / ${project.name} / Environment`
          }
          actions={
            showingMonitoring ? undefined : (
              <>
                {panel.key === "overview" && (
                  <>
                    <CreationButton
                      active={search.get("create") === "image"}
                      variant="outline"
                      disabled={deleting || env.provisioningState !== "ready"}
                      onOpenChange={(open) => setCreation("image", open)}
                    >
                      <Box className="size-3.5" /> Deploy an image
                    </CreationButton>
                    <CreationButton
                      active={search.get("create") === "service"}
                      variant="outline"
                      disabled={deleting}
                      onOpenChange={(open) => setCreation("service", open)}
                    >
                      <Plus className="size-3.5" /> Add Service
                    </CreationButton>
                  </>
                )}
                <LogViewer
                  target={{ kind: "environment", id: env.id }}
                  label="Logs"
                />
                <DeployControls
                  env={env}
                  disabled={deleting || releaseAction !== null}
                  onDeploy={() => setReleaseAction("deploy")}
                  onRollback={() => setReleaseAction("rollback")}
                />
              </>
            )
          }
          meta={
            <>
              <span className="inline-flex items-center gap-1.5">
                <Boxes className="size-3.5" />
                {formatCount(env.services.length, "service")}
              </span>
              <span className="inline-flex items-center gap-1.5">
                <Network className="size-3.5" />
                {formatCount(env.zones.length, "zone")}
              </span>
              <span className="inline-flex items-center gap-1.5">
                <Plug className="size-3.5" />
                {formatCount(env.routes.length, "route")}
              </span>
              {env.provisioningState !== "ready" && (
                <StatusBadge
                  status={env.status}
                  label={`Provisioning ${env.provisioningState}`}
                />
              )}
            </>
          }
        />
      )}
      {deletionNotice}
      {refreshNotice}
      {!showingMonitoring && observation.refreshError && (
        <p
          role="alert"
          className="rounded-lg border border-destructive/30 bg-destructive/5 p-3 text-xs text-destructive"
        >
          Unable to refresh runtime. {observation.refreshError}
        </p>
      )}
      <fieldset
        key={deleting ? "deletion-fenced" : "editable"}
        disabled={deleting}
        className="min-w-0"
        aria-label={
          deleting ? "Environment deletion in progress" : section.label
        }
      >
        {releaseAction === "deploy" && (
          <DeployDialog
            env={env}
            open
            onOpenChange={(open) => {
              if (!open) setReleaseAction(null);
            }}
          />
        )}
        {releaseAction === "rollback" && (
          <RollbackDialog
            env={env}
            open
            onOpenChange={(open) => {
              if (!open) setReleaseAction(null);
            }}
          />
        )}
        {panel.key === "overview" && search.get("create") === "service" && (
          <EnvironmentServiceForm
            key={env.id}
            env={env}
            open
            onOpenChange={(open) => setCreation("service", open)}
          />
        )}
        <section
          key={panel.key}
          aria-label={panel.label}
          className="min-w-0 space-y-5"
        >
          {panel.key === "overview" && search.get("create") === "image" && (
            <ConnectedFirstDeployment
              key={env.id}
              project={project}
              environment={env}
            />
          )}
          {["logs", "zones"].includes(panel.key) && (
            <h2 className="text-lg font-semibold">{panel.label}</h2>
          )}
          {panels[panel.key]}
        </section>
      </fieldset>
    </div>
  );
}
