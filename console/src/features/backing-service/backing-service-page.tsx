import { ServiceMetadata } from "@/features/service/service-metadata";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { ServiceSettings } from "@/features/service/service-settings";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { ManagedImageUpdate } from "./managed-image-update";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { getRuntimeSettings } from "./api";
import {
  useRuntimeSettings,
  PostgresRedeploy,
} from "./backing-postgres-redeploy";
import { Button, buttonVariants } from "@/components/ui/button";
import {
  backingDestination,
  type BackingDestination,
} from "@/features/service/workspace-navigation";
import { LogStream } from "@/features/logs/log-viewer";
import { ServiceMonitoring } from "@/features/monitoring/service-monitoring";
import { currentServiceObservation } from "@/features/service/service-observation";
import { ServiceStateBadges } from "@/features/service/service-runtime-actions";
import { useVisibleServiceObservations } from "@/features/service/use-service-observation-refresh";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import {
  ArrowLeft,
  ArrowUpCircle,
  Database,
  ChevronDown,
  FileCode2,
  Power,
  PowerOff,
  Trash2,
} from "lucide-react";
import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { ProjectNameDialog } from "@/features/project/project-name-dialog";

import { BackupsTab } from "./backing-backups";
import { ConnectionsTab } from "./backing-connections";
import { BackingBlueprint } from "./backing-blueprint";
import { BackingOverview } from "./backing-overview";
import { BackingPostgresManagedAdoption } from "./backing-postgres-managed-adoption";
import { BackingPostgresRuntimeForm } from "./backing-postgres-runtime-form";

const redeployLabel = "Redeploy";

export default function BackingServiceDetailPage() {
  const params = useRequiredParams("id");
  const store = useStore();
  const g = store.getBackingProject(params.id);
  const env = g?.environments?.[0];
  const svc = env?.services[0];
  const [search, setSearch] = useSearchParams();
  const [updatingImage, setUpdatingImage] = useState(false);
  const [editingName, setEditingName] = useState(false);
  const tab = backingDestination(search);
  const setTab = (value: BackingDestination) =>
    setSearch((current) => {
      const next = new URLSearchParams(current);
      next.set("tab", value);
      return next;
    });
  const [pendingAction, setPendingAction] = useState<
    "start" | "stop" | "destroy" | "deploy" | null
  >(null);
  const [deleteOpen, setDeleteOpen] = useState(false);
  const needsHookShutdown =
    !!svc?.hooks?.before_stop && svc.runtimeIntent !== "absent";
  const observationRefresh = useVisibleServiceObservations({
    environmentIds: env ? [env.id] : [],
    observations: svc ? [svc.observation] : [],
    refreshEnvironment: store.refreshEnvironmentServices,
  });

  const supportsPostgresRuntimeChange =
    svc?.adapter === "postgres" && svc.adapterVersion === "16";
  const runtime = useRuntimeSettings(
    supportsPostgresRuntimeChange &&
      env?.provisioningState === "ready" &&
      !g?.deletionTaskId &&
      !env.deletionTaskId
      ? g?.id
      : undefined,
  );
  const [redeploy, setRedeploy] = useState<typeof runtime.saved>();
  if (!g || !env || !svc) {
    return (
      <ResourceLookupState
        icon={<Database />}
        resource="Backing Service"
        loading={store.backingProjectsLoading}
        error={store.backingProjectError}
        description={`${params.id} does not exist.`}
        action={
          <Link to="/platform/backing-services">
            <Button variant="outline">
              <ArrowLeft className="size-4" /> Back to backing services
            </Button>
          </Link>
        }
      />
    );
  }

  const adapter = store.adapters.find((a) => a.key === svc.adapter);
  const adapterLabel = adapter?.label ?? svc.adapter ?? "Backing Service";
  const workloadLabel = [adapterLabel, svc.adapterVersion]
    .filter(Boolean)
    .join(" ");
  const runtimeRunning = svc.runtimeIntent === "running";

  const canAdoptManaged =
    supportsPostgresRuntimeChange &&
    g.backingConnectionMode === "direct" &&
    runtimeRunning &&
    env.provisioningState === "ready" &&
    !g.deletionTaskId &&
    !env.deletionTaskId;
  const actionLabel =
    pendingAction === "deploy"
      ? redeployLabel
      : pendingAction === "destroy"
        ? "Remove containers"
        : pendingAction === "stop"
          ? "Stop"
          : "Start";
  const actionMatchesIntent =
    (pendingAction === "start" && runtimeRunning) ||
    (pendingAction === "stop" && svc.runtimeIntent === "stopped") ||
    (pendingAction === "destroy" && svc.runtimeIntent === "absent");
  const observation = currentServiceObservation(
    svc.observation,
    observationRefresh.now,
  );
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={g.name}
        eyebrow="Backing Service"
        description={
          <>
            {workloadLabel} · Platform / {env.name}
            {g.description ? ` · ${g.description}` : ""}
          </>
        }
        icon={<Database />}
        meta={
          tab === "overview" ? undefined : (
            <ServiceStateBadges service={svc} now={observationRefresh.now} />
          )
        }
        actions={
          <>
            {tab === "blueprint" ? (
              <Button variant="outline" onClick={() => setTab("overview")}>
                <ArrowLeft /> Back to overview
              </Button>
            ) : tab !== "overview" ? (
              <Button variant="outline" onClick={() => setTab("blueprint")}>
                <FileCode2 /> View Blueprint
              </Button>
            ) : null}
            <Button variant="outline" onClick={() => setEditingName(true)}>
              Edit name
            </Button>
            <div className="inline-flex">
              <Button
                className="rounded-r-none"
                variant={runtimeRunning ? "outline" : "default"}
                disabled={pendingAction !== null}
                onClick={() =>
                  setPendingAction(runtimeRunning ? "stop" : "start")
                }
              >
                {runtimeRunning ? (
                  <>
                    <PowerOff className="size-4" /> Stop
                  </>
                ) : (
                  <>
                    <Power className="size-4" /> Start
                  </>
                )}
              </Button>
              {(runtimeRunning || svc.runtimeIntent === "stopped") && (
                <DropdownMenu>
                  <DropdownMenuTrigger
                    aria-label="More runtime actions"
                    disabled={pendingAction !== null}
                    className={buttonVariants({
                      variant: runtimeRunning ? "outline" : "default",
                      className: "rounded-l-none border-l-0 px-2",
                    })}
                  >
                    <ChevronDown />
                  </DropdownMenuTrigger>
                  <DropdownMenuContent>
                    <DropdownMenuItem
                      onClick={() =>
                        setPendingAction(runtimeRunning ? "start" : "stop")
                      }
                    >
                      {runtimeRunning
                        ? "Start after a Task"
                        : "Stop after a Task"}
                    </DropdownMenuItem>
                  </DropdownMenuContent>
                </DropdownMenu>
              )}
            </div>
            {runtimeRunning && (
              <Button
                disabled={
                  pendingAction !== null ||
                  (supportsPostgresRuntimeChange && !runtime.saved)
                }
                onClick={() =>
                  runtime.saved?.settings
                    ? setRedeploy(runtime.saved)
                    : setPendingAction("deploy")
                }
              >
                <ArrowUpCircle className="size-4" /> {redeployLabel}
              </Button>
            )}
          </>
        }
      />
      {runtime.error && (
        <div
          role="alert"
          className="flex items-center gap-3 text-sm text-destructive"
        >
          {runtime.error}
          <Button variant="outline" onClick={() => void runtime.refresh()}>
            Retry
          </Button>
        </div>
      )}
      {redeploy && (
        <PostgresRedeploy
          project={g}
          environment={env}
          service={svc}
          saved={redeploy}
          onClose={() => {
            setRedeploy(undefined);
            void runtime.refresh();
          }}
          onSettled={async () => {
            await Promise.all([
              store.refreshBackingService(g.id, env.id),
              runtime.refresh(),
            ]);
          }}
        />
      )}
      {editingName && (
        <ProjectNameDialog project={g} onClose={() => setEditingName(false)} />
      )}
      <ServiceMetadata
        service={svc}
        now={observationRefresh.now}
        resourceId={g.id}
        idLabel="Backing Service ID"
      />
      {observationRefresh.refreshError && (
        <p role="alert" className="text-sm text-destructive">
          Runtime refresh failed; evidence will expire locally.{" "}
          {observationRefresh.refreshError}
        </p>
      )}

      <div className="min-w-0 space-y-5">
        {tab === "monitoring" && (
          <ServiceMonitoring
            service={svc}
            now={observationRefresh.now}
            onOpenLogs={() => setTab("logs")}
            scope="backing"
            scopeID={g.id}
            scopeName={g.name}
          />
        )}
        {tab === "overview" && (
          <BackingOverview
            g={g}
            env={env}
            svc={svc}
            adapterLabel={workloadLabel}
            observation={observation}
            now={observationRefresh.now}
            onOpenConnections={() => setTab("connections")}
            onOpenLogs={() => setTab("logs")}
            onOpenBlueprint={() => setTab("blueprint")}
            onOpenSettings={() => setTab("service")}
          />
        )}
        {tab === "logs" && (
          <div className="space-y-5">
            <h2 className="text-lg font-semibold">Logs</h2>
            <LogStream target={{ kind: "service", id: svc.id }} />
          </div>
        )}
        {tab === "service" && (
          <div className="space-y-5">
            <p className="text-sm text-muted-foreground">
              This instance is shared. Changes can affect every connected
              application.
            </p>
            {canAdoptManaged && (
              <ResourcePanel title="Managed PostgreSQL endpoint">
                <BackingPostgresManagedAdoption
                  key={g.id}
                  projectId={g.id}
                  name={g.name}
                  onSettled={() => store.refreshBackingService(g.id, env.id)}
                />
              </ResourcePanel>
            )}
            {supportsPostgresRuntimeChange ? (
              runtime.saved ? (
                <BackingPostgresRuntimeForm
                  key={g.id}
                  project={g}
                  environment={env}
                  service={svc}
                  saved={runtime.saved}
                  onSave={runtime.save}
                />
              ) : (
                !runtime.error && (
                  <ResourcePanel title="Runtime & image">
                    <p className="text-sm text-muted-foreground">
                      {env.provisioningState === "ready"
                        ? "Loading settings…"
                        : "Settings are available after provisioning."}
                    </p>
                  </ResourcePanel>
                )
              )
            ) : (
              <ServiceSettings
                sections={["workload", "runtime", "healthcheck", "hooks"]}
                env={env}
                service={svc}
                workspace="platform"
                imageEditor={
                  updatingImage && svc.adapter && svc.adapter !== "custom" ? (
                    <ManagedImageUpdate
                      env={env}
                      service={svc}
                      open
                      onOpenChange={setUpdatingImage}
                    />
                  ) : undefined
                }
                imageAction={
                  svc.adapter && svc.adapter !== "custom" ? (
                    <Button
                      variant="outline"
                      onClick={() => setUpdatingImage(true)}
                    >
                      <ArrowUpCircle /> Update image
                    </Button>
                  ) : undefined
                }
              />
            )}
            <ResourcePanel title="Remove containers">
              <p className="text-sm text-muted-foreground">
                Keep this Backing Service, its configuration, connections and
                persistent Volumes. Start recreates the containers. Files stored
                only inside the containers are lost.
              </p>
              <Button
                variant="destructive"
                disabled={pendingAction !== null}
                onClick={() => setPendingAction("destroy")}
              >
                <Trash2 /> Remove containers
              </Button>
            </ResourcePanel>
            <ResourcePanel title="Delete Backing Service">
              <p className="text-sm text-muted-foreground">
                Permanently delete this instance, its containers, network,
                configuration and persistent data. This cannot be undone.
              </p>
              {env.provisioningState === "provisioning" && (
                <p className="text-sm text-warning">
                  Wait for provisioning to finish before deleting this instance.
                </p>
              )}
              {(g.consumers?.length ?? 0) > 0 && (
                <p className="text-sm text-warning">
                  Disconnect every consumer in Connections before deleting this
                  instance.
                </p>
              )}
              {needsHookShutdown && (
                <p className="text-sm text-warning">
                  Complete Remove containers first to run this instance's
                  before-stop hook.
                </p>
              )}
              <Button
                variant="destructive"
                disabled={
                  pendingAction !== null ||
                  needsHookShutdown ||
                  env.provisioningState === "provisioning" ||
                  (g.consumers?.length ?? 0) > 0 ||
                  g.deletionTaskId !== null
                }
                onClick={() => setDeleteOpen(true)}
              >
                <Trash2 /> Delete Backing Service
              </Button>
            </ResourcePanel>
          </div>
        )}
        {tab === "connections" && (
          <div className="mt-6 flex flex-col gap-6">
            <ConnectionsTab g={g} env={env} svc={svc} />
          </div>
        )}
        {tab === "backups" && (
          <div className="mt-6 flex flex-col gap-4">
            <BackupsTab g={g} env={env} svc={svc} />
          </div>
        )}
        {tab === "network" && (
          <ServiceSettings
            env={env}
            service={svc}
            workspace="platform"
            sections={["network"]}
          />
        )}
        {tab === "blueprint" && <BackingBlueprint g={g} env={env} svc={svc} />}
      </div>
      {pendingAction && (
        <TaskRunnerDialog
          open
          runAfter
          onOpenChange={(open) => !open && setPendingAction(null)}
          title={`${actionLabel} · ${g.name}`}
          description={
            pendingAction === "deploy"
              ? "Apply saved settings by replacing the containers. Persistent volumes are retained. Connected applications may lose access during replacement."
              : pendingAction === "destroy"
                ? "Remove the containers, including files stored only inside them. Configuration, connections and persistent volumes are retained. Start recreates the containers."
                : pendingAction === "stop"
                  ? "Stop this shared instance. Connected applications lose access until it starts again."
                  : "Start this shared instance using its last acknowledged configuration."
          }
          type={pendingAction}
          target={svc.id}
          workspace="platform"
          destructive={pendingAction === "destroy"}
          requirePrerequisite={actionMatchesIntent}
          startDisabled={(after) => after.length === 0 && actionMatchesIntent}
          review={(after) =>
            after.length === 0 && actionMatchesIntent ? (
              <p className="text-sm text-muted-foreground">
                This instance already has this runtime state. Choose a
                prerequisite to run the action after another Task changes it.
              </p>
            ) : null
          }
          startLabel={actionLabel}
          onDispatch={async (after) => {
            if (pendingAction === "deploy") {
              if (supportsPostgresRuntimeChange) {
                const latest = await getRuntimeSettings(g.id);
                if (
                  latest.settings ||
                  latest.revision !== runtime.saved?.revision
                ) {
                  await runtime.refresh();
                  throw new Error(
                    "Runtime settings changed. Close this dialog and review Redeploy again.",
                  );
                }
              }
              return store.commitDeploy(
                env.id,
                svc.id,
                {
                  image: svc.image,
                  strategy: svc.strategy,
                  onFailure: svc.onFailure,
                },
                after,
              );
            }
            return store.runBackingRuntimeAction(g.id, pendingAction, after);
          }}
          onSettled={async () => {
            await Promise.all([
              store.refreshEnvironmentServices(env.id),
              ...(pendingAction === "deploy"
                ? [store.refreshEnvironmentReleases(env.id)]
                : []),
            ]);
          }}
        />
      )}
      {deleteOpen && (
        <TaskRunnerDialog
          open
          onOpenChange={setDeleteOpen}
          title={`Delete Backing Service · ${g.name}`}
          description={`Permanently delete ${g.slug}, including its containers, network, configuration and all persistent Volume data. Disconnect every consumer first. Type the instance slug to confirm. This cannot be undone.`}
          type="remove"
          target={g.id}
          workspace="platform"
          destructive
          confirmText={g.slug}
          startLabel="Delete instance and data"
          runAfter
          onDispatch={(after) => store.deleteBackingService(g.id, after)}
          onCommit={() => window.location.assign("/platform/backing-services")}
        />
      )}
    </div>
  );
}
