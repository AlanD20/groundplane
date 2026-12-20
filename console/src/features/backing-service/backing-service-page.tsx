import { ServiceMetadata } from "@/features/service/service-metadata";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { DetailRow } from "@/components/common/detail-row";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { ServiceSettings } from "@/features/service/service-settings";
import { CopyButton } from "@/components/common/copy-button";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { ManagedImageUpdate } from "./managed-image-update";
import { Button } from "@/components/ui/button";
import { backingDestinations } from "@/features/service/workspace-navigation";
import { LogStream } from "@/features/logs/log-viewer";
import { ServiceContainers } from "@/features/service/service-containers";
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
  Power,
  PowerOff,
  Trash2,
} from "lucide-react";
import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { ServiceTab } from "./service-tab";
import { ProjectNameDialog } from "@/features/project/project-name-dialog";

import { BackupsTab } from "./backing-backups";
import { ConnectionsTab } from "./backing-connections";
import { DesiredStateTab } from "./backing-desired-state";
import { BackingPostgresManagedAdoption } from "./backing-postgres-managed-adoption";
import { BackingPostgresRuntimeChange } from "./backing-postgres-runtime-change";
import {
  applyBackingPostgresRuntimeChange,
  reviewBackingPostgresRuntimeChange,
} from "./api";

type PlatformTab = (typeof backingDestinations)[number]["key"];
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
  const requested = search.get("tab");
  const tab =
    backingDestinations.find((item) => item.key === requested)?.key ??
    "overview";
  const setTab = (value: PlatformTab) =>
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
  const runtimeRunning = svc.runtimeIntent === "running";
  const runtimeChangeSupported =
    svc.adapter === "postgres" && svc.adapterVersion === "16";
  const runtimeChangeUnavailable =
    g.deletionTaskId || env.deletionTaskId
      ? "This Backing Service is being deleted."
      : env.provisioningState !== "ready"
        ? "Available once Backing Service provisioning succeeds."
        : !runtimeRunning
          ? "Start this Backing Service before reviewing a runtime change."
          : null;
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
  const port =
    adapter?.urlScheme === "redis"
      ? 6379
      : adapter?.urlScheme === "pgsql"
        ? 5432
        : undefined;

  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        title={g.name}
        eyebrow="Backing Service"
        description={
          <>
            {adapter?.label ?? svc.adapter ?? "Backing service"} · Platform /{" "}
            {env.name}
            {g.description ? ` · ${g.description}` : ""}
          </>
        }
        icon={<Database />}
        meta={
          <>
            <ServiceStateBadges service={svc} now={observationRefresh.now} />
          </>
        }
        actions={
          <>
            <Button variant="outline" onClick={() => setEditingName(true)}>
              Edit name
            </Button>
            <Button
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
            {runtimeRunning && (
              <Button
                disabled={pendingAction !== null}
                onClick={() => setPendingAction("deploy")}
              >
                <ArrowUpCircle className="size-4" /> {redeployLabel}
              </Button>
            )}
          </>
        }
      />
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
        {tab === "logs" && (
          <h2 className="text-lg font-semibold">
            {backingDestinations.find((item) => item.key === tab)?.label}
          </h2>
        )}
        {tab === "monitoring" && svc && (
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
          <div className="space-y-5 pt-5">
            <div className="grid items-start gap-5 lg:grid-cols-2">
              <ResourcePanel
                title="Connect to this service"
                actions={
                  <Button
                    variant="outline"
                    size="sm"
                    onClick={() => setTab("connections")}
                  >
                    Connection details
                  </Button>
                }
              >
                <DetailRow
                  label="Internal host"
                  value={
                    <span className="inline-flex items-center gap-2 break-all">
                      {svc.serviceName ?? svc.name}
                      <CopyButton
                        value={svc.serviceName ?? svc.name}
                        label="Copy internal host"
                      />
                    </span>
                  }
                />
                {port && <DetailRow label="Port" value={String(port)} />}
                {g.backingConnectionMode && (
                  <DetailRow
                    label="Connection mode"
                    value={
                      g.backingConnectionMode === "managed"
                        ? "Managed"
                        : "Direct"
                    }
                  />
                )}
              </ResourcePanel>
              <ResourcePanel
                title="Connected applications"
                actions={
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => setTab("connections")}
                  >
                    View all ({g.consumers?.length ?? 0})
                  </Button>
                }
              >
                {(g.consumers ?? []).slice(0, 3).map((consumer) => (
                  <Button
                    key={consumer.attachId}
                    variant="ghost"
                    size="content"
                    className="flex w-full items-center justify-between gap-3 px-0 py-2 text-left"
                    onClick={() => setTab("connections")}
                  >
                    <span className="min-w-0">
                      <span className="block text-sm font-medium">
                        {consumer.service}
                      </span>
                      <span className="block text-xs text-muted-foreground">
                        {consumer.project} / {consumer.environment}
                      </span>
                    </span>
                    <span className="text-xs text-muted-foreground">
                      {consumer.database || "Network access"}
                    </span>
                  </Button>
                ))}
                {!g.consumers?.length && (
                  <p className="text-sm text-muted-foreground">
                    No applications connected. Add a backing connection from an
                    application's Environment.
                  </p>
                )}
              </ResourcePanel>
            </div>
            <ServiceContainers
              serviceId={svc.id}
              serviceName={g.name}
              observation={observation}
              onOpenLogs={() => setTab("logs")}
            />
            <ResourcePanel title="Persistent storage">
              {env.volumes.length ? (
                env.volumes.map((volume) => (
                  <DetailRow
                    key={volume.id}
                    label={volume.slug}
                    value="Retained when runtime stops or is destroyed"
                  />
                ))
              ) : (
                <p className="text-sm text-muted-foreground">
                  No managed Volumes.
                </p>
              )}
            </ResourcePanel>
          </div>
        )}
        {tab === "logs" && (
          <div className="mt-6">
            {tab === "logs" && (
              <LogStream target={{ kind: "service", id: svc.id }} />
            )}
          </div>
        )}
        {tab === "service" && (
          <div className="space-y-5 pt-5">
            <p className="text-sm text-muted-foreground">
              This instance is shared. Changes can affect every connected
              application.
            </p>
            {runtimeChangeSupported &&
              !runtimeChangeUnavailable &&
              g.backingConnectionMode === "direct" && (
                <ResourcePanel title="Managed PostgreSQL endpoint">
                  <BackingPostgresManagedAdoption
                    key={g.id}
                    projectId={g.id}
                    name={g.name}
                    onSettled={() => store.refreshBackingService(g.id, env.id)}
                  />
                </ResourcePanel>
              )}
            {runtimeChangeSupported && (
              <ResourcePanel title="PostgreSQL runtime change">
                {runtimeChangeUnavailable ? (
                  <p className="text-sm text-muted-foreground">
                    {runtimeChangeUnavailable}
                  </p>
                ) : (
                  <BackingPostgresRuntimeChange
                    projectId={g.id}
                    serviceId={svc.id}
                    environmentId={env.id}
                    name={g.name}
                    mode={g.backingConnectionMode}
                    volumeInventory={{
                      mounts: svc.mounts,
                      volumes: env.volumes,
                    }}
                    current={{
                      image: svc.image,
                      cpus: svc.resources.cpus
                        ? Number(svc.resources.cpus)
                        : undefined,
                      memory: svc.resources.mem,
                    }}
                    review={(body, signal) =>
                      reviewBackingPostgresRuntimeChange(g.id, body, signal)
                    }
                    apply={(body, key, signal) =>
                      applyBackingPostgresRuntimeChange(g.id, body, key, signal)
                    }
                    onSettled={() => store.refreshBackingService(g.id, env.id)}
                  />
                )}
              </ResourcePanel>
            )}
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
            <ResourcePanel title="Scheduled runtime actions">
              <p className="text-sm text-muted-foreground">
                Queue a runtime action after another Task completes.
              </p>
              <Button
                variant="outline"
                disabled={pendingAction !== null}
                onClick={() =>
                  setPendingAction(
                    svc.runtimeIntent === "running" ? "start" : "stop",
                  )
                }
              >
                {svc.runtimeIntent === "running"
                  ? "Start after a Task"
                  : "Stop after a Task"}
              </Button>
            </ResourcePanel>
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
        {tab === "report" && (
          <div className="space-y-5">
            <ServiceTab env={env} svc={svc} />
            <DesiredStateTab g={g} env={env} svc={svc} />
          </div>
        )}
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
          onDispatch={(after) => {
            if (pendingAction === "deploy") {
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
