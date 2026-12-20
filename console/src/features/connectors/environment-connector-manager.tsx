import { EmptyState } from "@/components/common/empty-state";
import { CreationButton } from "@/components/common/creation-button";
import { workspaceSectionClassName } from "@/components/common/workspace-section";
import { useBackupRefresh } from "@/features/backup/use-backup-refresh";

import { useEffect, useRef, useState } from "react";
import { Database, Eye, Pencil, Plug, Plus, Trash2 } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { CopyButton } from "@/components/common/copy-button";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import {
  newConnectorMutationIntent,
  type ConnectorMutationIntent,
} from "@/lib/connector-intent";
import { useStore } from "@/lib/store";
import { isNoResponseTransportUncertainty } from "@/lib/controller-request-errors";
import type { Connector, Environment } from "@/lib/types";
import { ConnectorEditorDrawer } from "./connector-editor-drawer";
import { ConnectorViewDialog } from "./connector-view-dialog";
import { normalizedPrefix } from "./connector-display";
import { getConnectorEditSnapshot, type ConnectorEditSnapshot } from "./api";
export function EnvironmentConnectorManager({ env }: { env: Environment }) {
  const store = useStore();
  useBackupRefresh(env.id, false);
  const project = store.getProjectById(env.projectId);
  const tenantSlug =
    store.tenants.find((tenant) => tenant.id === project?.tenantId)?.slug ??
    project?.tenantId ??
    "";
  const projectSlug = project?.slug ?? env.projectId;
  const connectors = store.connectors.filter(
    (connector) => connector.scopeRef === env.id,
  );
  const secretOptions = store.reusableSecrets.filter(
    (secret) =>
      secret.kind === "env" &&
      (secret.scope === "platform" ||
        (secret.scope === "project" && secret.projectId === env.projectId)),
  );
  const backupPolicyState = store.getBackupPolicyState(env.id);
  const backupPolicy = backupPolicyState.policy;
  const policyAuthoritative =
    backupPolicyState.loaded &&
    !backupPolicyState.loading &&
    !backupPolicyState.loadError;
  const activeConnector = connectors.find(
    (connector) => connector.id === backupPolicy.connectorId,
  );
  const [createOpen, setCreateOpen] = useState(false);
  const [viewing, setViewing] = useState<Connector | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  const [editSnapshot, setEditSnapshot] =
    useState<ConnectorEditSnapshot | null>(null);
  const [editLoading, setEditLoading] = useState(false);
  const [editError, setEditError] = useState<string | null>(null);
  const editLoadGeneration = useRef(0);
  const editLoadAbort = useRef<AbortController | null>(null);
  const [removing, setRemoving] = useState<Connector | null>(null);
  const [removeIntent, setRemoveIntent] = useState<{
    environmentId: string;
    connectorId: string;
    intent: ConnectorMutationIntent | null;
    after?: string[];
  } | null>(null);

  useEffect(() => {
    setRemoving(null);
    setRemoveIntent(null);
    closeEdit();
  }, [env.id]);

  useEffect(
    () => () => {
      editLoadGeneration.current += 1;
      editLoadAbort.current?.abort();
    },
    [],
  );

  function closeEdit() {
    editLoadGeneration.current += 1;
    editLoadAbort.current?.abort();
    editLoadAbort.current = null;
    setEditingId(null);
    setEditSnapshot(null);
    setEditLoading(false);
    setEditError(null);
  }

  function loadEdit(connectorId: string) {
    editLoadGeneration.current += 1;
    const generation = editLoadGeneration.current;
    editLoadAbort.current?.abort();
    const controller = new AbortController();
    editLoadAbort.current = controller;
    setEditingId(connectorId);
    setEditSnapshot(null);
    setEditLoading(true);
    setEditError(null);
    void getConnectorEditSnapshot(connectorId, controller.signal).then(
      (snapshot) => {
        if (
          controller.signal.aborted ||
          editLoadGeneration.current !== generation
        )
          return;
        if (snapshot.connector.scopeRef !== env.id) {
          setEditLoading(false);
          setEditError("Connector belongs to another environment");
          return;
        }
        setEditSnapshot(snapshot);
        setEditLoading(false);
      },
      (error: unknown) => {
        if (
          controller.signal.aborted ||
          editLoadGeneration.current !== generation
        )
          return;
        setEditLoading(false);
        setEditError(
          error instanceof Error
            ? error.message
            : "Unable to load current Connector metadata",
        );
      },
    );
  }

  const beginRemove = (connector: Connector) => {
    setRemoving(connector);
    setRemoveIntent({
      environmentId: env.id,
      connectorId: connector.id,
      intent: null,
    });
  };

  const cancelRemove = () => {
    setRemoving(null);
    setRemoveIntent(null);
  };

  const clearRemoveDispatchIntent = () => {
    setRemoveIntent((current) =>
      current ? { ...current, intent: null } : null,
    );
  };

  return (
    <>
      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-3">
          <CardTitle className="flex items-center gap-2">
            <Plug className="size-4 text-primary" /> Backup destinations
          </CardTitle>
          <CreationButton
            active={createOpen}
            size="sm"
            onOpenChange={setCreateOpen}
          >
            <Plus className="size-3.5" /> Add destination
          </CreationButton>
        </CardHeader>
        <CardContent className="flex flex-col gap-2">
          <ConnectorEditorDrawer
            mode="create"
            open={createOpen}
            onOpenChange={setCreateOpen}
            env={env}
            existingNames={connectors.map((connector) => connector.name)}
            secretOptions={secretOptions}
            onSave={async (connector, intent) => {
              await store.addConnector(connector, intent);
            }}
          />

          {backupPolicyState.loadError && (
            <p role="alert" className="text-sm text-destructive">
              Could not check which destination the backup policy uses.{" "}
              <Button
                size="sm"
                variant="outline"
                onClick={() =>
                  void store.loadBackupPolicy(env.id).catch(() => undefined)
                }
              >
                Retry
              </Button>
            </p>
          )}
          {store.connectorsLoading ? (
            <EmptyState embedded loading title="Loading backup destinations" />
          ) : store.connectorError ? (
            <EmptyState
              embedded
              error
              title="Unable to load backup destinations"
              description={store.connectorError}
            />
          ) : connectors.length === 0 ? (
            <EmptyState
              embedded
              icon={<Plug />}
              title="No backup destinations yet"
              description="Add a destination before enabling backups."
            />
          ) : (
            connectors.map((connector) => {
              const active =
                policyAuthoritative &&
                backupPolicy.enabled &&
                connector.id === activeConnector?.id;
              return (
                <div
                  key={connector.id}
                  className={workspaceSectionClassName(
                    editingId === connector.id,
                    "flex flex-wrap items-center justify-between gap-3",
                  )}
                >
                  <div className="flex min-w-0 flex-[1_1_18rem] items-start gap-3">
                    <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-primary/10 text-primary">
                      <Database className="size-4" />
                    </span>
                    <div className="flex min-w-0 flex-col gap-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="min-w-0 text-sm font-semibold [overflow-wrap:anywhere]">
                          {connector.name}
                        </span>
                        {active && (
                          <Badge variant="secondary">Policy target</Badge>
                        )}
                        <Badge variant="outline">{connector.kind}</Badge>
                      </div>
                      <CopyButton
                        value={`s3://${connector.bucket}/${normalizedPrefix(connector.prefix)}`}
                        label="Copy destination"
                        className="h-auto max-w-full justify-start whitespace-normal px-0 py-0.5 font-mono text-xs"
                      >
                        s3://{connector.bucket}/
                        {normalizedPrefix(connector.prefix)}
                      </CopyButton>
                      <CopyButton
                        value={connector.endpoint}
                        label="Copy endpoint"
                        className="h-auto max-w-full justify-start whitespace-normal px-0 py-0.5 text-xs"
                      >
                        {connector.endpoint}
                      </CopyButton>
                    </div>
                  </div>
                  <div className="ml-auto flex shrink-0 items-center gap-1">
                    <Button
                      variant="ghost"
                      size="icon-sm"
                      className="aria-expanded:bg-accent aria-expanded:text-accent-foreground"
                      aria-expanded={viewing?.id === connector.id}
                      onClick={() =>
                        setViewing(
                          viewing?.id === connector.id ? null : connector,
                        )
                      }
                      aria-label={`View destination ${connector.name}`}
                      title="View saved destination"
                    >
                      <Eye className="size-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon-sm"
                      className="aria-expanded:bg-accent aria-expanded:text-accent-foreground"
                      aria-expanded={editingId === connector.id}
                      disabled={
                        editingId !== null && editingId !== connector.id
                      }
                      onClick={() => {
                        if (editingId === connector.id) closeEdit();
                        else loadEdit(connector.id);
                      }}
                      aria-label={`Edit destination ${connector.name}`}
                      title="Edit destination"
                    >
                      <Pencil className="size-4" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon-sm"
                      className="text-muted-foreground hover:text-destructive"
                      onClick={() => beginRemove(connector)}
                      aria-label={`Remove destination ${connector.name}`}
                      title="Remove destination"
                    >
                      <Trash2 className="size-4" />
                    </Button>
                  </div>
                  <div className="w-full min-w-0 basis-full empty:hidden">
                    <ConnectorViewDialog
                      connector={
                        viewing?.id === connector.id ? connector : null
                      }
                      onOpenChange={(open) => {
                        if (!open) setViewing(null);
                      }}
                      tenantSlug={tenantSlug}
                      projectSlug={projectSlug}
                      environmentName={env.name}
                      entries={env.entries}
                    />

                    {editingId === connector.id && (
                      <ConnectorEditorDrawer
                        mode="edit"
                        open={editingId !== null}
                        onOpenChange={(open) => {
                          if (!open) closeEdit();
                        }}
                        env={env}
                        existingNames={connectors.map(
                          (connector) => connector.name,
                        )}
                        secretOptions={secretOptions}
                        snapshot={editSnapshot}
                        loading={editLoading}
                        loadError={editError}
                        onReload={() => {
                          if (editingId) loadEdit(editingId);
                        }}
                        onSave={async (input, etag, intent) => {
                          if (!editSnapshot)
                            throw new Error(
                              "Current Connector metadata is unavailable",
                            );
                          await store.editConnector(
                            editSnapshot.connector.id,
                            input,
                            etag,
                            intent,
                          );
                        }}
                      />
                    )}
                  </div>
                </div>
              );
            })
          )}
          {policyAuthoritative &&
            !store.connectorsLoading &&
            !store.connectorError &&
            backupPolicy.connectorId &&
            !activeConnector && (
              <p className="rounded-lg border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                Backup policy references missing connector{" "}
                <span className="font-mono">{backupPolicy.connectorId}</span>.
                Select an environment-owned connector before enabling or running
                backups.
              </p>
            )}
        </CardContent>
      </Card>

      <TaskRunnerDialog
        runAfter
        open={removing !== null}
        onOpenChange={(open) => {
          if (!open) cancelRemove();
        }}
        title={`Remove destination · ${removing?.name ?? ""}`}
        description={
          "The Connector remains visible while the Controller finalizer runs. " +
          "Failure, timeout, or abort clears the fence and retains it."
        }
        type="remove"
        target={removing?.id ?? env.id}
        workspace={tenantSlug}
        destructive
        confirmText={removing?.name ?? ""}
        startLabel="Remove destination"
        onDispatch={(after) => {
          if (!removing)
            return Promise.reject(new Error("No Connector selected"));
          if (removing.scopeRef !== env.id) {
            cancelRemove();
            return Promise.reject(
              new Error("Connector belongs to another environment"),
            );
          }
          if (
            !removeIntent ||
            removeIntent.environmentId !== env.id ||
            removeIntent.connectorId !== removing.id
          ) {
            cancelRemove();
            return Promise.reject(new Error("No Connector removal intent"));
          }
          if (after.length === 0 && !policyAuthoritative) {
            clearRemoveDispatchIntent();
            return Promise.reject(
              new Error("Backup Policy state is not authoritative"),
            );
          }
          if (
            after.length === 0 &&
            backupPolicy.enabled &&
            backupPolicy.connectorId === removing.id
          ) {
            clearRemoveDispatchIntent();
            return Promise.reject(
              new Error(
                "Disable the Backup Policy before removing this Connector",
              ),
            );
          }
          if (
            removeIntent.intent &&
            JSON.stringify(removeIntent.after ?? []) !== JSON.stringify(after)
          ) {
            return Promise.reject(
              new Error(
                "Retry the same removal prerequisites while the previous request outcome is unknown.",
              ),
            );
          }
          const intent = removeIntent.intent ?? newConnectorMutationIntent();
          if (!removeIntent.intent) {
            setRemoveIntent((current) => {
              if (
                !current ||
                current.environmentId !== env.id ||
                current.connectorId !== removing.id ||
                current.intent !== null
              )
                return current;
              return { ...current, intent, after: [...after] };
            });
          }
          return store
            .removeConnector(removing.id, intent, after)
            .then((taskID) => {
              setRemoveIntent((current) => {
                if (
                  !current ||
                  current.intent !== intent ||
                  current.environmentId !== env.id ||
                  current.connectorId !== removing.id
                )
                  return current;
                return null;
              });
              return taskID;
            })
            .catch((error) => {
              setRemoveIntent((current) => {
                if (
                  !current ||
                  current.intent !== intent ||
                  current.environmentId !== env.id ||
                  current.connectorId !== removing.id
                )
                  return current;
                return isNoResponseTransportUncertainty(error)
                  ? current
                  : { ...current, intent: null };
              });
              throw error;
            });
        }}
      />
    </>
  );
}
