import { EmptyState } from "@/components/common/empty-state";
import { workspaceSectionClassName } from "@/components/common/workspace-section";

import { useState } from "react";
import { CalendarClock, History, Play, RefreshCw } from "lucide-react";
import { useStore } from "@/lib/store";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { AdvancedDetails } from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { Link, useSearchParams } from "react-router-dom";
import { cn } from "@/lib/utils";
import type { Attach, Environment } from "@/lib/types";
import {
  backupPolicyConfigured,
  deriveStrategy,
  backupSourceLabel,
  backupSourceStrategy,
  adapterLabel,
  adapterSteps,
} from "@/features/backup/environment-backup-projection";
import { BackupPolicyDialog } from "@/features/backup/backup-policy-dialog";
import { RestoreDialog } from "@/features/backup/restore-dialog";
import { RecoveryPointDeleteDialog } from "@/features/backup/recovery-point-delete-dialog";
import type { RecoveryPoint } from "@/features/backup/types";
import { TaskLink } from "@/components/common/task-link";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { useBackupRefresh } from "./use-backup-refresh";
import { backupScheduleDescription } from "./backup-schedule";
import { EnvironmentRecoveryPoints } from "./environment-recovery-points";
import type { DatabaseReplacementEndpoints } from "./database-replacement";
import { DatabaseReplacementDialog } from "./database-replacement-dialog";

// ---- Backups ----

export function BackupsCard({
  env,
  databaseReplacement,
}: {
  env: Environment;
  databaseReplacement?: DatabaseReplacementEndpoints;
}) {
  const store = useStore();
  const policyState = store.getBackupPolicyState(env.id);
  const backup = policyState.policy;
  const points = policyState.recoveryPoints;
  const [params] = useSearchParams();
  const loadedLink =
    points.loaded &&
    !points.loadError &&
    !points.loading &&
    params.has("recoveryPoint");
  const [policyOpen, setPolicyOpen] = useState(false);
  const [restorePoint, setRestorePoint] = useState<RecoveryPoint | null>(null);
  const [replacement, setReplacement] = useState<{
    point: RecoveryPoint;
    target: Attach;
  } | null>(null);
  const [deletePoint, setDeletePoint] = useState<RecoveryPoint | null>(null);
  const [runTaskId, setRunTaskId] = useState<string | null>(null);
  const [runOpen, setRunOpen] = useState(false);
  useBackupRefresh(env.id, true);
  const activeConnector = store.connectors.find(
    (connector) =>
      connector.scopeRef === env.id && connector.id === backup.connectorId,
  );
  const configured = backupPolicyConfigured(backup);
  return (
    <>
      <Card>
        <CardHeader
          aria-busy={policyState.loading || policyState.saving}
          className="flex-row flex-wrap items-center justify-between gap-3"
        >
          <CardTitle className="flex items-start gap-2 leading-snug">
            <CalendarClock className="mt-0.5 size-4 shrink-0 text-primary" />
            Backup schedule
          </CardTitle>
          <div className="flex flex-wrap items-center gap-2">
            <Button
              variant="ghost"
              size="sm"
              disabled={policyState.loading || policyState.saving}
              onClick={() =>
                void store.loadBackupPolicy(env.id).catch(() => undefined)
              }
            >
              <RefreshCw
                className={cn(
                  "size-3.5",
                  policyState.loading && "animate-spin",
                )}
              />{" "}
              Refresh
            </Button>
            <Button
              variant="outline"
              size="sm"
              disabled={
                !policyState.loaded ||
                policyState.loading ||
                policyState.saving ||
                Boolean(policyState.loadError)
              }
              aria-expanded={policyOpen}
              onClick={() => setPolicyOpen((open) => !open)}
            >
              {policyOpen ? "Close policy" : "Edit policy"}
            </Button>
            <Button
              size="sm"
              disabled={
                policyState.loading ||
                policyState.saving ||
                Boolean(policyState.loadError)
              }
              onClick={() => setRunOpen(true)}
            >
              <Play className="size-3.5" /> Backup now
            </Button>
          </div>
          {runTaskId && (
            <p className="basis-full break-all text-xs text-muted-foreground">
              Task published{" · "}
              <TaskLink taskId={runTaskId}>{runTaskId}</TaskLink>
            </p>
          )}
        </CardHeader>
        <div className="p-4 pb-0 empty:hidden">
          <BackupPolicyDialog
            env={env}
            open={policyOpen}
            onOpenChange={setPolicyOpen}
          />
        </div>
        {policyState.loadError && (
          <p className="mx-4 mt-4 rounded-lg border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive">
            {policyState.loadError}.{" "}
            {policyState.loaded
              ? "The last loaded policy remains visible."
              : "Backup policy is unavailable. Retry with Refresh."}
          </p>
        )}
        {policyState.loaded && !backup.enabled && (
          <p className="mx-4 mt-4 rounded-lg border border-warning/30 bg-warning/10 px-3 py-2 text-xs text-warning">
            Backups are <span className="font-medium">off</span> for this
            environment — nothing is scheduled or backed up.
            {configured
              ? " The retained policy can be enabled again."
              : " This policy is not configured yet."}
          </p>
        )}
        <CardContent className="space-y-4 text-xs text-muted-foreground">
          {policyState.loaded && (
            <dl className="grid gap-x-6 gap-y-3 sm:grid-cols-2 xl:grid-cols-4">
              <div>
                <dt>Schedule</dt>
                <dd className="mt-1 text-sm font-medium text-foreground">
                  {backup.frequency
                    ? backupScheduleDescription(backup.frequency) + " UTC"
                    : "No schedule"}
                </dd>
                <dd>Next run · {backup.nextRunAt ?? "Not scheduled"}</dd>
              </div>
              <div>
                <dt>Retention</dt>
                <dd className="mt-1 text-sm font-medium text-foreground">
                  {backup.keep !== undefined
                    ? "Keep " + backup.keep + " per source"
                    : "Unset"}
                </dd>
              </div>
              <div className="[overflow-wrap:anywhere]">
                <dt>Destination</dt>
                <dd className="mt-1 text-sm font-medium text-foreground">
                  {store.connectorsLoading
                    ? "Loading…"
                    : store.connectorError
                      ? "Unavailable"
                      : (activeConnector?.name ??
                        (backup.connectorId
                          ? "Missing destination"
                          : "Not selected"))}
                </dd>
                <dd>
                  <Link
                    className="text-primary hover:underline"
                    to="?view=operations&panel=connectors"
                  >
                    Manage destinations
                  </Link>
                </dd>
              </div>
              <div>
                <dt>Encryption</dt>
                <dd className="mt-1 text-sm font-medium text-foreground">
                  {backup.encryption ?? "Unset"}
                </dd>
              </div>
            </dl>
          )}
          <div className="flex flex-wrap gap-1.5">
            {backup.sources.map((src) => (
              <span
                key={src.id}
                className="inline-flex items-center gap-1.5 rounded-full bg-primary/10 px-2.5 py-1 font-mono text-xs text-primary"
              >
                <RefreshCw className="size-3" />
                {backupSourceLabel(store, env, src)}
              </span>
            ))}
            {backup.sources.length === 0 && (
              <span className="text-xs text-muted-foreground">
                {policyState.loaded
                  ? "No sources selected"
                  : "Sources unavailable"}
              </span>
            )}
          </div>
          {policyState.loaded &&
            (configured || backup.keyEra !== undefined) && (
              <AdvancedDetails title="Encryption & backup steps">
                <div className="grid gap-3 sm:grid-cols-3">
                  <PolicyCell
                    label="Strategy"
                    value={deriveStrategy(store, env)}
                  />
                  <PolicyCell
                    label="Encryption"
                    value={`${backup.encryption ?? "not configured"}${backup.ageRecipient ? ` · age1…${backup.ageRecipient.slice(-8)}` : backup.encryption === "age" ? " · key generated on first enable" : ""}`}
                  />
                  <PolicyCell
                    label="Key era"
                    value={backup.keyEra ? `era ${backup.keyEra}` : "—"}
                  />
                </div>
                {backup.sources.map((src) => {
                  const strategy = backupSourceStrategy(store, env, src);
                  const sourceLabel = backupSourceLabel(store, env, src);
                  return (
                    <Card key={src.id}>
                      <CardHeader>
                        <CardTitle className="flex items-center gap-2">
                          <RefreshCw className="size-4 text-muted-foreground" />{" "}
                          Source · {adapterLabel(strategy)}
                          <Badge variant="default">{sourceLabel}</Badge>
                        </CardTitle>
                      </CardHeader>
                      <CardContent className="flex flex-col gap-2">
                        <p className="text-xs text-muted-foreground">
                          {src.kind === "volume"
                            ? `volume ${sourceLabel}`
                            : src.kind === "config"
                              ? `environment config — env vars, files & secrets (values included, age-encrypted). Does NOT include backing environments or platform state.`
                              : `database ${sourceLabel}`}
                          {" · "}backed up and restored by the same{" "}
                          <span className="font-mono">{strategy}</span> adapter.
                        </p>
                        <div className="flex flex-col gap-1 border-b border-border pb-2">
                          {adapterSteps(strategy).map((s, i) => (
                            <div
                              key={i}
                              className="flex items-baseline gap-2.5 text-xs"
                            >
                              <span className="size-1.5 shrink-0 translate-y-[-2px] rounded-full bg-success" />
                              <span className="w-32 shrink-0 font-mono text-primary">
                                {s.op}
                              </span>
                              <span className="break-all font-mono text-muted-foreground">
                                {s.detail}
                              </span>
                            </div>
                          ))}
                        </div>
                      </CardContent>
                    </Card>
                  );
                })}
              </AdvancedDetails>
            )}
        </CardContent>
      </Card>

      <TaskRunnerDialog
        open={runOpen}
        onOpenChange={setRunOpen}
        title={`Run backup · ${env.name}`}
        description="Back up the sources selected in this Environment's policy."
        type="backup"
        target={env.id}
        workspace={env.name}
        runAfter
        startLabel="Run backup"
        startDisabled={(after) =>
          policyState.loading ||
          policyState.saving ||
          (after.length === 0 && (!configured || !backup.enabled))
        }
        onDispatch={(after) => store.runBackup(env.id, after)}
        onSettled={() => store.loadRecoveryPoints(env.id)}
      />

      <Card>
        <CardHeader
          aria-busy={points.loading || points.loadingMore}
          className="flex-row flex-wrap items-center justify-between gap-3"
        >
          <CardTitle className="flex items-center gap-2">
            <History className="size-4 text-primary" /> Recovery points
          </CardTitle>
          <div className="flex items-center gap-2">
            <Button
              variant="ghost"
              size="sm"
              disabled={points.loading || points.loadingMore}
              onClick={() =>
                void store.loadRecoveryPoints(env.id).catch(() => undefined)
              }
            >
              <RefreshCw
                className={cn("size-3.5", points.loading && "animate-spin")}
              />{" "}
              Refresh
            </Button>
          </div>
        </CardHeader>
        {points.loadError && (
          <EmptyState
            embedded
            error
            title="Unable to load Recovery Points"
            description={points.loadError}
            action={
              <Button
                variant="outline"
                size="sm"
                disabled={points.loading || points.loadingMore}
                onClick={() =>
                  void store
                    .loadRecoveryPoints(
                      env.id,
                      points.failedCursor ?? undefined,
                    )
                    .catch(() => undefined)
                }
              >
                Retry
              </Button>
            }
          />
        )}
        <CardContent aria-busy={points.loading || points.loadingMore}>
          {points.loading && !points.loaded && (
            <EmptyState embedded loading title="Loading Recovery Points" />
          )}
          {!points.loading &&
            !points.loadError &&
            !loadedLink &&
            points.loaded &&
            points.items.length === 0 && (
              <EmptyState
                embedded
                className="flex-row justify-start px-0 py-2 text-left"
                title="No recovery points yet"
                description={
                  configured
                    ? "Run a backup to create a verified recovery point."
                    : "Set up a backup policy to create recovery points."
                }
              />
            )}
          {(points.items.length > 0 || loadedLink) && (
            <EnvironmentRecoveryPoints
              key={env.id}
              endpoints={databaseReplacement}
              env={env}
              points={points}
              onRestore={setRestorePoint}
              onReplaceInstance={
                databaseReplacement
                  ? (point, target) => setReplacement({ point, target })
                  : undefined
              }
              onDelete={setDeletePoint}
            />
          )}
          {points.nextCursor && (
            <p className="mt-2 text-xs text-muted-foreground">
              Showing loaded backups. Load more to include older backups and any
              remaining sources in the last group.
            </p>
          )}
          {points.nextCursor && (
            <div className="mt-3 flex justify-center">
              <Button
                variant="outline"
                size="sm"
                disabled={points.loadingMore}
                onClick={() =>
                  void store
                    .loadRecoveryPoints(env.id, points.nextCursor ?? undefined)
                    .catch(() => undefined)
                }
              >
                {points.loadingMore ? "Loading..." : "Load more"}
              </Button>
            </div>
          )}
        </CardContent>
      </Card>

      {restorePoint && (
        <RestoreDialog
          key={`${env.id}/${restorePoint.id}`}
          env={env}
          point={restorePoint}
          onClose={() => setRestorePoint(null)}
          onTask={setRunTaskId}
        />
      )}
      {replacement && databaseReplacement && (
        <DatabaseReplacementDialog
          key={`${env.id}/${replacement.point.id}`}
          env={env}
          point={replacement.point}
          target={replacement.target}
          endpoints={databaseReplacement}
          onClose={() => setReplacement(null)}
          onTask={setRunTaskId}
        />
      )}
      {deletePoint && (
        <RecoveryPointDeleteDialog
          key={`${env.id}/${deletePoint.id}`}
          env={env}
          point={deletePoint}
          onClose={() => setDeletePoint(null)}
        />
      )}
    </>
  );
}

export function PolicyCell({ label, value }: { label: string; value: string }) {
  return (
    <div className={workspaceSectionClassName(false, "flex flex-col gap-2")}>
      <span className="text-xs text-muted-foreground">{label}</span>
      <span className="break-all font-mono text-sm">{value}</span>
    </div>
  );
}
