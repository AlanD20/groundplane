import { useEffect, useState } from "react";
import { ArrowRight, CircleAlert, Database, Trash2 } from "lucide-react";
import { useSearchParams } from "react-router-dom";
import { TaskLink } from "@/components/common/task-link";
import { AdvancedDetails } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { Segment, SegmentedControl } from "@/components/ui/segmented-control";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import type { Attach, Environment } from "@/lib/types";
import {
  databaseReplacementTarget,
  reviewReplacement,
  type DatabaseReplacementEndpoints,
  type DatabaseReplacementReview,
} from "./database-replacement";
import type { RecoveryPoint, RecoveryPointState } from "./types";
import {
  adapterLabel,
  backupSourceLabel,
} from "./environment-backup-projection";
import { ReplacementImpact } from "./replacement-impact";
import {
  groupRecoveryPoints,
  type RecoveryPointGroup,
} from "./recovery-point-groups";
import { RecoveryGroupDeleteDialog } from "./recovery-group-delete-dialog";
import {
  RecoveryWorkspace,
  RestoreComparison,
  type ComparisonRow,
  archiveSize,
} from "./recovery-workspace";

type Actions = {
  env: Environment;
  endpoints?: DatabaseReplacementEndpoints;
  onRestore: (point: RecoveryPoint) => void;
  onReplaceInstance?: (point: RecoveryPoint, target: Attach) => void;
  onDelete: (point: RecoveryPoint) => void;
};

export function EnvironmentRecoveryPoints({
  points,
  ...actions
}: Actions & { points: RecoveryPointState }) {
  const { env } = actions;
  const store = useStore();
  const [params] = useSearchParams();
  const initialSource = params.get("backupSource") ?? "";
  const source = store
    .getBackupPolicyState(env.id)
    .policy.sources.find((candidate) => candidate.id === initialSource);
  const [deleting, setDeleting] = useState<RecoveryPointGroup | null>(null);
  const groups = groupRecoveryPoints(points.items, points.nextCursor);
  const names = new Map(
    points.items.map((p) => [
      p.id,
      backupSourceLabel(store, env, {
        id: p.sourceId,
        kind: p.sourceKind,
        targetId: p.targetId,
      }),
    ]),
  );
  const byPoint = new Map(
    groups.flatMap((g) => g.points.map((p) => [p.id, g] as const)),
  );
  const items = points.items.map((p) => {
    const destination =
      store.connectors.find(
        (c) => c.scopeRef === env.id && c.id === p.connectorId,
      )?.name ??
      (p.connectorBucket || "Unknown destination");
    return {
      id: p.id,
      createdAt: p.createdAt,
      sizeBytes: p.sizeBytes,
      sourceId: p.sourceId,
      source: names.get(p.id) ?? p.targetId,
      kind: p.database
        ? adapterLabel(p.database.family)
        : p.sourceKind === "attach"
          ? "Database"
          : p.sourceKind === "volume"
            ? "Volume"
            : "Environment configuration",
      status: p.status,
      destinationId:
        p.connectorId || `archive:${p.connectorEndpoint}/${p.connectorBucket}`,
      destination,
      search: [
        p.sourceKind,
        p.database?.family,
        p.connectorBucket,
        p.capture?.taskId,
        env.attaches.find((a) => a.id === p.targetId)?.database,
      ].join(" "),
    };
  });
  return (
    <>
      <RecoveryWorkspace
        key={initialSource}
        items={items}
        initialSource={initialSource}
        sourceName={source && backupSourceLabel(store, env, source)}
      >
        {(id) => {
          const point = points.items.find((p) => p.id === id)!;
          const group = byPoint.get(id)!;
          return (
            <>
              <PointDetail {...actions} point={point} label={names.get(id)!} />
              <AdvancedDetails title="Archive and backup run">
                <div className="space-y-2 break-all text-xs">
                  <p>
                    {point.encrypted
                      ? "Encrypted · era " + point.keyEra
                      : "Not encrypted"}{" "}
                    · s3://{point.connectorBucket}/{point.connectorPrefix}
                  </p>
                  <p>
                    Recovery point · <code>{point.id}</code>
                  </p>
                  {group.capture ? (
                    <>
                      <TaskLink taskId={group.capture.taskId}>
                        View backup task
                      </TaskLink>
                      <p>
                        {group.points.length} of {group.capture.sourceCount}{" "}
                        sources available · {archiveSize(group.sizeBytes)}{" "}
                        loaded. Retention applies separately to each source.
                      </p>
                      <ul>
                        {group.points.map((p) => (
                          <li key={p.id}>
                            {names.get(p.id)} · {archiveSize(p.sizeBytes)}
                          </li>
                        ))}
                      </ul>
                      {!group.fullyLoaded && (
                        <p>
                          Load the remaining sources before deleting this
                          backup.
                        </p>
                      )}
                    </>
                  ) : (
                    <p>No backup run was recorded for this point.</p>
                  )}
                  <div className="flex flex-wrap gap-2">
                    <Button
                      variant="outline"
                      size="sm"
                      onClick={() => actions.onDelete(point)}
                    >
                      <Trash2 />
                      Delete recovery point
                    </Button>
                    {group.capture && (
                      <Button
                        variant="ghost"
                        size="sm"
                        disabled={
                          !group.fullyLoaded ||
                          points.loading ||
                          points.loadingMore ||
                          !!points.loadError
                        }
                        onClick={() => setDeleting(group)}
                      >
                        Delete entire backup
                      </Button>
                    )}
                  </div>
                </div>
              </AdvancedDetails>
            </>
          );
        }}
      </RecoveryWorkspace>
      {deleting && (
        <RecoveryGroupDeleteDialog
          key={deleting.id}
          env={env}
          group={deleting}
          onClose={() => setDeleting(null)}
        />
      )}
    </>
  );
}

function PointDetail({
  env,
  point,
  label,
  onRestore,
  endpoints,
  onReplaceInstance,
}: Actions & { point: RecoveryPoint; label: string }) {
  const [replace, setReplace] = useState(false);
  const target =
    endpoints && onReplaceInstance
      ? databaseReplacementTarget(env, point)
      : undefined;
  const attach =
    point.sourceKind === "attach"
      ? env.attaches.find((a) => a.id === point.targetId)
      : undefined;
  const name =
    attach?.database && attach.database !== "—" ? attach.database : label;
  const db = point.sourceKind === "attach";
  return (
    <Card className="grid gap-4 p-4 sm:p-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h4 className="flex items-center gap-2 font-semibold">
          <Database className="size-4 text-muted-foreground" /> Restore impact
        </h4>
        {target && (
          <SegmentedControl label="Restore mode">
            <Segment selected={!replace} onClick={() => setReplace(false)}>
              Restore database
            </Segment>
            <Segment selected={replace} onClick={() => setReplace(true)}>
              Replace instance
            </Segment>
          </SegmentedControl>
        )}
      </div>
      {replace && target && endpoints && onReplaceInstance ? (
        <ReplacementPreview
          key={target.backingProjectId + target.backingServiceId}
          env={env}
          target={target}
          point={point}
          endpoints={endpoints}
          open={() => onReplaceInstance(point, target)}
        />
      ) : (
        <>
          <SourceImpact {...{ point, attach, name, env }} />
          <p className="flex items-start gap-2 rounded-lg border border-warning/25 bg-warning/5 p-3 text-sm text-warning">
            <CircleAlert aria-hidden className="mt-0.5 size-4 shrink-0" />
            {point.sourceKind === "config"
              ? "Entries missing from this backup will be removed. Running services pick up restored values on their next deployment."
              : "Changes after capture will be lost on the selected target. Services using it briefly stop during restore."}
          </p>
          <div className="flex justify-end">
            <Button onClick={() => onRestore(point)}>
              Review{" "}
              {db
                ? "database"
                : point.sourceKind === "volume"
                  ? "volume"
                  : "configuration"}{" "}
              restore <ArrowRight />
            </Button>
          </div>
        </>
      )}
    </Card>
  );
}

function SourceImpact({
  point,
  attach,
  name,
  env,
}: {
  point: RecoveryPoint;
  attach?: Attach;
  name: string;
  env: Environment;
}) {
  const store = useStore();
  const postgres = point.database?.family === "postgres";
  const backing = attach
    ? store.getBackingProject(attach.backingProjectId)
    : undefined;
  const rows: ComparisonRow[] = [
    {
      id: point.id,
      name,
      detail:
        attach?.name ??
        (point.sourceKind === "attach" ? "Database connection" : env.name),
      live: attach
        ? "Current data\n" + attach.service
        : point.sourceKind === "attach"
          ? "Connection unavailable"
          : point.sourceKind === "config"
            ? "Current configuration"
            : "Current volume",
      after: formatTimestamp(point.createdAt, "Selected point", {
        seconds: true,
      }),
      tone: "restore",
      note: postgres
        ? "Current access retained"
        : point.sourceKind === "config"
          ? "Replaces entries"
          : "Replaces data",
    },
  ];
  if (postgres && attach) {
    for (const consumer of backing?.consumers ?? []) {
      if (
        consumer.attachId === attach.id ||
        !consumer.database ||
        consumer.database === "—"
      )
        continue;
      const shared = consumer.database === attach.database;
      if (!shared && (!attach.database || attach.database === "—")) continue;
      rows.push({
        id: consumer.attachId,
        name: consumer.database,
        detail: [consumer.tenant, consumer.project, consumer.environment].join(
          " / ",
        ),
        live: "Current data\n" + consumer.service,
        after: shared ? "Same restore point" : "Unchanged",
        note: shared ? "Shares this database" : "Keeps current data",
        tone: shared ? "restore" : "keep",
      });
    }
  }
  return (
    <>
      <p className="text-sm font-medium [overflow-wrap:anywhere]">
        {postgres ? (
          <>
            Restore only {name}
            {backing && ` on ${backing.name}`}
          </>
        ) : (
          backing?.name ?? name
        )}{" "}
        {point.database && (
          <span className="text-xs text-muted-foreground">
            · {postgres ? "PostgreSQL" : "MySQL"}{" "}
            {point.database.source_server_version} at capture
          </span>
        )}
      </p>
      {postgres && (
        <p className="text-xs text-muted-foreground">
          All connections to this database see the restored data. Other
          databases stay current.
        </p>
      )}
      <RestoreComparison rows={rows} />
    </>
  );
}

function ReplacementPreview({
  env,
  target,
  point,
  endpoints,
  open,
}: {
  env: Environment;
  target: Attach;
  point: RecoveryPoint;
  endpoints: DatabaseReplacementEndpoints;
  open: () => void;
}) {
  const [review, setReview] = useState<DatabaseReplacementReview>();
  const [error, setError] = useState("");
  useEffect(() => {
    const request = new AbortController();
    void reviewReplacement(endpoints, env, point, target, request.signal)
      .then((result) => {
        if (!request.signal.aborted) setReview(result);
      })
      .catch((reason) => {
        if (!request.signal.aborted)
          setError(
            reason instanceof Error
              ? reason.message
              : "Unable to check replacement impact.",
          );
      });
    return () => request.abort();
  }, [
    endpoints,
    env.id,
    env.projectId,
    point.id,
    point.sourceId,
    target.backingProjectId,
    target.backingServiceId,
  ]);
  return (
    <>
      {error ? (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      ) : review ? (
        <ReplacementImpact review={review} point={point} />
      ) : (
        <p role="status">Checking affected databases and connections…</p>
      )}
      <div className="flex justify-end">
        <Button
          variant="destructive"
          disabled={!review && !error}
          onClick={open}
        >
          {error ? "Retry review" : "Review replacement"} <ArrowRight />
        </Button>
      </div>
    </>
  );
}
