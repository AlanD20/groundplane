import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { TaskLink } from "@/components/common/task-link";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import { controllerUpdateRejected } from "@/lib/controller-request-errors";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import type { Attach, Environment } from "@/lib/types";
import { newULID } from "@/lib/utils";
import type {
  DatabaseReplacementEndpoints,
  DatabaseReplacementReview,
} from "./database-replacement";
import type { RecoveryPoint } from "./types";

type Apply = Parameters<DatabaseReplacementEndpoints["apply"]>[1];

export function DatabaseReplacementDialog({
  env,
  point,
  target,
  endpoints,
  onClose,
  onTask,
}: {
  env: Environment;
  point: RecoveryPoint;
  target: Attach;
  endpoints: DatabaseReplacementEndpoints;
  onClose: () => void;
  onTask: (taskId: string) => void;
}) {
  const projectId = target.backingProjectId;
  const serviceId = target.backingServiceId;
  const backingName = useStore().getBackingProject(projectId)?.name;
  const [review, setReview] = useState<DatabaseReplacementReview | null>(null);
  const [reviewRequest, setReviewRequest] = useState(0);
  const [reviewing, setReviewing] = useState(true);
  const [confirmed, setConfirmed] = useState(false);
  const [after, setAfter] = useState<string[]>([]);
  const [afterBusy, setAfterBusy] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [taskId, setTaskId] = useState<string | null>(null);
  const pending = useRef(false);
  const retained = useRef<{ body: Apply; key: string } | null>(null);

  useEffect(() => {
    const request = new AbortController();
    const source = {
      source_environment_id: env.id,
      source_id: point.sourceId,
      recovery_point_id: point.id,
    };
    void endpoints
      .review(projectId, source, request.signal)
      .then((response) => {
        if (request.signal.aborted) return;
        if (
          response.backing_project_id !== projectId ||
          response.backing_service_id !== serviceId ||
          response.source_project_id !== env.projectId ||
          response.source_environment_id !== source.source_environment_id ||
          response.source_id !== source.source_id ||
          response.recovery_point_id !== source.recovery_point_id ||
          !validReview(response)
        ) {
          throw new Error(
            "The Controller returned an incomplete or mismatched replacement review.",
          );
        }
        setReview(response);
      })
      .catch((cause: unknown) => {
        if (!request.signal.aborted) {
          setError(
            cause instanceof Error
              ? cause.message
              : "Unable to review this replacement.",
          );
        }
      })
      .finally(() => {
        if (!request.signal.aborted) setReviewing(false);
      });
    return () => request.abort();
  }, [
    endpoints,
    env.id,
    env.projectId,
    point.id,
    point.sourceId,
    projectId,
    reviewRequest,
    serviceId,
  ]);

  function reviewAgain() {
    setReview(null);
    setConfirmed(false);
    setError(null);
    setReviewing(true);
    setReviewRequest((request) => request + 1);
  }

  async function apply() {
    if (
      !review?.apply_available ||
      !confirmed ||
      afterBusy ||
      pending.current ||
      taskId
    )
      return;
    pending.current = true;
    setBusy(true);
    setError(null);
    const attempt = retained.current ?? {
      body: {
        source_environment_id: review.source_environment_id,
        source_id: review.source_id,
        recovery_point_id: review.recovery_point_id,
        review_id: review.review_id,
        approval_sha256: review.approval_sha256,
        exclusions_id: review.exclusions_id,
        exclusions_sha256: review.exclusions_sha256,
        confirm_exclusions: true,
        ...(after.length ? { after } : {}),
      } satisfies Apply,
      key: newULID(),
    };
    retained.current = attempt;
    try {
      const accepted = await endpoints.apply(
        projectId,
        attempt.body,
        attempt.key,
      );
      if (!/^task_[0-9A-HJKMNP-TV-Z]{26}$/.test(accepted.task_id)) {
        throw new Error(
          "The Controller did not return a replacement Task ID. Retry to check the same request.",
        );
      }
      setTaskId(accepted.task_id);
      onTask(accepted.task_id);
    } catch (cause) {
      if (controllerUpdateRejected(cause)) {
        retained.current = null;
        setReview(null);
        setConfirmed(false);
      }
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to submit the instance replacement.",
      );
    } finally {
      pending.current = false;
      setBusy(false);
    }
  }

  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open && !pending.current) onClose();
      }}
    >
      <DialogContent
        className="max-w-3xl"
        submitOnEnter={false}
        showClose={!busy}
      >
        <DialogHeader>
          <DialogTitle>Replace instance with this database</DialogTitle>
          <DialogDescription>
            Use the selected Recovery Point from {env.name} to replace the
            entire PostgreSQL instance.
          </DialogDescription>
        </DialogHeader>
        {taskId ? (
          <div className="space-y-2 text-sm" role="status">
            <p>Instance replacement Task submitted.</p>
            <TaskLink taskId={taskId}>Open replacement Task</TaskLink>
          </div>
        ) : (
          <>
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm">
              <span className="font-medium">
                {backingName ?? "Backing Service"}
              </span>
              <CompactReference label="Backing Service" value={serviceId} />
              <CompactReference label="Recovery Point" value={point.id} />
              <span className="text-muted-foreground">
                {formatTimestamp(point.createdAt, "Capture time unavailable")}
              </span>
            </div>
            {reviewing && (
              <p role="status" className="text-sm text-muted-foreground">
                Reviewing replacement impact…
              </p>
            )}
            {review && (
              <>
                <ReplacementImpact review={review} />
                {review.apply_available && !retained.current && (
                  <TaskRunAfterSelector
                    value={after}
                    onChange={setAfter}
                    onBusyChange={setAfterBusy}
                  />
                )}
                {!review.apply_available && (
                  <p role="status" className="text-sm text-muted-foreground">
                    The Controller cannot apply this replacement right now.
                  </p>
                )}
                <label className="flex items-start gap-2 rounded-lg border border-destructive/30 bg-destructive/10 p-3 text-sm">
                  <Checkbox
                    checked={confirmed}
                    disabled={
                      busy ||
                      !review.apply_available ||
                      retained.current !== null
                    }
                    onChange={(event) => setConfirmed(event.target.checked)}
                  />
                  <span>
                    I approve replacing the instance with{" "}
                    {review.selected_database} and excluding the databases and
                    connections listed in this review.
                  </span>
                </label>
              </>
            )}
            {error && (
              <p
                role="alert"
                className="whitespace-pre-line text-sm text-destructive"
              >
                {error}
              </p>
            )}
          </>
        )}
        <DialogFooter>
          <Button
            type="button"
            variant="outline"
            disabled={busy}
            onClick={onClose}
          >
            {taskId ? "Close" : "Cancel"}
          </Button>
          {!taskId && !reviewing && !review && (
            <Button type="button" onClick={reviewAgain}>
              Review again
            </Button>
          )}
          {!taskId && review && (
            <Button
              type="button"
              variant="destructive"
              disabled={
                !review.apply_available || !confirmed || afterBusy || busy
              }
              onClick={() => void apply()}
            >
              {busy
                ? "Submitting…"
                : retained.current
                  ? "Retry submission"
                  : "Replace instance"}
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function validReview(review: DatabaseReplacementReview) {
  return (
    (review.mode === "direct" || review.mode === "managed") &&
    review.maintenance === (review.mode === "direct") &&
    Boolean(
      review.review_id &&
      review.approval_sha256 &&
      review.exclusions_id &&
      review.exclusions_sha256 &&
      review.selected_database &&
      review.candidate_image &&
      review.recovery_format &&
      review.prior_volume_id &&
      review.candidate_volume_id &&
      review.prior_volume_id !== review.candidate_volume_id,
    ) &&
    Array.isArray(review.affected_consumers) &&
    Array.isArray(review.databases) &&
    review.databases.filter(
      (database) => database.change === "restore_from_point",
    ).length === 1 &&
    review.databases.some(
      (database) =>
        database.change === "restore_from_point" &&
        database.database === review.selected_database,
    ) &&
    review.databases.every(
      (database) =>
        (database.change === "restore_from_point" ||
          database.change === "remove") &&
        Boolean(database.database) &&
        Array.isArray(database.retained_consumer_attach_ids) &&
        Array.isArray(database.excluded_consumer_attach_ids),
    )
  );
}

function ReplacementImpact({ review }: { review: DatabaseReplacementReview }) {
  const { tenants, tenantProjects } = useStore();
  const consumers = new Map(
    review.affected_consumers.map((consumer) => [consumer.attach_id, consumer]),
  );
  const connections = (ids: string[]) =>
    ids.length === 0 ? (
      <span className="text-muted-foreground">None</span>
    ) : (
      <ul className="space-y-1">
        {ids.map((id) => {
          const consumer = consumers.get(id);
          const tenant = tenants.find(
            (item) => item.id === consumer?.tenant_id,
          );
          const project = tenantProjects.find(
            (item) => item.id === consumer?.project_id,
          );
          const env = project?.environments?.find(
            (item) => item.id === consumer?.environment_id,
          );
          const service = env?.services.find(
            (item) => item.id === consumer?.service_id,
          );
          const attach = env?.attaches.find((item) => item.id === id);
          return (
            <li key={id} className="min-w-0">
              {(service || attach) && (
                <div>
                  {[
                    tenant?.name,
                    project?.name,
                    env?.name,
                    service?.name,
                    attach?.name,
                  ]
                    .filter(Boolean)
                    .join(" / ")}
                </div>
              )}
              <CompactReference label="Connection" value={id} />
            </li>
          );
        })}
      </ul>
    );
  return (
    <div className="space-y-4 text-sm">
      <div className="space-y-2 rounded-lg border border-border p-3">
        <div className="flex flex-wrap items-center gap-2">
          <Badge variant="outline">
            {review.mode === "direct"
              ? "Direct · maintenance"
              : "Managed · reconnect"}
          </Badge>
          <strong>{review.selected_database}</strong>
        </div>
        <p className="text-muted-foreground">
          {review.mode === "direct"
            ? "Connections are interrupted during the maintenance cutover."
            : "Connection settings stay the same. Applications reconnect during the cutover."}
        </p>
        <p className="break-all font-mono text-xs">{review.candidate_image}</p>
        <p className="text-xs text-muted-foreground">
          {review.recovery_format}
        </p>
        <div className="flex flex-wrap gap-2">
          <CompactReference
            label="Current volume"
            value={review.prior_volume_id}
          />
          <CompactReference
            label="Replacement volume"
            value={review.candidate_volume_id}
          />
        </div>
      </div>
      <section
        aria-label="Database and connection impact"
        className="divide-y divide-border rounded-lg border border-border"
      >
        {review.databases.map((database) => (
          <div key={database.database} className="space-y-2 p-3">
            <div className="flex flex-wrap items-center gap-2">
              <h3 className="font-medium">{database.database}</h3>
              <Badge
                variant={database.change === "remove" ? "danger" : "outline"}
              >
                {database.change === "remove"
                  ? "Excluded from replacement"
                  : database.in_current_inventory
                    ? "Restore from Recovery Point"
                    : "Restore missing database"}
              </Badge>
            </div>
            <dl className="grid gap-3 sm:grid-cols-2">
              <div>
                <dt className="font-medium">Connections retained</dt>
                <dd>{connections(database.retained_consumer_attach_ids)}</dd>
              </div>
              <div>
                <dt className="font-medium">Connections excluded</dt>
                <dd>{connections(database.excluded_consumer_attach_ids)}</dd>
              </div>
            </dl>
          </div>
        ))}
      </section>
    </div>
  );
}
