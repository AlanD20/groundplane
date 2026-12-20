import { reviewReplacement } from "./database-replacement";
import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { TaskLink } from "@/components/common/task-link";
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
import { ReplacementImpact } from "./replacement-impact";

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
    reviewReplacement(endpoints, env, point, target, request.signal)
      .then((response) => {
        if (request.signal.aborted) return;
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
                <ReplacementImpact review={review} point={point} />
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
