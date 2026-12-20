import { formatTimestamp } from "@/lib/format-timestamp";
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import { Disclosure } from "@/components/common/disclosure";
import { CompactReference } from "@/components/common/compact-reference";
import { ImageReference } from "@/components/common/image-reference";
import { StatusBadge } from "@/components/common/status-badge";
import { AttemptStages } from "./attempt-stages";
import { AttemptEvents } from "./attempt-events";
import { WorkRetry } from "./work-retry";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import { cleanupLabel, operationLabel } from "./operation-label";
import { taskDuration } from "./task-duration";
import {
  requestTaskAttempts,
  requestTaskImage,
  type TaskAttempts,
  type TaskImage,
  type TaskWork,
} from "./api";

const waiting: Record<string, string> = {
  input: "Waiting for operation inputs to be prepared",
  dependency: "Waiting for prerequisite work to finish",
  conflict: "Waiting for conflicting work to release this resource",
  reservation:
    "Waiting for the blocking Task to finish its reserved resource changes",
  executor: "Waiting for an available execution host",
  operation_unavailable:
    "The host is connected, but this operation's prerequisites are unavailable. Backup work requires reconciled host staging.",
  capacity: "Waiting for an execution slot",
  retry: "Waiting for the scheduled retry",
};

export function WorkInspection({
  taskId,
  work,
  revision,
  targetName,
  onChanged,
  showStatus,
}: {
  taskId: string;
  work: TaskWork;
  revision: number;
  targetName?: string;
  onChanged?: () => void;
  showStatus: boolean;
}) {
  return (
    <section
      id={`task-work-${work.id}`}
      className="min-w-0 space-y-4"
    >
      <header className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0 space-y-1">
          <h3 className="break-words text-sm font-medium">
            {targetName || operationLabel(work.operation)}
          </h3>
          {targetName && (
            <p className="text-xs text-muted-foreground">
              {operationLabel(work.operation)}
            </p>
          )}
          <p className="text-xs text-muted-foreground">
            {work.placement.executor === "agent"
              ? "Runs on the managed host"
              : "Runs in the Controller"}
          </p>
        </div>
        {showStatus && <StatusBadge status={work.outcome || work.phase} />}
      </header>
      {work.preparation && (
        <div className="space-y-2 rounded-md bg-muted/40 p-3 text-sm">
          <p className="font-medium">
            {work.outcome === "succeeded"
              ? "Completed during preparation"
              : "Stopped before execution"}
          </p>
          <p className="break-words">{work.preparation.summary}</p>
          <p className="text-xs text-muted-foreground">
            Recorded{" "}
            <time dateTime={work.preparation.finished_at}>
              {formatTimestamp(work.preparation.finished_at, "Not recorded", {
                seconds: true,
              })}
            </time>
          </p>
        </div>
      )}
      {work.wait && (
        <div
          role="status"
          className="space-y-1 rounded-md bg-muted/40 p-3 text-sm"
        >
          <p>
            {waiting[work.wait.reason] ?? "Waiting for execution permission"}
          </p>
          {work.phase === "waiting" &&
            work.wait.reason === "input" &&
            work.wait.code && (
              <div className="space-y-1 break-words">
                <p className="font-medium">Last input-preparation issue</p>
                <p>{work.wait.detail}</p>
                <p className="font-mono text-xs text-muted-foreground">
                  {work.wait.code}
                </p>
              </div>
            )}
          {work.wait.task_id && (
            <a
              className="underline"
              href={`?task=${encodeURIComponent(work.wait.task_id)}`}
            >
              Inspect blocking Task
            </a>
          )}
          {work.wait.until && (
            <p className="text-xs text-muted-foreground">
              Not before{" "}
              {formatTimestamp(work.wait.until, "Not recorded", {
                seconds: true,
              })}
            </p>
          )}
        </div>
      )}
      {work.cleanup !== "none" && (
        <div className="space-y-1 rounded-md bg-muted/40 p-3 text-sm">
          <p className="font-medium">{cleanupLabel(work.cleanup)}</p>
          <p className="text-xs text-muted-foreground">
            {work.cleanup === "complete"
              ? "Cleanup finished. The original action outcome above is unchanged."
              : "The original action outcome is unchanged. Resource protection remains until its effects are resolved."}
          </p>
        </div>
      )}
      {work.attempt_count > 0 ? (
        <WorkEvidence
          key={`${taskId}/${work.id}`}
          taskId={taskId}
          work={work}
          revision={revision}
        />
      ) : !work.preparation && !work.wait ? (
        <p className="text-sm text-muted-foreground">
          {work.phase === "settled"
            ? "Settled in the Controller without an executor attempt."
            : "No executor has started this work yet."}
        </p>
      ) : null}
      {onChanged && (
        <WorkRetry
          key={`${taskId}/${work.id}/${work.attempt_count}`}
          taskId={taskId}
          work={work}
          onAccepted={onChanged}
        />
      )}
      <Disclosure
        summary="Work identifiers"
        summaryClassName="text-xs text-muted-foreground"
      >
        <div className="grid justify-items-start gap-1 pt-2">
          <CompactReference value={work.target_id} label="Resource ID" />
          <CompactReference value={work.id} label="Work ID" />
          {work.placement.host_id && (
            <CompactReference value={work.placement.host_id} label="Host ID" />
          )}
          {work.preparation?.dependency_id && (
            <CompactReference
              value={work.preparation.dependency_id}
              label="Prerequisite work ID"
            />
          )}
          <CompactReference value={work.operation} label="Operation code" />
        </div>
      </Disclosure>
    </section>
  );
}

function WorkEvidence({
  taskId,
  work,
  revision,
}: {
  taskId: string;
  work: TaskWork;
  revision: number;
}) {
  const [attempts, setAttempts] = useState<TaskAttempts | null>(null);
  const [image, setImage] = useState<TaskImage | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [historyRevision, setHistoryRevision] = useState<number | null>(null);
  const history = historyRevision !== null;
  const inspectionRevision = historyRevision ?? revision;
  const [after, setAfter] = useState(0);
  const [reload, setReload] = useState(0);
  const [loading, setLoading] = useState(true);
  useEffect(() => {
    setAfter(0);
  }, [taskId, work.id, historyRevision]);
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    void Promise.all([
      requestTaskAttempts(
        taskId,
        work.id,
        inspectionRevision,
        history ? after : Math.max(0, work.attempt_count - 1),
        controller.signal,
      ),
      work.operation === "image"
        ? requestTaskImage(
            taskId,
            work.id,
            inspectionRevision,
            controller.signal,
          )
        : Promise.resolve(null),
    ])
      .then(([page, details]) => {
        if (!controller.signal.aborted) {
          setAttempts(page);
          setImage(details);
        }
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted)
          setError(
            cause instanceof Error
              ? cause.message
              : "Unable to load execution evidence",
          );
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, [
    taskId,
    work.id,
    work.operation,
    work.attempt_count,
    history,
    inspectionRevision,
    after,
    reload,
  ]);
  return (
    <div className="min-w-0 space-y-4">
      {loading && !attempts && (
        <p role="status" className="text-sm text-muted-foreground">
          Loading execution evidence…
        </p>
      )}
      {error && (
        <div role="alert" className="space-y-2 text-sm text-destructive">
          <p>{error}</p>
          <Button
            variant="outline"
            size="sm"
            onClick={() => setReload((value) => value + 1)}
          >
            Retry loading
          </Button>
        </div>
      )}
      {image && (
        <div className="space-y-2 text-sm">
          {image.requested && (
            <ImageReference value={image.requested} details />
          )}
          <p>{image.summary}</p>
          {image.progress?.error_detail && (
            <p role="alert" className="break-words text-destructive">
              {image.progress.error_detail}
            </p>
          )}
          {image.progress && (
            <p className="text-xs text-muted-foreground">
              Downloaded{" "}
              {(image.progress.downloaded_bytes ?? 0).toLocaleString()} bytes of{" "}
              {(image.progress.total_bytes ?? 0).toLocaleString()} reported
              bytes. Cached layers are excluded.
            </p>
          )}
          {image.progress_unavailable && (
            <p className="text-xs text-muted-foreground">
              Download progress is not available.
            </p>
          )}
          <Disclosure
            summary="Exact image identity"
            summaryClassName="text-xs text-muted-foreground"
          >
            <div className="space-y-2 pt-2">
              <CompactReference value={image.image_id} label="Image" />
              {image.manifest && (
                <CompactReference value={image.manifest} label="Manifest" />
              )}
            </div>
          </Disclosure>
        </div>
      )}
      {attempts && (
        <>
          {!history &&
            work.original_failure &&
            work.original_failure.number < work.attempt_count && (
              <Disclosure
                summary={`Original failure · attempt ${work.original_failure.number}`}
                summaryClassName="text-sm font-medium text-destructive"
              >
                <AttemptInspection
                  key={work.original_failure.id}
                  taskId={taskId}
                  workId={work.id}
                  placementHostId={work.placement.host_id}
                  attempt={work.original_failure}
                  revision={attempts.revision}
                />
              </Disclosure>
            )}
          {attempts.items.length === 0 && (
            <p className="text-sm text-muted-foreground">
              No execution attempt has started.
            </p>
          )}
          {attempts.items.length > 0 && (
            <ol role="list" aria-label="Execution attempts" className="space-y-5">
              {attempts.items.map((attempt) => (
                <li key={attempt.id}>
                  <AttemptInspection
                    taskId={taskId}
                    workId={work.id}
                    placementHostId={work.placement.host_id}
                    attempt={attempt}
                    revision={attempts.revision}
                    heading={`${history ? "Attempt" : "Latest attempt"} ${attempt.number}${attempt.direction === "recovery" ? " · Cleanup" : ""}`}
                    currentWorkStatus={
                      !history && attempt.direction === "forward"
                        ? work.outcome || work.phase
                        : undefined
                    }
                  />
                </li>
              ))}
            </ol>
          )}
          <div className="flex flex-wrap gap-2">
            {work.attempt_count > 1 && (
              <Button
                size="sm"
                variant="outline"
                aria-pressed={history}
                onClick={() => {
                  setAfter(0);
                  setHistoryRevision((value) =>
                    value === null ? revision : null,
                  );
                }}
              >
                {history ? "Latest attempt" : "Earlier attempts"}
              </Button>
            )}
            {history && after > 0 && (
              <Button size="sm" variant="outline" onClick={() => setAfter(0)}>
                First attempts
              </Button>
            )}
            {history && attempts.more && (
              <Button
                size="sm"
                variant="outline"
                onClick={() => setAfter(attempts.after)}
              >
                Next attempts
              </Button>
            )}
          </div>
          {history && (
            <p className="text-xs text-muted-foreground">
              Earlier attempts are shown at the captured revision. Return to the
              latest attempt for live updates.
            </p>
          )}
        </>
      )}
    </div>
  );
}

function AttemptInspection({
  taskId,
  workId,
  placementHostId,
  attempt,
  revision,
  heading,
  currentWorkStatus,
}: {
  taskId: string;
  workId: string;
  placementHostId?: string;
  attempt: TaskAttempts["items"][number];
  revision: number;
  heading?: string;
  currentWorkStatus?: string;
}) {
  const status = attempt.outcome || (attempt.started_at ? "running" : "assigned");
  const duration =
    attempt.started_at && attempt.finished_at
      ? taskDuration(
          (Date.parse(attempt.finished_at) - Date.parse(attempt.started_at)) /
            1000,
        )
      : null;
  const evidence = { taskId, workId, attemptId: attempt.id, revision };
  return (
    <Tabs defaultValue="steps" className="min-w-0 space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
        {heading && (
          <div className="flex flex-wrap items-baseline gap-x-2 gap-y-1">
            <h4 className="text-sm font-medium">{heading}</h4>
            {status !== currentWorkStatus && <StatusBadge status={status} />}
            {duration && (
              <span className="text-xs tabular-nums text-muted-foreground">
                {duration}
              </span>
            )}
          </div>
        )}
        <TabsList
          aria-label={`Attempt ${attempt.number} evidence`}
          className="border-0 bg-transparent p-0"
        >
          <TabsTab value="steps">Steps</TabsTab>
          <TabsTab value="events">Events</TabsTab>
          <TabsTab value="details">Execution details</TabsTab>
        </TabsList>
      </div>
      <TabsPanel value="steps">
        <AttemptStages {...evidence} />
      </TabsPanel>
      <TabsPanel value="events">
        <AttemptEvents {...evidence} />
      </TabsPanel>
      <TabsPanel value="details" className="space-y-3 text-xs">
        <dl className="flex flex-wrap gap-x-5 gap-y-2">
          <div>
            <dt className="text-muted-foreground">Assigned</dt>
            <dd>
              {formatTimestamp(attempt.assigned_at, "Not recorded", {
                seconds: true,
              })}
            </dd>
          </div>
          {attempt.started_at && (
            <div>
              <dt className="text-muted-foreground">Started</dt>
              <dd>
                {formatTimestamp(attempt.started_at, "Not recorded", {
                  seconds: true,
                })}
              </dd>
            </div>
          )}
          <div>
            <dt className="text-muted-foreground">
              {attempt.finished_at ? "Finished" : "Deadline"}
            </dt>
            <dd>
              {formatTimestamp(
                attempt.finished_at || attempt.deadline,
                "Not recorded",
                { seconds: true },
              )}
            </dd>
          </div>
        </dl>
        <Disclosure
          summary="Attempt identifiers"
          summaryClassName="text-xs text-muted-foreground"
        >
          <div className="grid justify-items-start gap-1 pt-2">
            <CompactReference value={attempt.id} label="Attempt ID" />
            {attempt.host_id && attempt.host_id !== placementHostId && (
              <CompactReference value={attempt.host_id} label="Host ID" />
            )}
            {attempt.agent_id && (
              <CompactReference value={attempt.agent_id} label="Agent ID" />
            )}
            <p>Process generation {attempt.generation}</p>
          </div>
        </Disclosure>
      </TabsPanel>
    </Tabs>
  );
}
