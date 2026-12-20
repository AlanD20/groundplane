import { formatTimestamp } from "@/lib/format-timestamp";
import { cn } from "@/lib/utils";
import {
  ChevronRight,
  CircleAlert,
  CircleCheck,
  CircleHelp,
  CircleMinus,
  CirclePlay,
  CircleX,
  Clock,
} from "lucide-react";
import { useEffect, useState } from "react";
import { Disclosure } from "@/components/common/disclosure";
import { Button } from "@/components/ui/button";
import { requestTaskStages, type TaskStages } from "./api";
import { taskDuration } from "./task-duration";

export function AttemptStages({
  taskId,
  workId,
  attemptId,
  revision,
}: {
  taskId: string;
  workId: string;
  attemptId: string;
  revision: number;
}) {
  const [value, setValue] = useState<TaskStages | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [reload, setReload] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setError(null);
    void requestTaskStages(
      taskId,
      workId,
      attemptId,
      revision,
      controller.signal,
    )
      .then((result) => {
        if (!controller.signal.aborted) setValue(result);
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted)
          setError(
            cause instanceof Error
              ? cause.message
              : "Unable to load stage evidence",
          );
      });
    return () => controller.abort();
  }, [taskId, workId, attemptId, revision, reload]);
  return (
    <div className="min-w-0 space-y-3">
      {value?.incomplete && !value.expired && (
        <p role="status" className="text-sm text-muted-foreground">
          Some execution details could not be saved. Stages below may be
          incomplete; use the attempt outcome to determine whether the operation
          finished.
        </p>
      )}
      {error ? (
        <div role="alert" className="space-y-2 text-sm text-destructive">
          <p>{error}</p>
          <Button
            size="sm"
            variant="outline"
            onClick={() => setReload((count) => count + 1)}
          >
            Retry loading
          </Button>
        </div>
      ) : !value ? (
        <p role="status" className="text-sm text-muted-foreground">
          Loading stages…
        </p>
      ) : value.expired ? (
        <p className="text-sm text-muted-foreground">
          Stage details expired under diagnostic retention. The recorded attempt
          outcome and recovery state are unchanged.
        </p>
      ) : !value.available ? (
        <p className="text-sm text-muted-foreground">
          Stage diagnostics are unavailable. This does not mean no effects
          occurred.
        </p>
      ) : value.items.length === 0 ? (
        <p className="text-sm text-muted-foreground">
          No stage observations are retained.
        </p>
      ) : (
        <ol aria-label="Execution steps" role="list" className="space-y-0.5">
          {value.items.map((stage) => (
            <StageRow key={stage.key} stage={stage} />
          ))}
        </ol>
      )}
    </div>
  );
}

const stageStyles = new Map([
  [
    "succeeded",
    { icon: CircleCheck, label: "Succeeded", color: "text-success" },
  ],
  ["running", { icon: CirclePlay, label: "Running", color: "text-info" }],
  ["waiting", { icon: Clock, label: "Waiting", color: "text-warning" }],
  [
    "skipped",
    { icon: CircleMinus, label: "Skipped", color: "text-muted-foreground" },
  ],
  ["failed", { icon: CircleX, label: "Failed", color: "text-destructive" }],
  ["unknown", { icon: CircleAlert, label: "Unknown", color: "text-warning" }],
]);

function StageRow({ stage }: { stage: TaskStages["items"][number] }) {
  const needsAttention = stage.state === "failed" || stage.state === "unknown";
  const { icon: Icon, label, color } = stageStyles.get(stage.state) ?? {
    icon: CircleHelp,
    label: "Unknown",
    color: "text-muted-foreground",
  };
  const [open, setOpen] = useState(needsAttention);
  useEffect(() => {
    if (needsAttention) setOpen(true);
  }, [needsAttention]);
  const duration =
    stage.started_at && stage.finished_at
      ? taskDuration(
          (Date.parse(stage.finished_at) - Date.parse(stage.started_at)) / 1000,
        )
      : null;
  return (
    <li
      className={cn(
        "min-w-0 rounded-md",
        stage.state === "failed" && "bg-destructive/5",
        stage.state === "unknown" && "bg-warning/5",
      )}
    >
      <Disclosure
        open={open}
        onOpenChange={setOpen}
        indicator={false}
        summaryClassName="min-w-0 rounded-md px-2 py-2 hover:bg-muted/45"
        summary={
          <span className="grid min-w-0 flex-1 grid-cols-[1rem_minmax(0,1fr)_auto_0.875rem] items-start gap-x-2">
            <Icon aria-hidden className={cn("mt-0.5 size-4", color)} />
            <span className="min-w-0">
              <span className="block text-sm/5 font-medium [overflow-wrap:anywhere]">
                {stage.name}
                <span
                  className={cn(
                    "ms-2 text-xs font-medium",
                    color,
                    stage.state === "succeeded" && "sr-only",
                  )}
                >
                  {label}
                </span>
              </span>
              {!open && stage.observed && (
                <span className="block line-clamp-1 text-xs text-muted-foreground [overflow-wrap:anywhere]">
                  {stage.observed}
                </span>
              )}
            </span>
            <span className="text-right text-xs/5 tabular-nums text-muted-foreground">
              {duration}
            </span>
            <ChevronRight
              aria-hidden
              className={cn(
                "mt-0.5 size-3.5 text-muted-foreground transition-transform duration-200 motion-reduce:transition-none",
                open && "rotate-90",
              )}
            />
          </span>
        }
      >
        <dl className="space-y-2 pb-3 ps-8 pe-2 text-sm">
          <div>
            <dt className="text-xs text-muted-foreground">Result</dt>
            <dd className="break-words [overflow-wrap:anywhere]">
              {stage.observed || "No result recorded yet"}
            </dd>
          </div>
          {stage.failure_code && (
            <div>
              <dt className="text-xs text-muted-foreground">Error code</dt>
              <dd className="break-words font-mono text-xs text-destructive">
                {stage.failure_code}
              </dd>
            </div>
          )}
          <div>
            <dt className="text-xs text-muted-foreground">Expected result</dt>
            <dd className="break-words [overflow-wrap:anywhere]">
              {stage.expected}
            </dd>
          </div>
          {stage.started_at && (
            <div>
              <dt className="text-xs text-muted-foreground">
                Recorded stage start
              </dt>
              <dd>
                <time dateTime={stage.started_at}>
                  {formatTimestamp(stage.started_at, "Not recorded", {
                    seconds: true,
                  })}
                </time>
              </dd>
            </div>
          )}
          {stage.finished_at && (
            <div>
              <dt className="text-xs text-muted-foreground">
                Recorded stage completion
              </dt>
              <dd>
                <time dateTime={stage.finished_at}>
                  {formatTimestamp(stage.finished_at, "Not recorded", {
                    seconds: true,
                  })}
                </time>
              </dd>
            </div>
          )}
        </dl>
      </Disclosure>
    </li>
  );
}
