import { ArrowUpRight } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router-dom";
import { CompactReference } from "@/components/common/compact-reference";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { gitHubUrl } from "@/features/git-delivery/github-url";
import { useGitDeliveryReplay } from "@/features/git-delivery/replay-runtime";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useRequiredParams } from "@/lib/router";
import type { Environment } from "@/lib/types";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import {
  gitGroupIssueText,
  readGitGroupRun,
  stopGitGroupRun,
  type GitGroupRunStatus,
} from "./git-group-run-api";
import {
  readGitGroupTaskProgress,
  type GitGroupTaskProgress,
} from "./git-group-task-progress";

const groupPhases: Record<string, [string, string]> = {
  enrolling: ["queued", "Preparing member builds"],
  building: ["running", "Building and fetching images"],
  deploying: ["running", "Deploying group"],
  draining: ["stopping", "Stopping pending work"],
  succeeded: ["succeeded", "Deployed"],
  failed: ["failed", "Failed"],
};

const memberPhases: Record<string, [string, string]> = {
  queued: ["queued", "Queued"],
  dispatching: ["preparing", "Starting build"],
  building: ["running", "Building"],
  awaiting_approval: ["waiting", "Awaiting approval"],
  fetch_pending: ["waiting", "Waiting for image Fetch"],
  fetching: ["running", "Fetching image"],
  deploy_pending: ["ready", "Image ready for group"],
  deploying: ["running", "Deploying"],
  succeeded: ["succeeded", "Deployed"],
  failed: ["failed", "Failed"],
  superseded: ["superseded", "Superseded"],
  attention_required: ["attention_required", "Needs attention"],
};

export function GitGroupRunProgress({
  env,
  groupId,
  runId,
  onNewRun,
  onClose,
}: {
  env: Environment;
  groupId: string;
  runId: string;
  onNewRun: () => void;
  onClose: () => void;
}) {
  const params = useRequiredParams("tenant", "project", "env");
  const [run, setRun] = useState<GitGroupRunStatus>();
  const [task, setTask] = useState<GitGroupTaskProgress>();
  const [stoppedTask, setStoppedTask] = useState<string>();
  const [stopAccepted, setStopAccepted] = useState(false);
  const [confirmStop, setConfirmStop] = useState(false);
  const [stopping, setStopping] = useState(false);
  const [readIssue, setReadIssue] = useState("");
  const [taskIssue, setTaskIssue] = useState(false);
  const [stopIssue, setStopIssue] = useState("");
  const [refresh, setRefresh] = useState(0);
  const replay = useGitDeliveryReplay();
  const taskId = run?.native_task_id ?? stoppedTask;
  const groupTerminal = run?.phase === "failed" || run?.phase === "succeeded";
  const canStop =
    !!run &&
    !taskId &&
    !groupTerminal &&
    run.phase !== "draining" &&
    !stopAccepted;
  const [status, label] =
    run?.phase === "failed" && run.error_code === "group_stopped"
      ? ["stopped", "Stopped"]
      : (groupPhases[run?.phase ?? ""] ?? [
          "unavailable",
          "Status unavailable",
        ]);
  const scope = [params.tenant, params.project, params.env]
    .map(encodeURIComponent)
    .join("/");

  useVisibleRefresh(
    async (signal) => {
      try {
        const latest = await readGitGroupRun(env.id, groupId, runId, signal);
        if (
          latest.id !== runId ||
          latest.group_id !== groupId ||
          latest.environment_id !== env.id
        )
          throw new Error(
            "The Controller returned a Git run outside this group.",
          );
        if (!signal.aborted) {
          setRun(latest);
          setReadIssue("");
        }
      } catch (error) {
        if (!signal.aborted)
          setReadIssue(
            gitGroupIssueText(error, "Could not read Git run status."),
          );
      }
    },
    { key: `${env.id}/${groupId}/${runId}/${refresh}`, interval: 3000 },
  );

  useVisibleRefresh(
    async (signal) => {
      if (!taskId || !run) return;
      try {
        const latest = await readGitGroupTaskProgress(
          taskId,
          run.members.map((member) => member.service_id),
          signal,
        );
        if (!signal.aborted) {
          setTask(latest);
          setTaskIssue(false);
        }
      } catch {
        if (!signal.aborted) setTaskIssue(true);
      }
    },
    { key: taskId, enabled: !!taskId && !!run, interval: 3000 },
  );

  async function stop() {
    if (!canStop || stopping) return;
    setStopping(true);
    setStopIssue("");
    try {
      const receipt = await replay.write("stop", runId, (key) =>
        stopGitGroupRun(env.id, groupId, runId, key),
      );
      if (receipt.id !== runId)
        throw new Error("The Controller returned a different Git run.");
      if (receipt.native_task_id) setStoppedTask(receipt.native_task_id);
      setStopAccepted(true);
      setConfirmStop(false);
      setRefresh((value) => value + 1);
    } catch (error) {
      setStopIssue(gitGroupIssueText(error, "Could not stop this Git run."));
    } finally {
      setStopping(false);
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0 space-y-1">
          <CompactReference value={runId} label="Run ID" />
          {run && (
            <p className="text-xs text-muted-foreground">
              Started {formatTimestamp(run.created_at, "at an unknown time")}
            </p>
          )}
        </div>
        {run && <StatusBadge status={status} label={label} />}
      </div>
      {!run && !readIssue && (
        <p role="status" className="text-sm text-muted-foreground">
          Loading Git run…
        </p>
      )}
      {readIssue && (
        <div className="flex flex-wrap items-center gap-2" role="status">
          <p className="min-w-0 break-words text-sm text-warning">
            {run ? "Showing the last recorded status. " : ""}
            {readIssue}
          </p>
          <Button
            size="sm"
            variant="outline"
            onClick={() => setRefresh((value) => value + 1)}
          >
            Refresh status
          </Button>
        </div>
      )}
      {taskId && (
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2 rounded-lg border border-border bg-surface p-3">
          <span className="text-sm font-medium">Group deployment</span>
          {task && task.taskId === taskId && (
            <StatusBadge status={task.status} />
          )}
          {taskIssue && (
            <span className="text-xs text-muted-foreground">
              Task status could not be refreshed.
            </span>
          )}
          <TaskLink taskId={taskId} label="Open group deployment Task" />
        </div>
      )}
      {run && (
        <>
          <h4 className="text-sm font-semibold">Member progress</h4>
          <p className="text-xs text-muted-foreground tabular-nums">
            {run.enrolled} of {run.members.length} enrolled · {run.settled}{" "}
            settled
          </p>
          <ol className="divide-y divide-border rounded-lg border border-border">
            {run.members.map((member, index) => {
              const service = env.services.find(
                ({ id }) => id === member.service_id,
              );
              const name = service?.name ?? member.service_id;
              const [memberStatus, memberLabel] =
                memberPhases[member.phase ?? ""] ??
                (member.phase
                  ? ["unknown", "Status unavailable"]
                  : ["waiting", "Waiting to enroll"]);
              const buildUrl = gitHubUrl(member.github_url);
              const deployment =
                task?.taskId === taskId
                  ? task?.deployments.get(member.service_id)
                  : undefined;
              const serviceSearch = new URLSearchParams({
                service: member.service_id,
                serviceTab: "git-delivery",
              });
              return (
                <li
                  key={member.run_id}
                  className="grid min-w-0 gap-2 p-3 even:bg-muted/25 sm:grid-cols-[minmax(8rem,0.7fr)_minmax(0,1fr)_minmax(8rem,0.7fr)]"
                >
                  <div className="flex min-w-0 gap-2 text-sm font-medium">
                    <span className="tabular-nums text-muted-foreground">
                      {index + 1}.
                    </span>
                    <span className="[overflow-wrap:anywhere]">{name}</span>
                  </div>
                  <div className="min-w-0">
                    {member.commit ? (
                      <CompactReference
                        value={member.commit}
                        label="Commit"
                        short={member.commit.slice(0, 12)}
                      />
                    ) : (
                      <span className="text-xs text-muted-foreground">
                        Commit pending
                      </span>
                    )}
                  </div>
                  <div className="flex flex-col items-start gap-1">
                    <StatusBadge status={memberStatus} label={memberLabel} />
                    {deployment && (
                      <span className="flex flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                        Deploy{" "}
                        <StatusBadge
                          status={
                            deployment.phase === "settled"
                              ? (deployment.outcome ?? "unknown")
                              : deployment.phase
                          }
                        />
                      </span>
                    )}
                    {buildUrl && (
                      <a
                        href={buildUrl}
                        target="_blank"
                        rel="noreferrer"
                        className="inline-flex items-center gap-1 text-xs text-primary underline underline-offset-4"
                      >
                        GitHub build <ArrowUpRight className="size-3.5" />
                      </a>
                    )}
                    {member.fetch_task_id && (
                      <TaskLink
                        taskId={member.fetch_task_id}
                        label={`Open ${name} Fetch Task`}
                      >
                        Fetch task
                      </TaskLink>
                    )}
                    {member.phase === "awaiting_approval" && service && (
                      <Link
                        to={`/t/${scope}?${serviceSearch}`}
                        className="text-xs text-primary underline underline-offset-4"
                      >
                        Review Service approval
                      </Link>
                    )}
                  </div>
                </li>
              );
            })}
          </ol>
          {run.error_code && run.error_code !== "group_stopped" && (
            <p className="break-words text-xs text-muted-foreground">
              Result code <code>{run.error_code}</code>
            </p>
          )}
        </>
      )}
      {confirmStop && canStop && (
        <div className="space-y-2 rounded-lg border border-border p-3">
          <p className="text-sm">
            Stop pending builds and image Fetch tasks for this Git run?
          </p>
          <div className="flex flex-wrap gap-2">
            <Button
              size="sm"
              variant="outline"
              disabled={stopping || replay.pending("stop")}
              onClick={() => setConfirmStop(false)}
            >
              Keep running
            </Button>
            <Button
              size="sm"
              variant="destructive"
              disabled={stopping}
              onClick={() => void stop()}
            >
              {stopping
                ? "Stopping…"
                : replay.pending("stop")
                  ? "Check stop request"
                  : "Confirm stop"}
            </Button>
          </div>
        </div>
      )}
      {stopIssue && (
        <p
          role="alert"
          className="whitespace-pre-line break-words text-sm text-destructive"
        >
          {stopIssue}
        </p>
      )}
      {stopAccepted && !taskId && !groupTerminal && (
        <p role="status" className="text-sm text-muted-foreground">
          Stop requested. Waiting for pending work to settle.
        </p>
      )}
      <div className="flex flex-wrap justify-end gap-2">
        {canStop && !confirmStop && (
          <Button
            size="sm"
            variant="outline"
            onClick={() => setConfirmStop(true)}
          >
            Stop Git run
          </Button>
        )}
        {groupTerminal || (!run && !!readIssue) ? (
          <Button size="sm" variant="outline" onClick={onNewRun}>
            {groupTerminal ? "Review another run" : "Back to Git deploy"}
          </Button>
        ) : null}
        <Button size="sm" variant="outline" onClick={onClose}>
          Close
        </Button>
      </div>
    </div>
  );
}
