import { useEffect, useRef } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import type { Volume } from "@/features/volume/types";
import type { Project } from "@/lib/types";
import { newULID } from "@/lib/utils";
import {
  applyBackingPostgresRuntimeChange,
  reviewBackingPostgresRuntimeChange,
  type BackingPostgresRuntimeChangeApplyRequest,
  type BackingPostgresRuntimeChangeReview,
  type BackingPostgresRuntimeChangeReviewRequest,
} from "./api";
import { PostgresRuntimeConfigDiff } from "./backing-postgres-runtime-diff";

export type ReviewedRuntimeChange = {
  body: BackingPostgresRuntimeChangeReviewRequest;
  response: BackingPostgresRuntimeChangeReview;
};

export async function reviewRuntimeChange(
  scope: {
    projectId: string;
    serviceId: string;
    environmentId: string;
    mode?: Project["backingConnectionMode"];
  },
  body: BackingPostgresRuntimeChangeReviewRequest,
  signal: AbortSignal,
): Promise<ReviewedRuntimeChange> {
  const response = await reviewBackingPostgresRuntimeChange(
    scope.projectId,
    body,
    signal,
  );
  signal.throwIfAborted();
  if (
    response.backing_project_id !== scope.projectId ||
    response.backing_service_id !== scope.serviceId ||
    response.environment_id !== scope.environmentId ||
    (scope.mode && response.mode !== scope.mode) ||
    response.maintenance !== body.maintenance ||
    typeof response.apply_available !== "boolean" ||
    !response.review_id ||
    !response.approval_sha256
  ) {
    throw new Error(
      "The Controller returned a review for different settings or scope.",
    );
  }
  return { body, response };
}

export function ReviewedPostgresRuntimeChange({
  reviewed,
  redeploy = false,
  project,
  volumes,
  unavailable,
  replay,
  onClose,
  onAccepted,
  onSettled,
}: {
  reviewed: ReviewedRuntimeChange;
  redeploy?: boolean;
  project: Project;
  volumes: Volume[];
  unavailable?: string;
  replay: Map<string, string>;
  onClose: () => void;
  onAccepted?: (taskId: string) => void;
  onSettled: () => Promise<void>;
}) {
  const active = useRef<AbortController | null>(null);
  const { response } = reviewed;

  useEffect(() => () => active.current?.abort(), []);

  async function applyChange(after: string[]) {
    if (active.current || unavailable || !response.apply_available) {
      throw new Error("Review the current runtime settings before applying.");
    }
    const body: BackingPostgresRuntimeChangeApplyRequest = {
      ...reviewed.body,
      review_id: response.review_id,
      approval_sha256: response.approval_sha256,
      ...(after.length ? { after } : {}),
    };
    const payload = JSON.stringify(body);
    const key = replay.get(payload) ?? newULID();
    replay.set(payload, key);
    const request = new AbortController();
    active.current = request;
    try {
      const result = await applyBackingPostgresRuntimeChange(
        project.id,
        body,
        key,
        request.signal,
      );
      request.signal.throwIfAborted();
      if (!result.task_id)
        throw new Error("The Controller returned no Task ID.");
      replay.delete(payload);
      onAccepted?.(result.task_id);
      return result.task_id;
    } finally {
      if (active.current === request) active.current = null;
    }
  }

  const details = (
    <div className="space-y-4 text-sm">
      {(unavailable || !response.apply_available) && (
        <p
          role="status"
          className="rounded-lg border border-warning/30 bg-warning/10 p-3"
        >
          {unavailable ?? "Apply is unavailable for this review."}
        </p>
      )}
      <PostgresRuntimeConfigDiff
        config={response.config}
        volumeNames={new Map(volumes.map((volume) => [volume.id, volume.slug]))}
      />
      {reviewed.body.command !== undefined && (
        <div className="space-y-1">
          <p className="font-medium">Proposed command arguments</p>
          <code className="block break-all text-xs">
            {JSON.stringify(reviewed.body.command)}
          </code>
        </div>
      )}
      <div className="space-y-2">
        <h3 className="font-medium">Cutover</h3>
        <p>
          Groundplane prepares a replacement primary, replicates current data,
          and verifies the replacement before switching traffic.
          {response.mode === "direct"
            ? " Direct connections require a maintenance window."
            : " The Managed endpoint stays the same."}
          {response.connections_reconnect_at_cutover &&
            " Clients will need to reconnect."}
        </p>
        <div className="flex flex-wrap gap-2">
          <CompactReference
            label="Current data volume"
            value={response.prior_volume_id}
          />
          <CompactReference
            label="Replacement data volume"
            value={response.candidate_volume_id}
          />
        </div>
        {response.rollback_requires_write_decision && (
          <p className="rounded-lg border border-warning/30 bg-warning/10 p-3">
            If the replacement accepts writes, rollback requires a separate
            decision about those writes.
          </p>
        )}
      </div>
      <div className="space-y-2">
        <h3 className="font-medium">
          Affected consumers ({response.affected_consumers.length})
        </h3>
        {response.affected_consumers.map((consumer) => {
          const known = project.consumers?.find(
            ({ attachId }) => attachId === consumer.attach_id,
          );
          return (
            <div
              className="flex flex-wrap items-center gap-2"
              key={consumer.attach_id}
            >
              {known && (
                <span>
                  {known.project} / {known.environment} / {known.service}
                </span>
              )}
              <CompactReference label="Attach" value={consumer.attach_id} />
              {!known && (
                <>
                  <CompactReference
                    label="Project"
                    value={consumer.project_id}
                  />
                  <CompactReference
                    label="Environment"
                    value={consumer.environment_id}
                  />
                  <CompactReference
                    label="Service"
                    value={consumer.service_id}
                  />
                </>
              )}
            </div>
          );
        })}
      </div>
    </div>
  );

  if (!response.apply_available && !redeploy) {
    return (
      <div className="space-y-4">
        {details}
        <Button type="button" variant="outline" onClick={onClose}>
          Back to editor
        </Button>
      </div>
    );
  }
  return (
    <TaskRunnerDialog
      open
      onOpenChange={onClose}
      type="update"
      title={
        redeploy
          ? `Redeploy · ${project.name}`
          : "Review PostgreSQL runtime change"
      }
      target={response.backing_service_id}
      workspace={project.name}
      variant={redeploy ? "dialog" : "embedded"}
      dialogClassName="sm:max-w-3xl"
      runAfter
      startLabel={redeploy ? "Redeploy" : "Apply change"}
      startDisabled={Boolean(unavailable) || !response.apply_available}
      onDispatch={applyChange}
      onSettled={onSettled}
      review={details}
    />
  );
}
