import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { newULID } from "@/lib/utils";

type ReviewOperation = operations["backing-service.restore.rollback.review"];
type Review = ReviewOperation["responses"][200]["content"]["application/json"];
type Apply = operations["backing-service.restore.rollback.apply"];

export function BackingPostgresRollback({
  projectId,
  sourceTaskId,
  sourceKind,
  name,
  onSettled,
}: {
  projectId: string;
  sourceTaskId: string;
  sourceKind: "restore" | "runtime";
  name: string;
  onSettled?: () => Promise<void>;
}) {
  const [open, setOpen] = useState(false);
  const [discardWrites, setDiscardWrites] = useState(false);
  const [pending, setPending] = useState(false);
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState("");
  const [acceptedTaskId, setAcceptedTaskId] = useState<string | null>(null);
  const request = useRef<AbortController | null>(null);
  const replay = useRef(new Map<string, string>());
  const path = `/backing-services/${encodeURIComponent(projectId)}/restores/${encodeURIComponent(sourceTaskId)}/rollback`;
  const source = sourceKind === "runtime" ? "runtime change" : "restore";

  useEffect(() => () => request.current?.abort(), []);

  function close() {
    request.current?.abort();
    request.current = null;
    setOpen(false);
    setPending(false);
  }

  async function reviewRollback() {
    if (request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setPending(true);
    setError("");
    const body: ReviewOperation["requestBody"]["content"]["application/json"] =
      { discard_candidate_writes: discardWrites };
    try {
      const response = await controllerRequest<Review>(`${path}/review`, 200, {
        method: "POST",
        readOnlyPost: true,
        body,
        signal: controller.signal,
      });
      if (controller.signal.aborted) return;
      if (
        response.backing_project_id !== projectId ||
        response.restore_task_id !== sourceTaskId ||
        response.discard_candidate_writes !== discardWrites ||
        response.candidate_may_have_written !== discardWrites ||
        !response.review_id ||
        !response.approval_sha256
      ) {
        throw new Error(
          "The Controller returned an incomplete or mismatched rollback review.",
        );
      }
      setReview(response);
    } catch (failure) {
      if (!controller.signal.aborted) {
        const detail =
          failure instanceof Error
            ? failure.message
            : "The Controller rejected this rollback review.";
        setError(
          failure instanceof ControllerRequestError && failure.status === 503
            ? `Rollback is unavailable. ${detail}`
            : detail,
        );
      }
    } finally {
      if (request.current === controller) {
        request.current = null;
        setPending(false);
      }
    }
  }

  async function applyRollback(after: string[]) {
    if (review && !review.apply_available) {
      throw new Error("The selected Agent is unavailable for rollback.");
    }
    if (!review || review.candidate_may_have_written !== discardWrites) {
      throw new Error(
        "Confirm the write-loss decision and review the rollback.",
      );
    }
    const body: Apply["requestBody"]["content"]["application/json"] = {
      review_id: review.review_id,
      approval_sha256: review.approval_sha256,
      discard_candidate_writes: review.discard_candidate_writes,
      ...(after.length ? { after } : {}),
    };
    const payload = JSON.stringify(body);
    const key = replay.current.get(payload) ?? newULID();
    replay.current.set(payload, key);
    const accepted = await controllerRequest<
      Apply["responses"][202]["content"]["application/json"]
    >(path, 202, { method: "POST", body, idempotencyKey: key });
    if (!accepted.task_id)
      throw new Error("The Controller returned no Task ID for this rollback.");
    replay.current.delete(payload);
    setAcceptedTaskId(accepted.task_id);
    return accepted.task_id;
  }

  const reviewDetails = review && (
    <div className="space-y-3 text-sm">
      <p>
        Rollback brings the original PostgreSQL instance back into service with
        its retained data and configuration. Database clients will need to
        reconnect.
      </p>
      {review.candidate_may_have_written && (
        <p className="rounded-lg border border-warning/30 bg-warning/10 p-3">
          The replacement may have accepted writes. Those writes will be lost
          after rollback.
        </p>
      )}
      <div className="flex flex-wrap gap-2">
        <CompactReference
          label="Original volume"
          value={review.original_volume_id}
        />
        <CompactReference
          label="Replacement volume"
          value={review.candidate_volume_id}
        />
      </div>
      <Button
        type="button"
        size="sm"
        variant="ghost"
        onClick={() => setReview(null)}
      >
        Change review
      </Button>
    </div>
  );

  return (
    <section className="space-y-3">
      <Button
        type="button"
        size="sm"
        variant="outline"
        aria-expanded={open}
        onClick={() => {
          if (open) {
            close();
          } else {
            if (acceptedTaskId) {
              setReview(null);
              setDiscardWrites(false);
            }
            setOpen(true);
          }
        }}
      >
        Review {source} rollback
      </Button>
      {!open && acceptedTaskId && (
        <p className="text-sm text-muted-foreground">
          Rollback Task accepted. <TaskLink taskId={acceptedTaskId} />
        </p>
      )}
      {open && !review && (
        <ResourceForm open onOpenChange={close}>
          <ResourceFormHeader>
            <ResourceFormTitle>Review {source} rollback</ResourceFormTitle>
          </ResourceFormHeader>
          <p className="text-sm">
            Rollback brings the retained PostgreSQL instance back into service.
            Connections may drop during the maintenance cutover.
          </p>
          <label className="flex items-start gap-2 text-sm">
            <Checkbox
              checked={discardWrites}
              disabled={pending}
              onChange={(event) => {
                setDiscardWrites(event.currentTarget.checked);
                setError("");
              }}
            />
            <span>
              Allow loss of writes made to the replacement after the {source}.
            </span>
          </label>
          {error && (
            <p
              role="alert"
              className="whitespace-pre-line text-sm text-destructive"
            >
              {error}
            </p>
          )}
          <ResourceFormFooter>
            <Button type="button" variant="outline" onClick={close}>
              Cancel
            </Button>
            <Button
              type="button"
              disabled={pending}
              onClick={() => void reviewRollback()}
            >
              {pending ? "Reviewing…" : "Review rollback"}
            </Button>
          </ResourceFormFooter>
        </ResourceForm>
      )}
      {open && review && !review.apply_available && (
        <ResourceForm open onOpenChange={close}>
          <ResourceFormHeader>
            <ResourceFormTitle>Reviewed {source} rollback</ResourceFormTitle>
          </ResourceFormHeader>
          <p role="status" className="text-sm text-muted-foreground">
            The selected Agent is unavailable for rollback.
          </p>
          {reviewDetails}
        </ResourceForm>
      )}
      {open && review?.apply_available && (
        <TaskRunnerDialog
          open
          onOpenChange={close}
          type="rollback"
          title={`Apply reviewed ${source} rollback`}
          target={projectId}
          workspace={name}
          variant="inline"
          runAfter
          destructive
          startLabel="Apply rollback"
          onDispatch={applyRollback}
          onSettled={onSettled}
          review={reviewDetails}
        />
      )}
    </section>
  );
}
