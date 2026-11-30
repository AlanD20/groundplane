import { useEffect, useRef, useState } from "react";
import { CreationButton } from "@/components/common/creation-button";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { useGitDeliveryReplay } from "@/features/git-delivery/replay-runtime";
import {
  retryPreviewCleanup,
  reviewPreviewCleanup,
  type PreviewCleanupAvailability,
  type PreviewCleanupReview,
  type PreviewSource,
} from "./api";

export function PreviewCleanupRetry({
  projectId,
  pullRequest,
  source,
  availability,
  onRetried,
}: {
  projectId: string;
  pullRequest: number;
  source: PreviewSource;
  availability: PreviewCleanupAvailability;
  onRetried: (attempt: number) => void;
}) {
  const replay = useGitDeliveryReplay();
  const pending = replay.pending("preview-cleanup");
  const [open, setOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [review, setReview] = useState<PreviewCleanupReview>();
  const [error, setError] = useState<string>();
  const request = useRef<AbortController>(null);
  useEffect(() => () => request.current?.abort(), []);

  function changeOpen(next: boolean) {
    if (pending) return;
    setOpen(next);
    setReview(undefined);
    setError(undefined);
    request.current?.abort();
    setBusy(next);
    if (!next) return;
    const controller = new AbortController();
    request.current = controller;
    void reviewPreviewCleanup(
      projectId,
      pullRequest,
      source,
      availability.revision,
      controller.signal,
    )
      .then(
        (value) => {
          if (!controller.signal.aborted) setReview(value);
        },
        (cause: unknown) => {
          if (!controller.signal.aborted)
            setError(
              cause instanceof Error
                ? cause.message
                : "Could not review the cleanup retry.",
            );
        },
      )
      .finally(() => {
        if (!controller.signal.aborted) setBusy(false);
      });
  }

  async function apply() {
    if (busy || !review || review.revision !== availability.revision) return;
    setBusy(true);
    setError(undefined);
    try {
      const receipt = await replay.write(
        "preview-cleanup",
        JSON.stringify([source, pullRequest, review]),
        (key) =>
          retryPreviewCleanup(projectId, pullRequest, source, review, key),
      );
      onRetried(receipt.attempt);
      setOpen(false);
      setReview(undefined);
    } catch (cause) {
      setError(
        cause instanceof Error ? cause.message : "Could not retry cleanup.",
      );
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-2">
      <CreationButton
        active={open}
        onOpenChange={changeOpen}
        disabled={pending || (busy && Boolean(review))}
        size="sm"
        variant="outline"
      >
        Review cleanup retry
      </CreationButton>
      <ResourceForm open={open} onOpenChange={changeOpen}>
        <ResourceFormHeader>
          <ResourceFormTitle>Retry failed preview cleanup</ResourceFormTitle>
        </ResourceFormHeader>
        {busy && !review ? (
          <p role="status" className="text-sm text-muted-foreground">
            Checking the failed cleanup…
          </p>
        ) : null}
        {review ? (
          <div className="space-y-2 text-sm">
            <p>
              {review.stage === "withdraw-hostname"
                ? "Withdraw the preview hostname"
                : "Remove the preview environment"}{" "}
              in cleanup attempt {review.attempt}.
            </p>
            <TaskLink taskId={review.failed_task_id}>
              Inspect failed cleanup Task
            </TaskLink>
          </div>
        ) : null}
        {error ? (
          <p
            role="alert"
            className="whitespace-pre-line text-sm text-destructive"
          >
            {error}
          </p>
        ) : null}
        <ResourceFormFooter>
          <Button
            type="button"
            variant="outline"
            disabled={pending || (busy && Boolean(review))}
            onClick={() => changeOpen(false)}
          >
            Cancel
          </Button>
          <Button
            type="button"
            disabled={busy || !review}
            onClick={() => void apply()}
          >
            {busy && review
              ? "Retrying…"
              : pending
                ? "Check retry result"
                : "Retry cleanup"}
          </Button>
        </ResourceFormFooter>
      </ResourceForm>
    </div>
  );
}
