import { useEffect, useRef, useState } from "react";
import { DetailRow } from "@/components/common/detail-row";
import { ImageReference } from "@/components/common/image-reference";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskLink } from "@/components/common/task-link";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import { formatTimestamp } from "@/lib/format-timestamp";
import { newULID } from "@/lib/utils";
import {
  applyBackingPostgresManagedAdoption,
  reviewBackingPostgresManagedAdoption,
  type BackingPostgresManagedAdoptionApplyRequest,
  type BackingPostgresManagedAdoptionReview,
} from "./api";

export function BackingPostgresManagedAdoption({
  projectId,
  name,
  onSettled,
}: {
  projectId: string;
  name: string;
  onSettled: () => Promise<void>;
}) {
  const [open, setOpen] = useState(false);
  const [pending, setPending] = useState(false);
  const [review, setReview] =
    useState<BackingPostgresManagedAdoptionReview | null>(null);
  const [expired, setExpired] = useState(false);
  const [error, setError] = useState("");
  const [acceptedTask, setAcceptedTask] = useState("");
  const active = useRef<AbortController | null>(null);
  const replay = useRef(new Map<string, string>());

  useEffect(() => () => active.current?.abort(), []);
  useEffect(() => {
    if (!review) return;
    const timer = window.setTimeout(
      () => setExpired(true),
      Math.max(0, Date.parse(review.expires_at) - Date.now()),
    );
    return () => window.clearTimeout(timer);
  }, [review]);

  function close() {
    active.current?.abort();
    active.current = null;
    setOpen(false);
    setPending(false);
    setError("");
    if (acceptedTask) setReview(null);
  }

  async function reviewAdoption() {
    if (active.current) return;
    const request = new AbortController();
    active.current = request;
    setPending(true);
    setError("");
    try {
      const result = await reviewBackingPostgresManagedAdoption(
        projectId,
        request.signal,
      );
      if (request.signal.aborted) return;
      if (
        result.backing_project_id !== projectId ||
        !result.review_id ||
        !result.approval_sha256 ||
        !Number.isFinite(Date.parse(result.expires_at))
      ) {
        throw new Error("The Controller returned an invalid adoption review.");
      }
      setAcceptedTask("");
      replay.current.clear();
      setExpired(Date.parse(result.expires_at) <= Date.now());
      setReview(result);
    } catch (failure) {
      if (!request.signal.aborted) {
        setError(
          failure instanceof Error
            ? failure.message
            : "Unable to review adoption.",
        );
      }
    } finally {
      if (active.current === request) {
        active.current = null;
        setPending(false);
      }
    }
  }

  async function applyAdoption(after: string[]) {
    if (active.current || !review?.apply_available) {
      throw new Error("Request a fresh review before applying adoption.");
    }
    const body: BackingPostgresManagedAdoptionApplyRequest = {
      review_id: review.review_id,
      approval_sha256: review.approval_sha256,
      ...(after.length ? { after } : {}),
    };
    const payload = JSON.stringify(body);
    const previousKey = replay.current.get(payload);
    if (!previousKey && Date.parse(review.expires_at) <= Date.now()) {
      throw new Error("Request a fresh review before applying adoption.");
    }
    const key = previousKey ?? newULID();
    replay.current.set(payload, key);
    const request = new AbortController();
    active.current = request;
    try {
      const result = await applyBackingPostgresManagedAdoption(
        projectId,
        body,
        key,
        request.signal,
      );
      request.signal.throwIfAborted();
      if (!result.task_id)
        throw new Error("The Controller returned no Task ID.");
      replay.current.delete(payload);
      setAcceptedTask(result.task_id);
      return result.task_id;
    } finally {
      if (active.current === request) active.current = null;
    }
  }

  const details = review && <ManagedAdoptionDetails review={review} />;
  const showTask =
    open &&
    review?.apply_available &&
    (acceptedTask || !expired || replay.current.size > 0);

  return (
    <section className="space-y-3">
      <Button
        type="button"
        size="sm"
        variant="outline"
        aria-expanded={open}
        onClick={() => (open ? close() : setOpen(true))}
      >
        Adopt Managed endpoint
      </Button>
      {!open && acceptedTask && (
        <p className="text-sm text-muted-foreground">
          Adoption Task accepted. <TaskLink taskId={acceptedTask} />
        </p>
      )}
      {open && !showTask && (
        <ResourceForm open onOpenChange={close}>
          <ResourceFormHeader>
            <ResourceFormTitle>
              Review Managed endpoint adoption
            </ResourceFormTitle>
          </ResourceFormHeader>
          {details ?? (
            <p className="text-sm text-muted-foreground">
              Add a stable proxy endpoint to the existing PostgreSQL service.
              Applications reconnect briefly during cutover.
            </p>
          )}
          {review && (
            <p role="status" className="text-sm text-muted-foreground">
              {expired
                ? "This review expired."
                : "Apply is unavailable for this review."}
            </p>
          )}
          {error && (
            <p role="alert" className="text-sm text-destructive">
              {error}
            </p>
          )}
          <ResourceFormFooter>
            <Button type="button" variant="outline" onClick={close}>
              Close
            </Button>
            <Button
              type="button"
              disabled={pending}
              onClick={() => void reviewAdoption()}
            >
              {pending
                ? "Reviewing…"
                : review
                  ? "Review again"
                  : "Review adoption"}
            </Button>
          </ResourceFormFooter>
        </ResourceForm>
      )}
      {showTask && (
        <TaskRunnerDialog
          open
          onOpenChange={close}
          type="update"
          title="Apply Managed endpoint adoption"
          target={projectId}
          workspace={name}
          variant="inline"
          runAfter
          startLabel="Apply adoption"
          onDispatch={applyAdoption}
          onSettled={onSettled}
          review={details}
        />
      )}
    </section>
  );
}

function ManagedAdoptionDetails({
  review,
}: {
  review: BackingPostgresManagedAdoptionReview;
}) {
  return (
    <div className="space-y-2">
      {review.connections_reconnect_at_cutover && (
        <p className="text-sm text-muted-foreground">
          Connections briefly drop during cutover. Applications reconnect using
          the same address.
        </p>
      )}
      <DetailRow label="Stable address" value={review.stable_alias} mono />
      <DetailRow
        label="Consumer connections"
        value={String(review.consumer_count)}
      />
      <DetailRow label="Private subnet" value={review.upstream_subnet} mono />
      <DetailRow
        label="Envoy image"
        value={<ImageReference value={review.proxy_image} details />}
      />
      <DetailRow
        label="Review expires"
        value={formatTimestamp(review.expires_at, "—")}
      />
    </div>
  );
}
