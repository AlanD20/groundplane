import { PostgresRuntimeConfigDiff } from "./backing-postgres-runtime-diff";
import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { FormDirty } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskLink } from "@/components/common/task-link";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { newULID } from "@/lib/utils";
import {
  emptyPostgresRuntimeDraft,
  parsePostgresRuntimeSettings,
  PostgresRuntimeSettingsFields,
  type PostgresRuntimeCurrentSettings,
} from "./backing-postgres-runtime-settings";
import {
  parsePostgresVolumeDraft,
  PostgresVolumeFields,
  type PostgresVolumeDraft,
  type PostgresVolumeInventory,
} from "./backing-postgres-volume-fields";
import type {
  BackingPostgresRuntimeChangeAccepted,
  BackingPostgresRuntimeChangeApplyRequest,
  BackingPostgresRuntimeChangeReview,
  BackingPostgresRuntimeChangeReviewRequest,
} from "./api";

type ConnectionMode = BackingPostgresRuntimeChangeReview["mode"];
export type BackingPostgresRuntimeChangeProps = {
  projectId: string;
  serviceId: string;
  environmentId: string;
  name: string;
  mode?: ConnectionMode;
  volumeInventory: PostgresVolumeInventory;
  current?: PostgresRuntimeCurrentSettings;
  review: (
    body: BackingPostgresRuntimeChangeReviewRequest,
    signal: AbortSignal,
  ) => Promise<BackingPostgresRuntimeChangeReview>;
  apply: (
    body: BackingPostgresRuntimeChangeApplyRequest,
    key: string,
    signal: AbortSignal,
  ) => Promise<BackingPostgresRuntimeChangeAccepted>;
  onSettled?: () => Promise<void>;
};

const emptyDraft = {
  ...emptyPostgresRuntimeDraft,
  maintenance: false,
};

export function BackingPostgresRuntimeChange(
  props: BackingPostgresRuntimeChangeProps,
) {
  return (
    <RuntimeChangeForm
      key={JSON.stringify([
        props.projectId,
        props.serviceId,
        props.environmentId,
        props.mode,
      ])}
      {...props}
    />
  );
}

function RuntimeChangeForm({
  projectId,
  serviceId,
  environmentId,
  name,
  mode,
  volumeInventory,
  current,
  review,
  apply,
  onSettled,
}: BackingPostgresRuntimeChangeProps) {
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState(emptyDraft);
  const [mountDraft, setMountDraft] = useState<PostgresVolumeDraft>();
  const [reviewedCurrent, setReviewedCurrent] =
    useState<PostgresRuntimeCurrentSettings>();
  const [reviewed, setReviewed] = useState<{
    body: BackingPostgresRuntimeChangeReviewRequest;
    response: BackingPostgresRuntimeChangeReview;
  } | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [accepted, setAccepted] = useState<{
    taskId: string;
    reviewId: string;
  } | null>(null);
  const active = useRef<AbortController | null>(null);
  const replay = useRef(new Map<string, string>());

  useEffect(() => () => active.current?.abort(), []);

  function close() {
    active.current?.abort();
    active.current = null;
    setOpen(false);
    setPending(false);
    setReviewedCurrent(undefined);
    if (reviewed && accepted?.reviewId === reviewed.response.review_id) {
      setReviewed(null);
      setDraft(emptyDraft);
      setMountDraft(undefined);
    }
    setError("");
  }

  function edit(next: Partial<typeof emptyDraft>) {
    setDraft((previous) => ({ ...previous, ...next }));
    setReviewed(null);
    setError("");
  }

  async function reviewChange() {
    if (active.current) return;
    let body: BackingPostgresRuntimeChangeReviewRequest;
    try {
      body = buildReviewRequest(draft, mode, mountDraft);
    } catch (failure) {
      setError(
        failure instanceof Error
          ? failure.message
          : "Check the runtime settings.",
      );
      return;
    }

    const request = new AbortController();
    active.current = request;
    setPending(true);
    setError("");
    try {
      const response = await review(body, request.signal);
      if (request.signal.aborted) return;
      if (
        response.backing_project_id !== projectId ||
        response.backing_service_id !== serviceId ||
        response.environment_id !== environmentId ||
        (mode && response.mode !== mode) ||
        response.maintenance !== body.maintenance ||
        typeof response.apply_available !== "boolean" ||
        !response.review_id ||
        !response.approval_sha256
      ) {
        throw new Error(
          "The Controller returned a review for different settings or scope.",
        );
      }
      setReviewedCurrent(response.config.current);
      setReviewed({ body, response });
    } catch (failure) {
      if (!request.signal.aborted) {
        setError(
          failure instanceof Error
            ? failure.message
            : "Unable to review the runtime change.",
        );
      }
    } finally {
      if (active.current === request) {
        active.current = null;
        setPending(false);
      }
    }
  }

  async function applyChange(after: string[]) {
    if (active.current || !reviewed?.response.apply_available) {
      throw new Error("Review the current runtime settings before applying.");
    }
    const body: BackingPostgresRuntimeChangeApplyRequest = {
      ...reviewed.body,
      review_id: reviewed.response.review_id,
      approval_sha256: reviewed.response.approval_sha256,
      ...(after.length ? { after } : {}),
    };
    const payload = JSON.stringify(body);
    const key = replay.current.get(payload) ?? newULID();
    replay.current.set(payload, key);
    const request = new AbortController();
    active.current = request;
    try {
      const result = await apply(body, key, request.signal);
      request.signal.throwIfAborted();
      if (!result.task_id)
        throw new Error("The Controller returned no Task ID.");
      replay.current.delete(payload);
      setAccepted({
        taskId: result.task_id,
        reviewId: reviewed.response.review_id,
      });
      return result.task_id;
    } finally {
      if (active.current === request) active.current = null;
    }
  }

  const reviewDetails = reviewed && (
    <div className="space-y-3">
      <RuntimeChangeDetails
        review={reviewed.response}
        volumeNames={
          new Map(
            volumeInventory.volumes.map((volume) => [volume.id, volume.slug]),
          )
        }
      />
      {reviewed.body.command !== undefined && (
        <div className="space-y-1 text-sm">
          <p className="font-medium">Proposed command arguments</p>
          <code className="block break-all text-xs">
            {JSON.stringify(reviewed.body.command)}
          </code>
        </div>
      )}
      <Button
        type="button"
        size="sm"
        variant="outline"
        onClick={() => setReviewed(null)}
      >
        Edit settings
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
        onClick={() => (open ? close() : setOpen(true))}
      >
        Change PostgreSQL runtime
      </Button>
      {!open && accepted && (
        <p className="text-sm text-muted-foreground">
          Runtime change Task accepted. <TaskLink taskId={accepted.taskId} />
        </p>
      )}
      {open && !reviewed && (
        <ResourceForm open onOpenChange={close}>
          <ResourceFormHeader>
            <ResourceFormTitle>
              Review PostgreSQL runtime change
            </ResourceFormTitle>
          </ResourceFormHeader>
          <form
            className="space-y-4"
            onSubmit={(event) => {
              event.preventDefault();
              void reviewChange();
            }}
          >
            <p className="text-sm text-muted-foreground">
              Enter only the values you want to change.
            </p>
            <fieldset disabled={pending} className="min-w-0 space-y-3">
              <PostgresRuntimeSettingsFields
                draft={draft}
                current={reviewedCurrent ?? current}
                disabled={pending}
                onEdit={edit}
              />
              {mode !== undefined && (
                <PostgresVolumeFields
                  inventory={volumeInventory}
                  draft={mountDraft}
                  onEdit={(patch) => {
                    setMountDraft(patch);
                    setError("");
                  }}
                />
              )}
              {mode !== "managed" && (
                <label className="flex items-start gap-2 text-sm">
                  <Checkbox
                    checked={draft.maintenance}
                    onChange={(event) =>
                      edit({ maintenance: event.currentTarget.checked })
                    }
                  />
                  <span>
                    I accept a brief maintenance window if this service uses
                    Direct connections.
                  </span>
                </label>
              )}
            </fieldset>
            {error && (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            )}
            <FormDirty.Provider
              value={
                JSON.stringify(draft) !== JSON.stringify(emptyDraft) ||
                mountDraft !== undefined
              }
            >
              <ResourceFormFooter>
                <Button type="button" variant="outline" onClick={close}>
                  Cancel
                </Button>
                <Button type="submit" disabled={pending}>
                  {pending ? "Reviewing…" : "Review change"}
                </Button>
              </ResourceFormFooter>
            </FormDirty.Provider>
          </form>
        </ResourceForm>
      )}
      {open && reviewed && !reviewed.response.apply_available && (
        <ResourceForm open onOpenChange={close}>
          <ResourceFormHeader>
            <ResourceFormTitle>
              Reviewed PostgreSQL runtime change
            </ResourceFormTitle>
          </ResourceFormHeader>
          <p role="status" className="text-sm text-muted-foreground">
            Apply is unavailable for this review.
          </p>
          {reviewDetails}
        </ResourceForm>
      )}
      {open && reviewed?.response.apply_available && (
        <TaskRunnerDialog
          open
          onOpenChange={close}
          type="update"
          title="Apply reviewed PostgreSQL runtime change"
          target={serviceId}
          workspace={name}
          variant="inline"
          runAfter
          startLabel="Apply change"
          onDispatch={applyChange}
          onSettled={onSettled}
          review={reviewDetails}
        />
      )}
    </section>
  );
}

function buildReviewRequest(
  draft: typeof emptyDraft,
  mode: ConnectionMode | undefined,
  mounts: PostgresVolumeDraft | undefined,
): BackingPostgresRuntimeChangeReviewRequest {
  if (mode === "direct" && !draft.maintenance) {
    throw new Error(
      "Acknowledge the maintenance window to review a Direct cutover.",
    );
  }
  return {
    maintenance: draft.maintenance,
    ...parsePostgresRuntimeSettings(draft),
    ...(mode !== undefined && mounts !== undefined
      ? { additional_volumes: parsePostgresVolumeDraft(mounts) }
      : {}),
  };
}

function RuntimeChangeDetails({
  review,
  volumeNames,
}: {
  review: BackingPostgresRuntimeChangeReview;
  volumeNames: ReadonlyMap<string, string>;
}) {
  return (
    <div className="space-y-3 text-sm">
      <p>
        {review.mode === "direct" ? "Direct connection." : "Managed endpoint."}
        {review.maintenance && " A maintenance window is required."}
        {review.connections_reconnect_at_cutover &&
          " Clients will need to reconnect at cutover."}
      </p>
      <div className="flex flex-wrap gap-2">
        <CompactReference
          label="Backing Project"
          value={review.backing_project_id}
        />
        <CompactReference
          label="Backing Service"
          value={review.backing_service_id}
        />
        <CompactReference label="Environment" value={review.environment_id} />
        <CompactReference
          label="Current data volume"
          value={review.prior_volume_id}
        />
        <CompactReference
          label="Replacement data volume"
          value={review.candidate_volume_id}
        />
      </div>
      <PostgresRuntimeConfigDiff
        config={review.config}
        volumeNames={volumeNames}
      />
      <div className="space-y-2">
        <p className="font-medium">
          Affected consumers ({review.affected_consumers.length})
        </p>
        {review.affected_consumers.map((consumer) => (
          <div className="flex flex-wrap gap-2" key={consumer.attach_id}>
            <CompactReference label="Attach" value={consumer.attach_id} />
            <CompactReference label="Service" value={consumer.service_id} />
            <CompactReference label="Project" value={consumer.project_id} />
            <CompactReference
              label="Environment"
              value={consumer.environment_id}
            />
          </div>
        ))}
      </div>
      {review.rollback_requires_write_decision && (
        <p className="rounded-lg border border-warning/30 bg-warning/10 p-3">
          If the replacement accepts writes, rollback requires a separate
          decision about those writes.
        </p>
      )}
    </div>
  );
}
