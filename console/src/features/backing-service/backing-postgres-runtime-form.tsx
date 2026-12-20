import { useEffect, useRef, useState } from "react";
import { FormDirty } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { useStore } from "@/lib/store";
import type { Environment, Project, Service } from "@/lib/types";
import {
  ReviewedPostgresRuntimeChange,
  reviewRuntimeChange,
  type ReviewedRuntimeChange,
} from "./backing-postgres-runtime-change";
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
} from "./backing-postgres-volume-fields";
import type { BackingPostgresRuntimeChangeReviewRequest } from "./api";

const emptyDraft = { ...emptyPostgresRuntimeDraft, maintenance: false };

export function BackingPostgresRuntimeForm({
  project,
  environment,
  service,
}: {
  project: Project;
  environment: Environment;
  service: Service;
}) {
  const { refreshBackingService } = useStore();
  const [open, setOpen] = useState(false);
  const [draft, setDraft] = useState(emptyDraft);
  const [mountDraft, setMountDraft] = useState<PostgresVolumeDraft>();
  const [reviewedCurrent, setReviewedCurrent] =
    useState<PostgresRuntimeCurrentSettings>();
  const [reviewed, setReviewed] = useState<ReviewedRuntimeChange>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [taskId, setTaskId] = useState("");
  const [acceptedReview, setAcceptedReview] = useState("");
  const active = useRef<AbortController | null>(null);
  const replay = useRef(new Map<string, string>());
  const mode = project.backingConnectionMode;
  const unavailable =
    project.deletionTaskId || environment.deletionTaskId
      ? "This Backing Service is being deleted."
      : environment.provisioningState !== "ready"
        ? "Available once Backing Service provisioning succeeds."
        : service.runtimeIntent !== "running"
          ? "Start this Backing Service before reviewing a runtime change."
          : undefined;
  const dirty =
    JSON.stringify(draft) !== JSON.stringify(emptyDraft) ||
    mountDraft !== undefined;

  useEffect(() => () => active.current?.abort(), []);

  function close() {
    active.current?.abort();
    active.current = null;
    setOpen(false);
    setPending(false);
    setReviewed(undefined);
    setReviewedCurrent(undefined);
    setError("");
  }

  async function reviewChange() {
    if (active.current || unavailable) return;
    let body: BackingPostgresRuntimeChangeReviewRequest;
    try {
      if (mode === "direct" && !draft.maintenance) {
        throw new Error(
          "Acknowledge the maintenance window to review a Direct cutover.",
        );
      }
      body = {
        maintenance: draft.maintenance,
        ...parsePostgresRuntimeSettings(draft),
        ...(mode !== undefined && mountDraft !== undefined
          ? { additional_volumes: parsePostgresVolumeDraft(mountDraft) }
          : {}),
      };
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
      const result = await reviewRuntimeChange(
        {
          projectId: project.id,
          serviceId: service.id,
          environmentId: environment.id,
          mode,
        },
        body,
        request.signal,
      );
      if (request.signal.aborted) return;
      setReviewedCurrent(result.response.config.current);
      setReviewed(result);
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

  function edit(next: Partial<typeof emptyDraft>) {
    setDraft((previous) => ({ ...previous, ...next }));
    setError("");
  }

  return (
    <div className="space-y-3">
      {unavailable && !reviewed && (
        <p className="text-sm text-muted-foreground">{unavailable}</p>
      )}
      {!open && !unavailable && (
        <Button
          type="button"
          size="sm"
          variant="outline"
          onClick={() => setOpen(true)}
        >
          Change PostgreSQL runtime
        </Button>
      )}
      {!open && taskId && (
        <p className="text-sm text-muted-foreground">
          Runtime change Task accepted. <TaskLink taskId={taskId} />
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
              Enter the settings you want to change.
            </p>
            <fieldset
              disabled={pending || Boolean(unavailable)}
              className="min-w-0 space-y-3"
            >
              <PostgresRuntimeSettingsFields
                draft={draft}
                current={
                  reviewedCurrent ?? {
                    image: service.image,
                    cpus: Number(service.resources.cpus),
                    memory: service.resources.mem,
                  }
                }
                disabled={pending || Boolean(unavailable)}
                onEdit={edit}
              />
              {mode !== undefined && (
                <PostgresVolumeFields
                  inventory={{
                    mode,
                    mounts: service.mounts,
                    volumes: environment.volumes,
                  }}
                  draft={mountDraft}
                  onEdit={(next) => {
                    setMountDraft(next);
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
                  <span>I accept a maintenance window for Direct cutover.</span>
                </label>
              )}
            </fieldset>
            {error && (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            )}
            <FormDirty.Provider value={dirty}>
              <ResourceFormFooter>
                <Button type="button" variant="outline" onClick={close}>
                  Cancel
                </Button>
                <Button
                  type="submit"
                  disabled={pending || Boolean(unavailable)}
                >
                  {pending ? "Reviewing…" : "Review change"}
                </Button>
              </ResourceFormFooter>
            </FormDirty.Provider>
          </form>
        </ResourceForm>
      )}
      {open && reviewed && (
        <FormDirty.Provider value={dirty}>
          <ReviewedPostgresRuntimeChange
            key={reviewed.response.review_id}
            reviewed={reviewed}
            project={project}
            volumes={environment.volumes}
            unavailable={unavailable}
            replay={replay.current}
            onClose={() => {
              if (acceptedReview === reviewed.response.review_id) close();
              else setReviewed(undefined);
            }}
            onAccepted={(id) => {
              setTaskId(id);
              setAcceptedReview(reviewed.response.review_id);
              setDraft(emptyDraft);
              setMountDraft(undefined);
            }}
            onSettled={() => refreshBackingService(project.id, environment.id)}
          />
        </FormDirty.Provider>
      )}
    </div>
  );
}
