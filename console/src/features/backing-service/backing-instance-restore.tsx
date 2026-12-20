import { PostgresRuntimeConfigDiff } from "./backing-postgres-runtime-diff";
import { useEffect, useRef, useState } from "react";
import { ArrowRight, CircleAlert, Settings2 } from "lucide-react";
import { FormDirty } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  RestoreComparison,
  type ComparisonRow,
} from "@/features/backup/recovery-workspace";
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import { newULID } from "@/lib/utils";
import {
  emptyPostgresRuntimeDraft,
  parsePostgresRuntimeSettings,
  PostgresRuntimeSettingsFields,
} from "./backing-postgres-runtime-settings";
import {
  newPostgresVolumeDraft,
  parsePostgresVolumeDraft,
  PostgresVolumeFields,
  type PostgresVolumeDraft,
  type PostgresVolumeInventory,
} from "./backing-postgres-volume-fields";

type ReviewOperation = operations["backing-service.restore.review"];
type Review = ReviewOperation["responses"][200]["content"]["application/json"];
type RestoreSettings = NonNullable<
  ReviewOperation["requestBody"]["content"]["application/json"]["settings"]
>;
type Apply = operations["backing-service.restore.apply"];

function InstanceComparison({
  review,
  capturedAt,
}: {
  review: Review;
  capturedAt: string;
}) {
  const { tenantProjects } = useStore();
  const rows: ComparisonRow[] = [
    {
      id: "databases",
      name: "Instance databases",
      detail: "All user databases in the backup",
      live: review.primary_absent ? "Primary unavailable" : "Current data",
      after: formatTimestamp(capturedAt, "At capture"),
      note: "The replacement contains data from this recovery point.",
      tone: "restore",
    },
    {
      id: "roles",
      name: "Roles and grants",
      detail: "Instance-wide access",
      live: review.primary_absent
        ? "Primary unavailable"
        : "Current permissions",
      after: "Permissions at capture",
      note: "Access changes made after capture are lost.",
      tone: "restore",
    },
  ];

  for (const consumer of review.affected_consumers) {
    const project = tenantProjects.find(
      (item) =>
        item.id === consumer.project_id && item.tenantId === consumer.tenant_id,
    );
    const environment = project?.environments?.find(
      (item) => item.id === consumer.environment_id,
    );
    const service = environment?.services.find(
      (item) => item.id === consumer.service_id,
    );
    const attach = environment?.attaches.find(
      (item) => item.id === consumer.attach_id,
    );
    const database =
      attach?.database && attach.database !== "—" ? attach.database : undefined;
    rows.push({
      id: consumer.attach_id,
      name:
        database ?? service?.name ?? attach?.service ?? "Consumer connection",
      detail: [
        project?.name,
        environment?.name,
        database && (service?.name ?? attach?.service),
        attach?.name,
      ]
        .filter(Boolean)
        .join(" / "),
      live: review.primary_absent
        ? "Primary unavailable"
        : "Configured connection",
      after: "Replacement primary",
      note: "Access depends on the restored database, roles and grants.",
      tone: "restore",
    });
  }

  return <RestoreComparison rows={rows} />;
}

export function BackingInstanceRestore({
  projectId,
  environmentId,
  serviceId,
  runtime,
  point,
  workspace,
}: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  runtime: PostgresVolumeInventory;
  point: { id: string; created_at: string; database?: { family: string } };
  workspace: string;
}) {
  const { refreshBackingService } = useStore();
  const [revision, setRevision] = useState(0);
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState<{
    heading: string;
    detail: string;
  } | null>(null);
  const [acknowledged, setAcknowledged] = useState(false);
  const [reviewing, setReviewing] = useState(false);
  const [settings, setSettings] = useState<RestoreSettings>();
  const [draft, setDraft] = useState(emptyPostgresRuntimeDraft);
  const reviewedDraft = useRef(emptyPostgresRuntimeDraft);
  const [mountDraft, setMountDraft] = useState<PostgresVolumeDraft>();
  const [editing, setEditing] = useState(false);
  const [settingsError, setSettingsError] = useState("");
  const replay = useRef(new Map<string, string>());
  const path = `/backing-services/${encodeURIComponent(projectId)}/restores`;
  const canEditMounts =
    point.database?.family === "postgres" &&
    (review?.mode ?? runtime.mode) !== undefined;

  function editSettings() {
    setDraft(reviewedDraft.current);
    setMountDraft(newPostgresVolumeDraft(settings?.additional_volumes));
    setSettingsError("");
    setEditing(true);
  }

  useEffect(() => {
    const controller = new AbortController();
    const body: ReviewOperation["requestBody"]["content"]["application/json"] =
      {
        recovery_point_id: point.id,
        ...(settings ? { settings } : {}),
      };
    void controllerRequest<Review>(`${path}/review`, 200, {
      method: "POST",
      readOnlyPost: true,
      body,
      signal: controller.signal,
    })
      .then((response) => {
        if (controller.signal.aborted) return;
        if (
          response.backing_project_id !== projectId ||
          response.backing_service_id !== serviceId ||
          response.recovery_point_id !== point.id ||
          (response.mode !== "direct" && response.mode !== "managed") ||
          response.maintenance !== (response.mode === "direct") ||
          !Array.isArray(response.affected_consumers) ||
          !response.review_id ||
          !response.approval_sha256
        ) {
          throw new Error(
            "The Controller returned an incomplete or mismatched restore review.",
          );
        }
        setReview(response);
      })
      .catch((cause: unknown) => {
        if (!controller.signal.aborted) {
          setError({
            heading:
              cause instanceof ControllerRequestError && cause.status === 503
                ? "Instance restore is unavailable"
                : "Unable to review instance restore",
            detail:
              cause instanceof Error
                ? cause.message
                : "The Controller could not review the recovery point.",
          });
        }
      });
    return () => controller.abort();
  }, [path, point.id, projectId, revision, serviceId, settings]);

  async function apply(after: string[]) {
    if (!review || !acknowledged)
      throw new Error("Review and confirm the instance restore.");
    const body: Apply["requestBody"]["content"]["application/json"] = {
      recovery_point_id: review.recovery_point_id,
      review_id: review.review_id,
      approval_sha256: review.approval_sha256,
      ...(settings ? { settings } : {}),
      ...(after.length ? { after } : {}),
    };
    const payload = JSON.stringify(body);
    const key = replay.current.get(payload) ?? newULID();
    replay.current.set(payload, key);
    const accepted = await controllerRequest<
      Apply["responses"][202]["content"]["application/json"]
    >(path, 202, { method: "POST", body, idempotencyKey: key });
    if (!accepted.task_id)
      throw new Error("The Controller returned no Task ID for this restore.");
    replay.current.delete(payload);
    return accepted.task_id;
  }

  if (editing) {
    const changedMounts = mountDraft?.map(
      ({ volume_id, target, read_only }) => ({
        volume_id,
        target,
        read_only,
      }),
    );
    const dirty =
      JSON.stringify(draft) !== JSON.stringify(reviewedDraft.current) ||
      JSON.stringify(changedMounts) !==
        JSON.stringify(settings?.additional_volumes);
    return (
      <ResourceForm open onOpenChange={() => setEditing(false)}>
        <ResourceFormHeader>
          <ResourceFormTitle>Replacement runtime settings</ResourceFormTitle>
        </ResourceFormHeader>
        <form
          className="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            try {
              const proposed: RestoreSettings =
                parsePostgresRuntimeSettings(draft);
              if (canEditMounts && mountDraft !== undefined) {
                proposed.additional_volumes =
                  parsePostgresVolumeDraft(mountDraft);
              }
              setReview(null);
              setError(null);
              setAcknowledged(false);
              reviewedDraft.current = draft;
              setSettings(Object.keys(proposed).length ? proposed : undefined);
              setRevision((value) => value + 1);
              setEditing(false);
            } catch (failure) {
              setSettingsError(
                failure instanceof Error
                  ? failure.message
                  : "Check the replacement settings.",
              );
            }
          }}
        >
          <p className="text-sm text-muted-foreground">
            Enter only the values you want to change.
          </p>
          <PostgresRuntimeSettingsFields
            draft={draft}
            current={review?.config?.current}
            onEdit={(patch) => {
              setDraft((value) => ({ ...value, ...patch }));
              setSettingsError("");
            }}
          />
          {canEditMounts && (
            <PostgresVolumeFields
              inventory={runtime}
              dataVolumeId={
                review?.config?.current.mounts.find(
                  (mount) => mount.kind === "data",
                )?.volume_id
              }
              current={review?.config?.current.mounts.flatMap((mount) =>
                mount.kind === "volume" && mount.volume_id
                  ? [
                      {
                        volume_id: mount.volume_id,
                        target: mount.target,
                        read_only: mount.read_only,
                      },
                    ]
                  : [],
              )}
              draft={mountDraft}
              onEdit={(value) => {
                setMountDraft(value);
                setSettingsError("");
              }}
            />
          )}
          {settingsError && (
            <p role="alert" className="text-sm text-destructive">
              {settingsError}
            </p>
          )}
          <FormDirty.Provider value={dirty}>
            <ResourceFormFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setEditing(false)}
              >
                Cancel
              </Button>
              <Button type="submit">Preview changes</Button>
            </ResourceFormFooter>
          </FormDirty.Provider>
        </form>
      </ResourceForm>
    );
  }

  if (!review) {
    return error ? (
      <div className="space-y-3">
        <div role="alert" className="space-y-1 text-sm text-destructive">
          <p className="font-medium">{error.heading}</p>
          <p className="whitespace-pre-line">{error.detail}</p>
        </div>
        <div className="flex flex-wrap gap-2">
          <Button
            type="button"
            size="sm"
            onClick={() => {
              setError(null);
              setRevision((value) => value + 1);
            }}
          >
            Retry review
          </Button>
          {point.database?.family === "postgres" && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={editSettings}
            >
              Edit replacement settings
            </Button>
          )}
        </div>
      </div>
    ) : (
      <p role="status" className="text-sm text-muted-foreground">
        Loading restore impact…
      </p>
    );
  }

  return (
    <div className="space-y-4">
      <InstanceComparison review={review} capturedAt={point.created_at} />
      <div className="flex items-start gap-2 rounded-lg border border-warning/30 bg-warning/10 p-3 text-xs">
        <CircleAlert
          className="mt-0.5 size-4 shrink-0 text-warning"
          aria-hidden
        />
        <p>
          <strong className="font-semibold">
            {review.primary_absent
              ? "Restore the missing primary."
              : review.mode === "managed"
                ? "Managed switchover may briefly interrupt connections."
                : "Maintenance cutover requires clients to reconnect."}
          </strong>{" "}
          {review.primary_absent
            ? "Groundplane restores a replacement from the selected recovery point."
            : "Writes made after the selected recovery point are lost."}
        </p>
      </div>
      {point.database?.family === "postgres" && !reviewing && (
        <div className="flex items-center justify-between gap-2">
          <h3 className="text-sm font-semibold">Replacement settings</h3>
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={editSettings}
          >
            <Settings2 aria-hidden /> Edit settings
          </Button>
        </div>
      )}
      {review.config && (
        <PostgresRuntimeConfigDiff
          config={review.config}
          volumeNames={
            new Map(runtime.volumes.map((volume) => [volume.id, volume.slug]))
          }
        />
      )}
      {reviewing ? (
        <TaskRunnerDialog
          open
          onOpenChange={() => {
            setAcknowledged(false);
            setReviewing(false);
            setReview(null);
            setRevision((value) => value + 1);
          }}
          title="Review instance restore"
          description="Restore all databases, roles and grants in this Backing Service from the selected recovery point."
          type="restore"
          target={workspace}
          workspace="Backing Service"
          variant="inline"
          runAfter
          destructive
          startLabel="Apply restore"
          startDisabled={!acknowledged}
          onDispatch={apply}
          onSettled={() => refreshBackingService(projectId, environmentId)}
          review={
            <label className="flex cursor-pointer items-start gap-2 text-sm">
              <Checkbox
                checked={acknowledged}
                onChange={(event) =>
                  setAcknowledged(event.currentTarget.checked)
                }
              />
              <span>
                {review.primary_absent
                  ? "I understand the recovery point’s data cutoff."
                  : review.mode === "managed"
                    ? "I understand that clients may reconnect and that data will return to the selected recovery point."
                    : "I understand the maintenance interruption and the recovery point’s data cutoff."}
              </span>
            </label>
          }
        />
      ) : (
        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border pt-3">
          <Button
            type="button"
            className="ml-auto"
            onClick={() => setReviewing(true)}
          >
            Review restore <ArrowRight data-icon="inline-end" aria-hidden />
          </Button>
        </div>
      )}
    </div>
  );
}
