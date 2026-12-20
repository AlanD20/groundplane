import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import { newULID } from "@/lib/utils";
import {
  emptyPostgresRuntimeDraft,
  parsePostgresRuntimeSettings,
  PostgresRuntimeConfigDiff,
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

function AffectedConsumers({
  consumers,
}: {
  consumers: Review["affected_consumers"];
}) {
  const { tenants, tenantProjects } = useStore();
  return (
    <section className="space-y-2" aria-label="Affected consumers">
      <h4 className="font-medium">Affected consumer connections</h4>
      {consumers?.length ? (
        <ul className="divide-y divide-border rounded-lg border border-border">
          {consumers.map((consumer) => {
            const tenant = tenants.find(
              (item) => item.id === consumer.tenant_id,
            );
            const project = tenantProjects.find(
              (item) =>
                item.id === consumer.project_id && item.tenantId === tenant?.id,
            );
            const env = project?.environments?.find(
              (item) => item.id === consumer.environment_id,
            );
            const service = env?.services.find(
              (item) => item.id === consumer.service_id,
            );
            const attach = env?.attaches.find(
              (item) => item.id === consumer.attach_id,
            );
            return (
              <li
                key={consumer.attach_id}
                className="flex flex-wrap items-center gap-x-3 gap-y-1 px-3 py-2"
              >
                {service ? (
                  <span>
                    {tenant?.name} / {project?.name} / {env?.name} /{" "}
                    {service.name}
                  </span>
                ) : (
                  <CompactReference
                    label="Consumer Service"
                    value={consumer.service_id}
                  />
                )}
                {attach ? (
                  <span className="text-muted-foreground">{attach.name}</span>
                ) : (
                  <CompactReference
                    label="Connection"
                    value={consumer.attach_id}
                  />
                )}
              </li>
            );
          })}
        </ul>
      ) : (
        <p className="text-muted-foreground">
          No consumer connections were reported for this review.
        </p>
      )}
    </section>
  );
}

export function BackingInstanceRestore({
  projectId,
  environmentId,
  serviceId,
  runtime,
  point,
  onClose,
}: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  runtime: PostgresVolumeInventory;
  point: { id: string; created_at: string; database?: { family: string } };
  onClose: () => void;
}) {
  const { refreshBackingService } = useStore();
  const [revision, setRevision] = useState(0);
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState<{
    heading: string;
    detail: string;
  } | null>(null);
  const [acknowledged, setAcknowledged] = useState(false);
  const [settings, setSettings] = useState<RestoreSettings>();
  const [draft, setDraft] = useState(emptyPostgresRuntimeDraft);
  const [mountDraft, setMountDraft] = useState<PostgresVolumeDraft>();
  const [editing, setEditing] = useState(false);
  const [settingsError, setSettingsError] = useState("");
  const replay = useRef(new Map<string, string>());
  const path = `/backing-services/${encodeURIComponent(projectId)}/restores`;
  const canEditMounts =
    point.database?.family === "postgres" &&
    (review?.mode ?? runtime.mode) !== undefined;

  function editSettings() {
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
            Leave a setting blank to keep its current value.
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
          <ResourceFormFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => setEditing(false)}
            >
              Cancel
            </Button>
            <Button type="submit">Review restore</Button>
          </ResourceFormFooter>
        </form>
      </ResourceForm>
    );
  }

  if (!review) {
    return (
      <ResourceForm open onOpenChange={onClose}>
        <ResourceFormHeader>
          <ResourceFormTitle>Review instance restore</ResourceFormTitle>
        </ResourceFormHeader>
        {error ? (
          <div role="alert" className="space-y-1 text-sm text-destructive">
            <p className="font-medium">{error.heading}</p>
            <p className="whitespace-pre-line">{error.detail}</p>
          </div>
        ) : (
          <p role="status" className="text-sm text-muted-foreground">
            Loading restore review…
          </p>
        )}
        <ResourceFormFooter>
          <Button type="button" variant="outline" onClick={onClose}>
            Cancel
          </Button>
          {error && (
            <Button
              type="button"
              onClick={() => {
                setError(null);
                setRevision((value) => value + 1);
              }}
            >
              Retry review
            </Button>
          )}
          {error && point.database?.family === "postgres" && (
            <Button type="button" variant="outline" onClick={editSettings}>
              Edit replacement settings
            </Button>
          )}
        </ResourceFormFooter>
      </ResourceForm>
    );
  }

  return (
    <TaskRunnerDialog
      open
      onOpenChange={onClose}
      title="Review instance restore"
      description="Restore all databases, roles and grants in this Backing Service from the selected recovery point."
      type="restore"
      target={environmentId}
      workspace="Backing Service"
      variant="inline"
      runAfter
      destructive
      startLabel="Apply restore"
      startDisabled={!acknowledged}
      onDispatch={apply}
      onSettled={() => refreshBackingService(projectId, environmentId)}
      review={
        <div className="space-y-4 text-sm">
          <dl className="grid gap-3 sm:grid-cols-2">
            <div>
              <dt className="text-muted-foreground">Recovery point captured</dt>
              <dd>{formatTimestamp(point.created_at, "—")}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">
                Database version at capture
              </dt>
              <dd>{review.source_server_version}</dd>
            </div>
          </dl>
          <div className="space-y-1 rounded-lg border border-warning/30 bg-warning/10 p-3">
            <h4 className="font-medium">
              {review.primary_absent
                ? "Restore the missing primary"
                : review.mode === "managed"
                  ? "Managed switchover"
                  : "Maintenance cutover required"}
            </h4>
            <p>
              {review.primary_absent
                ? review.mode === "managed"
                  ? "The previous primary is unavailable. Groundplane restores a replacement from the selected recovery point, then directs the existing Managed endpoint to it."
                  : "The primary is absent. Restore brings up a replacement from the selected recovery point."
                : review.mode === "managed"
                  ? "Groundplane prepares a replacement and switches the existing database endpoint to it. Clients may need to reconnect briefly."
                  : "Groundplane replaces the current primary. Database connections may disconnect during cutover and clients will need to reconnect."}
            </p>
            <p>
              The restored instance does not include writes made after this
              recovery point.
            </p>
          </div>
          {review.config && (
            <PostgresRuntimeConfigDiff
              config={review.config}
              volumeNames={
                new Map(
                  runtime.volumes.map((volume) => [volume.id, volume.slug]),
                )
              }
            />
          )}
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
          <AffectedConsumers consumers={review.affected_consumers} />
          <label className="flex cursor-pointer items-start gap-2">
            <Checkbox
              checked={acknowledged}
              onChange={(event) => setAcknowledged(event.currentTarget.checked)}
            />
            <span>
              {review.primary_absent
                ? "I understand the recovery point’s data cutoff."
                : review.mode === "managed"
                  ? "I understand that clients may reconnect and that data will return to the selected recovery point."
                  : "I understand the maintenance interruption and the recovery point’s data cutoff."}
            </span>
          </label>
        </div>
      }
    />
  );
}
