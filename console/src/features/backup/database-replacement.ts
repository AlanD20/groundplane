import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import type { Attach, Environment } from "@/lib/types";
import type { RecoveryPoint } from "./types";

type ReviewOperation =
  operations["backing-service.database-replacement.review"];
type ApplyOperation = operations["backing-service.database-replacement.apply"];
type DatabaseReplacementSource =
  ReviewOperation["requestBody"]["content"]["application/json"];
export type DatabaseReplacementReview =
  ReviewOperation["responses"][200]["content"]["application/json"];
type DatabaseReplacementApply =
  ApplyOperation["requestBody"]["content"]["application/json"];
type DatabaseReplacementAccepted =
  ApplyOperation["responses"][202]["content"]["application/json"];

export type DatabaseReplacementEndpoints = {
  review(
    projectId: string,
    source: DatabaseReplacementSource,
    signal: AbortSignal,
  ): Promise<DatabaseReplacementReview>;
  apply(
    projectId: string,
    body: DatabaseReplacementApply,
    idempotencyKey: string,
  ): Promise<DatabaseReplacementAccepted>;
};

export const controllerDatabaseReplacement: DatabaseReplacementEndpoints = {
  review(projectId, body, signal) {
    return controllerRequest<DatabaseReplacementReview>(
      `/backing-services/${encodeURIComponent(projectId)}/database-replacements/review`,
      200,
      { method: "POST", readOnlyPost: true, body, signal },
    );
  },
  apply(projectId, body, idempotencyKey) {
    return controllerRequest<DatabaseReplacementAccepted>(
      `/backing-services/${encodeURIComponent(projectId)}/database-replacements`,
      202,
      { method: "POST", body, idempotencyKey },
    );
  },
};

export function databaseReplacementTarget(
  env: Environment,
  point: RecoveryPoint,
): Attach | undefined {
  if (point.sourceKind !== "attach" || point.database?.family !== "postgres")
    return undefined;
  return env.attaches.find(
    (attach) =>
      attach.id === point.targetId &&
      attach.backingProjectId &&
      attach.backingServiceId,
  );
}

export async function reviewReplacement(
  endpoints: DatabaseReplacementEndpoints,
  env: Environment,
  point: RecoveryPoint,
  target: Attach,
  signal: AbortSignal,
) {
  const projectId = target.backingProjectId,
    serviceId = target.backingServiceId;
  const source = {
    source_environment_id: env.id,
    source_id: point.sourceId,
    recovery_point_id: point.id,
  };
  const response = await endpoints.review(projectId, source, signal);
  if (
    response.backing_project_id !== projectId ||
    response.backing_service_id !== serviceId ||
    response.source_project_id !== env.projectId ||
    response.source_environment_id !== source.source_environment_id ||
    response.source_id !== source.source_id ||
    response.recovery_point_id !== source.recovery_point_id ||
    !validReview(response)
  ) {
    throw new Error(
      "The Controller returned an incomplete or mismatched replacement review.",
    );
  }
  return response;
}

function validReview(review: DatabaseReplacementReview) {
  return (
    (review.mode === "direct" || review.mode === "managed") &&
    review.maintenance === (review.mode === "direct") &&
    Boolean(
      review.review_id &&
      review.approval_sha256 &&
      review.exclusions_id &&
      review.exclusions_sha256 &&
      review.selected_database &&
      review.candidate_image &&
      review.recovery_format &&
      review.prior_volume_id &&
      review.candidate_volume_id &&
      review.prior_volume_id !== review.candidate_volume_id,
    ) &&
    Array.isArray(review.affected_consumers) &&
    Array.isArray(review.databases) &&
    review.databases.filter(
      (database) => database.change === "restore_from_point",
    ).length === 1 &&
    review.databases.some(
      (database) =>
        database.change === "restore_from_point" &&
        database.database === review.selected_database,
    ) &&
    review.databases.every(
      (database) =>
        (database.change === "restore_from_point" ||
          database.change === "remove") &&
        Boolean(database.database) &&
        Array.isArray(database.retained_consumer_attach_ids) &&
        Array.isArray(database.excluded_consumer_attach_ids),
    )
  );
}
