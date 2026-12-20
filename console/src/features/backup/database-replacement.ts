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
