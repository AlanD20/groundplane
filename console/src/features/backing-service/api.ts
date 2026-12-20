import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";

type GeneratedCreate =
  operations["backing-service.create"]["requestBody"]["content"]["application/json"];
type CreateBase = Omit<
  GeneratedCreate,
  "adapter" | "adapter_version" | "authentication" | "image" | "hooks"
>;
export type BackingHooks = NonNullable<GeneratedCreate["hooks"]>;
export type BackingConnectionMode = NonNullable<
  GeneratedCreate["connection_mode"]
>;

export type BackingServiceCreateRequest = CreateBase &
  (
    | {
        adapter: "postgres" | "mysql";
        adapter_version: string;
        authentication?: never;
        image?: string;
      }
    | {
        adapter: "valkey";
        adapter_version: string;
        authentication: "username_password" | "password" | "none";
        image?: string;
      }
    | {
        adapter: "custom";
        adapter_version?: never;
        image: string;
        authentication?: never;
        hooks?: BackingHooks;
      }
  );

export type BackingAdapterCatalog =
  operations["backing-service.adapters"]["responses"][200]["content"]["application/json"];

export type BackingServiceCreateAccepted =
  operations["backing-service.create"]["responses"][202]["content"]["application/json"];

export type BackingPostgresRuntimeSettings =
  operations["backing-service.runtime-settings.get"]["responses"][200]["content"]["application/json"];

export function getRuntimeSettings(projectId: string, signal?: AbortSignal) {
  return controllerRequest<BackingPostgresRuntimeSettings>(
    `/backing-services/${encodeURIComponent(projectId)}/runtime-settings`,
    200,
    { signal },
  );
}

export function saveRuntimeSettings(
  projectId: string,
  revision: string,
  settings: BackingPostgresRuntimeSettings["settings"],
  idempotencyKey: string,
) {
  return controllerRequest<
    operations["backing-service.runtime-settings.save"]["responses"][200]["content"]["application/json"]
  >(
    `/backing-services/${encodeURIComponent(projectId)}/runtime-settings`,
    200,
    { method: "PUT", body: { revision, settings }, idempotencyKey },
  );
}

type RuntimeChangeReview = operations["backing-service.runtime-change.review"];
type RuntimeChangeApply = operations["backing-service.runtime-change.apply"];

export type BackingPostgresRuntimeChangeReviewRequest =
  RuntimeChangeReview["requestBody"]["content"]["application/json"];
export type BackingPostgresRuntimeChangeReview =
  RuntimeChangeReview["responses"][200]["content"]["application/json"];
export type BackingPostgresRuntimeChangeApplyRequest =
  RuntimeChangeApply["requestBody"]["content"]["application/json"];
export type BackingPostgresRuntimeChangeAccepted =
  RuntimeChangeApply["responses"][202]["content"]["application/json"];

function runtimeChangesPath(projectId: string) {
  return `/backing-services/${encodeURIComponent(projectId)}/runtime-changes`;
}

export function reviewBackingPostgresRuntimeChange(
  projectId: string,
  body: BackingPostgresRuntimeChangeReviewRequest,
  signal: AbortSignal,
) {
  return controllerRequest<BackingPostgresRuntimeChangeReview>(
    `${runtimeChangesPath(projectId)}/review`,
    200,
    { method: "POST", readOnlyPost: true, body, signal },
  );
}

export function applyBackingPostgresRuntimeChange(
  projectId: string,
  body: BackingPostgresRuntimeChangeApplyRequest,
  idempotencyKey: string,
  signal: AbortSignal,
) {
  return controllerRequest<BackingPostgresRuntimeChangeAccepted>(
    runtimeChangesPath(projectId),
    202,
    { method: "POST", body, idempotencyKey, signal },
  );
}

type ManagedAdoptionReview =
  operations["backing-service.postgres-managed-adoption.review"];
type ManagedAdoptionApply =
  operations["backing-service.postgres-managed-adoption.apply"];

export type BackingPostgresManagedAdoptionReview =
  ManagedAdoptionReview["responses"][200]["content"]["application/json"];
export type BackingPostgresManagedAdoptionApplyRequest =
  ManagedAdoptionApply["requestBody"]["content"]["application/json"];
type BackingPostgresManagedAdoptionAccepted =
  ManagedAdoptionApply["responses"][202]["content"]["application/json"];

function managedAdoptionPath(projectId: string) {
  return `/backing-services/${encodeURIComponent(projectId)}/postgres-managed-adoption`;
}

export function reviewBackingPostgresManagedAdoption(
  projectId: string,
  signal: AbortSignal,
) {
  return controllerRequest<BackingPostgresManagedAdoptionReview>(
    `${managedAdoptionPath(projectId)}/review`,
    200,
    { method: "POST", readOnlyPost: true, signal },
  );
}

export function applyBackingPostgresManagedAdoption(
  projectId: string,
  body: BackingPostgresManagedAdoptionApplyRequest,
  idempotencyKey: string,
  signal: AbortSignal,
) {
  return controllerRequest<BackingPostgresManagedAdoptionAccepted>(
    managedAdoptionPath(projectId),
    202,
    { method: "POST", body, idempotencyKey, signal },
  );
}
