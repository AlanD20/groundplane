import type { components, operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";

type Schemas = components["schemas"];
export type PreviewDraft = Schemas["ProjectPreviewPolicyDraft"];
export type PreviewPolicy = Schemas["ProjectPreviewPolicy"];
export type PreviewPolicyState = Schemas["ProjectPreviewPolicyState"];
export type PreviewReview = Schemas["ProjectPreviewPolicyReview"];
export type PreviewStatus = Schemas["ProjectPreviewStatus"];
export type PreviewCleanupAvailability =
  Schemas["ProjectPreviewCleanupAvailability"];
export type PreviewCleanupReview = Schemas["ProjectPreviewCleanupReview"];
export type PreviewSource =
  operations["project-preview.status"]["parameters"]["query"];

const projectPath = (projectId: string) =>
  `/projects/${encodeURIComponent(projectId)}/preview`;

export function readPreviewPolicy(projectId: string, signal: AbortSignal) {
  return controllerRequest<PreviewPolicyState>(
    `${projectPath(projectId)}/policy`,
    200,
    { signal },
  );
}

export function reviewPreviewPolicy(
  projectId: string,
  revision: number,
  draft: PreviewDraft,
  signal: AbortSignal,
) {
  return controllerRequest<PreviewReview>(
    `${projectPath(projectId)}/policy/review`,
    200,
    {
      method: "POST",
      body: draft,
      ifMatch: JSON.stringify(String(revision)),
      readOnlyPost: true,
      signal,
    },
  );
}

export function applyPreviewPolicy(
  projectId: string,
  review: PreviewReview,
  key: string,
) {
  const { policy } = review;
  const body = {
    policy: {
      connection_scope_kind: policy.connection_scope_kind,
      connection_id: policy.connection_id,
      repository_id: policy.repository_id,
      base_ref: policy.base_ref,
      preset_id: policy.preset_id,
      ...(policy.preset ? { preset: policy.preset } : {}),
      hostname_suffix: policy.hostname_suffix,
      cidr_pool: policy.cidr_pool,
      quota: policy.quota,
      workflow_id: policy.workflow_id,
      workflow_ref: policy.workflow_ref,
      workflow_commit: policy.workflow_commit,
      dockerfile: policy.dockerfile,
      build_context: policy.build_context,
      runner_label: policy.runner_label,
      ...(policy.runtime_secret_names
        ? { runtime_secret_names: policy.runtime_secret_names }
        : {}),
      ...(policy.runner_group ? { runner_group: policy.runner_group } : {}),
      ...(policy.runner_group_id
        ? { runner_group_id: policy.runner_group_id }
        : {}),
    },
    review_id: review.review_id,
  } satisfies Schemas["ProjectPreviewPolicyApply"];
  return controllerRequest<PreviewPolicyState>(
    `${projectPath(projectId)}/policy`,
    200,
    {
      method: "PUT",
      body,
      ifMatch: JSON.stringify(String(review.revision)),
      idempotencyKey: key,
    },
  );
}

export function disablePreviewPolicy(
  projectId: string,
  revision: number,
  key: string,
) {
  return controllerRequest<PreviewPolicyState>(
    `${projectPath(projectId)}/policy`,
    200,
    {
      method: "DELETE",
      ifMatch: JSON.stringify(String(revision)),
      idempotencyKey: key,
    },
  );
}

export function readPreviewStatus(
  projectId: string,
  pullRequest: number,
  source: PreviewSource,
  signal: AbortSignal,
) {
  return controllerRequest<PreviewStatus>(
    previewSourcePath(projectId, pullRequest, source),
    200,
    { signal },
  );
}

function previewSourcePath(
  projectId: string,
  pullRequest: number,
  source: PreviewSource,
  suffix = "",
) {
  const query = new URLSearchParams({
    connection_scope_kind: source.connection_scope_kind,
    connection_id: source.connection_id,
    repository_id: String(source.repository_id),
    installation_id: String(source.installation_id),
  });
  return `${projectPath(projectId)}/pull-requests/${pullRequest}${suffix}?${query}`;
}

export function reviewPreviewCleanup(
  projectId: string,
  pullRequest: number,
  source: PreviewSource,
  revision: number,
  signal: AbortSignal,
) {
  return controllerRequest<PreviewCleanupReview>(
    previewSourcePath(projectId, pullRequest, source, "/cleanup-retry"),
    200,
    { ifMatch: JSON.stringify(String(revision)), signal },
  );
}

export function retryPreviewCleanup(
  projectId: string,
  pullRequest: number,
  source: PreviewSource,
  review: PreviewCleanupReview,
  key: string,
) {
  return controllerRequest<Schemas["ProjectPreviewCleanupRetryReceipt"]>(
    previewSourcePath(projectId, pullRequest, source, "/cleanup-retry"),
    200,
    {
      method: "POST",
      ifMatch: JSON.stringify(String(review.revision)),
      body: {
        review_id: review.review_id,
      } satisfies Schemas["ProjectPreviewCleanupRetryRequest"],
      idempotencyKey: key,
    },
  );
}
