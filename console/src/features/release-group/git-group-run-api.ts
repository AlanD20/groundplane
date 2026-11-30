import type { components } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";

type Schemas = components["schemas"];
export type GitGroupSourceSelection = Schemas["GitGroupSourceSelection"];
export type GitGroupRunReview = Schemas["GitGroupRunReview"] & {
  sources: NonNullable<Schemas["GitGroupRunReview"]["sources"]>;
};
export type GitGroupRunStatus = Schemas["GitGroupRunStatus"] & {
  members: NonNullable<Schemas["GitGroupRunStatus"]["members"]>;
};

const runsPath = (envId: string, groupId: string) =>
  `/environments/${encodeURIComponent(envId)}/release-groups/${encodeURIComponent(groupId)}/git-runs`;

export function gitGroupIssueText(error: unknown, fallback: string) {
  return error instanceof Error ? error.message : fallback;
}

export async function reviewGitGroupRun(
  envId: string,
  groupId: string,
  sources: GitGroupSourceSelection[],
  signal: AbortSignal,
) {
  const body: Schemas["GitGroupRunSelection"] = { sources };
  const review = await controllerRequest<Schemas["GitGroupRunReview"]>(
    `${runsPath(envId, groupId)}/review`,
    200,
    { method: "POST", body, signal },
  );
  return { ...review, sources: review.sources ?? [] };
}

export function startGitGroupRun(
  envId: string,
  groupId: string,
  body: Schemas["GitGroupRunStart"],
  idempotencyKey: string,
) {
  return controllerRequest<Schemas["GitGroupRunAccepted"]>(
    runsPath(envId, groupId),
    202,
    {
      method: "POST",
      body,
      idempotencyKey,
    },
  );
}

export async function readGitGroupRun(
  envId: string,
  groupId: string,
  runId: string,
  signal: AbortSignal,
) {
  const run = await controllerRequest<Schemas["GitGroupRunStatus"]>(
    `${runsPath(envId, groupId)}/${encodeURIComponent(runId)}`,
    200,
    { signal },
  );
  if (!run.members?.length)
    throw new Error(
      "The Controller did not return the reviewed group members.",
    );
  return { ...run, members: run.members };
}

export function stopGitGroupRun(
  envId: string,
  groupId: string,
  runId: string,
  idempotencyKey: string,
) {
  return controllerRequest<Schemas["GitGroupRunStop"]>(
    `${runsPath(envId, groupId)}/${encodeURIComponent(runId)}/stop`,
    200,
    {
      method: "POST",
      idempotencyKey,
    },
  );
}
