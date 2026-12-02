import type { operations } from "@/lib/api.generated";
import type { DeployRecord, Environment, Service } from "@/lib/types";
import { controllerRequest } from "@/lib/controller-json-request";
import { recordedImageTag } from "@/lib/image-reference";
import { releaseFromAPI } from "@/features/service/api";

export type ReleasePageResponse =
  operations["release.list"]["responses"][200]["content"]["application/json"];
export type ReleaseDetailResponse =
  operations["release.show"]["responses"][200]["content"]["application/json"];

export async function listAllReleases(
  environmentId: string,
  services: Service[],
  signal?: AbortSignal,
): Promise<DeployRecord[]> {
  const releases: DeployRecord[] = [];
  let cursor = "";
  do {
    const query = new URLSearchParams({
      environment_id: environmentId,
      limit: "200",
    });
    if (cursor) query.set("cursor", cursor);
    const page = await controllerRequest<ReleasePageResponse>(
      `/releases?${query}`,
      200,
      { signal },
    );
    releases.push(
      ...(page.items ?? []).map((release) => releaseFromAPI(release, services)),
    );
    cursor = page.next_cursor ?? "";
  } while (cursor);
  return releases;
}

export function projectReleaseSummary(
  deploys: DeployRecord[],
): Pick<Environment, "release" | "previousRelease" | "lastDeployAt"> {
  const imageLabel = (deploy: DeployRecord) =>
    recordedImageTag(deploy.image) ?? deploy.image;
  const activeImages = [
    ...new Set(
      deploys.filter((deploy) => deploy.status === "active").map(imageLabel),
    ),
  ];
  const previousImages = [
    ...new Set(
      deploys
        .filter(
          (deploy) =>
            deploy.state === "completed" &&
            deploy.status === "superseded" &&
            !activeImages.includes(imageLabel(deploy)),
        )
        .map(imageLabel),
    ),
  ];
  const latest = deploys.reduce<DeployRecord | undefined>(
    (current, candidate) =>
      !current || candidate.when > current.when ? candidate : current,
    undefined,
  );
  return {
    release:
      activeImages.length === 0
        ? "none"
        : activeImages.length === 1
          ? activeImages[0]
          : "mixed",
    previousRelease:
      previousImages.length === 1 ? previousImages[0] : undefined,
    lastDeployAt: latest?.when ?? "never",
  };
}

export function fetchReleaseDetail(
  id: string,
  signal?: AbortSignal,
): Promise<ReleaseDetailResponse> {
  return controllerRequest<ReleaseDetailResponse>(
    `/releases/${encodeURIComponent(id)}`,
    200,
    { signal },
  );
}
