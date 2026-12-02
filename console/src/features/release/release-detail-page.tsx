import type { Environment } from "@/lib/types";
import {
  deploymentRunLink,
  deploymentRunParam,
} from "./deployment-run-navigation";
import { subscribeTerminalTasks } from "@/features/task/task-observation";
import { gitHubUrl } from "@/features/git-delivery/github-url";
import { workspaceSectionClassName } from "@/components/common/workspace-section";
import { CompactReference } from "@/components/common/compact-reference";
("use client");

import { EmptyState } from "@/components/common/empty-state";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { ImageReference } from "@/components/common/image-reference";
import { MetaPill } from "@/components/common/meta-pill";
import { PageHeader } from "@/components/common/page-header";
import { TaskLink } from "@/components/common/task-link";
import { Badge } from "@/components/ui/badge";
import { buttonVariants } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { ArrowLeft, History } from "lucide-react";
import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { fetchReleaseDetail, type ReleaseDetailResponse } from "./api";

export default function ReleaseDetailPage() {
  const params = useRequiredParams("tenant", "project", "env", "id");
  const store = useStore();
  const [search] = useSearchParams();
  const environment = store.getEnvironment(
    params.tenant,
    params.project,
    params.env,
  );
  const originService = environment?.services.find(
    (service) => service.id === search.get("service"),
  );
  const basePath = `/t/${params.tenant}/${params.project}/${encodeURIComponent(params.env)}`;
  const returnTo = search.get("returnTo");
  const fromRun =
    search.get("returnLabel") === "deployment run" &&
    returnTo?.startsWith(`${basePath}?`) &&
    new URLSearchParams(returnTo.slice(basePath.length)).has(
      deploymentRunParam,
    );
  const listPath = originService
    ? `${basePath}?view=overview&service=${originService.id}&serviceTab=releases`
    : `${basePath}?view=operations&panel=releases`;

  if (!environment) {
    return (
      <ResourceLookupState
        icon={<History />}
        resource="Environment"
        loading={store.tenantsLoading || store.projectsLoading}
        error={store.tenantError ?? store.projectError}
        description={`${params.tenant}/${params.project}/${params.env}`}
      />
    );
  }

  return (
    <ReleaseDetails
      key={params.id}
      id={params.id}
      environment={environment}
      listPath={listPath}
      originName={originService?.name}
      fromRun={Boolean(fromRun)}
    />
  );
}

function ReleaseDetails({
  id,
  environment,
  listPath,
  originName,
  fromRun,
}: {
  id: string;
  environment: Environment;
  listPath: string;
  originName?: string;
  fromRun: boolean;
}) {
  const [release, setRelease] = useState<ReleaseDetailResponse | null>(null);
  const [error, setError] = useState<{
    message: string;
    notFound: boolean;
  } | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    setRelease(null);
    setError(null);
    let version = 0;
    const refresh = () => {
      const requestVersion = ++version;
      void fetchReleaseDetail(id, controller.signal)
        .then((next) => {
          if (!controller.signal.aborted && requestVersion === version) {
            setRelease(next);
            setError(null);
          }
        })
        .catch((cause: unknown) => {
          if (!controller.signal.aborted && requestVersion === version)
            setError({
              message:
                cause instanceof Error
                  ? cause.message
                  : "Deployment could not be refreshed",
              notFound:
                cause instanceof ControllerRequestError && cause.status === 404,
            });
        });
    };
    refresh();
    const unsubscribe = subscribeTerminalTasks(({ task }) => {
      if (task.scope.environment_id === environment.id) refresh();
    });
    return () => {
      controller.abort();
      unsubscribe();
    };
  }, [id, environment.id]);

  if (error && !release) {
    return (
      <ResourceLookupState
        icon={<History />}
        resource="Release"
        error={error && !error.notFound ? error.message : undefined}
        description={error?.message ?? `${id} is outside this environment.`}
        action={
          <Link
            to={listPath}
            className={buttonVariants({ variant: "outline" })}
          >
            <ArrowLeft aria-hidden className="size-4" /> Back to deployments
          </Link>
        }
      />
    );
  }
  if (!release)
    return <EmptyState loading icon={<History />} title="Loading release" />;
  if (release.environment_id !== environment.id) {
    return (
      <EmptyState
        icon={<History />}
        title="Release not found"
        description={`${id} is outside this environment.`}
        action={
          <Link
            to={listPath}
            className={buttonVariants({ variant: "outline" })}
          >
            <ArrowLeft aria-hidden className="size-4" /> Back to deployments
          </Link>
        }
      />
    );
  }
  const [path, query] = listPath.split("?");
  const runPath =
    path +
    deploymentRunLink(
      new URLSearchParams(query),
      release.originating_task_id,
      originName ? release.id : undefined,
    );
  const service = environment.services.find(
    (candidate) => candidate.id === release.service_id,
  );
  const monitoring = new URLSearchParams({
    view: "overview",
    service: release.service_id,
    serviceTab: "monitoring",
  });
  const publicRoutes = release.serving
    ? environment.routes.filter(
        (route) =>
          route.targetServiceId === release.service_id &&
          route.exposure === "public",
      )
    : [];
  const provenance = release.git_provenance;
  const buildUrl = gitHubUrl(provenance?.github_url);
  return (
    <div className="flex flex-col gap-6">
      <PageHeader
        eyebrow={
          fromRun ? (
            "Service release"
          ) : (
            <Link
              to={listPath}
              className="inline-flex items-center gap-1 hover:text-foreground"
            >
              <ArrowLeft className="size-3" /> {originName ?? environment.name}{" "}
              deployments
            </Link>
          )
        }
        title={service?.name ?? release.service_id}
        icon={<History />}
        meta={
          <>
            <MetaPill>
              <ImageReference value={release.image} tagOnly />
            </MetaPill>
            <MetaPill>{release.state}</MetaPill>
            <MetaPill>{release.strategy}</MetaPill>
            <MetaPill>{release.operation_kind}</MetaPill>
          </>
        }
        actions={
          !fromRun && (
            <Link
              to={runPath}
              className={buttonVariants({ variant: "outline", size: "sm" })}
            >
              View deployment run
            </Link>
          )
        }
      />
      <div className="grid gap-4 lg:grid-cols-2">
        <Card>
          <CardHeader>
            <CardTitle>Image & configuration</CardTitle>
          </CardHeader>
          <CardContent className="space-y-0 divide-y divide-border text-sm [&>p]:py-4 [&>div]:py-4">
            <p>
              <span className="text-muted-foreground">Image</span>
              <br />
              <ImageReference value={release.image} details />
            </p>
            <p>
              <span className="text-muted-foreground">Digest</span>
              <br />
              {release.digest ? (
                <CompactReference
                  label="image digest"
                  value={release.digest}
                  hideLabel
                />
              ) : (
                <span className="text-xs text-muted-foreground">
                  No registry digest recorded
                </span>
              )}
            </p>
            {release.promotion_source_release_id && (
              <div className="space-y-1">
                <p className="text-muted-foreground">Promoted from Release</p>
                <CompactReference value={release.promotion_source_release_id} />
              </div>
            )}
            <p>
              <span className="text-muted-foreground">Render input</span>
              <br />
              <span className="break-all font-mono text-xs">
                {release.render_input_digest}
              </span>
            </p>
          </CardContent>
        </Card>
        <Card>
          <CardHeader>
            <CardTitle>Execution</CardTitle>
          </CardHeader>
          <CardContent className="space-y-0 divide-y divide-border text-sm [&>p]:py-4 [&>div]:py-4">
            <div className="flex gap-2">
              <Badge variant={release.serving ? "success" : "outline"}>
                {release.serving ? "serving" : "not serving"}
              </Badge>
              <Badge
                variant={release.current_successful ? "success" : "outline"}
              >
                {release.current_successful ? "rollback source" : "historical"}
              </Badge>
            </div>
            <p>
              <span className="text-muted-foreground">Operation</span>
              <br />
              <span className="break-all font-mono text-xs">
                {release.operation_id}
              </span>
            </p>
            <p>
              <span className="text-muted-foreground">Originating task</span>
              <br />
              <TaskLink taskId={release.originating_task_id}>
                Inspect Task
              </TaskLink>
            </p>
            {provenance && (
              <div className="space-y-2">
                <p className="font-medium">GitHub build</p>
                <CompactReference
                  label="Source commit"
                  value={provenance.commit}
                />
                <CompactReference
                  label="Build image digest"
                  value={provenance.image_digest}
                />
                <div className="flex flex-wrap gap-x-4 gap-y-1">
                  {buildUrl && (
                    <a
                      href={buildUrl}
                      target="_blank"
                      rel="noreferrer"
                      className="text-primary underline underline-offset-4"
                    >
                      View build on GitHub
                    </a>
                  )}
                  {provenance.fetch_task_id && (
                    <TaskLink taskId={provenance.fetch_task_id}>
                      Fetch task
                    </TaskLink>
                  )}
                </div>
              </div>
            )}
            {release.serving && service && (
              <div className="space-y-3">
                <Link
                  to={`${path}?${monitoring}`}
                  className="text-primary underline underline-offset-4"
                >
                  View current service monitoring
                </Link>
                {publicRoutes.length > 0 && (
                  <div className="space-y-1">
                    <Link
                      to={`${path}?view=network&panel=routes`}
                      className="text-primary underline underline-offset-4"
                    >
                      Configured public routes
                    </Link>
                    <ul className="space-y-1 font-mono text-xs">
                      {publicRoutes.map((route) => {
                        const address = `${route.host}${route.path}`;
                        return (
                          <li key={route.id} className="break-all">
                            {route.path.endsWith("*") ? (
                              address
                            ) : (
                              <a
                                className="underline underline-offset-4"
                                href={`https://${address}`}
                                target="_blank"
                                rel="noreferrer"
                              >
                                {address}
                              </a>
                            )}
                          </li>
                        );
                      })}
                    </ul>
                  </div>
                )}
              </div>
            )}
          </CardContent>
        </Card>
      </div>
      <div className={workspaceSectionClassName(false, "space-y-3")}>
        <CompactReference value={release.id} />
      </div>
      {error && (
        <p role="alert" className="text-sm text-destructive">
          Showing the last loaded deployment. Refresh failed: {error.message}
        </p>
      )}
    </div>
  );
}
