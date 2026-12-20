import { ChevronRight, History } from "lucide-react";
import { useEffect, useState } from "react";
import { useLocation, useSearchParams } from "react-router-dom";
import { CompactReference } from "@/components/common/compact-reference";
import { CollectionToolbar } from "@/components/common/table-controls";
import { ResourceTable } from "@/components/common/resource-table";
import { ContextLink } from "@/components/common/context-link";
import { EmptyState } from "@/components/common/empty-state";
import { ImageReference } from "@/components/common/image-reference";
import { PageHeader } from "@/components/common/page-header";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/select";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import type { TaskResponse } from "@/features/task/api";
import { requestDeploymentRun } from "./deployment-run-api";
import { taskFromAPI } from "@/features/task/journal-model";
import { TaskDependencyStatus } from "@/features/task/task-dependency-status";
import { createTaskDetailRefresh } from "@/features/task/task-detail-refresh";
import { TaskExecution } from "@/features/task/task-execution";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import type { Environment } from "@/lib/types";
import {
  deploymentReleaseParam,
  deploymentViewParam,
} from "./deployment-run-navigation";

export function DeploymentRun({
  taskId,
  env,
  serviceId,
}: {
  taskId: string;
  env: Environment;
  serviceId?: string;
}) {
  const params = useRequiredParams("tenant", "project", "env");
  const location = useLocation();
  const [search, setSearch] = useSearchParams();
  const view = search.get(deploymentViewParam);
  const tab = view === "releases" || view === "task" ? view : "operations";
  const setTab = (nextTab: string) =>
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        if (nextTab === "operations") next.delete(deploymentViewParam);
        else next.set(deploymentViewParam, nextTab);
        return next;
      },
      { replace: true, state: location.state },
    );

  const { watchTaskEvents } = useStore();
  const [detail, setDetail] = useState<TaskResponse>();
  const [error, setError] = useState<string>();
  const [releaseQuery, setReleaseQuery] = useState("");
  const [releaseOrder, setReleaseOrder] = useState<"newest" | "oldest">(
    "newest",
  );
  const [loading, setLoading] = useState(true);
  const [reload, setReload] = useState(0);
  const releases = env.deploys.filter((release) => release.taskId === taskId);
  const releaseId = search.get(deploymentReleaseParam);
  const linkedRun = releases.some(
    (release) => !serviceId || release.serviceId === serviceId,
  );
  const basePath = `/t/${params.tenant}/${params.project}/${encodeURIComponent(params.env)}`;
  const releaseList = releases
    .filter((release) => {
      if (serviceId && release.serviceId !== serviceId) return false;
      const status =
        release.status === "active"
          ? "Serving"
          : release.state.replaceAll("_", " ");
      return `${release.service} ${release.image} ${release.tag} ${release.strategy} ${status}`
        .toLowerCase()
        .includes(releaseQuery.trim().toLowerCase());
    })
    .sort((left, right) => {
      const difference =
        (Date.parse(right.when) || 0) - (Date.parse(left.when) || 0);
      return (
        (releaseOrder === "newest" ? difference : -difference) ||
        left.service.localeCompare(right.service) ||
        left.id.localeCompare(right.id)
      );
    });

  useEffect(() => {
    if (!linkedRun) return;
    const controller = new AbortController();
    let stopEvents = () => {};
    const refresh = createTaskDetailRefresh(async () => {
      try {
        const next = await requestDeploymentRun(taskId, controller.signal);
        if (controller.signal.aborted) return;
        setDetail(next);
        setError(undefined);
        if (next.task.finished_at) {
          refresh.stop();
          stopEvents();
        }
      } catch (cause) {
        if (!controller.signal.aborted) {
          setError(
            cause instanceof Error
              ? cause.message
              : "Unable to load deployment execution",
          );
        }
      } finally {
        if (!controller.signal.aborted) setLoading(false);
      }
    }, 2000);
    stopEvents = watchTaskEvents(taskId, refresh.invalidate, () => {
      // Keep the last snapshot visible while fallback reads reconnect.
    });
    void refresh.start();
    return () => {
      controller.abort();
      refresh.stop();
      stopEvents();
    };
  }, [linkedRun, reload, taskId, watchTaskEvents]);

  const task = detail?.task;
  function loadLatest() {
    setError(undefined);
    setReload((value) => value + 1);
  }

  const counts = task?.counts;
  const summary =
    counts &&
    (
      [
        ["Succeeded", counts.succeeded],
        ["Running", counts.running],
        ["Queued", counts.ready + counts.assigned + counts.waiting],
        ["Failed", counts.failed],
        ["Needs attention", counts.attention],
        ["Cancelled", counts.cancelled],
        ["Superseded", counts.superseded],
      ] as const
    ).filter(([, count]) => count > 0);

  return (
    <div className="min-w-0 space-y-5">
      <PageHeader
        eyebrow={`Deployment run · ${env.name}`}
        title={linkedRun && task ? taskFromAPI(task).title : "Deployment run"}
        icon={<History />}
        actions={
          linkedRun &&
          task && <TaskLink taskId={taskId}>Open full Task</TaskLink>
        }
        meta={
          linkedRun &&
          task && (
            <>
              <StatusBadge status={task.status} />
              <span>
                Requested {formatTimestamp(task.created_at, "Time unavailable")}
              </span>
              {task.finished_at && (
                <span>
                  Finished{" "}
                  {formatTimestamp(task.finished_at, "Time unavailable", {
                    seconds: true,
                  })}
                </span>
              )}
            </>
          )
        }
      />
      {!linkedRun ? (
        <EmptyState icon={<History />} title="Deployment run not found" />
      ) : (
        <>
          {summary && summary.length > 0 && (
            <ul
              aria-label="Operation results"
              className="flex flex-wrap gap-x-6 gap-y-2 rounded-xl border border-border bg-card px-4 py-3 text-sm"
            >
              {summary.map(([label, count]) => (
                <li key={label} className="text-muted-foreground">
                  <strong className="font-semibold tabular-nums text-foreground">
                    {count}
                  </strong>{" "}
                  {label}
                </li>
              ))}
            </ul>
          )}
          {error && (
            <div
              role="alert"
              className="flex flex-wrap items-center gap-3 text-sm text-destructive"
            >
              <p>{error}</p>
              <Button size="sm" variant="outline" onClick={loadLatest}>
                Reload latest
              </Button>
            </div>
          )}
          {loading && !detail && (
            <EmptyState
              loading
              icon={<History />}
              title="Loading deployment run"
            />
          )}
          <Tabs value={tab} onValueChange={setTab} className="space-y-4">
            <TabsList aria-label="Deployment run views">
              <TabsTab value="operations">Operations</TabsTab>
              <TabsTab value="releases">Service releases</TabsTab>
              <TabsTab value="task">Task</TabsTab>
            </TabsList>
            <TabsPanel value="operations" keepMounted>
              {detail && (
                <TaskExecution
                  detail={detail}
                  onChanged={loadLatest}
                  deployment={{ serviceId }}
                />
              )}
            </TabsPanel>
            <TabsPanel value="releases" keepMounted>
              <Card>
                <CardHeader>
                  <CardTitle id="deployment-service-releases">
                    Service releases
                  </CardTitle>
                  <CollectionToolbar
                    query={releaseQuery}
                    onQueryChange={setReleaseQuery}
                    label="service releases"
                  >
                    <Select
                      aria-label="Service release order"
                      className="w-36"
                      value={releaseOrder}
                      options={[
                        { value: "newest", label: "Newest first" },
                        { value: "oldest", label: "Oldest first" },
                      ]}
                      onValueChange={(value) =>
                        setReleaseOrder(
                          value === "oldest" ? "oldest" : "newest",
                        )
                      }
                    />
                  </CollectionToolbar>
                </CardHeader>
                {releaseList.length ? (
                  <CardContent>
                    <ResourceTable>
                      <Table
                        aria-labelledby="deployment-service-releases"
                        className="min-w-[34rem]"
                      >
                        <TableHeader>
                          <TableRow>
                            <TableHead className="w-[30%] px-2 sm:px-5">
                              Service
                            </TableHead>
                            <TableHead className="w-[27%] px-2 sm:px-5">
                              Image
                            </TableHead>
                            <TableHead className="w-[22%] px-2 sm:px-5">
                              Strategy
                            </TableHead>
                            <TableHead className="px-2 sm:px-5">
                              Status
                            </TableHead>
                          </TableRow>
                        </TableHeader>
                        <TableBody>
                          {releaseList.map((release) => (
                            <TableRow key={release.id}>
                              <TableCell className="px-2 py-3 sm:px-5">
                                <ContextLink
                                  to={`${basePath}/releases/${release.id}${serviceId ? `?service=${serviceId}` : ""}`}
                                  returnLabel="deployment run"
                                  className="inline-flex max-w-full items-center gap-1 rounded-sm font-medium text-primary hover:underline focus-visible:outline-2 focus-visible:outline-ring selection-surface"
                                  aria-current={
                                    release.id === releaseId
                                      ? "true"
                                      : undefined
                                  }
                                >
                                  <span className="min-w-0 [overflow-wrap:anywhere]">
                                    {release.service}
                                  </span>
                                  <ChevronRight
                                    aria-hidden
                                    className="size-3.5 shrink-0"
                                  />
                                </ContextLink>
                              </TableCell>
                              <TableCell className="px-2 py-3 font-mono text-xs text-muted-foreground [overflow-wrap:anywhere] sm:px-5">
                                <ImageReference
                                  value={release.image}
                                  tagOnly
                                  details
                                />
                              </TableCell>
                              <TableCell className="px-2 py-3 text-xs capitalize [overflow-wrap:anywhere] sm:px-5">
                                {release.strategy}
                              </TableCell>
                              <TableCell className="px-2 py-3 sm:px-5">
                                <StatusBadge
                                  status={
                                    release.status === "active"
                                      ? "succeeded"
                                      : release.state
                                  }
                                  label={
                                    release.status === "active"
                                      ? "Serving"
                                      : release.state.replaceAll("_", " ")
                                  }
                                  className="items-baseline whitespace-normal [overflow-wrap:anywhere] [&>span]:shrink-0"
                                />
                              </TableCell>
                            </TableRow>
                          ))}
                        </TableBody>
                      </Table>
                    </ResourceTable>
                  </CardContent>
                ) : (
                  <p
                    role="status"
                    className="px-5 py-4 text-sm text-muted-foreground"
                  >
                    No service releases match your search.
                  </p>
                )}
              </Card>
            </TabsPanel>
            <TabsPanel value="task">
              {task && (
                <Card>
                  <CardHeader>
                    <CardTitle>Deployment Task</CardTitle>
                  </CardHeader>
                  <CardContent className="space-y-4">
                    <CompactReference label="Task ID" value={taskId} />
                    <dl className="grid gap-3 text-sm sm:grid-cols-2">
                      <div>
                        <dt className="text-muted-foreground">Requested by</dt>
                        <dd className="break-words">
                          {task.actor || "Not recorded"}
                        </dd>
                      </div>
                      <div>
                        <dt className="text-muted-foreground">Environment</dt>
                        <dd className="break-words">{env.name}</dd>
                      </div>
                    </dl>
                    <TaskDependencyStatus task={task} />
                  </CardContent>
                </Card>
              )}
            </TabsPanel>
          </Tabs>
        </>
      )}
    </div>
  );
}
