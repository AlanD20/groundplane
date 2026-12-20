import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { DeploymentRun } from "./deployment-run";
import {
  deploymentRunLink,
  deploymentRunParam,
} from "./deployment-run-navigation";
import { EmptyState } from "@/components/common/empty-state";
import { DeploymentGroupRow } from "./deployment-group-row";
import { groupDeployments } from "./deployment-groups";
import { useEffect, useMemo, useRef, type ReactNode } from "react";

import { History } from "lucide-react";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { ResourceTable } from "@/components/common/resource-table";
import {
  Table,
  TableBody,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import type { Environment, Service } from "@/lib/types";
import {
  TablePagination,
  CollectionToolbar,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";

export function ReleasesCard({
  env,
  service: preset,
  actions,
}: {
  env: Environment;
  service?: Pick<Service, "id" | "name">;
  actions?: ReactNode;
}) {
  const [search, setSearch] = useSearchParams();
  const location = useLocation();
  const navigate = useNavigate();
  const run = search.get(deploymentRunParam);
  const showingRun = Boolean(run);
  const navigation = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!showingRun) return;
    navigation.current?.scrollIntoView({ block: "start" });
    navigation.current?.querySelector("button")?.focus({ preventScroll: true });
  }, [showingRun]);
  const query = search.get("deploymentQuery") ?? "";
  const service = preset?.id ?? search.get("deploymentService") ?? "all";
  const state = search.get("deploymentState") ?? "all";
  const strategy = search.get("deploymentStrategy") ?? "all";
  const releases = useMemo(
    () =>
      env.deploys.filter(
        (release) => !preset || release.serviceId === preset.id,
      ),
    [env.deploys, preset?.id],
  );
  const groups = useMemo(() => groupDeployments(releases), [releases]);
  const services = [
    ...new Map(releases.map((release) => [release.serviceId, release.service])),
  ].sort(([, left], [, right]) => left.localeCompare(right));
  const terms = query.trim().toLowerCase().split(/\s+/);
  const setFilter = (key: string, value: string) =>
    setSearch(
      (current) => {
        const next = new URLSearchParams(current);
        if (!value || (value === "all" && key !== "deploymentQuery"))
          next.delete(key);
        else next.set(key, value);
        return next;
      },
      { replace: true },
    );

  const table = useTableView(
    groups.filter((group) =>
      group.releases.some(
        (release) =>
          (service === "all" || release.serviceId === service) &&
          (state === "all" ||
            (state === "serving"
              ? release.status === "active"
              : release.state === state)) &&
          (strategy === "all" || release.strategy === strategy) &&
          terms.every((term) =>
            `${group.taskId} ${release.service} ${release.image} ${release.tag} ${release.digest}`
              .toLowerCase()
              .includes(term),
          ),
      ),
    ),
    {
      when: (group) => Date.parse(group.when) || 0,
      services: (group) =>
        group.releases.map((release) => release.service).join(", "),
      strategy: (group) =>
        group.releases.map((release) => release.strategy).join(", "),
    },
    "when",
    "desc",
    JSON.stringify([env.id, query, service, state, strategy]),
  );
  const listPath = deploymentRunLink(search);
  const href = (group: (typeof groups)[number]) =>
    deploymentRunLink(
      search,
      group.taskId,
      preset ? group.releases[0]?.id : undefined,
    );

  if (run) {
    const index = table.sortedRows.findIndex((group) => group.taskId === run);
    return (
      <div className="min-w-0 space-y-4">
        <div ref={navigation} className="scroll-mt-5">
          <DetailNavigation
            backLabel={
              preset
                ? `Back to ${preset.name} deployments`
                : "Back to deployments"
            }
            onBack={() => {
              if (location.state?.deploymentHistory === listPath) navigate(-1);
              else navigate(listPath, { replace: true });
            }}
            index={index}
            count={table.total}
            onSelect={(next) => {
              const group = table.sortedRows[next];
              if (group)
                navigate(href(group), { replace: true, state: location.state });
            }}
          />
        </div>
        <DeploymentRun
          key={run}
          taskId={run}
          env={env}
          serviceId={preset?.id}
        />
      </div>
    );
  }

  return (
    <Card>
      <CardHeader className="flex-row flex-wrap items-center justify-between gap-2">
        <CardTitle className="flex items-center gap-2">
          <History className="size-4 text-muted-foreground" /> Deployment
          history
        </CardTitle>
        {actions}
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        <CollectionToolbar
          label="Deployments"
          query={query}
          onQueryChange={(value) => setFilter("deploymentQuery", value)}
          onReset={() =>
            setSearch(
              (current) => {
                const next = new URLSearchParams(current);
                next.delete("deploymentQuery");
                next.delete("deploymentState");
                next.delete("deploymentStrategy");
                if (!preset) next.delete("deploymentService");
                return next;
              },
              { replace: true },
            )
          }
          filters={[
            ...(preset
              ? []
              : [
                  {
                    label: "Filter deployments by Service",
                    value: service,
                    searchable: true,
                    onValueChange: (value: string) =>
                      setFilter("deploymentService", value),
                    options: [
                      { value: "all", label: "All Services" },
                      ...services.map(([value, label]) => ({ value, label })),
                    ],
                  },
                ]),
            {
              label: "Filter Service release state",
              value: state,
              onValueChange: (value) => setFilter("deploymentState", value),
              options: [
                { value: "all", label: "All release states" },
                { value: "serving", label: "Serving" },
                ...[...new Set(releases.map((release) => release.state))]
                  .filter((value) => value !== "serving")
                  .sort()
                  .map((value) => ({
                    value,
                    label: value.replaceAll("_", " "),
                  })),
              ],
            },
            {
              label: "Filter deployment strategy",
              value: strategy,
              onValueChange: (value) => setFilter("deploymentStrategy", value),
              options: [
                { value: "all", label: "All strategies" },
                ...["recreate", "blue-green", "rolling"].map((value) => ({
                  value,
                  label: value,
                })),
              ],
            },
          ]}
        />
        {table.total > 0 && (
          <ResourceTable>
            <Table aria-label="Deployment history">
              <TableHeader>
                <TableRow>
                  <TableHead>Deployment</TableHead>
                  <TableSortHead sort={table} field="services">
                    Services
                  </TableSortHead>
                  <TableHead>Status</TableHead>
                  <TableSortHead sort={table} field="strategy">
                    Strategy
                  </TableSortHead>
                  <TableSortHead sort={table} field="when">
                    Requested
                  </TableSortHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {table.rows.map((group) => (
                  <DeploymentGroupRow
                    key={group.taskId}
                    group={group}
                    to={href(group)}
                    historyPath={listPath}
                    showImage={!!preset}
                  />
                ))}
              </TableBody>
            </Table>
          </ResourceTable>
        )}
        {!table.total && (
          <EmptyState
            embedded
            icon={<History />}
            title={
              releases.length ? "No matching deployments" : "No deployments yet"
            }
            description={
              releases.length
                ? "Try another search or filter."
                : "Deploy a Service to see its release history here."
            }
          />
        )}
        <TablePagination table={table} label="Deployments" />
      </CardContent>
    </Card>
  );
}

export function StrategyPill({ strategy }: { strategy: Service["strategy"] }) {
  if (strategy === "blue-green")
    return (
      <span className="inline-flex items-center gap-1.5 rounded-full bg-primary/10 px-2 py-0.5 text-xs text-primary">
        <span className="size-1.5 rounded-full bg-current" /> blue-green
      </span>
    );
  if (strategy === "rolling")
    return (
      <span className="inline-flex items-center gap-1.5 rounded-full bg-warning/10 px-2 py-0.5 text-xs text-warning">
        <span className="size-1.5 rounded-full bg-current" /> rolling
      </span>
    );
  return (
    <span className="inline-flex items-center gap-1.5 rounded-full bg-muted px-2 py-0.5 text-xs text-muted-foreground">
      <span className="size-1.5 rounded-full bg-current" /> recreate
    </span>
  );
}
