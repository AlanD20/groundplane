import { useSearchParams } from "react-router-dom";
import { DeploymentRun } from "./deployment-run";
import {
  deploymentRunLink,
  deploymentRunParam,
} from "./deployment-run-navigation";
import { EmptyState } from "@/components/common/empty-state";
import { DeploymentGroupRow } from "./deployment-group-row";
import { groupDeployments } from "./deployment-groups";
import { useMemo, useState } from "react";
("use client");

import { History } from "lucide-react";
import { Select } from "@/components/ui/select";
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

export function ReleasesCard({ env }: { env: Environment }) {
  const [search] = useSearchParams();
  const run = search.get(deploymentRunParam);
  const [query, setQuery] = useState("");
  const [service, setService] = useState("all");
  const [state, setState] = useState("all");
  const [strategy, setStrategy] = useState("all");
  const groups = useMemo(() => groupDeployments(env.deploys), [env.deploys]);
  const table = useTableView(
    groups.filter((group) =>
      group.releases.some(
        (release) =>
          (service === "all" || release.service === service) &&
          (state === "all" ||
            (state === "serving"
              ? release.status === "active"
              : release.state === state)) &&
          (strategy === "all" || release.strategy === strategy) &&
          `${group.taskId} ${release.service} ${release.image} ${release.tag} ${release.digest}`
            .toLowerCase()
            .includes(query.toLowerCase()),
      ),
    ),
    {
      when: (group) => Date.parse(group.when) || 0,
      services: (group) =>
        new Set(group.releases.map((release) => release.service)).size,
    },
    "when",
    "desc",
    `${env.id}/${query}/${service}/${state}/${strategy}`,
  );
  if (run) return <DeploymentRun key={run} taskId={run} env={env} />;
  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <History className="size-4 text-muted-foreground" /> Deployments
        </CardTitle>
      </CardHeader>
      <CardContent className="flex flex-col gap-3">
        <CollectionToolbar
          label="Deployments"
          query={query}
          onQueryChange={setQuery}
        >
          <Select
            className="min-w-36"
            searchable
            aria-label="Filter deployments by Service"
            value={service}
            onValueChange={setService}
            options={[
              { value: "all", label: "All Services" },
              ...[...new Set(env.deploys.map((release) => release.service))]
                .sort()
                .map((name) => ({ value: name, label: name })),
            ]}
          />
          <Select
            className="min-w-0"
            aria-label="Filter Service release state"
            value={state}
            onValueChange={setState}
            options={[
              { value: "all", label: "All release states" },
              { value: "serving", label: "Serving" },
              ...[...new Set(env.deploys.map((release) => release.state))]
                .filter((value) => value !== "serving")
                .sort()
                .map((value) => ({ value, label: value.replaceAll("_", " ") })),
            ]}
          />
          <Select
            className="min-w-0"
            aria-label="Filter deployment strategy"
            value={strategy}
            onValueChange={setStrategy}
            options={[
              { value: "all", label: "All strategies" },
              ...["recreate", "blue-green", "rolling"].map((value) => ({
                value,
                label: value,
              })),
            ]}
          />
        </CollectionToolbar>
        {(table.total > 0 || env.deploys.length > 0) && (
          <ResourceTable>
            <Table aria-label="Deployment history">
              <TableHeader>
                <TableRow>
                  <TableHead>Deployment</TableHead>
                  <TableSortHead sort={table} field="when">
                    Time
                  </TableSortHead>
                  <TableSortHead sort={table} field="services">
                    Services
                  </TableSortHead>
                  <TableHead>Status</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {table.rows.map((group) => (
                  <DeploymentGroupRow
                    key={group.taskId}
                    group={group}
                    to={deploymentRunLink(search, group.taskId)}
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
              env.deploys.length
                ? "No matching deployments"
                : "No deployments yet"
            }
            description={
              env.deploys.length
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
