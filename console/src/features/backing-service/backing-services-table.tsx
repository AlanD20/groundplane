import { connectionAddress } from "@/features/attach/connection-summary";
import { Select } from "@/components/ui/select";
import { CopyButton } from "@/components/common/copy-button";
import { ImageReference } from "@/components/common/image-reference";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import { StatusBadge } from "@/components/common/status-badge";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { serviceObservationState } from "@/features/service/service-observation";
import { useStore } from "@/lib/store";
import { valkeyAuthenticationDetails } from "@/lib/valkey-authentication";
import { useState } from "react";
import { Link } from "react-router-dom";

export function BackingServicesTable({ now }: { now: number }) {
  const store = useStore();
  const [query, setQuery] = useState("");
  const [mode, setMode] = useState("all");
  const [engine, setEngine] = useState("all");
  const needle = query.trim().toLowerCase();
  const engines = new Set(
    store.backingProjects.map(
      (project) => project.environments?.[0]?.services[0]?.adapter,
    ),
  );
  const rows = store.backingProjects.filter((project) => {
    const env = project.environments?.[0];
    const service = env?.services[0];
    if (engine !== "all" && service?.adapter !== engine) return false;
    if (mode !== "all" && (project.backingConnectionMode ?? "direct") !== mode)
      return false;
    return (
      !needle ||
      [
        project.name,
        project.slug,
        project.description,
        service?.adapter,
        service?.image,
        service?.serviceName,
        service && connectionAddress(service).endpoint,
        env?.zones.map((zone) => zone.name).join(" "),
      ]
        .join(" ")
        .toLowerCase()
        .includes(needle)
    );
  });
  const table = useTableView(
    rows,
    {
      name: (project) => project.name,
      consumers: (project) => project.consumers?.length ?? 0,
      adapter: (project) =>
        project.environments?.[0]?.services[0]?.adapter ?? "",
    },
    "name",
    "asc",
    JSON.stringify([query, engine, mode]),
  );
  return (
    <section className="space-y-4" aria-label="Backing services">
      <CollectionToolbar
        query={query}
        onQueryChange={setQuery}
        label="Backing services"
      >
        <Select
          aria-label="Filter by adapter"
          className="w-full sm:w-44"
          value={engine}
          onValueChange={setEngine}
          options={[
            { value: "all", label: "All adapters" },
            ...Array.from(engines).flatMap((key) =>
              key
                ? [
                    {
                      value: key,
                      label:
                        store.adapters.find((item) => item.key === key)
                          ?.label ?? key,
                    },
                  ]
                : [],
            ),
          ]}
        />
        <Select
          aria-label="Filter by connection mode"
          className="w-full sm:w-44"
          value={mode}
          onValueChange={setMode}
          options={[
            { value: "all", label: "All modes" },
            { value: "managed", label: "Managed" },
            { value: "direct", label: "Direct" },
          ]}
        />
      </CollectionToolbar>
      <ResourceTable>
        <Table>
          <TableHeader>
            <TableRow>
              <TableSortHead sort={table} field="name">
                Backing Service
              </TableSortHead>
              <TableHead>Runtime</TableHead>
              <TableSortHead sort={table} field="adapter">
                Adapter & endpoint
              </TableSortHead>
              <TableHead className="hidden lg:table-cell">Image</TableHead>
              <TableHead className="hidden md:table-cell">Network</TableHead>
              <TableSortHead sort={table} field="consumers">
                Usage
              </TableSortHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {table.rows.map((project) => {
              const env = project.environments?.[0],
                service = env?.services[0];
              const adapter = store.adapters.find(
                (adapter) => adapter.key === service?.adapter,
              );
              const endpoint = service && connectionAddress(service).endpoint;
              const backups = store.tenantProjects.reduce(
                (count, owner) =>
                  count +
                  (owner.environments ?? []).reduce(
                    (total, environment) =>
                      total +
                      (environment.backup?.sources ?? []).filter(
                        (source) =>
                          source.kind === "attach" &&
                          environment.attaches.some(
                            (attach) =>
                              attach.id === source.ref &&
                              attach.projectId === project.id,
                          ),
                      ).length,
                    0,
                  ),
                0,
              );
              return (
                <ResourceRow
                  key={project.id}
                  href={`/platform/backing-services/${project.id}`}
                >
                  <TableCell className="min-w-44">
                    <Link
                      to={`/platform/backing-services/${project.id}`}
                      className="text-sm font-medium text-foreground hover:text-primary"
                    >
                      {project.name}
                    </Link>
                    <p className="mt-1 max-w-72 truncate text-xs text-muted-foreground">
                      {project.description}
                    </p>
                    {env && (
                      <p className="mt-1 text-xs text-muted-foreground">
                        Provisioning {env.provisioningState}
                      </p>
                    )}
                  </TableCell>
                  <TableCell>
                    <StatusBadge
                      status={
                        service
                          ? serviceObservationState(service.observation, now)
                          : "unavailable"
                      }
                    />
                    {service?.resources.mem && (
                      <p className="mt-1 text-xs text-muted-foreground">
                        {service.resources.mem} memory limit
                      </p>
                    )}
                  </TableCell>
                  <TableCell>
                    <p>
                      {adapter?.label ?? service?.adapter ?? "Unavailable"} ·{" "}
                      {project.backingConnectionMode === "managed"
                        ? "Managed"
                        : "Direct"}
                    </p>
                    {endpoint && (
                      <div className="mt-1 flex items-center gap-1 text-xs text-muted-foreground">
                        <code className="max-w-48 truncate" title={endpoint}>
                          {endpoint}
                        </code>
                        <CopyButton
                          value={endpoint}
                          label="Copy endpoint"
                          iconOnly
                        />
                      </div>
                    )}
                    {service?.serviceName && (
                      <span className="block text-xs text-muted-foreground">
                        {service.serviceName}
                      </span>
                    )}
                    {valkeyAuthenticationDetails(service?.authentication) && (
                      <p className="mt-1 text-xs text-muted-foreground">
                        {
                          valkeyAuthenticationDetails(service?.authentication)
                            ?.label
                        }
                      </p>
                    )}
                  </TableCell>
                  <TableCell className="hidden max-w-64 lg:table-cell">
                    <ImageReference value={service?.image ?? ""} />
                  </TableCell>
                  <TableCell className="hidden md:table-cell">
                    <p className="font-mono text-xs">
                      {env?.zones.map((zone) => zone.name).join(", ") || "—"}
                    </p>
                    <p className="mt-1 font-mono text-xs text-muted-foreground">
                      {env?.zones.map((zone) => zone.subnet).join(", ") || "—"}
                    </p>
                  </TableCell>
                  <TableCell>
                    <p>{project.consumers?.length ?? 0} consumers</p>
                    <p className="mt-1 text-xs text-muted-foreground">
                      {backups} backup sources
                    </p>
                  </TableCell>
                </ResourceRow>
              );
            })}
          </TableBody>
        </Table>
        {!rows.length && (
          <p className="p-8 text-center text-xs text-muted-foreground">
            No backing services match your search.
          </p>
        )}
      </ResourceTable>
      <TablePagination table={table} label="Backing services" />
    </section>
  );
}
