import { connectionAddress } from "./connection-summary";
import { InspectionWorkspace } from "@/components/common/inspection-workspace";
import { EmptyState } from "@/components/common/empty-state";
import {
  ListToolbar,
  TablePagination,
  useTableView,
} from "@/components/common/table-controls";
import { StatusDot, statusLabel } from "@/components/common/status-badge";
import { Select } from "@/components/ui/select";
import { useStore } from "@/lib/store";
import type { Attach, Environment, Service } from "@/lib/types";
import { Database, Layers, Plug } from "lucide-react";
import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";

type ConnectionRow = {
  attach: Attach;
  backingName: string;
  backingService?: Service;
  adapterLabel?: string;
  valueCount: number;
  searchText: string;
};

const sortFields = {
  name: ({ attach }: ConnectionRow) => attach.name,
  service: ({ attach }: ConnectionRow) => attach.service,
  backing: ({ backingName }: ConnectionRow) => backingName,
};

export function ConnectionInspection({
  attaches,
  env,
  scope,
  showValues = false,
  children,
}: {
  attaches: Attach[];
  env: Environment;
  scope: string;
  showValues?: boolean;
  children: (row: ConnectionRow) => ReactNode;
}) {
  const { adapters, backingProjects } = useStore();
  const [query, setQuery] = useState("");
  const [type, setType] = useState("");
  const [selectedId, setSelectedId] = useState<string>();
  const previousQuery = useRef(query);
  const rows = useMemo(() => {
    const projects = new Map(
      backingProjects.map((project) => [project.id, project]),
    );
    const labels = new Map(
      adapters.map((adapter) => [adapter.key, adapter.label]),
    );
    const entriesByAttach = new Map<string, string[]>();
    for (const entry of env.entries) {
      if (entry.source.kind !== "fact") continue;
      const entries = entriesByAttach.get(entry.source.attachId) ?? [];
      entries.push(entry.key ?? entry.path ?? "");
      entriesByAttach.set(entry.source.attachId, entries);
    }
    return attaches.map((attach): ConnectionRow => {
      const project = projects.get(attach.projectId);
      const backingName = project?.name || attach.projectId;
      const backingService = project?.environments
        ?.find(
          (environment) =>
            !attach.backingEnvironmentId ||
            environment.id === attach.backingEnvironmentId,
        )
        ?.services.find((service) => service.id === attach.backingServiceId);
      const adapterLabel = labels.get(backingService?.adapter ?? "");
      const facts = attach.factSets.flatMap((set) => set.facts);
      return {
        attach,
        backingName,
        backingService,
        adapterLabel,
        valueCount: facts.length,
        searchText: [
          attach.name,
          attach.service,
          attach.database,
          attach.role,
          backingName,
          backingService?.serviceName,
          backingService && connectionAddress(backingService).endpoint,
          adapterLabel,
          ...facts.map((fact) => fact.key),
          ...(entriesByAttach.get(attach.id) ?? []),
        ]
          .join(" ")
          .toLowerCase(),
      };
    });
  }, [adapters, attaches, backingProjects, env.entries]);
  const types = useMemo(() => {
    const options = new Map<string, string>();
    for (const { backingService, adapterLabel } of rows) {
      if (backingService?.adapter && adapterLabel)
        options.set(backingService.adapter, adapterLabel);
    }
    return Array.from(options, ([value, label]) => ({ value, label })).sort(
      (a, b) => a.label.localeCompare(b.label),
    );
  }, [rows]);
  const activeType = types.some(({ value }) => value === type) ? type : "";
  const needle = query.trim().toLowerCase();
  const table = useTableView(
    rows.filter(
      ({ searchText, backingService }) =>
        (!activeType || backingService?.adapter === activeType) &&
        searchText.includes(needle),
    ),
    sortFields,
    "name",
    "asc",
    JSON.stringify([scope, needle, activeType]),
  );
  const selected =
    table.rows.find(({ attach }) => attach.id === selectedId) ?? table.rows[0];
  const sortedIds = table.sortedRows.map(({ attach }) => attach.id);
  const { pageSize, setPage } = table;
  useEffect(() => {
    const cleared = previousQuery.current && !needle;
    previousQuery.current = needle;
    if (!cleared || !selectedId) return;
    const index = sortedIds.indexOf(selectedId);
    if (index >= 0) setPage(Math.floor(index / pageSize));
  }, [needle, pageSize, selectedId, setPage, sortedIds]);

  if (!attaches.length)
    return (
      <EmptyState
        embedded
        icon={showValues ? <Database /> : <Plug />}
        title={
          showValues ? "No connection values yet" : "No backing connections yet"
        }
        description="Connect a Service to a backing service to make its connection values available."
      />
    );

  return (
    <InspectionWorkspace
      title="Connections"
      totalCount={rows.length}
      selectionLabel="Select connection"
      detailsLabel={
        showValues
          ? "Selected connection values"
          : "Selected backing connection"
      }
      emptyMessage="No connections match your filters."
      selectedId={selected?.attach.id}
      onSelect={setSelectedId}
      pagination={{ ids: sortedIds, pageSize, setPage }}
      items={table.rows.map(
        ({ attach, adapterLabel, backingName, backingService, valueCount }) => {
          const Icon =
            backingService?.adapter === "valkey"
              ? Layers
              : backingService?.adapter === "postgres" ||
                  backingService?.adapter === "mysql"
                ? Database
                : Plug;
          return {
            id: attach.id,
            label: attach.name,
            description: [
              scope === env.id ? attach.service : undefined,
              adapterLabel
                ? [adapterLabel, backingService?.adapterVersion]
                    .filter(Boolean)
                    .join(" ")
                : backingName,
            ]
              .filter(Boolean)
              .join(" · "),
            icon: <Icon aria-hidden className="size-4" />,
            status: showValues ? (
              <span className="text-xs text-muted-foreground">
                {attach.factLoadError
                  ? "Unavailable"
                  : `${valueCount} ${valueCount === 1 ? "value" : "values"}`}
              </span>
            ) : (
              <span className="inline-flex" title={statusLabel(attach.status)}>
                <StatusDot status={attach.status} />
                <span className="sr-only">{statusLabel(attach.status)}</span>
              </span>
            ),
          };
        },
      )}
      toolbar={
        <div className="space-y-2">
          <ListToolbar
            label="connections"
            query={query}
            onQueryChange={setQuery}
            sort={table}
            fields={[
              { value: "name", label: "Name" },
              { value: "service", label: "Service" },
              { value: "backing", label: "Backing service" },
            ]}
          />
          {(types.length > 1 || activeType) && (
            <Select
              aria-label="Filter connections by type"
              placeholder="All backing types"
              value={activeType}
              onValueChange={setType}
              options={[{ value: "", label: "All backing types" }, ...types]}
            />
          )}
        </div>
      }
      footer={
        table.pages > 1 && <TablePagination table={table} label="Connections" />
      }
    >
      {selected && (
        <div key={selected.attach.id} className="@container space-y-4">
          {children(selected)}
        </div>
      )}
    </InspectionWorkspace>
  );
}
