import { ConfigurationTypeFilter } from "@/components/common/configuration-type-filter";
import { EmptyState } from "@/components/common/empty-state";
import {
  ListToolbar,
  TablePagination,
  useTableView,
} from "@/components/common/table-controls";
import { useState, type ReactNode } from "react";
import type { EnvironmentEntry } from "@/lib/types";
export function EntryList({
  environmentId,
  entries,
  editing,
  renderEntry,
}: {
  environmentId: string;
  entries: EnvironmentEntry[];
  editing: EnvironmentEntry | null;
  renderEntry: (entry: EnvironmentEntry) => ReactNode;
}) {
  const [query, setQuery] = useState("");
  const [typeFilter, setTypeFilter] = useState("all");
  const table = useTableView(
    entries.filter(
      (entry) =>
        (typeFilter === "all" ||
          (entry.type === "file"
            ? "file"
            : entry.secret
              ? "secret"
              : "variable") === typeFilter) &&
        `${entry.key ?? entry.path ?? ""} ${entry.exposure.join(" ")} ${entry.source.kind}`
          .toLowerCase()
          .includes(query.trim().toLowerCase()),
    ),
    {
      name: (entry) => entry.key ?? entry.path ?? "",
      type: (entry) => entry.type,
    },
    "name",
    "asc",
    `${environmentId}/${query}/${typeFilter}`,
  );
  return (
    <>
      {" "}
      <ListToolbar
        label="configuration"
        query={query}
        onQueryChange={setQuery}
        sort={table}
        fields={[
          { value: "name", label: "Key / path" },
          { value: "type", label: "Type" },
        ]}
      >
        <ConfigurationTypeFilter value={typeFilter} onChange={setTypeFilter} />
      </ListToolbar>
      <ul
        aria-label="Configuration values"
        className="min-w-0 divide-y divide-border rounded-xl border border-border empty:hidden"
      >
        {editing &&
          !table.rows.some((entry) => entry.id === editing.id) &&
          renderEntry(editing)}
        {table.rows.map(renderEntry)}
      </ul>
      {!table.total && (
        <EmptyState
          embedded
          title={
            entries.length
              ? "No matching configuration"
              : "No configuration yet"
          }
          description={
            entries.length
              ? "Try another search or type filter."
              : "Add configuration values or files and select the Services that receive them."
          }
        />
      )}
      <TablePagination table={table} label="Configuration values" />
    </>
  );
}
