import { ConfigurationToolbar } from "@/components/common/configuration-toolbar";
import { EmptyState } from "@/components/common/empty-state";
import {
  TablePagination,
  ListSortControls,
  useTableView,
} from "@/components/common/table-controls";
import type { EnvironmentEntry } from "@/lib/types";
import { cn } from "@/lib/utils";
import type { ReactNode } from "react";
import { entryExposureLabel } from "./entry-exposure";
import { entryRowGrid } from "./entry-row";

export function EntryList({
  environmentId,
  entries,
  pinned,
  query,
  typeFilter,
  aliases,
  onQueryChange,
  onTypeFilterChange,
  searchText,
  renderEntry,
}: {
  environmentId: string;
  entries: EnvironmentEntry[];
  pinned?: EnvironmentEntry;
  query: string;
  typeFilter: string;
  aliases: boolean;
  onQueryChange: (value: string) => void;
  onTypeFilterChange: (value: string) => void;
  searchText: (entry: EnvironmentEntry) => string;
  renderEntry: (entry: EnvironmentEntry) => ReactNode;
}) {
  const search = query.trim().toLowerCase();
  const table = useTableView(
    entries.filter((entry) => {
      const type =
        entry.type === "file" ? "file" : entry.secret ? "secret" : "variable";
      return (
        (typeFilter === "all" ||
          typeFilter === type ||
          (typeFilter === "alias" && entry.source.kind === "entry_ref")) &&
        (!search ||
          [
            entry.key ?? entry.path ?? "",
            entryExposureLabel(entry.exposure),
            searchText(entry),
          ]
            .join(" ")
            .toLowerCase()
            .includes(search))
      );
    }),
    {
      name: (entry) => entry.key ?? entry.path ?? "",
      type: (entry) =>
        entry.type === "file" ? "file" : entry.secret ? "secret" : "variable",
    },
    "name",
    "asc",
    [environmentId, query, typeFilter].join("/"),
  );
  const rows =
    pinned && !table.rows.some((entry) => entry.id === pinned.id)
      ? [pinned, ...table.rows]
      : table.rows;
  return (
    <>
      <ConfigurationToolbar
        search={query}
        onSearch={onQueryChange}
        filter={typeFilter}
        onFilter={onTypeFilterChange}
        total={entries.length}
        aliases={aliases}
      >
        <ListSortControls
          label="configuration"
          sort={table}
          fields={[
            { value: "name", label: "Key / path" },
            { value: "type", label: "Type" },
          ]}
        />
      </ConfigurationToolbar>
      {rows.length ? (
        <div className="@container min-w-0 overflow-hidden rounded-xl border border-border">
          <div
            className={cn(
              entryRowGrid,
              "hidden border-b border-border bg-muted/40 px-4 py-2 text-xs font-medium text-muted-foreground @3xl:grid",
            )}
          >
            <span>Key / path</span>
            <span>Value or source</span>
            <span>Available to</span>
            <span />
          </div>
          <ul
            aria-label="Configuration values"
            className="divide-y divide-border"
          >
            {rows.map(renderEntry)}
          </ul>
        </div>
      ) : (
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
              : "Add a variable, secret or file."
          }
        />
      )}
      <TablePagination table={table} label="Configuration values" />
    </>
  );
}
