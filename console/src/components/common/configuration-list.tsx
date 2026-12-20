import { ConfigurationToolbar } from "@/components/common/configuration-toolbar";
import { EmptyState } from "@/components/common/empty-state";
import {
  TablePagination,
  ListSortControls,
  useTableView,
} from "@/components/common/table-controls";
import { cn } from "@/lib/utils";
import type { ReactNode } from "react";
import { configurationRowGrid } from "./configuration-row";

export function ConfigurationList<T extends { id: string }>({
  scope,
  entries,
  pinned,
  query,
  typeFilter,
  aliases,
  onQueryChange,
  onTypeFilterChange,
  describe,
  updatedAt,
  loading,
  emptyTitle,
  renderEntry,
}: {
  scope: string;
  entries: T[];
  pinned?: T;
  query: string;
  typeFilter: string;
  aliases: boolean;
  onQueryChange: (value: string) => void;
  onTypeFilterChange: (value: string) => void;
  describe: (entry: T) => {
    name: string;
    type: "file" | "secret" | "variable";
    alias?: boolean;
    searchText: string;
  };
  updatedAt?: (entry: T) => number;
  loading?: boolean;
  emptyTitle?: string;
  renderEntry: (entry: T) => ReactNode;
}) {
  const search = query.trim().toLowerCase();
  const table = useTableView(
    entries
      .map((entry) => ({ entry, ...describe(entry) }))
      .filter(
        ({ type, alias, name, searchText }) =>
          (typeFilter === "all" ||
            typeFilter === type ||
            (typeFilter === "alias" && alias)) &&
          (!search ||
            [name, type, searchText].join(" ").toLowerCase().includes(search)),
      ),
    {
      name: (item) => item.name,
      type: (item) => item.type,
      updated: (item) => updatedAt?.(item.entry) ?? 0,
    },
    "name",
    "asc",
    [scope, query, typeFilter].join("/"),
  );
  const visible = table.rows.map((item) => item.entry);
  const rows =
    pinned && !visible.some((entry) => entry.id === pinned.id)
      ? [pinned, ...visible]
      : visible;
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
            ...(updatedAt ? [{ value: "updated", label: "Updated" }] : []),
          ]}
        />
      </ConfigurationToolbar>
      {rows.length ? (
        <div className="@container min-w-0 overflow-hidden rounded-xl border border-border">
          <div
            className={cn(
              configurationRowGrid,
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
      ) : loading ? (
        <p role="status" className="p-3 text-xs text-muted-foreground">
          Loading configuration…
        </p>
      ) : (
        <EmptyState
          embedded
          title={
            entries.length
              ? "No matching configuration"
              : (emptyTitle ?? "No configuration yet")
          }
          description={
            entries.length
              ? "Try another search or type filter."
              : emptyTitle
                ? undefined
                : "Add a variable, secret or file."
          }
        />
      )}
      <TablePagination table={table} label="Configuration values" />
    </>
  );
}
