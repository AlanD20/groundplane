import { useState, type ReactNode } from "react";
import { History, Check, CircleAlert } from "lucide-react";
import { InspectionWorkspace } from "@/components/common/inspection-workspace";
import {
  ListToolbar,
  TablePagination,
  useTableView,
} from "@/components/common/table-controls";
import { formatTimestamp } from "@/lib/format-timestamp";

type Item = {
  id: string;
  createdAt: string;
  description: string;
  search: string;
  sizeBytes: number;
};

export function archiveSize(bytes: number) {
  const unit =
    bytes >= 1024 ** 3 ? 3 : bytes >= 1024 ** 2 ? 2 : bytes >= 1024 ? 1 : 0;
  return (
    (bytes / 1024 ** unit).toLocaleString(undefined, {
      maximumFractionDigits: 1,
    }) +
    " " +
    ["B", "KiB", "MiB", "GiB"][unit]
  );
}

export function RecoveryWorkspace({
  items,
  children,
}: {
  items: Item[];
  children: (id: string) => ReactNode;
}) {
  const [query, search] = useState("");
  const [selected, select] = useState<string>();
  const needle = query.trim().toLowerCase();
  const filtered = items
    .map((item) => ({
      ...item,
      label: formatTimestamp(item.createdAt, "Unknown time", { seconds: true }),
    }))
    .filter(
      (item) =>
        !needle ||
        [item.label, item.description, item.createdAt, item.id, item.search]
          .join(" ")
          .toLowerCase()
          .includes(needle),
    );
  const table = useTableView(
    filtered,
    {
      time: (item) => Date.parse(item.createdAt),
      size: (item) => item.sizeBytes,
    },
    "time",
    "desc",
    query,
  );
  const current =
    table.rows.find((item) => item.id === selected) ?? table.rows[0];
  return (
    <InspectionWorkspace
      pagination={{
        ids: table.sortedRows.map((item) => item.id),
        pageSize: table.pageSize,
        setPage: table.setPage,
      }}
      title="Recovery points"
      items={table.rows}
      selectedId={current?.id}
      onSelect={select}
      selectionLabel="Select recovery point"
      detailsLabel="Selected recovery point"
      emptyMessage="No matching recovery points in the loaded history."
      toolbar={
        <ListToolbar
          query={query}
          onQueryChange={search}
          sort={table}
          fields={[
            { value: "time", label: "Captured" },
            { value: "size", label: "Archive size" },
          ]}
          label="recovery points"
        />
      }
      footer={<TablePagination table={table} label="Points" />}
    >
      {current && (
        <div key={current.id} className="space-y-4">
          <div className="-mx-4 -mt-4 flex flex-wrap items-center gap-3 border-b bg-sidebar px-4 py-3">
            <span className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-accent text-accent-foreground">
              <History className="size-4" />
            </span>
            <div className="min-w-0 flex-[1_1_15rem]">
              <p className="text-xs font-medium text-primary">
                Selected recovery point
              </p>
              <h3 className="text-base font-semibold">{current.label}</h3>
            </div>
            <div className="min-w-0 flex-[1_1_13rem] text-xs text-muted-foreground [overflow-wrap:anywhere]">
              {current.description} · {archiveSize(current.sizeBytes)}
            </div>
          </div>
          {children(current.id)}
        </div>
      )}
    </InspectionWorkspace>
  );
}

export type ComparisonRow = {
  id: string;
  name: string;
  detail: string;
  live: string;
  after: string;
  note: string;
  tone: "restore" | "keep" | "exclude";
};

export function RestoreComparison({ rows }: { rows: ComparisonRow[] }) {
  return (
    <div className="overflow-hidden rounded-lg border">
      <table className="w-full table-fixed text-left text-xs [overflow-wrap:anywhere]">
          <thead className="bg-sidebar text-foreground">
          <tr>
            {["What changes", "Live now", "After restore"].map((label) => (
              <th key={label} scope="col" className="p-2 font-medium sm:px-3">
                {label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const [Icon, color] =
              row.tone === "exclude"
                ? ([CircleAlert, "bg-destructive/5 text-destructive"] as const)
                : row.tone === "keep"
                  ? ([Check, "bg-success/5 text-success"] as const)
                  : ([History, "bg-accent text-accent-foreground"] as const);
            return (
              <tr key={row.id} className="border-t align-top even:bg-muted/20">
                <th scope="row" className="p-2 font-medium sm:p-3">
                  {row.name}
                  <span className="block font-normal text-muted-foreground">
                    {row.detail}
                  </span>
                </th>
                <td className="whitespace-pre-line p-2 sm:p-3">{row.live}</td>
                <td className={"border-l p-2 sm:p-3 " + color}>
                  <span className="flex items-center gap-1 font-semibold">
                    <Icon className="hidden size-3.5 shrink-0 sm:block" />
                    {row.after}
                  </span>
                  <span className="block whitespace-pre-line text-muted-foreground">
                    {row.note}
                  </span>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
