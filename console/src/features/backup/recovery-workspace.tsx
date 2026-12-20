import { useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { Check, ChevronRight, CircleAlert, History } from "lucide-react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import {
  ComparisonRow as ComparisonTableRow,
  ComparisonTable,
} from "@/components/common/comparison-table";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { Disclosure } from "@/components/common/disclosure";
import { EmptyState } from "@/components/common/empty-state";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatTimestamp } from "@/lib/format-timestamp";

type Item = {
  id: string;
  createdAt: string;
  sourceId: string;
  source: string;
  kind: string;
  status: "verified";
  destinationId: string;
  destination: string;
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

function filterOptions(
  label: string,
  entries: readonly (readonly [string, string])[],
) {
  return [
    { value: "", label },
    ...Array.from(new Map(entries), ([value, label]) => ({
      value,
      label,
    })).sort((a, b) => a.label.localeCompare(b.label)),
  ];
}

export function RecoveryWorkspace({
  items,
  sourceName,
  children,
}: {
  items: Item[];
  sourceName?: string;
  children: (id: string) => ReactNode;
}) {
  const [query, search] = useState("");
  const [status, setStatus] = useState("");
  const [destination, setDestination] = useState("");
  const [last, remember] = useState<string>();
  const [params, setParams] = useSearchParams();
  const source = params.get("backupSource") ?? "";
  const navigate = useNavigate();
  const location = useLocation();
  const selected = params.get("recoveryPoint");
  const listParams = new URLSearchParams(params);
  listParams.delete("recoveryPoint");
  const listPath = `${location.pathname}?${listParams}`;
  function setSource(value: string) {
    const next = new URLSearchParams(listParams);
    if (value) next.set("backupSource", value);
    else next.delete("backupSource");
    setParams(next, { replace: true });
  }
  const returnRow = useRef<HTMLButtonElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const needle = query.trim().toLowerCase();
  const filtered = items
    .map((item) => ({
      ...item,
      label: formatTimestamp(item.createdAt, "Unknown time", { seconds: true }),
    }))
    .filter(
      (item) =>
        (!source || item.sourceId === source) &&
        (!status || item.status === status) &&
        (!destination || item.destinationId === destination) &&
        (!needle ||
          [
            item.label,
            item.source,
            item.kind,
            item.status,
            item.destination,
            item.createdAt,
            item.id,
            item.search,
          ]
            .join(" ")
            .toLowerCase()
            .includes(needle)),
    );
  const table = useTableView(
    filtered,
    {
      time: (item) => Date.parse(item.createdAt),
      source: (item) => item.source,
      status: (item) => item.status,
      destination: (item) => item.destination,
      size: (item) => item.sizeBytes,
    },
    "time",
    "desc",
    JSON.stringify([query, source, status, destination]),
  );
  const index = table.sortedRows.findIndex((item) => item.id === selected);
  const current = table.sortedRows[index];
  const inDetail = Boolean(current);
  useLayoutEffect(() => {
    if (inDetail) heading.current?.focus();
    else returnRow.current?.focus();
  }, [inDetail]);

  function open(id: string) {
    const position = table.sortedRows.findIndex((item) => item.id === id);
    if (position === -1) return;
    remember(id);
    table.setPage(Math.floor(position / table.pageSize));
    const next = new URLSearchParams(params);
    next.set("recoveryPoint", id);
    setParams(next, {
      replace: inDetail,
      state: inDetail ? location.state : { recoveryHistory: listPath },
    });
  }

  if (current) {
    return (
      <section className="space-y-4">
        <DetailNavigation
          backLabel="Back to recovery points"
          onBack={() => {
            remember(current.id);
            table.setPage(Math.floor(index / table.pageSize));
            if (location.state?.recoveryHistory === listPath) navigate(-1);
            else setParams(listParams, { replace: true });
          }}
          index={index}
          count={table.total}
          onSelect={(next) => open(table.sortedRows[next].id)}
        />
        <div className="space-y-1">
          <div className="flex flex-wrap items-center gap-3">
            <h3
              ref={heading}
              tabIndex={-1}
              className="text-xl font-semibold tracking-tight [overflow-wrap:anywhere]"
            >
              {current.source} · {current.label}
            </h3>
            <Badge variant="success">Verified</Badge>
          </div>
          <dl className="mt-3 grid grid-cols-2 gap-3 rounded-lg border bg-card p-4 text-sm sm:grid-cols-3">
            {[
              ["Source type", current.kind],
              ["Destination", current.destination],
              ["Archive size", archiveSize(current.sizeBytes)],
            ].map(([label, value]) => (
              <div key={label} className="min-w-0 [overflow-wrap:anywhere]">
                <dt className="text-xs text-muted-foreground">{label}</dt>
                <dd className="mt-1 font-medium">{value}</dd>
              </div>
            ))}
          </dl>
        </div>
        <div key={current.id} className="space-y-4">
          {children(current.id)}
        </div>
      </section>
    );
  }

  const sources: [string, string][] = items.map((item) => [
    item.sourceId,
    item.source,
  ]);
  if (source && !sources.some(([id]) => id === source))
    sources.push([source, sourceName ?? "Selected source"]);
  return (
    <div className="space-y-3">
      {selected && (
        <div
          role="status"
          className="flex flex-wrap items-center justify-between gap-2 rounded-lg border p-3 text-sm"
        >
          {items.some((item) => item.id === selected)
            ? "The linked recovery point is outside the current filters."
            : "The linked recovery point is unavailable in the loaded history."}
          <Button
            size="sm"
            variant="outline"
            onClick={() => setParams(listParams, { replace: true })}
          >
            Back to recovery points
          </Button>
        </div>
      )}
      <CollectionToolbar
        query={query}
        onQueryChange={search}
        label="loaded recovery points"
        filters={[
          {
            label: "Source",
            value: source,
            options: filterOptions("All sources", sources),
            onValueChange: setSource,
          },
          {
            label: "Status",
            value: status,
            options: filterOptions(
              "All statuses",
              items.map((item) => [item.status, "Verified"]),
            ),
            onValueChange: setStatus,
          },
          {
            label: "Destination",
            value: destination,
            options: filterOptions(
              "All destinations",
              items.map((item) => [item.destinationId, item.destination]),
            ),
            onValueChange: setDestination,
          },
        ]}
      />
      <p className="text-xs text-muted-foreground" role="status">
        {table.total} of {items.length} loaded recovery points
      </p>
      {table.total ? (
        <ResourceTable>
          <Table className="min-w-[670px]">
            <TableHeader>
              <TableRow>
                <TableSortHead sort={table} field="time">
                  Recovery point
                </TableSortHead>
                <TableSortHead sort={table} field="source">
                  Source
                </TableSortHead>
                <TableSortHead sort={table} field="status">
                  Status
                </TableSortHead>
                <TableSortHead sort={table} field="destination">
                  Destination
                </TableSortHead>
                <TableSortHead sort={table} field="size">
                  Size
                </TableSortHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {table.rows.map((item) => (
                <ResourceRow
                  key={item.id}
                  className="selection-surface"
                  data-selected={last === item.id}
                  onOpen={() => open(item.id)}
                >
                  <TableCell>
                    <button
                      type="button"
                      ref={last === item.id ? returnRow : undefined}
                      className="flex items-center gap-2 text-left font-medium text-primary"
                      aria-label={`Open ${item.source} recovery point from ${item.label}`}
                      onClick={() => open(item.id)}
                    >
                      {item.label}
                      <ChevronRight aria-hidden className="size-3.5" />
                    </button>
                    <p className="text-xs text-muted-foreground">{item.kind}</p>
                  </TableCell>
                  <TableCell>{item.source}</TableCell>
                  <TableCell>
                    <Badge variant="success">Verified</Badge>
                  </TableCell>
                  <TableCell>{item.destination}</TableCell>
                  <TableCell>{archiveSize(item.sizeBytes)}</TableCell>
                </ResourceRow>
              ))}
            </TableBody>
          </Table>
        </ResourceTable>
      ) : (
        <EmptyState
          embedded
          title="No matching recovery points in the loaded history"
        />
      )}
      <TablePagination table={table} label="Points" />
    </div>
  );
}

export type ComparisonRow = {
  id: string;
  name: string;
  detail: string;
  live: ReactNode;
  after: string;
  note: ReactNode;
  tone: "restore" | "keep" | "exclude";
};

export function RestoreComparison({ rows }: { rows: ComparisonRow[] }) {
  const unchanged = rows.filter((row) => row.tone === "keep");
  if (!unchanged.length) return <RestoreTable rows={rows} />;
  const affected = rows.filter((row) => row.tone !== "keep");
  return (
    <div className="space-y-3">
      {affected.length > 0 && <RestoreTable rows={affected} />}
      <Disclosure
        summary={`Unchanged connections (${unchanged.length})`}
        summaryClassName="text-sm text-muted-foreground"
      >
        <div className="pt-2">
          <RestoreTable rows={unchanged} label="Unchanged connections" />
        </div>
      </Disclosure>
    </div>
  );
}

function RestoreTable({
  rows,
  label = "Restore comparison",
}: {
  rows: ComparisonRow[];
  label?: string;
}) {
  return (
    <ComparisonTable
      label={label}
      fieldLabel="Resource"
      currentLabel="Current"
      proposedLabel="After restore"
      className="table-fixed text-xs [overflow-wrap:anywhere]"
      labelClassName="w-1/3"
    >
      {rows.map((row) => {
        const [Icon, color] =
          row.tone === "exclude"
            ? ([CircleAlert, "bg-destructive/5 text-destructive"] as const)
            : row.tone === "keep"
              ? ([Check, "bg-success/5 text-success"] as const)
              : ([History, "bg-accent text-accent-foreground"] as const);
        return (
          <ComparisonTableRow
            key={row.id}
            className="align-top even:bg-muted/20"
            label={
              <>
                {row.name}
                <span className="block font-normal text-muted-foreground">
                  {row.detail}
                </span>
              </>
            }
            current={row.live}
            currentClassName="whitespace-pre-line"
            proposedClassName={"border-l " + color}
            proposed={
              <>
                <span className="flex items-center gap-1 font-semibold">
                  <Icon className="hidden size-3.5 shrink-0 sm:block" />
                  {row.after}
                </span>
                <div className="whitespace-pre-line text-muted-foreground">
                  {row.note}
                </div>
              </>
            }
          />
        );
      })}
    </ComparisonTable>
  );
}
