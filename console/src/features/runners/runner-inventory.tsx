import { useEffect, useRef, useState } from "react";
import { useLocation, useNavigate, useSearchParams } from "react-router-dom";
import { ChevronRight, GitBranch } from "lucide-react";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { EmptyState } from "@/components/common/empty-state";
import { SummaryItem, SummaryStrip } from "@/components/common/resource-panel";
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
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { ContainerSoftwareIdentity } from "@/features/image-delivery/software-identity";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { Runner } from "@/lib/types";
import { RunnerDetail, RunnerStatus, runnerStatus } from "./runner-detail";

type OwnerFilter = {
  label: string;
  value: string;
  options: { value: string; label: string }[];
  onValueChange: (value: string) => void;
};

export function RunnerInventory({
  runners,
  tenantCount,
  loading,
  error,
  owner,
  ownerFilter,
  onAccepted,
  onRemove,
}: {
  runners: Runner[];
  tenantCount: number;
  loading: boolean;
  error: string | null;
  owner: (runner: Runner) => { scope: string; name: string };
  ownerFilter?: OwnerFilter;
  onAccepted: (taskId: string) => void;
  onRemove: (runner: Runner) => void;
}) {
  const [query, setQuery] = useState("");
  const [status, setStatus] = useState("");
  const [label, setLabel] = useState("");
  const [search, setSearch] = useSearchParams();
  const location = useLocation();
  const navigate = useNavigate();
  const lastSelected = useRef<string | null>(null);
  const selected = runners.find((runner) => runner.id === search.get("runner"));
  const selectedId = selected?.id;
  const labels = [
    ...new Set(runners.flatMap((runner) => runner.labels).concat(label || [])),
  ].sort();
  const statuses = ["Online", "Offline", "Provisioning", "Failed", "Deleting"];
  const queryText = query.trim().toLowerCase();
  const table = useTableView(
    runners.filter((runner) => {
      const ownership = owner(runner);
      return (
        (!status || status === runnerStatus(runner)) &&
        (!label || runner.labels.includes(label)) &&
        `${runner.slug} ${runner.githubUrl} ${runner.runnerGroup} ${ownership.scope} ${ownership.name} ${runner.labels.join(" ")}`
          .toLowerCase()
          .includes(queryText)
      );
    }),
    {
      name: (runner) => runner.slug,
      status: runnerStatus,
      owner: (runner) => owner(runner).name,
      report: (runner) => runner.observedAt ?? "",
    },
    "name",
    "asc",
    JSON.stringify([query, status, label, ownerFilter?.value]),
  );

  useEffect(() => {
    if (selectedId) {
      lastSelected.current = selectedId;
    } else if (lastSelected.current) {
      const index = table.sortedRows.findIndex(
        (runner) => runner.id === lastSelected.current,
      );
      if (index >= 0 && Math.floor(index / table.pageSize) !== table.page) {
        table.setPage(Math.floor(index / table.pageSize));
      }
      const frame = requestAnimationFrame(() =>
        document.getElementById(`runner-row-${lastSelected.current}`)?.focus(),
      );
      return () => cancelAnimationFrame(frame);
    }
  }, [selectedId]);

  function selectRunner(id: string) {
    const next = new URLSearchParams(search);
    next.set("runner", id);
    setSearch(next, {
      replace: !!selected,
      state: {
        ...location.state,
        runnerDetail: !selected || location.state?.runnerDetail,
      },
    });
  }

  function closeDetail() {
    if (location.state?.runnerDetail) {
      navigate(-1);
      return;
    }
    const next = new URLSearchParams(search);
    next.delete("runner");
    setSearch(next, { replace: true });
  }

  if (selected) {
    const filteredIndex = table.sortedRows.findIndex(
      (runner) => runner.id === selected.id,
    );
    return (
      <section className="min-w-0 space-y-4">
        <DetailNavigation
          backLabel="Back to Runners"
          onBack={closeDetail}
          index={filteredIndex}
          count={table.total}
          onSelect={(index) => selectRunner(table.sortedRows[index].id)}
        />
        <RunnerDetail
          key={selected.id}
          runner={selected}
          owner={owner(selected)}
          onAccepted={onAccepted}
          onRemove={() => onRemove(selected)}
        />
      </section>
    );
  }

  const unavailable = loading || !!error;
  const onlineCount = runners.filter(
    (runner) => runner.lifecycle === "ready" && runner.online,
  ).length;
  return (
    <>
      <SummaryStrip>
        <SummaryItem label="Runners in this view">
          {unavailable ? "Not available" : runners.length}
        </SummaryItem>
        <SummaryItem label="Online">
          {unavailable ? "Not available" : onlineCount}
        </SummaryItem>
        <SummaryItem label="Failed">
          {unavailable
            ? "Not available"
            : runners.filter((runner) => runner.lifecycle === "failed").length}
        </SummaryItem>
        <SummaryItem label="Tenant capacity">
          {unavailable ? "Not available" : `${tenantCount} / 5`}
        </SummaryItem>
      </SummaryStrip>
      {error ? (
        <EmptyState
          embedded
          error
          title="Unable to load Runners"
          description={error}
        />
      ) : loading ? (
        <EmptyState embedded loading title="Loading Runners" />
      ) : (
        <>
          <CollectionToolbar
            label="Runners"
            query={query}
            onQueryChange={setQuery}
            filters={[
              ...(ownerFilter ? [ownerFilter] : []),
              {
                label: "Status",
                value: status,
                options: [
                  { value: "", label: "All statuses" },
                  ...statuses.map((value) => ({ value, label: value })),
                ],
                onValueChange: setStatus,
              },
              {
                label: "Workflow label",
                value: label,
                options: [
                  { value: "", label: "All labels" },
                  ...labels.map((value) => ({ value, label: value })),
                ],
                onValueChange: setLabel,
              },
            ]}
          />
          <ResourceTable>
            <Table aria-label="GitHub Runners" className="min-w-[670px]">
              <TableHeader>
                <TableRow>
                  <TableSortHead sort={table} field="name">
                    Runner
                  </TableSortHead>
                  <TableSortHead sort={table} field="owner">
                    Scope
                  </TableSortHead>
                  <TableSortHead sort={table} field="status">
                    Status
                  </TableSortHead>
                  <TableHead>Workflow labels</TableHead>
                  <TableSortHead sort={table} field="report">
                    Last report
                  </TableSortHead>
                  <TableHead>Installed software</TableHead>
                  <TableHead>
                    <span className="sr-only">Details</span>
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {table.rows.map((runner) => {
                  const ownership = owner(runner);
                  return (
                    <ResourceRow
                      key={runner.id}
                      onOpen={() => selectRunner(runner.id)}
                      className="selection-surface"
                      data-selected={lastSelected.current === runner.id}
                    >
                      <TableCell>
                        <Button
                          id={`runner-row-${runner.id}`}
                          variant="ghost"
                          size="content"
                          className="max-w-56 justify-start gap-2 p-0 text-primary"
                          onClick={() => selectRunner(runner.id)}
                        >
                          <GitBranch
                            aria-hidden
                            className="size-3.5 shrink-0"
                          />
                          <span className="truncate">{runner.slug}</span>
                        </Button>
                      </TableCell>
                      <TableCell className="max-w-52">
                        <div>{ownership.scope}</div>
                        <div
                          className="truncate text-xs text-muted-foreground"
                          title={ownership.name}
                        >
                          {ownership.name}
                        </div>
                      </TableCell>
                      <TableCell>
                        <RunnerStatus runner={runner} />
                      </TableCell>
                      <TableCell>
                        <div className="flex max-w-52 flex-wrap gap-1">
                          {runner.labels.slice(0, 2).map((value) => (
                            <Badge
                              key={value}
                              variant="secondary"
                              className="max-w-full whitespace-normal break-all"
                            >
                              {value}
                            </Badge>
                          ))}
                          {runner.labels.length > 2 && (
                            <Badge
                              variant="outline"
                              title={runner.labels.slice(2).join(", ")}
                            >
                              +{runner.labels.length - 2}
                            </Badge>
                          )}
                          {!runner.labels.length && (
                            <span className="text-muted-foreground">—</span>
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="whitespace-nowrap">
                        {formatTimestamp(
                          runner.observedAt ?? "",
                          "Not reported",
                        )}
                      </TableCell>
                      <TableCell>
                        {runner.githubVersion && (
                          <div className="text-xs">
                            GitHub {runner.githubVersion}
                          </div>
                        )}
                        <ContainerSoftwareIdentity
                          software={runner.software}
                          showReferences={false}
                          unavailable="Identity not reported"
                        />
                      </TableCell>
                      <TableCell>
                        <ChevronRight
                          aria-hidden
                          className="size-4 text-muted-foreground"
                        />
                      </TableCell>
                    </ResourceRow>
                  );
                })}
              </TableBody>
            </Table>
          </ResourceTable>
          {!table.total && (
            <EmptyState
              embedded
              title={runners.length ? "No matching Runners" : "No Runners yet"}
              description={
                runners.length
                  ? "Change the search or filters to see more Runners."
                  : "Add a GitHub Actions Runner to build and deploy from trusted workflows."
              }
            />
          )}
          <TablePagination table={table} label="Runners" />
        </>
      )}
    </>
  );
}
