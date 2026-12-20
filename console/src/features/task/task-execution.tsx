import { formatTimestamp } from "@/lib/format-timestamp";
import { TaskDependencyStatus } from "./task-dependency-status";
import { useState } from "react";
import { Select } from "@/components/ui/select";
import { InspectionWorkspace } from "@/components/common/inspection-workspace";
import {
  CollectionToolbar,
  TablePagination,
  useTableView,
} from "@/components/common/table-controls";
import { WorkInspection } from "./work-inspection";
import { WorkCheckEvidence } from "./work-check-evidence";
import type { TaskResponse } from "./api";
import { Disclosure } from "@/components/common/disclosure";
import { ResourcePanel } from "@/components/common/resource-panel";
import { StatusBadge, statusLabel } from "@/components/common/status-badge";
import { operationLabel } from "./operation-label";

function TaskWorkExecution({
  detail,
  onChanged,
  deployment,
}: {
  detail: TaskResponse;
  onChanged?: () => void;
  deployment?: { serviceId?: string };
}) {
  if (detail.task.history_expired)
    return (
      <p className="text-sm text-muted-foreground">
        Execution details are no longer retained.
      </p>
    );
  if (detail.preparation) {
    const preparation = detail.preparation;
    return (
      <ResourcePanel
        title="Preparation stopped"
        actions={<StatusBadge status={preparation.outcome} />}
      >
        <p className="text-sm">{preparation.summary}</p>
        <div className="space-y-1 text-sm">
          <h3 className="font-medium">Next action</h3>
          <p>{preparation.next_action}</p>
        </div>
        <p className="text-xs text-muted-foreground">
          Finished{" "}
          <time dateTime={preparation.finished_at}>
            {formatTimestamp(preparation.finished_at, "Not recorded", {
              seconds: true,
            })}
          </time>
        </p>
        <Disclosure
          summary="Preparation reason code"
          summaryClassName="text-xs text-muted-foreground"
        >
          <p className="break-words pt-2 font-mono text-xs">
            {preparation.reason}
          </p>
        </Disclosure>
      </ResourcePanel>
    );
  }
  if (detail.work.items.length === 0 && detail.task.pending_preparation)
    return null;
  if (detail.work.items.length === 0)
    return (
      <p className="text-sm text-muted-foreground">
        {detail.task.finished_at
          ? "This Task has finished. There are no work items on this page."
          : "Work is being prepared. No work items have been published yet."}
      </p>
    );
  return (
    <WorkBrowser
      detail={detail}
      onChanged={onChanged}
      deployment={deployment}
    />
  );
}

function WorkBrowser({
  detail,
  onChanged,
  deployment,
}: Parameters<typeof TaskWorkExecution>[0]) {
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState("all");
  const [selectedId, setSelectedId] = useState<string>();
  const items = detail.work.items;
  const terms = query.trim().toLowerCase().split(/\s+/);
  const attention = items.filter(isAttention).length;
  const waiting = items.filter((work) => work.phase === "waiting").length;
  const options = [
    { value: "all", label: "All statuses" },
    { value: "active", label: "Active" },
    { value: "waiting", label: waiting ? `Waiting · ${waiting}` : "Waiting" },
    {
      value: "attention",
      label: attention ? `Needs attention · ${attention}` : "Needs attention",
    },
    { value: "succeeded", label: "Succeeded" },
    { value: "cancelled", label: "Cancelled" },
    { value: "superseded", label: "Superseded" },
    { value: "cleanup", label: "With cleanup" },
  ];
  const matched = items.filter((work) => {
    const haystack = [
      work.target_name,
      work.target_id,
      operationLabel(work.operation),
      statusLabel(work.outcome || work.phase),
    ]
      .join(" ")
      .toLowerCase();
    if (!terms.every((term) => haystack.includes(term))) return false;
    switch (filter) {
      case "all":
        return true;
      case "active":
        return ["running", "assigned", "ready"].includes(work.phase);
      case "waiting":
        return work.phase === "waiting";
      case "attention":
        return isAttention(work);
      case "cleanup":
        return work.cleanup !== "none";
      default:
        return work.outcome === filter;
    }
  });
  const table = useTableView(
    matched,
    { created: (work) => Date.parse(work.created_at) || 0 },
    "created",
    "asc",
    JSON.stringify([detail.task.id, query, filter]),
  );
  const visible = deployment ? table.rows : table.sortedRows;
  const selected =
    visible.find((work) => work.id === selectedId) ??
    visible.find(isAttention) ??
    visible.find((work) => deployment?.serviceId === work.target_id) ??
    visible.find(
      (work) => work.phase === "running" || work.phase === "assigned",
    ) ??
    visible[0];
  const standalone =
    items.length === 1 && !deployment && !query && filter === "all";
  const evidence = selected && (
    <div key={selected.id} className="space-y-3">
      <WorkInspection
        showStatus={standalone}
        taskId={detail.task.id}
        work={selected}
        revision={detail.work.revision}
        targetName={
          selected.target_name ||
          (selected.target_id === detail.task.target_id
            ? detail.task.target_name
            : undefined)
        }
        onChanged={onChanged}
      />
      <WorkCheckEvidence task={detail.task} work={selected} />
    </div>
  );
  if (standalone) return evidence;

  return (
    <InspectionWorkspace
      title={deployment ? "Operations" : "Execution"}
      selectionLabel="Select operation"
      detailsLabel="Selected operation"
      emptyMessage={
        deployment
          ? "No matching operations."
          : "No matching work on this page."
      }
      totalCount={items.length}
      selectedId={selected?.id}
      onSelect={setSelectedId}
      items={visible.map((work) => ({
        id: work.id,
        label: work.target_name || operationLabel(work.operation),
        description: work.target_name
          ? operationLabel(work.operation)
          : undefined,
        status: (
          <StatusBadge
            status={work.outcome || work.phase}
            className="shrink-0"
          />
        ),
      }))}
      toolbar={
        <CollectionToolbar
          label={deployment ? "operations" : "work on this page"}
          query={query}
          onQueryChange={setQuery}
          filters={[
            {
              label: deployment
                ? "Filter operations by status"
                : "Filter work on this page",
              value: filter,
              onValueChange: setFilter,
              options,
            },
          ]}
        >
          <Select
            aria-label="Operation order"
            className="w-auto grow basis-32"
            value={table.direction}
            options={[
              { value: "asc", label: "Oldest first" },
              { value: "desc", label: "Newest first" },
            ]}
            onValueChange={(direction) => {
              if (direction !== table.direction) table.sortBy("created");
            }}
          />
        </CollectionToolbar>
      }
      pagination={
        deployment
          ? {
              ids: table.sortedRows.map((work) => work.id),
              pageSize: table.pageSize,
              setPage: table.setPage,
            }
          : undefined
      }
      footer={
        deployment &&
        table.pages > 1 && <TablePagination label="Operations" table={table} />
      }
    >
      {evidence}
    </InspectionWorkspace>
  );
}

function isAttention(work: TaskResponse["work"]["items"][number]) {
  return work.phase === "attention" || work.outcome === "failed";
}

export function TaskExecution(props: Parameters<typeof TaskWorkExecution>[0]) {
  return (
    <div className="min-w-0 space-y-4">
      <TaskDependencyStatus task={props.detail.task} />
      <TaskWorkExecution {...props} />
    </div>
  );
}
