import { EmptyState } from "@/components/common/empty-state";
import { HelpHint, ResourcePanel } from "@/components/common/resource-panel";
import { TaskJournalItem } from "@/components/common/task-journal-item";
import { ResourceTable } from "@/components/common/resource-table";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/select";
import { useStore } from "@/lib/store";
import type {
  TaskJournalScope,
  TaskJournalSurface,
  TaskStatus,
  TaskType,
} from "@/lib/types";
import { RefreshCw } from "lucide-react";
import { useMemo, useState, type ReactNode } from "react";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { taskJournalKey } from "./journal-model";
import { useSearchParams } from "react-router-dom";
import { TaskPagination } from "./task-pagination";

const filters = [
  { value: "all", label: "All statuses" },
  { value: "running", label: "Running" },
  { value: "queued", label: "Queued" },
  { value: "preparing", label: "Preparing" },
  { value: "waiting", label: "Waiting" },
  { value: "attention_required", label: "Needs attention" },
  { value: "stopping", label: "Stopping" },
  { value: "finishing", label: "Finishing" },
  { value: "succeeded", label: "Succeeded" },
  { value: "failed", label: "Failed" },
  { value: "cancelled", label: "Cancelled" },
  { value: "superseded", label: "Superseded" },
];

export function TaskList({
  scope: ownerScope,
  title,
  surface = "tasks",
  filters: ownerFilters,
}: {
  scope: TaskJournalScope;
  title: string;
  surface?: TaskJournalSurface;
  filters?: ReactNode;
}) {
  const store = useStore();
  const [search] = useSearchParams();
  const [filter, setFilter] = useState(search.get("status") ?? "all");
  const [resource, setResource] = useState(
    search.get("resource_kind") ?? "all",
  );
  const [operation, setOperation] = useState(search.get("type") ?? "all");
  const scope = useMemo(
    () => ({
      ...ownerScope,
      status: filter === "all" ? undefined : (filter as TaskStatus),
      resourceKind: resource === "all" ? undefined : resource,
      taskType: operation === "all" ? undefined : (operation as TaskType),
    }),
    [ownerScope, filter, resource, operation],
  );
  const journal = store.getTaskJournal(scope);
  const visible = journal.entries;
  const busy = journal.loading || journal.loadingMore;
  useVisibleRefresh(
    async () => {
      if (journal.loading || journal.loadingMore) return;
      await store.loadTaskJournal(
        surface,
        scope,
        journal.pageCursors[journal.pageIndex],
        journal.pageSize,
      );
    },
    { key: `${surface}/${taskJournalKey(scope)}` },
  );
  return (
    <ResourcePanel
      title={
        <span className="flex items-center gap-2">
          {title}
          <HelpHint label="About Task filtering">
            Newest first. Filters search the whole recorded history.
          </HelpHint>
        </span>
      }
      actions={
        <Button
          variant="outline"
          size="icon-lg"
          aria-label={`Refresh ${title}`}
          disabled={busy}
          onClick={() =>
            void store
              .loadTaskJournal(
                surface,
                scope,
                journal.pageCursors[journal.pageIndex],
              )
              .catch(() => undefined)
          }
        >
          <RefreshCw className="size-3.5" />
        </Button>
      }
    >
      <div
        role="group"
        aria-label="Task filters"
        className="flex flex-wrap items-center gap-2 [&_[role=combobox]]:h-9"
      >
        {ownerFilters}
        <Select
          aria-label={`${title} status`}
          className="h-9 w-36 max-w-full"
          value={filter}
          options={filters}
          onValueChange={setFilter}
        />
        <Select
          searchable
          aria-label="Task resource"
          className="h-9 w-36 max-w-full"
          value={resource}
          onValueChange={setResource}
          options={[
            { value: "all", label: "All resources" },
            ...[
              "component",
              "service",
              "image",
              "agent",
              "configuration",
              "host",
              "runner",
              "route",
              "entry",
              "secret",
              "volume",
              "backing_service",
              "zone",
              "attach",
              "dns",
              "connector",
              "script",
              "release_group",
              "tenant",
              "project",
              "environment",
              "backup_source",
              "recovery_point",
            ].map((value) => ({
              value,
              label: value
                .replaceAll("_", " ")
                .replace(/^./, (letter) => letter.toUpperCase()),
            })),
          ]}
        />
        <Select
          searchable
          aria-label="Task operation"
          className="h-9 w-36 max-w-full"
          value={operation}
          onValueChange={setOperation}
          options={[
            { value: "all", label: "All operations" },
            ...[
              "deploy",
              "rollback",
              "backup",
              "backup_prune",
              "restore",
              "attach",
              "detach",
              "run",
              "script",
              "provision",
              "create",
              "update",
              "remove",
              "start",
              "stop",
              "destroy",
              "rotate",
              "fetch",
              "build",
              "prepare",
              "apply",
              "activate",
              "check",
            ].map((value) => ({
              value,
              label:
                value === "activate"
                  ? "Apply software"
                  : value === "destroy"
                    ? "Remove containers"
                    : value
                        .replaceAll("_", " ")
                        .replace(/^./, (letter) => letter.toUpperCase()),
            })),
          ]}
        />
      </div>
      {journal.loading && visible.length > 0 && (
        <p role="status" className="text-xs text-muted-foreground">
          Loading Tasks…
        </p>
      )}
      {journal.loadError && (
        <EmptyState
          embedded
          error
          title="Unable to load Tasks"
          description={journal.loadError}
          action={
            <Button
              variant="outline"
              size="sm"
              disabled={busy}
              onClick={() =>
                void store
                  .loadTaskJournal(
                    surface,
                    scope,
                    journal.failedCursor ?? undefined,
                  )
                  .catch(() => undefined)
              }
            >
              Retry
            </Button>
          }
        />
      )}
      <ResourceTable>
        <Table aria-label={title} className="min-w-[48rem]">
          <TableHeader>
            <TableRow>
              <TableHead>Task</TableHead>
              <TableHead>Status</TableHead>
              <TableHead>Resource</TableHead>
              <TableHead>Scope</TableHead>
              <TableHead className="whitespace-nowrap" aria-sort="descending">
                Created
              </TableHead>
              <TableHead>
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {!visible.length && !journal.loadError && (
              <TableRow>
                <TableCell colSpan={6} className="p-0">
                  <EmptyState
                    embedded
                    loading={journal.loading}
                    title={
                      journal.loading
                        ? "Loading Tasks"
                        : filter !== "all" ||
                            resource !== "all" ||
                            operation !== "all"
                          ? "No matching Tasks"
                          : "No Tasks yet"
                    }
                    description={
                      journal.loading
                        ? undefined
                        : journal.scanLimited
                          ? "Continue to search older Tasks."
                          : filter !== "all" ||
                              resource !== "all" ||
                              operation !== "all"
                            ? "Try another filter."
                            : "Operations in this Environment appear here as they are submitted."
                    }
                  />
                </TableCell>
              </TableRow>
            )}
            {visible.map((task) => (
              <TaskJournalItem
                key={task.id}
                entry={task}
                scope={scope}
                surface={surface}
                tableRow
              />
            ))}
          </TableBody>
        </Table>
      </ResourceTable>
      <TaskPagination scope={scope} surface={surface} />
    </ResourcePanel>
  );
}
