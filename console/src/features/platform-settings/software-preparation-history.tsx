import { Fragment, useState } from "react";
import { ChevronRight, RefreshCw } from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import { ResourcePanel } from "@/components/common/resource-panel";
import { ResourceTable } from "@/components/common/resource-table";
import { StatusBadge } from "@/components/common/status-badge";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { SoftwarePreparation } from "./software-api";
import type { useSoftwarePreparations } from "./use-software-preparations";

type PreparationHistory = Pick<
  ReturnType<typeof useSoftwarePreparations>,
  | "items"
  | "loaded"
  | "loading"
  | "historyError"
  | "nextCursor"
  | "refresh"
  | "loadOlder"
>;

const selections: Record<SoftwarePreparation["selection"], string> = {
  all: "Controller, Agent, Console",
  both: "Controller, Agent",
  controller: "Controller",
  agent: "Agent",
  console: "Console",
};

const phases: Record<
  SoftwarePreparation["phase"],
  { label: string; tone: string }
> = {
  accepted: { label: "Accepted", tone: "queued" },
  preparing: { label: "Preparing", tone: "preparing" },
  agent_published: { label: "Agent published", tone: "preparing" },
  controller_published: { label: "Controller published", tone: "preparing" },
  verified: { label: "Verified", tone: "succeeded" },
  failed: { label: "Failed", tone: "failed" },
};

function sourceLabel(item: SoftwarePreparation) {
  return item.source_kind === "source_ref" ? "Source ref" : "Published release";
}

function matchesPreparation(item: SoftwarePreparation, query: string) {
  const text = [
    item.ref,
    item.task_id,
    item.selection,
    selections[item.selection],
    item.phase,
    phases[item.phase].label,
    item.source_kind,
    sourceLabel(item),
    item.error_detail,
    ...item.provenance.flatMap(({ commit, ref }) => [commit, ref]),
    ...item.artifacts.flatMap(({ reference, manifest_digest }) => [
      reference,
      manifest_digest,
    ]),
  ]
    .join(" ")
    .toLowerCase();
  return query.split(/\s+/).every((term) => text.includes(term));
}

export function SoftwarePreparationHistory({
  work,
  busy,
  onReview,
}: {
  work: PreparationHistory;
  busy: boolean;
  onReview: (taskId: string) => void;
}) {
  const [query, setQuery] = useState("");
  const [expandedTask, setExpandedTask] = useState<string | null>(null);
  const search = query.trim().toLowerCase();
  const table = useTableView(
    search
      ? work.items.filter((item) => matchesPreparation(item, search))
      : work.items,
    {
      ref: (item) => item.ref,
      created: (item) => item.created_at,
      selection: (item) => selections[item.selection],
      phase: (item) => phases[item.phase].label,
    },
    "created",
    "desc",
    search,
  );
  return (
    <ResourcePanel
      title="Preparations"
      actions={
        <Button
          size="sm"
          variant="outline"
          disabled={work.loading}
          onClick={() => void work.refresh()}
        >
          <RefreshCw aria-hidden /> Refresh
        </Button>
      }
    >
      {work.historyError && (
        <p role="alert" className="mb-3 text-sm text-destructive">
          Could not refresh preparations. {work.historyError}
        </p>
      )}
      {!work.loaded && work.loading ? (
        <p className="text-sm text-muted-foreground">Loading preparations…</p>
      ) : (
        <div className="space-y-3">
          <CollectionToolbar
            label="preparations"
            query={query}
            onQueryChange={setQuery}
          />
          <ResourceTable>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableSortHead sort={table} field="ref">
                    Candidate
                  </TableSortHead>
                  <TableSortHead sort={table} field="selection">
                    Components
                  </TableSortHead>
                  <TableSortHead sort={table} field="created">
                    Created
                  </TableSortHead>
                  <TableSortHead sort={table} field="phase">
                    Status
                  </TableSortHead>
                  <TableHead>Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {table.rows.map((item) => {
                  const expanded = item.task_id === expandedTask;
                  const detailId = `preparation-details-${item.task_id}`;
                  const phase = phases[item.phase];
                  return (
                    <Fragment key={item.task_id}>
                      <TableRow>
                        <TableCell className="w-[30%] min-w-44 py-2">
                          <Button
                            aria-expanded={expanded}
                            aria-controls={expanded ? detailId : undefined}
                            aria-label={`Artifact details for ${item.ref}, task ${item.task_id}`}
                            className="-ml-2 h-auto max-w-full items-start gap-1.5 px-2 py-1 text-left"
                            onClick={() =>
                              setExpandedTask(expanded ? null : item.task_id)
                            }
                            size="sm"
                            variant="ghost"
                          >
                            <ChevronRight
                              aria-hidden
                              className={
                                expanded
                                  ? "mt-0.5 size-4 rotate-90"
                                  : "mt-0.5 size-4"
                              }
                            />
                            <span className="min-w-0">
                              <span className="block max-w-64 truncate font-mono font-medium">
                                {item.source_kind === "source_ref" &&
                                /^[a-f0-9]{40}$/i.test(item.ref)
                                  ? item.ref.slice(0, 12)
                                  : item.ref}
                              </span>
                              <PreparationSource item={item} />
                            </span>
                          </Button>
                        </TableCell>
                        <TableCell className="min-w-32 py-2">
                          {selections[item.selection]}
                        </TableCell>
                        <TableCell className="whitespace-nowrap py-2 tabular-nums text-muted-foreground">
                          <time dateTime={item.created_at}>
                            {formatTimestamp(item.created_at, "Not recorded", {
                              seconds: true,
                            })}
                          </time>
                        </TableCell>
                        <TableCell className="py-2">
                          <StatusBadge
                            status={phase.tone}
                            label={phase.label}
                          />
                        </TableCell>
                        <TableCell className="py-2">
                          <div className="flex items-center gap-3 whitespace-nowrap">
                            <TaskLink taskId={item.task_id} />
                            <Button
                              size="sm"
                              variant="outline"
                              disabled={busy || item.phase === "failed"}
                              onClick={() => onReview(item.task_id)}
                            >
                              Review &amp; apply
                            </Button>
                          </div>
                        </TableCell>
                      </TableRow>
                      {expanded && (
                        <TableRow
                          id={detailId}
                          className="bg-muted/30 hover:bg-muted/30"
                        >
                          <TableCell colSpan={5}>
                            <PreparationDetails item={item} />
                          </TableCell>
                        </TableRow>
                      )}
                    </Fragment>
                  );
                })}
                {table.total === 0 && (
                  <TableRow>
                    <TableCell colSpan={5} className="text-muted-foreground">
                      {search
                        ? work.nextCursor
                          ? "No matches in loaded preparations."
                          : "No preparations match your search."
                        : "No software prepared yet."}
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </ResourceTable>
          <TablePagination table={table} label="preparations" />
        </div>
      )}
      {work.nextCursor && (
        <Button
          className="mt-3"
          variant="outline"
          disabled={work.loading}
          onClick={() => void work.loadOlder()}
        >
          Load older preparations
        </Button>
      )}
    </ResourcePanel>
  );
}

function PreparationSource({ item }: { item: SoftwarePreparation }) {
  const [first, ...others] = item.provenance;
  const commit =
    item.source_kind === "source_ref" &&
    first?.commit &&
    others.every(({ commit }) => commit === first.commit)
      ? first.commit
      : null;
  return (
    <span className="block text-xs font-normal text-muted-foreground">
      {sourceLabel(item)}
      {commit && commit !== item.ref && (
        <>
          {" "}
          · <code>{commit.slice(0, 8)}</code>
        </>
      )}
    </span>
  );
}

function PreparationDetails({ item }: { item: SoftwarePreparation }) {
  const components =
    item.selection === "all"
      ? (["controller", "agent", "console"] as const)
      : item.selection === "both"
        ? (["controller", "agent"] as const)
        : [item.selection];
  return (
    <div className="space-y-3 py-2">
      {item.error_detail && (
        <p className="max-w-prose break-words text-sm text-destructive">
          {item.error_detail}
        </p>
      )}
      <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
        <CompactReference label="Preparation task" value={item.task_id} />
        <span className="min-w-0 max-w-full break-all text-xs text-muted-foreground">
          {sourceLabel(item)} <code>{item.ref}</code>
        </span>
      </div>
      <div className="grid gap-3 @[42rem]:grid-cols-[repeat(auto-fit,minmax(12rem,1fr))]">
        {components.map((component) => {
          const provenance = item.provenance.find(
            (entry) => entry.component === component,
          );
          const artifact = item.artifacts.find(
            (entry) => entry.component === component,
          );
          return (
            <div
              key={component}
              className="min-w-0 space-y-1 rounded-lg border border-border bg-card p-3"
            >
              <p className="text-xs font-semibold capitalize text-muted-foreground">
                {component}
              </p>
              <SoftwareIdentity
                version={item.source_kind === "release" ? item.ref : undefined}
                selectedTag={
                  item.source_kind === "release" ? provenance?.ref : undefined
                }
                sourceBuild={item.source_kind === "source_ref"}
                sourceCommit={provenance?.commit}
                artifactReference={artifact?.reference}
                digest={artifact?.manifest_digest}
                unavailable="Identity pending verification"
              />
            </div>
          );
        })}
      </div>
    </div>
  );
}
