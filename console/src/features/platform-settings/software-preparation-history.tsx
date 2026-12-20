import { useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { ChevronRight, Package, RefreshCw } from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { Disclosure } from "@/components/common/disclosure";
import { ResourcePanel } from "@/components/common/resource-panel";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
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
import { useStore } from "@/lib/store";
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

const componentNames = {
  controller: "Controller",
  agent: "Agent",
  console: "Console",
};

type Component = keyof typeof componentNames;

const selections: Record<SoftwarePreparation["selection"], Component[]> = {
  all: ["controller", "agent", "console"],
  both: ["controller", "agent"],
  controller: ["controller"],
  agent: ["agent"],
  console: ["console"],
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

const sourceNames: Record<SoftwarePreparation["source_kind"], string> = {
  source_ref: "Source ref",
  release: "Published release",
};

function selectionLabel(item: SoftwarePreparation) {
  return selections[item.selection]
    .map((component) => componentNames[component])
    .join(", ");
}

function candidateLabel(item: SoftwarePreparation) {
  return item.source_kind === "source_ref" && /^[a-f0-9]{40}$/i.test(item.ref)
    ? item.ref.slice(0, 12)
    : item.ref;
}

function matchesPreparation(item: SoftwarePreparation, search: string) {
  const values = [
    item.ref,
    item.task_id,
    item.selection,
    selectionLabel(item),
    item.phase,
    phases[item.phase].label,
    item.source_kind,
    sourceNames[item.source_kind],
    item.error_detail,
    item.error_code,
    ...item.provenance.flatMap(({ commit, ref }) => [commit, ref]),
    ...item.artifacts.flatMap(({ reference, manifest_digest }) => [
      reference,
      manifest_digest,
    ]),
  ]
    .join(" ")
    .toLowerCase();
  return search.split(/\s+/).every((term) => values.includes(term));
}

export function SoftwarePreparationHistory({
  work,
  busy,
  onReview,
  prepareAction,
  children,
}: {
  work: PreparationHistory;
  busy: boolean;
  onReview: (taskId: string) => void;
  prepareAction: ReactNode;
  children: ReactNode;
}) {
  const [query, setQuery] = useState("");
  const [component, setComponent] = useState("");
  const [source, setSource] = useState("");
  const [status, setStatus] = useState("");
  const [selectedTask, setSelectedTask] = useState<string | null>(null);
  const lastTask = useRef<string>(null);
  const returnRow = useRef<HTMLButtonElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const search = query.trim().toLowerCase();
  const filtering = Boolean(search || component || source || status);
  const table = useTableView(
    work.items.filter(
      (item) =>
        (!component ||
          selections[item.selection].some((entry) => entry === component)) &&
        (!source || item.source_kind === source) &&
        (!status || item.phase === status) &&
        (!search || matchesPreparation(item, search)),
    ),
    {
      ref: (item) => item.ref,
      created: (item) => item.created_at,
      selection: selectionLabel,
      phase: (item) => phases[item.phase].label,
    },
    "created",
    "desc",
    JSON.stringify([search, component, source, status]),
  );
  const index = table.sortedRows.findIndex(
    (item) => item.task_id === selectedTask,
  );
  const current = table.sortedRows[index];
  const inDetail = Boolean(current);
  const historyError = work.historyError && (
    <p role="alert" className="text-sm text-destructive">
      Could not refresh preparations. {work.historyError}
    </p>
  );

  useLayoutEffect(() => {
    if (inDetail) heading.current?.focus();
    else returnRow.current?.focus();
  }, [inDetail]);

  function open(taskId: string) {
    lastTask.current = taskId;
    setSelectedTask(taskId);
  }

  if (current) {
    return (
      <section className="min-w-0 space-y-4">
        <DetailNavigation
          backLabel="Back to preparations"
          onBack={() => {
            table.setPage(Math.floor(index / table.pageSize));
            setSelectedTask(null);
          }}
          index={index}
          count={table.total}
          onSelect={(next) => open(table.sortedRows[next].task_id)}
        />
        {historyError}
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div className="min-w-0 space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <h2
                ref={heading}
                tabIndex={-1}
                className="min-w-0 text-xl font-semibold tracking-tight [overflow-wrap:anywhere]"
              >
                {candidateLabel(current)}
              </h2>
              <PreparationStatus item={current} />
            </div>
            <p className="text-sm text-muted-foreground">
              <PreparationSource item={current} /> · Created{" "}
              <PreparationTime item={current} />
            </p>
          </div>
          <PreparationActions item={current} busy={busy} onReview={onReview} />
        </div>
        <PreparationDetails key={current.task_id} item={current} />
      </section>
    );
  }

  return (
    <ResourcePanel
      title="Preparations"
      actions={
        <>
          <Button
            size="sm"
            variant="outline"
            disabled={work.loading}
            onClick={() => void work.refresh()}
          >
            <RefreshCw aria-hidden /> Refresh
          </Button>
          {prepareAction}
        </>
      }
    >
      {children}
      {historyError}
      {!work.loaded && !work.historyError ? (
        <p role="status" className="text-sm text-muted-foreground">
          Loading preparations…
        </p>
      ) : (
        <div className="space-y-3">
          <CollectionToolbar
            label="preparations"
            query={query}
            onQueryChange={setQuery}
            filters={[
              {
                label: "Filter by component",
                value: component,
                options: [
                  { value: "", label: "All components" },
                  ...Object.entries(componentNames).map(([value, label]) => ({
                    value,
                    label,
                  })),
                ],
                onValueChange: setComponent,
              },
              {
                label: "Filter by source",
                value: source,
                options: [
                  { value: "", label: "All sources" },
                  ...Object.entries(sourceNames).map(([value, label]) => ({
                    value,
                    label,
                  })),
                ],
                onValueChange: setSource,
              },
              {
                label: "Filter by status",
                value: status,
                options: [
                  { value: "", label: "All statuses" },
                  ...Object.entries(phases).map(([value, { label }]) => ({
                    value,
                    label,
                  })),
                ],
                onValueChange: setStatus,
              },
            ]}
          />
          <ResourceTable>
            <Table aria-label="Software preparations">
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
                {table.rows.map((item) => (
                  <ResourceRow
                    key={item.task_id}
                    onOpen={() => open(item.task_id)}
                  >
                    <TableCell className="w-[30%] min-w-40 py-2">
                      <Button
                        ref={
                          item.task_id === lastTask.current
                            ? returnRow
                            : undefined
                        }
                        aria-label={`View preparation ${item.ref}, task ${item.task_id}`}
                        className="-ml-2 h-auto max-w-full items-start gap-1.5 px-2 py-1 text-left"
                        onClick={() => open(item.task_id)}
                        size="sm"
                        variant="ghost"
                      >
                        <ChevronRight aria-hidden className="mt-0.5 size-4" />
                        <span className="min-w-0">
                          <span className="block max-w-64 truncate font-medium">
                            {candidateLabel(item)}
                          </span>
                          <span className="block text-xs font-normal text-muted-foreground">
                            <PreparationSource item={item} />
                          </span>
                        </span>
                      </Button>
                    </TableCell>
                    <TableCell className="min-w-32 py-2">
                      {selectionLabel(item)}
                    </TableCell>
                    <TableCell className="whitespace-nowrap py-2 tabular-nums text-muted-foreground">
                      <PreparationTime item={item} />
                    </TableCell>
                    <TableCell className="py-2">
                      <PreparationStatus item={item} />
                    </TableCell>
                    <TableCell className="py-2">
                      <PreparationActions
                        item={item}
                        busy={busy}
                        onReview={onReview}
                      />
                    </TableCell>
                  </ResourceRow>
                ))}
                {!table.total && (
                  <TableRow>
                    <TableCell colSpan={5} className="text-muted-foreground">
                      {filtering
                        ? work.nextCursor
                          ? "No matches in loaded preparations."
                          : "No preparations match the search or filters."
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
  const commits = new Set(
    item.provenance.map(({ commit }) => commit).filter(Boolean),
  );
  const [commit] = commits;
  return (
    <>
      {sourceNames[item.source_kind]}
      {commits.size > 1
        ? ` · ${commits.size} revisions`
        : commit &&
          commit !== item.ref && (
            <>
              {" "}
              · <code title={commit}>{commit.slice(0, 12)}</code>
            </>
          )}
    </>
  );
}

function PreparationStatus({ item }: { item: SoftwarePreparation }) {
  const phase = phases[item.phase];
  return <StatusBadge status={phase.tone} label={phase.label} />;
}

function PreparationTime({ item }: { item: SoftwarePreparation }) {
  return (
    <time dateTime={item.created_at}>
      {formatTimestamp(item.created_at, "Not recorded", { seconds: true })}
    </time>
  );
}

function PreparationActions({
  item,
  busy,
  onReview,
}: {
  item: SoftwarePreparation;
  busy: boolean;
  onReview: (taskId: string) => void;
}) {
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-2 whitespace-nowrap">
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
  );
}

function PreparationDetails({ item }: { item: SoftwarePreparation }) {
  const { platform } = useStore();
  return (
    <div className="space-y-4">
      {item.error_detail && (
        <p role="alert" className="break-words text-sm text-destructive">
          {item.error_detail}
        </p>
      )}
      <SettingsGroup title="Selected components" icon={Package}>
        {selections[item.selection].map((component) => {
          const provenance = item.provenance.find(
            (entry) => entry.component === component,
          );
          const artifact = item.artifacts.find(
            (entry) => entry.component === component,
          );
          const installedHosts =
            component === "agent" &&
            item.phase === "verified" &&
            artifact?.reference.endsWith(`@${artifact.manifest_digest}`) &&
            /^sha256:[a-f0-9]{64}$/.test(artifact.manifest_digest)
              ? platform.agents
                  .filter(
                    (agent) => agent.installedImage === artifact.reference,
                  )
                  .map((agent) => agent.host)
              : [];
          return (
            <SettingRow
              key={component}
              label={componentNames[component]}
              detail={
                installedHosts.length
                  ? `Installed on ${installedHosts.join(", ")}`
                  : undefined
              }
              value={
                <SoftwareIdentity
                  version={
                    item.source_kind === "release" ? item.ref : undefined
                  }
                  selectedTag={
                    item.source_kind === "release" ? provenance?.ref : undefined
                  }
                  sourceBuild={item.source_kind === "source_ref"}
                  sourceCommit={provenance?.commit}
                  artifactReference={artifact?.reference}
                  digest={artifact?.manifest_digest}
                  unavailable="Identity pending verification"
                />
              }
            />
          );
        })}
      </SettingsGroup>
      <Disclosure
        summary="Preparation references"
        summaryClassName="text-sm text-muted-foreground"
      >
        <div className="flex flex-wrap gap-x-4 gap-y-1 pt-2">
          <CompactReference label="Task" value={item.task_id} />
          <CompactReference
            label={
              item.source_kind === "source_ref" ? "Git ref" : "Release tag"
            }
            value={item.ref}
          />
          {item.error_code && (
            <CompactReference label="Error code" value={item.error_code} />
          )}
        </div>
      </Disclosure>
    </div>
  );
}
