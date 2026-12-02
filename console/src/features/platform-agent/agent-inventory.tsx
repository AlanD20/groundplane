import { ResourcePanel } from "@/components/common/resource-panel";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import { StatusBadge, statusLabel } from "@/components/common/status-badge";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button, buttonVariants } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { PlatformAgentActions } from "@/features/platform-agent/platform-agent-actions";
import {
  listAllRemoteHosts,
  type RemoteHost,
} from "@/features/remote-host/remote-host-api";
import { formatAgentLabels, formatLastReportAt } from "@/lib/agent-read-model";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { useStore } from "@/lib/store";
import type { PlatformAgent } from "@/lib/types";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { Plus } from "lucide-react";
import { useId, useState } from "react";
import { Link } from "react-router-dom";

type InventoryAgent =
  | { kind: "local"; id: string; name: string; agent: PlatformAgent }
  | { kind: "remote"; id: string; name: string; host: RemoteHost };

function inventoryStatus(row: InventoryAgent) {
  return row.kind === "local"
    ? row.agent.status
    : row.host.connected
      ? "online"
      : "offline";
}

function inventoryStatusLabel(row: InventoryAgent) {
  return row.kind === "remote" && row.host.connected
    ? "Connected"
    : statusLabel(inventoryStatus(row));
}

const inventorySort = {
  name: (row: InventoryAgent) => row.name,
  health: inventoryStatusLabel,
};

export function AgentInventory() {
  const {
    platform,
    host,
    agentsLoading,
    agentError,
    refreshAgents,
    joinAgent,
  } = useStore();
  const detailId = useId();
  const [joinOpen, setJoinOpen] = useState(false);
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState("");
  const [remoteHosts, setRemoteHosts] = useState<RemoteHost[]>();
  const [remoteError, setRemoteError] = useState("");
  const [retry, setRetry] = useState(0);

  useVisibleRefresh(
    async (signal) => {
      try {
        const hosts = await listAllRemoteHosts(signal);
        if (signal.aborted) return;
        setRemoteHosts(hosts.filter((entry) => entry.state === "enrolled"));
        setRemoteError("");
      } catch (error) {
        if (signal.aborted) return;
        if (
          error instanceof ControllerRequestError &&
          error.status === 503 &&
          error.detail === "Remote Host enrollment is unavailable"
        ) {
          setRemoteHosts([]);
          setRemoteError("");
        } else {
          setRemoteError(
            error instanceof Error
              ? error.message
              : "Unable to load remote Agents.",
          );
        }
      }
    },
    { key: String(retry) },
  );

  const rows: InventoryAgent[] = [
    ...platform.agents.map((agent): InventoryAgent => ({
      kind: "local",
      id: agent.id,
      name: agent.host,
      agent,
    })),
    ...(remoteHosts ?? []).map((host): InventoryAgent => ({
      kind: "remote",
      id: host.id,
      name: host.name,
      host,
    })),
  ];
  const query = search.trim().toLowerCase();
  const filtered = rows.filter((row) =>
    [
      row.name,
      inventoryStatusLabel(row),
      ...(row.kind === "local"
        ? [row.agent.version ?? "", ...formatAgentLabels(row.agent.labels)]
        : []),
    ].some((value) => value.toLowerCase().includes(query)),
  );
  const table = useTableView(filtered, inventorySort, "name", "asc", query);
  const selected = rows.find((row) => row.id === selectedId);
  const loading = agentsLoading || (!remoteHosts && !remoteError);
  const canJoin = !agentsLoading && !agentError && platform.agents.length === 0;
  const emptyLabel = loading
    ? "Loading Agents…"
    : agentError || remoteError
      ? "Agent inventory is unavailable."
      : query
        ? "No Agents match your search."
        : "No Agents are enrolled.";
  const showDetails = (row: InventoryAgent) =>
    setSelectedId((previous) => (previous === row.id ? "" : row.id));

  return (
    <>
      <ResourcePanel
        title="Agent inventory"
        actions={
          canJoin && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={() => setJoinOpen(true)}
            >
              <Plus aria-hidden /> Join current host
            </Button>
          )
        }
      >
        <CollectionToolbar
          label="Agents"
          query={search}
          onQueryChange={setSearch}
        />
        {agentError && (
          <p role="alert" className="text-sm text-destructive">
            {agentError}
          </p>
        )}
        {remoteError && (
          <div className="flex flex-wrap items-center gap-2 text-sm text-destructive">
            <p role="alert">
              Remote Agents could not be refreshed. {remoteError}
            </p>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => setRetry((value) => value + 1)}
            >
              Retry
            </Button>
          </div>
        )}
        <ResourceTable>
          <Table className="whitespace-nowrap">
            <TableHeader>
              <TableRow>
                <TableSortHead sort={table} field="name">
                  Agent
                </TableSortHead>
                <TableSortHead sort={table} field="health">
                  Health
                </TableSortHead>
                <TableHead>Installed version</TableHead>
                <TableHead>Labels</TableHead>
                <TableHead>In-flight tasks</TableHead>
                <TableHead>Last report</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {table.rows.map((row) => (
                <ResourceRow
                  key={row.id}
                  onOpen={() => showDetails(row)}
                  className={
                    selected?.id === row.id
                      ? "bg-accent"
                      : "even:bg-background/50"
                  }
                >
                  <TableCell>
                    <Button
                      type="button"
                      variant="link"
                      size="content"
                      aria-expanded={selected?.id === row.id}
                      aria-controls={
                        selected?.id === row.id ? detailId : undefined
                      }
                      onClick={() => showDetails(row)}
                    >
                      {row.name}
                    </Button>
                    <span className="block text-xs text-muted-foreground">
                      {row.kind === "local" ? "Current host" : "Remote"}
                    </span>
                  </TableCell>
                  <TableCell>
                    <StatusBadge
                      status={inventoryStatus(row)}
                      label={inventoryStatusLabel(row)}
                    />
                  </TableCell>
                  {row.kind === "local" ? (
                    <>
                      <TableCell>
                        <SoftwareIdentity
                          artifactReference={row.agent.installedImage}
                          sourceBuild={row.agent.source?.kind === "source_ref"}
                          sourceCommit={row.agent.source?.commit}
                          version={row.agent.version}
                          showReferences={false}
                          unavailable="Not reported"
                        />
                      </TableCell>
                      <TableCell>
                        {formatAgentLabels(row.agent.labels).join(", ") ||
                          "None"}
                      </TableCell>
                      <TableCell className="tabular-nums">
                        {row.agent.inFlight}
                      </TableCell>
                      <TableCell>
                        {formatLastReportAt(row.agent.lastReportAt)}
                      </TableCell>
                    </>
                  ) : (
                    ["version", "labels", "tasks", "last report"].map(
                      (field) => (
                        <TableCell
                          key={field}
                          className="text-xs text-muted-foreground"
                        >
                          Not reported
                        </TableCell>
                      ),
                    )
                  )}
                </ResourceRow>
              ))}
              {table.rows.length === 0 && (
                <TableRow>
                  <TableCell
                    colSpan={6}
                    className="py-6 text-center text-xs text-muted-foreground"
                  >
                    {emptyLabel}
                  </TableCell>
                </TableRow>
              )}
            </TableBody>
          </Table>
        </ResourceTable>
        {table.pages > 1 && <TablePagination table={table} label="Agents" />}
      </ResourcePanel>
      {selected && (
        <section
          id={detailId}
          aria-label={`Agent details for ${selected.name}`}
        >
          <ResourcePanel
            title={selected.name}
            actions={
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={() => setSelectedId("")}
              >
                Close details
              </Button>
            }
          >
            <dl className="grid gap-3 text-sm sm:grid-cols-3">
              <div>
                <dt className="text-xs text-muted-foreground">Health</dt>
                <dd>
                  <StatusBadge
                    status={inventoryStatus(selected)}
                    label={inventoryStatusLabel(selected)}
                  />
                </dd>
              </div>
              {selected.kind === "local" ? (
                <>
                  <div>
                    <dt className="text-xs text-muted-foreground">
                      In-flight tasks
                    </dt>
                    <dd>{selected.agent.inFlight}</dd>
                  </div>
                  <div>
                    <dt className="text-xs text-muted-foreground">
                      Last report
                    </dt>
                    <dd>{formatLastReportAt(selected.agent.lastReportAt)}</dd>
                  </div>
                </>
              ) : (
                <>
                  <div>
                    <dt className="text-xs text-muted-foreground">Agent ID</dt>
                    <dd className="break-all font-mono text-xs">
                      {selected.host.agent_id ?? "Not reported"}
                    </dd>
                  </div>
                  <div>
                    <dt className="text-xs text-muted-foreground">
                      Enrollment generation
                    </dt>
                    <dd>{selected.host.generation}</dd>
                  </div>
                </>
              )}
            </dl>
            <div className="flex flex-wrap items-center gap-2">
              {selected.kind === "local" ? (
                <>
                  <Link
                    to={`/platform/agents/${selected.agent.id}`}
                    className={buttonVariants({
                      variant: "outline",
                      size: "sm",
                    })}
                  >
                    Agent settings
                  </Link>
                  <PlatformAgentActions
                    key={selected.agent.id}
                    agent={selected.agent}
                    allowRemove
                  />
                </>
              ) : (
                <Link
                  to={`/platform/agents?tab=registrations&host=${encodeURIComponent(selected.host.id)}`}
                  className={buttonVariants({ variant: "outline", size: "sm" })}
                >
                  Manage enrollment
                </Link>
              )}
            </div>
          </ResourcePanel>
        </section>
      )}
      <TaskRunnerDialog
        open={joinOpen}
        onOpenChange={(next) => {
          setJoinOpen(next);
          if (!next) void refreshAgents();
        }}
        title="Join local Agent"
        type="create"
        target={host?.hostname ?? "unavailable"}
        workspace="platform"
        startLabel="Join Agent"
        runAfter
        onDispatch={async (after) => (await joinAgent(after)).task_id}
      />
    </>
  );
}
