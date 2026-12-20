import { ChevronRight } from "lucide-react";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { EmptyState } from "@/components/common/empty-state";
import { ResourcePanel } from "@/components/common/resource-panel";
import { RemoteHostFacts } from "@/features/remote-host/remote-host-facts";
import { LocalAgentDetail } from "./platform-agent-page";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import { StatusBadge, statusLabel } from "@/components/common/status-badge";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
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
import {
  isRemoteEnrollmentUnavailable,
  listAllRemoteHosts,
  type RemoteHost,
} from "@/features/remote-host/remote-host-api";
import { formatAgentLabels, formatLastReportAt } from "@/lib/agent-read-model";
import { useStore } from "@/lib/store";
import type { PlatformAgent } from "@/lib/types";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { useEffect, useRef, useState } from "react";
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
  const { platform, agentsLoading, agentError } = useStore();
  const lastSelected = useRef<string>(null);
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState<string>();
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
        if (isRemoteEnrollmentUnavailable(error)) {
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
  const [kind, setKind] = useState("all");
  const query = search.trim().toLowerCase();
  const filtered = rows.filter(
    (row) =>
      (kind === "all" || kind === row.kind) &&
      [
        row.name,
        row.id,
        inventoryStatusLabel(row),
        ...(row.kind === "local"
          ? [row.agent.version ?? "", ...formatAgentLabels(row.agent.labels)]
          : []),
      ].some((value) => value.toLowerCase().includes(query)),
  );
  const table = useTableView(
    filtered,
    inventorySort,
    "name",
    "asc",
    JSON.stringify([query, kind]),
  );
  const selected = rows.find((row) => row.id === selectedId);
  const activeId = selected?.id;
  const loading = agentsLoading || (!remoteHosts && !remoteError);
  const emptyLabel = loading
    ? "Loading Agents…"
    : agentError || remoteError
      ? "Agent inventory is unavailable."
      : query || kind !== "all"
        ? "No Agents match your search."
        : "No Agents are enrolled.";
  useEffect(() => {
    if (activeId) {
      lastSelected.current = activeId;
    } else if (lastSelected.current) {
      document.getElementById(`agent-row-${lastSelected.current}`)?.focus();
    }
  }, [activeId]);

  if (selected) {
    return (
      <section
        aria-label={`Agent details for ${selected.name}`}
        className="min-w-0 space-y-4"
      >
        <DetailNavigation
          backLabel="Back to Agents"
          onBack={() => setSelectedId(undefined)}
          index={table.sortedRows.findIndex((row) => row.id === selected.id)}
          count={table.total}
          onSelect={(index) => setSelectedId(table.sortedRows[index].id)}
        />
        {selected.kind === "local" ? (
          <LocalAgentDetail key={selected.id} agent={selected.agent} />
        ) : (
          <ResourcePanel
            title={selected.name}
            actions={
              <Link
                to={`/platform/agents?tab=registrations&host=${encodeURIComponent(selected.host.id)}`}
                className={buttonVariants({ variant: "outline", size: "sm" })}
              >
                Manage enrollment
              </Link>
            }
          >
            <RemoteHostFacts host={selected.host} />
          </ResourcePanel>
        )}
      </section>
    );
  }

  return (
    <div className="min-w-0 space-y-3">
      <CollectionToolbar
        label="Agents"
        query={search}
        onQueryChange={setSearch}
        filters={[
          {
            label: "Filter Agents by location",
            value: kind,
            onValueChange: setKind,
            options: [
              { value: "all", label: "All hosts" },
              { value: "local", label: "Current host" },
              { value: "remote", label: "Remote hosts" },
            ],
          },
        ]}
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
      {table.rows.length ? (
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
                <TableHead aria-label="Open Agent" />
              </TableRow>
            </TableHeader>
            <TableBody>
              {table.rows.map((row) => (
                <ResourceRow
                  key={row.id}
                  onOpen={() => setSelectedId(row.id)}
                  className="selection-surface"
                  data-selected={lastSelected.current === row.id}
                >
                  <TableCell>
                    <Button
                      type="button"
                      variant="link"
                      size="content"
                      id={`agent-row-${row.id}`}
                      onClick={() => setSelectedId(row.id)}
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
                          <span aria-label="Not reported">—</span>
                        </TableCell>
                      ),
                    )
                  )}
                  <TableCell className="text-right">
                    <ChevronRight
                      className="ml-auto size-4 text-muted-foreground"
                      aria-hidden
                    />
                  </TableCell>
                </ResourceRow>
              ))}
            </TableBody>
          </Table>
        </ResourceTable>
      ) : (
        <EmptyState title={emptyLabel} />
      )}
      {table.pages > 1 && <TablePagination table={table} label="Agents" />}
    </div>
  );
}
