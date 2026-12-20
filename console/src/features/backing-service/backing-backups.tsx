import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

import {
  ResourcePanel,
  SummaryItem,
  SummaryStrip,
} from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { EmptyState } from "@/components/common/empty-state";
import { useStore } from "@/lib/store";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { Project } from "@/lib/types";
import { BackingBackupPolicyPanel } from "./backing-backup-policy";
import { BackingRecoveryPoints } from "./backing-recovery-points";

export function BackupsTab({
  g,
  env,
  svc,
}: {
  g: Project;
  env: NonNullable<Project["environments"]>[number];
  svc: NonNullable<Project["environments"]>[number]["services"][number];
}) {
  const [backupRevision, setBackupRevision] = useState(0);
  const instanceBackupsSupported =
    (svc.adapter === "postgres" && svc.adapterVersion === "16") ||
    (svc.adapter === "mysql" && svc.adapterVersion === "8.4");
  const instanceBackupsUnavailable =
    g.deletionTaskId || env.deletionTaskId
      ? "This Backing Service is being deleted."
      : env.provisioningState !== "ready"
        ? "Available once Backing Service provisioning succeeds."
        : null;

  return (
    <>
      {instanceBackupsSupported && (
        <>
          <BackingBackupPolicyPanel
            key={`${g.id}:${env.id}:policy`}
            projectId={g.id}
            env={env}
            workspace={g.name}
            unavailable={instanceBackupsUnavailable}
            onBackupSettled={async () =>
              setBackupRevision((value) => value + 1)
            }
          />
          <BackingRecoveryPoints
            key={`${g.id}:${env.id}:points`}
            projectId={g.id}
            environmentId={env.id}
            serviceId={svc.id}
            workspace={g.name}
            runtime={{
              mode: g.backingConnectionMode,
              mounts: svc.mounts,
              volumes: env.volumes,
            }}
            revision={backupRevision}
            unavailable={instanceBackupsUnavailable}
          />
        </>
      )}
      <ConsumerBackups g={g} serviceId={svc.id} adapterKey={svc.adapter} />
    </>
  );
}

function ConsumerBackups({
  g,
  serviceId,
  adapterKey,
}: {
  g: Project;
  serviceId: string;
  adapterKey?: string;
}) {
  const store = useStore();
  const { loadBackupPolicy } = store;
  const adapter = store.adapters.find((a) => a.key === adapterKey);
  const consumers = store.tenantProjects.flatMap((p) =>
    (p.environments ?? []).flatMap((e) => {
      const tenant = store.tenants.find((item) => item.id === p.tenantId);
      if (!tenant) return [];
      const attaches = e.attaches.filter(
        (attach) =>
          attach.backingProjectId === g.id &&
          attach.backingServiceId === serviceId,
      );
      return attaches.length ? [{ tenant, project: p, env: e, attaches }] : [];
    }),
  );
  const environmentIds = consumers
    .map(({ env }) => env.id)
    .sort()
    .join(",");
  useEffect(() => {
    if (adapter?.custom || !environmentIds) return;
    for (const id of environmentIds.split(",")) {
      void loadBackupPolicy(id).catch(() => undefined);
    }
  }, [adapter?.custom, environmentIds, loadBackupPolicy]);

  const pending = consumers.some(({ env }) => {
    const state = store.getBackupPolicyState(env.id);
    return !state.loaded && !state.loadError;
  });
  const failed = consumers.filter(
    ({ env }) => store.getBackupPolicyState(env.id).loadError,
  );
  const [query, setQuery] = useState("");
  const [coverage, setCoverage] = useState("");
  const consumerBackups = consumers.flatMap(
    ({ tenant, project, env, attaches }) => {
      const state = store.getBackupPolicyState(env.id);
      const backup = state.policy;
      const scope = [tenant.slug, project.slug, env.name];
      const path = scope.map(encodeURIComponent).join("/");
      return attaches.map((attach) => {
        const source =
          state.loaded && !state.loadError
            ? backup.sources.find(
                (item) => item.kind === "attach" && item.targetId === attach.id,
              )
            : undefined;
        const params = new URLSearchParams({
          view: "operations",
          panel: "backups",
        });
        if (source) params.set("backupSource", source.id);
        const status = state.loadError
          ? "Unavailable"
          : !state.loaded
            ? "Loading"
            : !source
              ? "No backup source"
              : backup.enabled
                ? "Enabled"
                : "Disabled";
        return {
          id: attach.id,
          href: `/t/${path}?${params}`,
          scope: scope.join("/"),
          service: attach.service,
          connection: attach.name,
          database: attach.database === "—" ? attach.name : attach.database,
          status,
          source,
          backup,
        };
      });
    },
  );
  const enabledCount = consumerBackups.filter(
    (c) => c.status === "Enabled",
  ).length;
  const disabledCount = consumerBackups.filter(
    (c) => c.status === "Disabled",
  ).length;
  const noPolicy = consumerBackups.filter(
    (c) => c.status === "No backup source",
  ).length;
  const needle = query.trim().toLowerCase();
  const table = useTableView(
    consumerBackups.filter(
      (c) =>
        (!coverage || coverage === c.status) &&
        [c.scope, c.service, c.database, c.connection]
          .join(" ")
          .toLowerCase()
          .includes(needle),
    ),
    {
      consumer: (c) => `${c.scope}/${c.service}`,
      database: (c) => c.database,
      policy: (c) => c.status,
      next: (c) =>
        c.status === "Enabled" ? Date.parse(c.backup.nextRunAt ?? "") || 0 : 0,
    },
    "consumer",
    "asc",
    JSON.stringify([g.id, query, coverage]),
  );
  return (
    <ResourcePanel
      title="Consumer backups"
      actions={
        !adapter?.custom && (
          <Badge variant="muted">
            {consumerBackups.length}{" "}
            {consumerBackups.length === 1 ? "connection" : "connections"}
          </Badge>
        )
      }
    >
      {adapter?.custom ? (
        <p className="text-xs text-muted-foreground">
          Managed backups are not supported for Custom Backing Services.
        </p>
      ) : (
        <p className="text-xs text-muted-foreground">
          Manage backups in each connected Environment.
        </p>
      )}

      {!adapter?.custom && (
        <SummaryStrip>
          <SummaryItem label="Enabled">{enabledCount}</SummaryItem>
          <SummaryItem label="Disabled">{disabledCount}</SummaryItem>
          <SummaryItem label="No backup source">{noPolicy}</SummaryItem>
        </SummaryStrip>
      )}

      {!adapter?.custom && pending && (
        <EmptyState embedded loading title="Loading consumer backup policies" />
      )}
      {!adapter?.custom && failed.length > 0 && (
        <EmptyState
          embedded
          error
          title="Some consumer backup policies are unavailable"
          description={failed
            .map(
              ({ tenant, project, env }) =>
                `${tenant.slug}/${project.slug}/${env.name}`,
            )
            .join(", ")}
          action={
            <Button
              variant="outline"
              size="sm"
              onClick={() => {
                for (const { env } of failed)
                  void loadBackupPolicy(env.id).catch(() => undefined);
              }}
            >
              Retry
            </Button>
          }
        />
      )}
      {!adapter?.custom &&
        !pending &&
        !failed.length &&
        !consumerBackups.length && (
          <EmptyState embedded title="No connected consumers yet" />
        )}
      {!adapter?.custom && consumerBackups.length > 0 && (
        <div className="space-y-3">
          <CollectionToolbar
            label="consumers"
            query={query}
            onQueryChange={setQuery}
            filters={[
              {
                label: "Backup coverage",
                value: coverage,
                onValueChange: setCoverage,
                options: [
                  { label: "All coverage", value: "" },
                  ...[
                    "Enabled",
                    "Disabled",
                    "No backup source",
                    "Unavailable",
                    "Loading",
                  ].map((label) => ({ label, value: label })),
                ],
              },
            ]}
          />
          <div className="overflow-x-auto">
            <Table className="w-full text-sm">
              <TableHeader>
                <TableRow className="border-b border-border text-left text-xs font-semibold text-muted-foreground">
                  <TableSortHead
                    sort={table}
                    field="consumer"
                    className="py-2 pr-4"
                  >
                    Consumer
                  </TableSortHead>
                  <TableSortHead
                    sort={table}
                    field="database"
                    className="py-2 pr-4"
                  >
                    Database
                  </TableSortHead>
                  <TableSortHead
                    sort={table}
                    field="policy"
                    className="py-2 pr-4"
                  >
                    Policy
                  </TableSortHead>
                  <TableHead className="py-2 pr-4">Backups</TableHead>
                  <TableSortHead sort={table} field="next" className="py-2">
                    Next run
                  </TableSortHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {table.rows.map((c) => (
                  <TableRow
                    key={c.id}
                    className="border-b border-border last:border-0"
                  >
                    <TableCell className="py-2 pr-4">
                      <div className="font-medium">{c.service}</div>
                      <div className="text-xs text-muted-foreground">
                        {c.scope}
                      </div>
                    </TableCell>
                    <TableCell className="py-2 pr-4 font-mono text-xs">
                      {c.database}
                      {c.connection !== c.database && (
                        <div className="text-muted-foreground">
                          {c.connection}
                        </div>
                      )}
                    </TableCell>
                    <TableCell className="py-2 pr-4">
                      <span className="text-xs">{c.status}</span>
                      {c.status === "Enabled" && (
                        <div className="text-xs text-muted-foreground">
                          {c.backup.frequency} · keep {c.backup.keep} ·{" "}
                          {c.backup.encryption}
                        </div>
                      )}
                    </TableCell>
                    <TableCell className="py-2 pr-4 text-xs">
                      <Link
                        to={c.href}
                        className="text-primary underline underline-offset-4"
                      >
                        {c.source
                          ? "Open recovery points"
                          : "Open environment backups"}
                      </Link>
                    </TableCell>
                    <TableCell className="py-2 text-xs text-muted-foreground">
                      {c.status === "Enabled"
                        ? formatTimestamp(c.backup.nextRunAt ?? "", "—")
                        : "—"}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
          {!table.total && (
            <EmptyState embedded title="No matching consumers" />
          )}
          <div className="mt-3">
            <TablePagination table={table} label="Consumers" />
          </div>
        </div>
      )}
    </ResourcePanel>
  );
}
