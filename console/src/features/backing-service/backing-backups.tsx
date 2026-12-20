import { useState } from "react";
import { Link } from "react-router-dom";
import {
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
import { useStore } from "@/lib/store";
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
      <ConsumerBackups g={g} adapterKey={svc.adapter} />
    </>
  );
}

function ConsumerBackups({
  g,
  adapterKey,
}: {
  g: Project;
  adapterKey?: string;
}) {
  const store = useStore();
  const adapter = store.adapters.find((a) => a.key === adapterKey);
  const consumerBackups = store.tenantProjects.flatMap((p) =>
    (p.environments ?? []).flatMap((e) => {
      const backup = e.backup;
      if (!backup) return [];
      return backup.sources
        .filter(
          (source) =>
            source.kind === "attach" &&
            e.attaches.find((attach) => attach.id === source.ref)?.projectId ===
              g.id,
        )
        .map((s) => {
          const attach = e.attaches.find((candidate) => candidate.id === s.ref);
          return {
            href: `/t/${store.tenants.find((tenant) => tenant.id === p.tenantId)?.slug ?? ""}/${p.slug}/${encodeURIComponent(e.name)}?view=operations&panel=backups`,
            project: p.slug,
            environment: e.name,
            services: attach?.service ?? "—",
            database: s.target,
            kind: s.kind,
            enabled: backup.enabled,
            frequency: backup.frequency,
            keep: backup.keep,
            encryption: backup.encryption,
            records: "Environment Backups",
            lastRun: backup.lastRun ?? "—",
            nextRun: backup.nextRun ?? "—",
          };
        });
    }),
  );
  const enabledCount = consumerBackups.filter((c) => c.enabled).length;
  const table = useTableView(
    consumerBackups,
    {
      consumer: (c) => `${c.project}/${c.environment}`,
      database: (c) => c.database,
      kind: (c) => c.kind,
      policy: (c) => Number(c.enabled),
      last: (c) => Date.parse(c.lastRun) || 0,
      next: (c) => Date.parse(c.nextRun) || 0,
    },
    "consumer",
    "asc",
    g.id,
  );
  const disabledCount = consumerBackups.length - enabledCount;
  const noPolicy = (g.consumers?.length ?? 0) - consumerBackups.length;
  return (
    <ResourcePanel
      title="Consumer backups"
      actions={
        <Badge variant={enabledCount > 0 ? "success" : "muted"}>
          {enabledCount} enabled
        </Badge>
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

      {consumerBackups.length === 0 ? (
        <div className="text-xs text-muted-foreground">
          no consumers with backup sources yet
        </div>
      ) : (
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
                <TableSortHead sort={table} field="kind" className="py-2 pr-4">
                  Kind
                </TableSortHead>
                <TableSortHead
                  sort={table}
                  field="policy"
                  className="py-2 pr-4"
                >
                  Policy
                </TableSortHead>
                <TableHead className="py-2 pr-4">Records</TableHead>
                <TableSortHead sort={table} field="last" className="py-2 pr-4">
                  Last run
                </TableSortHead>
                <TableSortHead sort={table} field="next" className="py-2">
                  Next run
                </TableSortHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {table.rows.map((c) => (
                <TableRow
                  key={`${c.project}-${c.environment}-${c.database}`}
                  className="border-b border-border last:border-0"
                >
                  <TableCell className="py-2 pr-4">
                    <span className="font-mono text-xs">
                      {c.project}/{c.environment}
                    </span>
                    <span className="ml-2 font-mono text-xs text-muted-foreground">
                      for {c.services}
                    </span>
                  </TableCell>
                  <TableCell className="py-2 pr-4 font-mono text-xs">
                    {c.database}
                  </TableCell>
                  <TableCell className="py-2 pr-4 font-mono text-xs">
                    {c.kind}
                  </TableCell>
                  <TableCell className="py-2 pr-4">
                    <span className="font-mono text-xs">
                      {c.enabled ? `${c.frequency} · keep ${c.keep}` : "off"}
                    </span>
                    <span className="ml-2 font-mono text-xs text-muted-foreground">
                      {c.enabled ? c.encryption : ""}
                    </span>
                  </TableCell>
                  <TableCell className="py-2 pr-4 text-xs">
                    <Link
                      to={c.href}
                      className="text-primary underline underline-offset-4"
                    >
                      Open backups & restore
                    </Link>
                  </TableCell>
                  <TableCell className="py-2 pr-4 text-xs text-muted-foreground">
                    {c.enabled ? c.lastRun : "—"}
                  </TableCell>
                  <TableCell className="py-2 text-xs text-muted-foreground">
                    {c.enabled ? c.nextRun : "—"}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
          <div className="mt-3">
            <TablePagination table={table} label="Consumers" />
          </div>
        </div>
      )}
    </ResourcePanel>
  );
}
