import { useEffect, useState } from "react";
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
import { Button } from "@/components/ui/button";
import { EmptyState } from "@/components/common/empty-state";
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
  let noPolicy = 0;
  const consumerBackups = consumers.flatMap(
    ({ tenant, project, env, attaches }) => {
      const state = store.getBackupPolicyState(env.id);
      if (!state.loaded || state.loadError) return [];
      const backup = state.policy;
      return attaches.flatMap((attach) => {
        const sources = backup.sources.filter(
          (source) => source.kind === "attach" && source.targetId === attach.id,
        );
        if (!sources.length) noPolicy += 1;
        return sources.map((source) => {
          const path = [tenant.slug, project.slug, env.name]
            .map(encodeURIComponent)
            .join("/");
          const params = new URLSearchParams({
            view: "operations",
            panel: "backups",
            backupSource: source.id,
          });
          return {
            id: source.id,
            href: `/t/${path}?${params}`,
            project: project.slug,
            environment: env.name,
            service: attach.service,
            database: attach.database === "—" ? attach.name : attach.database,
            enabled: backup.enabled,
            frequency: backup.frequency,
            keep: backup.keep,
            encryption: backup.encryption,
            nextRun: backup.nextRunAt,
          };
        });
      });
    },
  );
  const enabledCount = consumerBackups.filter((c) => c.enabled).length;
  const table = useTableView(
    consumerBackups,
    {
      consumer: (c) => `${c.project}/${c.environment}`,
      database: (c) => c.database,
      policy: (c) => Number(c.enabled),
      next: (c) => Date.parse(c.nextRun ?? "") || 0,
    },
    "consumer",
    "asc",
    g.id,
  );
  const disabledCount = consumerBackups.length - enabledCount;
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

      {!adapter?.custom && pending && (
        <EmptyState embedded loading title="Loading consumer backup policies" />
      )}
      {!adapter?.custom && failed.length > 0 && (
        <EmptyState
          embedded
          error
          title="Some consumer backup policies are unavailable"
          description={failed
            .map(({ project, env }) => `${project.slug}/${env.name}`)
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
          <EmptyState embedded title="No consumers with backup sources yet" />
        )}
      {!adapter?.custom && consumerBackups.length > 0 && (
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
                <TableHead className="py-2 pr-4">Records</TableHead>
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
                    <span className="font-mono text-xs">
                      {c.project}/{c.environment}
                    </span>
                    <span className="ml-2 font-mono text-xs text-muted-foreground">
                      for {c.service}
                    </span>
                  </TableCell>
                  <TableCell className="py-2 pr-4 font-mono text-xs">
                    {c.database}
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
                      Open recovery points
                    </Link>
                  </TableCell>
                  <TableCell className="py-2 text-xs text-muted-foreground">
                    {c.enabled ? (c.nextRun ?? "—") : "—"}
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
