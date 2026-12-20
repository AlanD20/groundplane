import { useCallback, useEffect, useRef, useState } from "react";
import { CopyButton } from "@/components/common/copy-button";
import { EmptyState } from "@/components/common/empty-state";
import { ResourcePanel } from "@/components/common/resource-panel";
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
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import { BackingInstanceRestore } from "./backing-instance-restore";
import type { PostgresVolumeInventory } from "./backing-postgres-volume-fields";

type PointPageResponse =
  operations["backing-service.backup.points.list"]["responses"][200]["content"]["application/json"];
type PointPage = Omit<PointPageResponse, "items"> & {
  items: NonNullable<PointPageResponse["items"]>;
};

function archiveSize(bytes: number) {
  const scale =
    bytes >= 1024 ** 3 ? 3 : bytes >= 1024 ** 2 ? 2 : bytes >= 1024 ? 1 : 0;
  return `${(bytes / 1024 ** scale).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${["B", "KiB", "MiB", "GiB"][scale]}`;
}

export function BackingRecoveryPoints({
  projectId,
  environmentId,
  serviceId,
  runtime,
  revision,
  unavailable,
}: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  runtime: PostgresVolumeInventory;
  revision?: number;
  unavailable: string | null;
}) {
  const { connectors } = useStore();
  const [page, setPage] = useState<PointPage | null>(null);
  const [restorePoint, setRestorePoint] = useState<
    PointPage["items"][number] | null
  >(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<{
    message: string;
    cursor?: string;
  } | null>(null);
  const pending = useRef<AbortController | null>(null);
  const load = useCallback(
    async (cursor?: string) => {
      if (pending.current) return;
      const request = new AbortController();
      pending.current = request;
      setLoading(true);
      setError(null);
      const query = cursor ? `?${new URLSearchParams({ cursor })}` : "";
      try {
        const response = await controllerRequest<PointPageResponse>(
          `/backing-services/${encodeURIComponent(projectId)}/recovery-points${query}`,
          200,
          { signal: request.signal },
        );
        if (request.signal.aborted) return;
        const received = { ...response, items: response.items ?? [] };
        if (cursor && received.next_cursor === cursor) {
          throw new Error(
            "Controller returned a recovery-point page that did not advance.",
          );
        }
        if (
          received.items.some(
            (point) =>
              point.status !== "verified" ||
              point.source_kind !== "instance" ||
              point.target_id !== serviceId ||
              !point.encrypted,
          )
        ) {
          throw new Error(
            "Controller returned a recovery point outside verified instance history.",
          );
        }
        setPage((current) => {
          if (!cursor || !current) return received;
          const known = new Set(current.items.map((point) => point.id));
          return {
            ...received,
            items: [
              ...current.items,
              ...received.items.filter((point) => !known.has(point.id)),
            ],
          };
        });
      } catch (failure) {
        if (!request.signal.aborted) {
          setError({
            cursor,
            message:
              failure instanceof Error
                ? failure.message
                : "Unable to read instance recovery points.",
          });
        }
      } finally {
        if (pending.current === request) {
          pending.current = null;
          setLoading(false);
        }
      }
    },
    [projectId, serviceId],
  );

  useEffect(() => {
    if (unavailable) return;
    void load();
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, [load, revision, unavailable]);

  const localConnectors = new Map(
    connectors
      .filter((item) => item.scopeRef === environmentId)
      .map((item) => [item.id, item.name]),
  );
  return (
    <ResourcePanel
      title="Instance recovery points"
      actions={
        !unavailable &&
        page && (
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={loading}
            onClick={() => void load()}
          >
            Refresh
          </Button>
        )
      }
    >
      {unavailable ? (
        <p className="text-sm text-muted-foreground">{unavailable}</p>
      ) : (
        <div aria-busy={loading} className="space-y-3">
          {!page &&
            (error ? (
              <EmptyState
                embedded
                error
                title="Unable to load recovery points"
                description={error.message}
                action={
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => void load()}
                  >
                    Retry
                  </Button>
                }
              />
            ) : (
              <EmptyState embedded loading title="Loading recovery points" />
            ))}
          {page && page.items.length === 0 && !error && (
            <EmptyState embedded title="No verified instance recovery points" />
          )}
          {page && page.items.length > 0 && (
            <div className="overflow-x-auto rounded-lg border border-border">
              <Table className="min-w-[590px]">
                <TableHeader>
                  <TableRow>
                    <TableHead>Recovery point</TableHead>
                    <TableHead>Database engine</TableHead>
                    <TableHead>Destination</TableHead>
                    <TableHead>Archive size</TableHead>
                    <TableHead>Encryption</TableHead>
                    <TableHead>Actions</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {page.items.map((point) => (
                    <TableRow key={point.id}>
                      <TableCell>
                        <time dateTime={point.created_at}>
                          {formatTimestamp(point.created_at, "—")}
                        </time>
                        <div className="mt-1 flex flex-wrap items-center gap-2">
                          <CopyButton
                            value={point.id}
                            label="Copy recovery point ID"
                            className="font-mono text-xs"
                          >
                            {point.id}
                          </CopyButton>
                          {point.capture && (
                            <TaskLink taskId={point.capture.task_id}>
                              Backup task
                            </TaskLink>
                          )}
                        </div>
                      </TableCell>
                      <TableCell className="whitespace-nowrap">
                        {point.database.family === "postgres"
                          ? "PostgreSQL"
                          : "MySQL"}{" "}
                        {point.database.source_server_version}
                      </TableCell>
                      <TableCell className="max-w-48 break-all">
                        {localConnectors.get(point.connector_id) ??
                          point.connector_bucket}
                      </TableCell>
                      <TableCell className="whitespace-nowrap tabular-nums">
                        {archiveSize(point.size_bytes)}
                      </TableCell>
                      <TableCell className="whitespace-nowrap">
                        {point.key_era
                          ? `age · key era ${point.key_era}`
                          : "age"}
                      </TableCell>
                      <TableCell>
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          aria-expanded={restorePoint?.id === point.id}
                          onClick={() =>
                            setRestorePoint((current) =>
                              current?.id === point.id ? null : point,
                            )
                          }
                        >
                          Review restore
                        </Button>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          )}
          {restorePoint && (
            <BackingInstanceRestore
              key={restorePoint.id}
              point={restorePoint}
              projectId={projectId}
              environmentId={environmentId}
              serviceId={serviceId}
              runtime={runtime}
              onClose={() => setRestorePoint(null)}
            />
          )}
          {page && error && (
            <p
              role="alert"
              className="whitespace-pre-line text-sm text-destructive"
            >
              {error.message}
            </p>
          )}
          {page?.next_cursor && (
            <div className="flex justify-center">
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={loading}
                onClick={() => void load(page.next_cursor)}
              >
                {error?.cursor
                  ? "Retry older recovery points"
                  : "Load older recovery points"}
              </Button>
            </div>
          )}
        </div>
      )}
    </ResourcePanel>
  );
}
