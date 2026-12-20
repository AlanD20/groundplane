import { useCallback, useEffect, useRef, useState } from "react";
import { RefreshCw } from "lucide-react";
import { CopyButton } from "@/components/common/copy-button";
import { EmptyState } from "@/components/common/empty-state";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { RecoveryWorkspace } from "@/features/backup/recovery-workspace";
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

export function BackingRecoveryPoints({
  projectId,
  environmentId,
  serviceId,
  workspace,
  runtime,
  revision,
  unavailable,
}: {
  projectId: string;
  environmentId: string;
  serviceId: string;
  workspace: string;
  runtime: PostgresVolumeInventory;
  revision?: number;
  unavailable: string | null;
}) {
  const { connectors } = useStore();
  const [page, setPage] = useState<PointPage | null>(null);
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
  const items = (page?.items ?? []).map((point) => {
    const destination =
      localConnectors.get(point.connector_id) ??
      (point.connector_bucket || "Unknown destination");
    const engine =
      point.database.family === "postgres" ? "PostgreSQL" : "MySQL";
    return {
      id: point.id,
      createdAt: point.created_at,
      sizeBytes: point.size_bytes,
      sourceId: point.source_id,
      source: `${engine} ${point.database.source_server_version}`,
      kind: "Instance",
      status: point.status,
      destinationId:
        point.connector_id ||
        `archive:${point.connector_endpoint}/${point.connector_bucket}`,
      destination,
      search: `${formatTimestamp(point.created_at, "")} ${engine} ${point.database.source_server_version} ${destination} ${point.connector_bucket} ${point.id}`,
    };
  });

  return (
    <section aria-label="Instance recovery points" className="space-y-2">
      {unavailable ? (
        <EmptyState
          embedded
          title="Instance recovery points unavailable"
          description={unavailable}
        />
      ) : (
        <div aria-busy={loading} className="space-y-2">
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
          {page && (
            <>
              <div className="flex justify-end">
                <Button
                  type="button"
                  size="sm"
                  variant="ghost"
                  disabled={loading}
                  onClick={() => void load()}
                >
                  <RefreshCw aria-hidden /> Refresh recovery points
                </Button>
              </div>
              {items.length > 0 ? (
                <RecoveryWorkspace items={items}>
                  {(id) => {
                    const point = page.items.find((item) => item.id === id);
                    if (!point) return null;
                    return (
                      <div key={id} className="space-y-4">
                        <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
                          <span>
                            {point.key_era
                              ? `Age · key era ${point.key_era}`
                              : "Age encrypted"}
                          </span>
                          {point.capture && (
                            <TaskLink taskId={point.capture.task_id}>
                              Backup task
                            </TaskLink>
                          )}
                          <CopyButton
                            value={point.id}
                            label="Copy recovery point ID"
                          >
                            Copy point ID
                          </CopyButton>
                        </div>
                        <BackingInstanceRestore
                          point={point}
                          projectId={projectId}
                          environmentId={environmentId}
                          serviceId={serviceId}
                          workspace={workspace}
                          runtime={runtime}
                        />
                      </div>
                    );
                  }}
                </RecoveryWorkspace>
              ) : (
                !error && (
                  <EmptyState
                    embedded
                    title="No verified instance recovery points"
                  />
                )
              )}
              {error && (
                <p
                  role="alert"
                  className="whitespace-pre-line text-sm text-destructive"
                >
                  {error.message}
                </p>
              )}
              {page.next_cursor && (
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
              )}
            </>
          )}
        </div>
      )}
    </section>
  );
}
