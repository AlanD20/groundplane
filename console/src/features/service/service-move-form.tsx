import { useId, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { useDeploymentHosts } from "@/features/release/deployment-hosts";
import { newULID } from "@/lib/utils";
import type { ServiceMoveRequest, ServiceMoveReview } from "./api";

export function ServiceMoveForm({
  serviceId,
  serviceName,
  environmentName,
  workspace,
  review,
  currentReview,
  onClose,
  onMove,
  onSettled,
}: {
  serviceId: string;
  serviceName: string;
  environmentName: string;
  workspace: string;
  review: ServiceMoveReview;
  currentReview: ServiceMoveReview | undefined;
  onClose: () => void;
  onMove: (body: ServiceMoveRequest, idempotencyKey: string) => Promise<string>;
  onSettled: () => Promise<void>;
}) {
  const destinationField = useId();
  const [destination, setDestination] = useState<string | null>(null);
  const lastRequest = useRef<{ body: string; idempotencyKey: string }>(null);
  const inventory = useDeploymentHosts(true, serviceId);
  const options = inventory.options.filter(
    ({ value }) =>
      value !== review.sourceHostId &&
      value !== review.edgeHostId &&
      inventory.hosts.some((host) => host.id === value && host.connected),
  );
  const validSelection = options.some((host) => host.value === destination);
  const staleReview =
    currentReview?.sourceReleaseId !== review.sourceReleaseId ||
    currentReview?.sourceHostId !== review.sourceHostId ||
    currentReview?.edgeHostId !== review.edgeHostId;

  return (
    <TaskRunnerDialog
      open
      runAfter
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
      title={`Move ${serviceName} · ${environmentName}`}
      description="Groundplane verifies the destination before switching ingress, then drains existing connections before retiring the source."
      type="move"
      target={serviceId}
      workspace={workspace}
      variant="inline"
      startLabel="Move Service"
      startDisabled={staleReview || !validSelection}
      review={
        <div className="space-y-4">
          <dl className="grid min-w-0 gap-3 rounded-lg border border-border bg-surface p-3 sm:grid-cols-3">
            {[
              { label: "Serving Release", id: review.sourceReleaseId },
              { label: "Source Host", id: review.sourceHostId },
              { label: "Ingress Host", id: review.edgeHostId },
            ].map(({ label, id }) => (
              <div className="min-w-0" key={label}>
                <dt className="text-xs font-medium">{label}</dt>
                <dd>
                  <CompactReference
                    value={id}
                    label={label}
                    short={
                      inventory.options.find((host) => host.value === id)?.label
                    }
                    hideLabel
                  />
                </dd>
              </div>
            ))}
          </dl>
          <div className="space-y-1.5">
            <Label htmlFor={destinationField}>Destination Host</Label>
            <Select
              id={destinationField}
              searchable
              disabled={inventory.loading || options.length === 0}
              value={validSelection ? destination : null}
              onValueChange={setDestination}
              options={options}
              placeholder="Choose a connected Host"
            />
            <p className="text-xs text-muted-foreground">
              Fetch the serving image on the destination Host before moving.
            </p>
            {inventory.loading ? (
              <p role="status" className="text-sm text-muted-foreground">
                Loading remote Hosts…
              </p>
            ) : (
              <div className="flex flex-wrap items-center gap-2">
                {(inventory.error || options.length === 0) && (
                  <p role="status" className="text-sm text-muted-foreground">
                    {inventory.error ||
                      "No connected destination Hosts are available."}
                  </p>
                )}
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  onClick={inventory.retry}
                >
                  Refresh Hosts
                </Button>
              </div>
            )}
          </div>
          {staleReview && (
            <p role="alert" className="text-sm text-destructive">
              This review is no longer current. Close it and open Move Service
              again.
            </p>
          )}
        </div>
      }
      onDispatch={async (after) => {
        if (staleReview || !destination || !validSelection) {
          throw new Error(
            "Review the current Release and select a connected destination Host.",
          );
        }
        const body: ServiceMoveRequest = {
          destination_host_id: destination,
          edge_host_id: review.edgeHostId,
          source_release_id: review.sourceReleaseId,
          ...(after.length ? { after } : {}),
        };
        const serialized = JSON.stringify(body);
        if (lastRequest.current?.body !== serialized) {
          lastRequest.current = { body: serialized, idempotencyKey: newULID() };
        }
        return onMove(body, lastRequest.current.idempotencyKey);
      }}
      onSettled={onSettled}
    />
  );
}
