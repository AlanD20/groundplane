import { CircleAlert } from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import { AdvancedDetails } from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import type { DatabaseReplacementReview } from "./database-replacement";
import { RestoreComparison } from "./recovery-workspace";
import type { RecoveryPoint } from "./types";

export function ReplacementImpact({
  review,
  point,
}: {
  review: DatabaseReplacementReview;
  point: RecoveryPoint;
}) {
  const { tenants, tenantProjects } = useStore();
  const names = new Map(
    review.affected_consumers.map((consumer) => {
      const tenant = tenants.find((item) => item.id === consumer.tenant_id);
      const project = tenantProjects.find(
        (item) => item.id === consumer.project_id,
      );
      const env = project?.environments?.find(
        (item) => item.id === consumer.environment_id,
      );
      const service = env?.services.find(
        (item) => item.id === consumer.service_id,
      );
      const attach = env?.attaches.find(
        (item) => item.id === consumer.attach_id,
      );
      return [
        consumer.attach_id,
        service || attach
          ? [
              tenant?.slug,
              project?.slug,
              env?.name,
              service?.name,
              attach?.name,
            ]
              .filter(Boolean)
              .join(" / ")
          : "",
      ];
    }),
  );
  const connections = (ids: string[]) => (
    <ul className="space-y-1">
      {ids.map((id) => (
        <li key={id} className="min-w-0">
          {names.get(id) && <div>{names.get(id)}</div>}
          <CompactReference label="Connection" value={id} />
        </li>
      ))}
    </ul>
  );
  const captured = formatTimestamp(point.createdAt, "Selected point", {
    seconds: true,
  });
  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-2 text-sm">
        <Badge variant="outline">
          {review.mode === "direct"
            ? "Direct · maintenance"
            : "Managed · reconnect"}
        </Badge>
        {point.database && (
          <span>
            PostgreSQL {point.database.source_server_version} at capture
          </span>
        )}
      </div>
      <p className="text-xs text-muted-foreground">
        {review.mode === "direct"
          ? "Connections are interrupted during the maintenance cutover."
          : "Connection settings stay the same. Applications reconnect during the cutover."}
      </p>
      <RestoreComparison
        rows={review.databases.map((database) => ({
          id: database.database,
          name: database.database,
          detail: database.in_current_inventory
            ? "Current database"
            : "Missing database",
          live: database.in_current_inventory ? "Current data" : "Absent",
          tone: database.change === "remove" ? "exclude" : "restore",
          after: database.change === "remove" ? "Excluded" : captured,
          note: (
            <div className="space-y-2">
              {database.retained_consumer_attach_ids.length > 0 && (
                <div>
                  <p className="font-medium">Connections retained</p>
                  {connections(database.retained_consumer_attach_ids)}
                </div>
              )}
              {database.excluded_consumer_attach_ids.length > 0 && (
                <div>
                  <p className="font-medium">Connections excluded</p>
                  {connections(database.excluded_consumer_attach_ids)}
                </div>
              )}
              {!database.retained_consumer_attach_ids.length &&
                !database.excluded_consumer_attach_ids.length &&
                "No affected connections"}
            </div>
          ),
        }))}
      />
      <p className="flex items-start gap-2 rounded-lg border border-destructive/25 bg-destructive/5 p-3 text-sm text-destructive">
        <CircleAlert aria-hidden className="mt-0.5 size-4 shrink-0" />
        <span>
          Only {review.selected_database} remains on the replacement. Later
          writes are lost. Excluded connections lose access.
        </span>
      </p>
      <AdvancedDetails title="Replacement runtime and storage">
        <p className="break-all font-mono">{review.candidate_image}</p>
        <p>{review.recovery_format}</p>
        <div className="flex flex-wrap gap-2">
          <CompactReference
            label="Current volume"
            value={review.prior_volume_id}
          />
          <CompactReference
            label="Replacement volume"
            value={review.candidate_volume_id}
          />
        </div>
      </AdvancedDetails>
    </div>
  );
}
