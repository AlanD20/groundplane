import { CompactReference } from "@/components/common/compact-reference";
import type { RemoteHost } from "./remote-host-api";
import { RemoteEnrollmentBadge } from "./remote-host-table";

const formatDate = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function RemoteHostFacts({ host }: { host: RemoteHost }) {
  const pending = host.state !== "enrolled" ? host.registration : undefined;
  return (
    <dl className="grid gap-3 text-sm sm:grid-cols-3">
      <div>
        <dt className="text-xs text-muted-foreground">Enrollment</dt>
        <dd>
          <RemoteEnrollmentBadge host={host} />
        </dd>
      </div>
      <div>
        <dt className="text-xs text-muted-foreground">Generation</dt>
        <dd className="tabular-nums">{host.generation}</dd>
      </div>
      <div>
        <dt className="text-xs text-muted-foreground">Host ID</dt>
        <dd>
          <CompactReference value={host.id} label="Host ID" hideLabel />
        </dd>
      </div>
      {host.agent_id && (
        <div>
          <dt className="text-xs text-muted-foreground">Agent ID</dt>
          <dd>
            <CompactReference
              value={host.agent_id}
              label="Agent ID"
              hideLabel
            />
          </dd>
        </div>
      )}
      {host.credential_expiry && (
        <div>
          <dt className="text-xs text-muted-foreground">
            {host.state === "enrolling" ? "Confirm by" : "Certificate expires"}
          </dt>
          <dd>{formatDate.format(new Date(host.credential_expiry))}</dd>
        </div>
      )}
      {pending && (
        <div>
          <dt className="text-xs text-muted-foreground">
            Registration expires
          </dt>
          <dd>
            <time dateTime={pending.expires_at}>
              {formatDate.format(new Date(pending.expires_at))}
            </time>
          </dd>
        </div>
      )}
    </dl>
  );
}
