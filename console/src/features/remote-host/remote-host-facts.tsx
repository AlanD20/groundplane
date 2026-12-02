import type { RemoteHost } from "./remote-host-api";
import { enrollmentStatus } from "./remote-host-table";

const formatDate = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function RemoteHostFacts({ host }: { host: RemoteHost }) {
  const pending = host.state !== "enrolled" ? host.registration : undefined;
  return (
    <dl className="grid gap-3 text-sm sm:grid-cols-2">
      <div>
        <dt className="text-muted-foreground">Host ID</dt>
        <dd className="break-all font-mono">{host.id}</dd>
      </div>
      <div>
        <dt className="text-muted-foreground">Enrollment</dt>
        <dd>
          {enrollmentStatus(host)} · Generation {host.generation}
        </dd>
      </div>
      {host.agent_id && (
        <div>
          <dt className="text-muted-foreground">Agent ID</dt>
          <dd className="break-all font-mono">{host.agent_id}</dd>
        </div>
      )}
      {host.credential_expiry && (
        <div>
          <dt className="text-muted-foreground">
            {host.state === "enrolling" ? "Confirm by" : "Certificate expires"}
          </dt>
          <dd>{formatDate.format(new Date(host.credential_expiry))}</dd>
        </div>
      )}
      {pending && (
        <div>
          <dt className="text-muted-foreground">Registration expires</dt>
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
