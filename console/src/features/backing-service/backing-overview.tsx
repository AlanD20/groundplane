import type { ReactNode } from "react";
import { ArrowRight, FileCode2, Network } from "lucide-react";
import { CopyButton } from "@/components/common/copy-button";
import { DetailRow } from "@/components/common/detail-row";
import { ImageReference } from "@/components/common/image-reference";
import { ResourcePanel } from "@/components/common/resource-panel";
import { StatusBadge } from "@/components/common/status-badge";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { ServiceContainers } from "@/features/service/service-containers";
import type { ServiceObservation } from "@/features/service/service-observation";
import { ServiceStateBadges } from "@/features/service/service-runtime-actions";
import type { Environment, Project, Service } from "@/lib/types";

const adapterPorts = new Map([
  ["postgres", "5432"],
  ["valkey", "6379"],
  ["mysql", "3306"],
]);

function EndpointDetail({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div className="min-w-0 space-y-1 px-5 py-4">
      <dt className="text-xs text-muted-foreground">{label}</dt>
      <dd className="space-y-1 text-sm [overflow-wrap:anywhere]">{children}</dd>
    </div>
  );
}

export function BackingOverview({
  g,
  env,
  svc,
  adapterLabel,
  observation,
  now,
  onOpenConnections,
  onOpenLogs,
  onOpenBlueprint,
}: {
  g: Project;
  env: Environment;
  svc: Service;
  adapterLabel: string;
  observation: ServiceObservation;
  now: number;
  onOpenConnections: () => void;
  onOpenLogs: () => void;
  onOpenBlueprint: () => void;
}) {
  const managed = g.backingConnectionMode === "managed";
  const mode = managed ? "Managed switchover" : "Direct";
  const host = `gp-${svc.id.toLowerCase().replaceAll("_", "-")}`;
  const configuredPort =
    svc.expose.length === 1
      ? /^([1-9]\d{0,4})(?:\/tcp)?$/.exec(svc.expose[0])?.[1]
      : undefined;
  const port = adapterPorts.get(svc.adapter ?? "") ?? configuredPort;
  const endpoint = port ? `${host}:${port}` : host;
  const zone = env.zones.find((item) => item.id === g.backingNetworkId);
  const proxyStatus =
    observation.state === "unavailable"
      ? "unavailable"
      : (observation.proxyStatus ?? "unavailable");
  const primary =
    svc.adapter === "postgres" &&
    observation.state !== "unavailable" &&
    observation.containers.length === 1 &&
    observation.containers[0].state === "running"
      ? observation.containers[0]
      : null;
  const apps = new Set(
    (g.consumers ?? []).map(({ tenant, project, environment, service }) =>
      JSON.stringify([tenant, project, environment, service]),
    ),
  ).size;

  return (
    <div className="space-y-4">
      <Card>
        <div className="space-y-3 bg-gradient-to-r from-accent/70 to-card p-5">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="flex items-center gap-2 text-lg font-semibold">
              <Network className="size-4 text-primary" aria-hidden />
              Application endpoint
            </h2>
            <Badge variant="outline">Private</Badge>
            <div className="ml-auto">
              <ServiceStateBadges service={svc} now={now} />
            </div>
          </div>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-2">
            <code className="mr-auto min-w-0 text-base font-medium [overflow-wrap:anywhere] md:text-lg">
              {endpoint}
            </code>
            <div className="flex flex-wrap items-center gap-2">
              <CopyButton
                value={host}
                label="Copy host"
                className="border border-border bg-background px-2.5"
              />
              {port && (
                <CopyButton
                  value={endpoint}
                  label="Copy endpoint"
                  className="border border-border bg-background px-2.5"
                />
              )}
            </div>
          </div>
          <div className="space-y-1 text-sm text-muted-foreground">
            <p>
              {mode} ·{" "}
              {zone ? (
                <>
                  <span>{zone.name}</span> <code>{zone.subnet}</code>
                </>
              ) : (
                "Consumer Zone unavailable"
              )}
            </p>
            {managed ? (
              <p>Applications reconnect to this address after a switchover.</p>
            ) : !port ? (
              <p>
                {svc.expose.length
                  ? `Exposed ports · ${svc.expose.join(", ")}`
                  : "No port declared"}
              </p>
            ) : null}
          </div>
        </div>
        <dl className="grid divide-y divide-border border-t border-border sm:grid-flow-col sm:auto-cols-fr sm:divide-x sm:divide-y-0">
          {managed && (
            <EndpointDetail label="Proxy">
              <p className="font-medium">Envoy</p>
              <StatusBadge
                status={proxyStatus === "unhealthy" ? "failed" : proxyStatus}
                label={proxyStatus === "unhealthy" ? "Unhealthy" : undefined}
              />
            </EndpointDetail>
          )}
          {svc.adapter === "postgres" && (
            <EndpointDetail label="Current primary">
              <p className="font-medium">{adapterLabel}</p>
              {primary ? (
                <p className="font-mono text-xs text-muted-foreground">
                  {primary.name}
                </p>
              ) : (
                <p className="text-xs text-muted-foreground">
                  {observation.state === "unavailable"
                    ? "Observation unavailable"
                    : "No running primary reported"}
                </p>
              )}
            </EndpointDetail>
          )}
          <EndpointDetail label="Connected applications">
            <p className="font-medium">
              {g.consumers
                ? `${apps} ${apps === 1 ? "application" : "applications"}`
                : "Unavailable"}
            </p>
            <Button
              variant="link"
              size="content"
              className="h-auto p-0 text-xs"
              onClick={onOpenConnections}
            >
              View connections <ArrowRight className="size-3" />
            </Button>
          </EndpointDetail>
        </dl>
      </Card>

      <div className="grid items-start gap-4 xl:grid-cols-[minmax(0,1.4fr)_minmax(0,1fr)]">
        <ServiceContainers
          serviceId={svc.id}
          serviceName={g.name}
          observation={observation}
          onOpenLogs={onOpenLogs}
          summary={
            <div className="rounded-lg border border-border px-3">
              <DetailRow
                label="Saved CPU limit"
                value={
                  Number(svc.resources.cpus) > 0
                    ? `${svc.resources.cpus} cores`
                    : "Not set"
                }
              />
              <DetailRow
                label="Saved memory limit"
                value={svc.resources.mem || "Not set"}
              />
              <DetailRow
                label="Persistent storage"
                value={
                  env.volumes.length
                    ? env.volumes.map((volume) => volume.slug).join(", ")
                    : "No managed Volumes"
                }
              />
            </div>
          }
        />
        <ResourcePanel
          title="Blueprint"
          actions={
            <Button variant="outline" size="sm" onClick={onOpenBlueprint}>
              <FileCode2 /> View Blueprint <ArrowRight />
            </Button>
          }
        >
          <DetailRow label="Workload" value={`${adapterLabel} · ${mode}`} />
          <DetailRow
            label="Saved image"
            value={<ImageReference value={svc.image} />}
          />
        </ResourcePanel>
      </div>
    </div>
  );
}
