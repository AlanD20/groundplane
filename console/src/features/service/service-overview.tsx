import { ArrowRight, FileCode2, Network } from "lucide-react";
import { CopyButton } from "@/components/common/copy-button";
import { ImageReference } from "@/components/common/image-reference";
import {
  ResourcePanel,
  SummaryItem,
  SummaryStrip,
} from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { Button, buttonVariants } from "@/components/ui/button";
import { Card, CardContent, CardTitle } from "@/components/ui/card";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { Environment, Route, Service } from "@/lib/types";
import { healthcheckEnabled } from "./healthcheck";
import { ServiceContainers } from "./service-containers";
import { currentServiceObservation, replicaTotal } from "./service-observation";
import type { ServiceDestination } from "./workspace-navigation";

export function ServiceOverview({
  service,
  env,
  now,
  onOpenLogs,
  onOpenDeployments,
  onOpenEnvironment,
  onNavigate,
}: {
  service: Service;
  env: Environment;
  now: number;
  onOpenLogs: () => void;
  onOpenDeployments: () => void;
  onOpenEnvironment: () => void;
  onNavigate: (destination: ServiceDestination) => void;
}) {
  const observation = currentServiceObservation(service.observation, now);
  const releases = service.releaseLedger ?? [];
  const serving =
    observation.state === "unavailable"
      ? undefined
      : releases.find((release) => release.id === observation.servingReleaseId);
  const latest = [...releases].sort(
    (a, b) => Date.parse(b.when) - Date.parse(a.when),
  )[0];
  const routes = env.routes.filter(
    (route) => route.targetServiceId === service.id,
  );
  const publicRouteCount = routes.filter(
    (route) => route.exposure === "public",
  ).length;
  const connectionCount = env.attaches.filter(
    (attach) =>
      attach.serviceId === service.id || attach.service === service.name,
  ).length;
  const zones = service.zones.map(
    (id) =>
      env.zones.find((zone) => zone.id === id || zone.name === id)?.name ?? id,
  );
  const ports = [
    ...new Set(service.expose.map((exposed) => exposed.replace(/\/tcp$/, ""))),
  ];
  const hasPorts = ports.length > 0;
  const memoryLimit = service.resources.mem.replace(
    /^(\d+)m(?:b)?$/i,
    "$1 MiB",
  );

  return (
    <div className="space-y-4">
      <ResourcePanel
        title={serving ? "Serving workload" : "Workload image"}
        actions={
          <Button variant="ghost" size="sm" onClick={onOpenDeployments}>
            Deployment history
          </Button>
        }
      >
        <ImageReference value={serving?.image ?? service.image} details />
        <div className="flex flex-wrap items-center gap-3 text-sm text-muted-foreground">
          {serving ? (
            <>
              <Badge variant="primary">Serving</Badge>
              <span>{formatTimestamp(serving.when, "Time unavailable")}</span>
            </>
          ) : (
            <span>Configured image · no serving deployment confirmed</span>
          )}
          {latest && latest.id !== serving?.id && (
            <span>
              Latest deployment · {latest.status} ·{" "}
              {formatTimestamp(latest.when, "Time unavailable")}
            </span>
          )}
        </div>
      </ResourcePanel>
      <ResourcePanel
        title="Runtime & image"
        actions={
          <Button
            size="sm"
            variant="outline"
            onClick={() => onNavigate("configuration")}
          >
            Edit settings
          </Button>
        }
      >
        {serving && serving.image !== service.image && (
          <div className="space-y-1">
            <p className="text-xs text-muted-foreground">Configured image</p>
            <ImageReference value={service.image} details />
          </div>
        )}
        <SummaryStrip>
          <SummaryItem label="Configured replicas">
            {service.replicas}
          </SummaryItem>
          <SummaryItem label="Memory limit">
            {memoryLimit || "Unlimited"}
          </SummaryItem>
          <SummaryItem label="CPU limit">
            {Number(service.resources.cpus) > 0
              ? `${service.resources.cpus} cores`
              : "Unlimited"}
          </SummaryItem>
          <SummaryItem label="Default deployment strategy">
            <span className="capitalize">{service.strategy}</span>
          </SummaryItem>
        </SummaryStrip>
      </ResourcePanel>
      <Card>
        <CardContent className="bg-linear-to-r from-accent/70 to-card">
          <div className="mb-3 flex flex-wrap items-center gap-2">
            <CardTitle className="mr-auto flex items-center gap-2">
              <Network aria-hidden className="size-4 shrink-0 text-primary" />
              <h2>{hasPorts ? "Service endpoint" : "Background worker"}</h2>
            </CardTitle>
            {hasPorts && <Badge variant="outline">Private</Badge>}
            <Button
              size="sm"
              variant="ghost"
              onClick={() => onNavigate("network")}
            >
              Manage networking
            </Button>
          </div>
          {hasPorts ? (
            <>
              <ul className="divide-y divide-border">
                {ports.map((exposed, index) => {
                  const [port, protocol] = exposed.split("/");
                  const address = port.includes("-")
                    ? undefined
                    : `${service.name}:${port}`;
                  return (
                    <li
                      key={exposed}
                      className="flex flex-wrap items-center gap-2 py-2 first:pt-0"
                    >
                      <code className="mr-auto min-w-0 break-all text-base font-medium md:text-lg">
                        {address ?? `${service.name} · ports ${port}`}
                        {protocol === "udp" && (
                          <span className="ml-2 text-xs text-muted-foreground">
                            UDP
                          </span>
                        )}
                      </code>
                      {index === 0 && (
                        <CopyButton
                          className="border border-border bg-background px-2.5"
                          value={service.name}
                          label="Copy host"
                        />
                      )}
                      {address && (
                        <CopyButton
                          className="border border-border bg-background px-2.5"
                          value={address}
                          label="Copy endpoint"
                        />
                      )}
                    </li>
                  );
                })}
              </ul>
              <p className="mt-1 text-sm text-muted-foreground">
                Configured address for Services in the same Zone.
              </p>
            </>
          ) : (
            <>
              <p className="text-base font-medium md:text-lg">
                No exposed ports
              </p>
              <p className="mt-2 text-sm text-muted-foreground">
                This Service has no configured incoming endpoint.
              </p>
            </>
          )}
        </CardContent>
        <dl className="grid divide-y divide-border border-t border-border sm:grid-cols-3 sm:divide-x sm:divide-y-0">
          <div className="min-w-0 px-5 py-4">
            <dt className="text-xs text-muted-foreground">
              {zones.length === 1 ? "Zone" : "Zones"}
            </dt>
            <dd className="mt-1 break-words font-semibold">
              {zones.join(", ") || "None"}
            </dd>
          </div>
          <div className="min-w-0 px-5 py-4">
            <dt className="text-xs text-muted-foreground">Public routes</dt>
            <dd className="mt-1 font-semibold">{publicRouteCount || "None"}</dd>
          </div>
          <div className="min-w-0 px-5 py-4">
            <dt className="text-xs text-muted-foreground">
              Backing connections
            </dt>
            <dd className="mt-1 flex flex-wrap items-center gap-x-3">
              <span className="font-semibold">{connectionCount || "None"}</span>
              <Button
                variant="link"
                size="sm"
                onClick={() => onNavigate("connections")}
              >
                Manage connections
              </Button>
            </dd>
          </div>
        </dl>
      </Card>

      <div className="grid items-start gap-4 xl:grid-cols-[minmax(0,1.4fr)_minmax(0,1fr)]">
        <ServiceContainers
          serviceId={service.id}
          serviceName={service.name}
          observation={observation}
          onOpenLogs={onOpenLogs}
          summary={
            observation.state !== "unavailable" && (
              <p className="border-t border-border pt-3 text-sm text-muted-foreground">
                {replicaTotal(observation.replicas)} /{" "}
                {observation.expectedReplicas} containers
                {" · "}
                {healthcheckEnabled(service.healthcheck) ? (
                  <span className="capitalize">{observation.state}</span>
                ) : (
                  "No healthcheck configured"
                )}
              </p>
            )
          }
        />
        <Card>
          <CardContent className="space-y-4">
            <CardTitle className="flex items-center gap-2">
              <FileCode2 aria-hidden className="size-4 shrink-0" />
              <h2>Blueprint</h2>
            </CardTitle>
            <div className="space-y-1">
              <p className="break-all font-mono text-xs">
                services.{service.name}
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button
                size="sm"
                variant="outline"
                onClick={() => onNavigate("blueprint")}
              >
                View Blueprint <ArrowRight />
              </Button>
              <Button size="sm" variant="ghost" onClick={onOpenEnvironment}>
                Environment overview
              </Button>
            </div>
          </CardContent>
        </Card>
      </div>

      {routes.length > 0 && (
        <ResourcePanel title="HTTP addresses">
          <div className="divide-y divide-border">
            {routes.map((route) => (
              <ServiceRoute key={route.id} route={route} />
            ))}
          </div>
        </ResourcePanel>
      )}

      <ResourcePanel
        title="Storage"
        actions={
          <Button
            variant="link"
            size="sm"
            onClick={() => onNavigate("storage")}
          >
            Manage mounts
          </Button>
        }
      >
        {service.mounts.length ? (
          service.mounts.map((mount) => (
            <div
              key={mount.mount}
              className="rounded-lg border border-border p-3"
            >
              <p className="break-all text-sm font-medium">
                {mount.type === "volume"
                  ? (env.volumes.find(
                      (volume) =>
                        volume.id === mount.volume ||
                        volume.slug === mount.volume,
                    )?.slug ?? mount.volume)
                  : mount.file}
              </p>
              <p className="mt-1 break-all font-mono text-sm text-muted-foreground">
                → {mount.mount}
              </p>
            </div>
          ))
        ) : (
          <p className="text-sm text-muted-foreground">
            No persistent storage or files mounted.
          </p>
        )}
      </ResourcePanel>
    </div>
  );
}

function ServiceRoute({ route }: { route: Route }) {
  return (
    <div className="flex min-w-0 flex-wrap items-center gap-3 py-3 first:pt-0 last:pb-0">
      <span className="min-w-0 flex-1 break-all font-mono text-sm">
        {route.host}
        {route.path}
      </span>
      <Badge variant="muted">
        {route.exposure} · {route.status}
      </Badge>
      <CopyButton value={`${route.host}${route.path}`} label="Copy address" />
      {route.host && (
        <DropdownMenu>
          <DropdownMenuTrigger
            className={buttonVariants({ variant: "outline", size: "sm" })}
          >
            Open address
          </DropdownMenuTrigger>
          <DropdownMenuContent>
            {(["https", "http"] as const).map((protocol) => (
              <DropdownMenuItem
                key={protocol}
                render={
                  <a
                    href={`${protocol}://${route.host}${route.path.replace(/\*$/, "")}`}
                    target="_blank"
                    rel="noreferrer"
                  />
                }
              >
                Open with {protocol.toUpperCase()}
              </DropdownMenuItem>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
      )}
    </div>
  );
}
