import { ImageReference } from "@/components/common/image-reference";
import { Button } from "@/components/ui/button";
import { ServiceStateBadges } from "@/features/service/service-runtime-actions";
import type { ServiceObservationState } from "@/features/service/service-observation";
import type { ServiceDestination } from "@/features/service/workspace-navigation";
import type { DeployRecord, Service } from "@/lib/types";
import { Box, Plug, Terminal } from "lucide-react";

export type ServiceCollectionRow = {
  service: Service;
  state: ServiceObservationState;
  zones: string[];
  connections: number;
  latest?: DeployRecord;
  serving?: DeployRecord;
};

export type ServiceCollectionProps = {
  rows: ServiceCollectionRow[];
  now: number;
  deployService: string | null;
  inspect: (id: string, tab?: ServiceDestination) => void;
  onDeploy: (id: string) => void;
};

function releaseLabel(release: DeployRecord) {
  if (release.state === "failed") return "Failed deployment";
  if (release.state === "completed") return "Deployment completed";
  return release.state.replaceAll("_", " ");
}

export function serviceCells(
  { service, state, zones, connections, latest, serving }: ServiceCollectionRow,
  {
    now,
    deployService,
    inspect,
    onDeploy,
  }: Omit<ServiceCollectionProps, "rows">,
) {
  const name = service.name;
  return {
    identity: (
      <>
        <Button
          variant="link"
          size="content"
          className="max-w-full whitespace-normal text-left font-semibold [overflow-wrap:anywhere]"
          aria-label={`Inspect ${name}`}
          onClick={() => inspect(service.id)}
        >
          {name}
        </Button>
        {service.role && (
          <p className="mt-1 whitespace-normal text-xs text-muted-foreground">
            {service.role}
          </p>
        )}
      </>
    ),
    runtime: (
      <>
        <ServiceStateBadges service={service} compact now={now} />
        {state === "unavailable" && (
          <p className="mt-1 text-xs text-muted-foreground">
            No runtime report
          </p>
        )}
      </>
    ),
    image: (
      <>
        <div className="font-mono">
          <ImageReference value={service.image} />
        </div>
        <p className="mt-1 whitespace-normal text-xs text-muted-foreground">
          {zones.join(", ") || "No Zone"}
        </p>
      </>
    ),
    configuration: (
      <>
        <p className="capitalize">
          {service.replicas} × {service.strategy}
        </p>
        <p className="mt-1 text-xs text-muted-foreground">
          {[
            service.resources.mem,
            Number(service.resources.cpus) > 0
              ? `${service.resources.cpus} CPU`
              : "",
          ]
            .filter(Boolean)
            .join(" · ") || "No resource limits"}
        </p>
      </>
    ),
    delivery: (
      <>
        {latest ? (
          <Button
            variant="link"
            size="content"
            className={`text-left capitalize ${latest.state === "failed" ? "text-destructive" : ""}`}
            onClick={() => inspect(service.id, "releases")}
          >
            {releaseLabel(latest)}
          </Button>
        ) : (
          <span className="text-xs text-muted-foreground">
            No release recorded
          </span>
        )}
        {serving && (
          <div className="mt-1 flex min-w-0 items-center gap-1 text-xs text-muted-foreground">
            <span>Serving</span>
            <ImageReference value={serving.image} tagOnly />
          </div>
        )}
      </>
    ),
    actions: (
      <div className="flex items-center gap-0.5">
        <Button
          variant="ghost"
          size="icon-sm"
          aria-label={`Backing connections for ${name}`}
          title={
            connections
              ? `${connections} backing ${connections === 1 ? "connection" : "connections"}`
              : "Connect backing service"
          }
          onClick={() => inspect(service.id, "connections")}
        >
          <Plug />
        </Button>
        <Button
          variant="ghost"
          size="icon-sm"
          aria-label={`Logs for ${name}`}
          title="Logs"
          onClick={() => inspect(service.id, "logs")}
        >
          <Terminal />
        </Button>
        <Button
          variant="ghost"
          size="icon-sm"
          aria-label={`Runtime and image for ${name}`}
          title="Runtime & image"
          onClick={() => inspect(service.id, "configuration")}
        >
          <Box />
        </Button>
        <Button
          size="sm"
          variant="outline"
          className="ml-auto"
          aria-label={`Deploy ${name}`}
          disabled={deployService !== null}
          onClick={() => onDeploy(service.id)}
        >
          Deploy
        </Button>
      </div>
    ),
  };
}

export function ServiceCards({
  rows,
  ...presentation
}: ServiceCollectionProps) {
  return (
    <div className="grid grid-cols-[repeat(auto-fit,minmax(min(100%,290px),1fr))] gap-4">
      {rows.map((row) => {
        const cells = serviceCells(row, presentation);
        return (
          <article
            key={row.service.id}
            aria-label={row.service.name}
            className="flex min-w-0 flex-col items-start gap-2 rounded-xl border border-border bg-card p-4 text-sm"
          >
            <div className="w-full min-w-0">{cells.identity}</div>
            <div>{cells.runtime}</div>
            <div className="w-full min-w-0">{cells.image}</div>
            <div>{cells.configuration}</div>
            <div className="w-full min-w-0">{cells.delivery}</div>
            <div className="mt-auto flex w-full justify-end border-t border-border pt-3">
              {cells.actions}
            </div>
          </article>
        );
      })}
    </div>
  );
}
