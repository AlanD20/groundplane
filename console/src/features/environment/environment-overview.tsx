import { EmptyState } from "@/components/common/empty-state";
import {
  CollectionToolbar,
  TablePagination,
  useTableView,
} from "@/components/common/table-controls";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/select";
import { DeployDialog } from "@/features/release/environment-deploy-controls";
import { currentServiceObservation } from "@/features/service/service-observation";
import type { ServiceDestination } from "@/features/service/workspace-navigation";
import type { DeployRecord, Environment } from "@/lib/types";
import { formatTimestamp } from "@/lib/format-timestamp";
import { Boxes } from "lucide-react";
import { useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";
import { ServiceCards, type ServiceCollectionRow } from "./service-cards";
import { ServicesList } from "./services-list";

const stateOptions = [
  { value: "all", label: "All runtime states" },
  ...[
    "healthy",
    "running",
    "degraded",
    "starting",
    "stopped",
    "failed",
    "absent",
    "unavailable",
  ].map((state) => ({
    value: state,
    label: state[0].toUpperCase() + state.slice(1),
  })),
  { value: "failed-deployment", label: "Failed deployment" },
];

export function EnvironmentOverview({
  env,
  now,
  actions,
  children,
}: {
  env: Environment;
  now: number;
  actions?: ReactNode;
  children?: ReactNode;
}) {
  const [search, setSearch] = useSearchParams();
  const [defaultLayout] = useState(() =>
    window.matchMedia("(max-width: 48rem)").matches ? "cards" : "list",
  );
  const layout =
    (search.get("layout") ?? defaultLayout) === "cards" ? "cards" : "list";
  const [query, setQuery] = useState("");
  const [status, setStatus] = useState("all");
  const [zone, setZone] = useState("all");
  const [deployService, setDeployService] = useState<string | null>(null);
  const latestReleases = new Map<string, DeployRecord>();
  const releasesById = new Map<string, DeployRecord>();
  for (const release of env.deploys) {
    releasesById.set(release.id, release);
    const latest = latestReleases.get(release.serviceId);
    if (!latest || release.when > latest.when)
      latestReleases.set(release.serviceId, release);
  }
  const zoneNames = new Map(env.zones.map((entry) => [entry.id, entry.name]));
  const queryText = query.trim().toLowerCase();
  const rows: ServiceCollectionRow[] = env.services.map((service) => {
    const observation = currentServiceObservation(service.observation, now);
    const servingReleaseId =
      observation.state === "unavailable"
        ? undefined
        : observation.servingReleaseId;
    return {
      service,
      state: observation.state,
      zones: service.zones.map((ref) => zoneNames.get(ref) ?? ref),
      connections: env.attaches.filter(
        (attach) =>
          attach.serviceId === service.id || attach.service === service.name,
      ).length,
      latest: latestReleases.get(service.id),
      serving: servingReleaseId
        ? releasesById.get(servingReleaseId)
        : undefined,
    };
  });
  const visible = rows.filter(
    ({ service, state, zones, latest }) =>
      `${service.name} ${service.role} ${service.image} ${zones.join(" ")} ${service.zones.join(" ")}`
        .toLowerCase()
        .includes(queryText) &&
      (status === "all" ||
        (status === "failed-deployment"
          ? latest?.state === "failed"
          : state === status)) &&
      (zone === "all" ||
        (zone === "none"
          ? zones.length === 0
          : service.zones.includes(zone) ||
            zones.includes(zoneNames.get(zone) ?? zone))),
  );
  const table = useTableView(
    visible,
    {
      name: ({ service }) => service.name,
      image: ({ service }) => service.image,
      state: ({ state }) => state,
      replicas: ({ service }) => service.replicas,
    },
    "name",
    "asc",
    `${env.id}/${query}/${status}/${zone}`,
  );
  const inspect = (id: string, tab: ServiceDestination = "overview") =>
    setSearch((current) => {
      const next = new URLSearchParams(current);
      next.set("service", id);
      next.set("serviceTab", tab);
      return next;
    });
  const reset = () => {
    setQuery("");
    setStatus("all");
    setZone("all");
  };
  const presentation = {
    now,
    inspect,
    deployService,
    onDeploy: setDeployService,
  };
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2 className="flex items-center gap-2 text-lg font-semibold tracking-tight">
          Services
          <span className="rounded-sm bg-accent px-1.5 text-xs text-accent-foreground">
            {visible.length}
          </span>
        </h2>
        {actions}
      </div>
      {children}
      {deployService && (
        <DeployDialog
          key={deployService}
          env={env}
          serviceId={deployService}
          open
          onOpenChange={(open) => {
            if (!open) setDeployService(null);
          }}
        />
      )}
      <CollectionToolbar
        query={query}
        onQueryChange={setQuery}
        label="Services"
      >
        <Select
          searchable
          aria-label="Runtime status"
          className="w-auto min-w-40"
          value={status}
          onValueChange={setStatus}
          options={stateOptions}
        />
        <Select
          searchable
          aria-label="Filter Services by Zone"
          className="w-auto min-w-32"
          value={zone}
          onValueChange={setZone}
          options={[
            { value: "all", label: "All Zones" },
            ...env.zones.map((entry) => ({
              value: entry.id,
              label: entry.name,
            })),
            ...(rows.some(({ zones }) => !zones.length)
              ? [{ value: "none", label: "No Zone" }]
              : []),
          ]}
        />
        <div
          className="flex gap-0.5 rounded-lg border border-border bg-card p-0.5"
          role="group"
          aria-label="Service display"
        >
          {(["list", "cards"] as const).map((option) => (
            <Button
              key={option}
              size="sm"
              variant="ghost"
              className="aria-pressed:bg-accent aria-pressed:text-accent-foreground"
              aria-pressed={layout === option}
              onClick={() =>
                setSearch((current) => {
                  const next = new URLSearchParams(current);
                  next.set("layout", option);
                  return next;
                })
              }
            >
              {option === "list" ? "Table" : "Cards"}
            </Button>
          ))}
        </div>
      </CollectionToolbar>
      {visible.length === 0 ? (
        <EmptyState
          icon={<Boxes />}
          title={rows.length ? "No matching Services" : "No Services yet"}
          description={
            rows.length
              ? "Try another search or filter."
              : "Create a Service or apply a Blueprint."
          }
          action={
            rows.length ? (
              <Button variant="outline" onClick={reset}>
                Reset filters
              </Button>
            ) : undefined
          }
        />
      ) : (
        <>
          {layout === "list" ? (
            <ServicesList table={table} {...presentation} />
          ) : (
            <ServiceCards rows={table.rows} {...presentation} />
          )}
          <TablePagination table={table} label="Services" />
        </>
      )}
      <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border pt-3 text-xs text-muted-foreground">
        <span>
          Last deployment · {formatTimestamp(env.lastDeployAt, "Never")}
        </span>
        <Button
          variant="link"
          size="sm"
          onClick={() => setSearch({ view: "operations", panel: "releases" })}
        >
          Deployment history
        </Button>
      </div>
    </div>
  );
}
