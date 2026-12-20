import { Segment, SegmentedControl } from "@/components/ui/segmented-control";
import { CreationButton } from "@/components/common/creation-button";
import { BlueprintTopology } from "./blueprint-topology";
import { ResourceForm } from "@/components/common/resource-form";
import { workspaceSectionClassName } from "@/components/common/workspace-section";
("use client");

import { DetailRow } from "@/components/common/detail-row";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { DNSProtectedRemoval } from "@/features/platform-component/dns-protected-removal";
import { Button } from "@/components/ui/button";
import {
  ResourceFormFooter as DialogFooter,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
} from "@/components/common/resource-form";

import {
  DetachAttach,
  RenameAttach,
} from "@/features/attach/environment-attaches";
import { ServiceCard } from "@/features/environment/services-list";
import { ZoneFormDialog } from "@/features/environment/zone-form-dialog";
import { ZoneMap, type ZoneSelection } from "@/features/environment/zone-map";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import type { Environment, Zone } from "@/lib/types";
import { ChevronRight, Database, Plus, Trash2 } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router-dom";

export function Topology({ env, now }: { env: Environment; now: number }) {
  const [zoneOpen, setZoneOpen] = useState(false);
  const [view, setView] = useState<"graph" | "zones">("graph");
  return (
    <>
      <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap gap-2">
          <SegmentedControl label="Network view">
            <Segment
              selected={view === "graph"}
              onClick={() => setView("graph")}
            >
              Topology
            </Segment>
            <Segment
              selected={view === "zones"}
              onClick={() => setView("zones")}
            >
              Manage Zones
            </Segment>
          </SegmentedControl>{" "}
          <span className="self-center font-mono text-xs text-muted-foreground">
            {env.networkPool}
          </span>
        </div>
        <div className="flex gap-2">
          <CreationButton
            active={zoneOpen}
            variant="outline"
            size="sm"
            onOpenChange={setZoneOpen}
          >
            <Plus className="size-3.5" /> Add Zone
          </CreationButton>
        </div>
      </div>
      <ZoneFormDialog env={env} open={zoneOpen} onOpenChange={setZoneOpen} />
      {view === "graph" ? (
        <BlueprintTopology key={env.id} env={env} now={now} />
      ) : (
        <ZoneMap
          env={env}
          actions={null}
          renderZone={(zone, selection) => (
            <ZoneColumn
              key={zone.id}
              zone={zone}
              env={env}
              selection={selection}
            />
          )}
          renderUnzoned={(selection) => (
            <UnzonedColumn env={env} selection={selection} />
          )}
        />
      )}
    </>
  );
}

// Services without a zone (e.g. after a zone removal) stay visible here so
// they can never disappear from the topology: they join no network until
// edited back into one. The column is ALWAYS rendered — even with zero
// zones — so unzoned services can never vanish from view.
export function UnzonedColumn({
  env,
  selection,
}: {
  env: Environment;
  selection: ZoneSelection;
}) {
  const unzoned = env.services.filter((s) => s.zones.length === 0);
  return (
    <div className="flex min-w-[240px] flex-1 flex-col gap-2 rounded-xl border border-dashed border-muted-foreground/40 bg-card p-3">
      <div className="flex items-baseline justify-between gap-2">
        <span className="text-sm font-semibold text-muted-foreground">
          no zone
        </span>
        <span className="font-mono text-xs text-muted-foreground">
          no network
        </span>
      </div>
      <div className="text-xs text-muted-foreground">
        not attached to any network — they can talk to nothing until you edit
        them into a zone
      </div>
      <div className="mt-1 flex flex-col gap-1.5">
        {unzoned.length === 0 && (
          <div className="text-xs text-muted-foreground/60">no services</div>
        )}
        {unzoned.map((s) => (
          <ServiceCard key={s.id} service={s} env={env} selection={selection} />
        ))}
      </div>
    </div>
  );
}

export function ZoneColumn({
  zone,
  env,
  selection,
}: {
  zone: Zone;
  env: Environment;
  selection: ZoneSelection;
}) {
  const store = useStore();
  const params = useRequiredParams("tenant");
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailZone, setDetailZone] = useState<Zone>();
  const [detailError, setDetailError] = useState<string>();
  const [removeOpen, setRemoveOpen] = useState(false);
  const [removalImpact, setRemovalImpact] =
    useState<Awaited<ReturnType<typeof store.getZoneRemovalImpact>>>();
  const [removalImpactError, setRemovalImpactError] = useState<string>();
  const services = env.services.filter(
    (s) =>
      (s.zones.includes(zone.name) || s.zones.includes(zone.id)) &&
      (!selection.selectedId || selection.selectedId === s.id),
  );
  const attaches = env.attaches.filter((a) => {
    const g = store.getBackingProject(a.projectId);
    return (g?.environments?.[0]?.zones ?? []).some(
      (z) => z.name === zone.name,
    );
  });
  const impactServices = removalImpact?.services ?? [];
  const impactAttaches = removalImpact?.attaches ?? [];
  const impactDatabases = removalImpact?.databases ?? [];
  return (
    <div
      className={workspaceSectionClassName(false, "flex flex-1 flex-col gap-3")}
    >
      <div className="flex items-baseline justify-between gap-2">
        <span className="text-sm font-semibold text-primary">{zone.name}</span>
        <span className="flex items-center gap-1">
          <span className="font-mono text-xs text-muted-foreground">
            {zone.subnet}
          </span>
          <Button
            variant="ghost"
            size="icon-xs"
            data-action-id="zone.show"
            aria-label={`Show Zone ${zone.name}`}
            title="Toggle zone details"
            aria-expanded={detailOpen}
            onClick={() => {
              if (detailOpen) {
                setDetailOpen(false);
                return;
              }
              setDetailOpen(true);
              setDetailZone(undefined);
              setDetailError(undefined);
              void store
                .getZone(zone.id)
                .then(setDetailZone)
                .catch((error: unknown) => {
                  setDetailError(
                    error instanceof Error
                      ? error.message
                      : "Unable to load Zone details",
                  );
                });
            }}
          >
            <ChevronRight
              className={`size-3.5 transition-transform ${detailOpen ? "rotate-90" : ""}`}
            />
          </Button>
          <Button
            variant="ghost"
            size="icon-xs"
            className="text-muted-foreground hover:text-destructive"
            onClick={() => {
              setRemovalImpact(undefined);
              setRemovalImpactError(undefined);
              setRemoveOpen(true);
              void store
                .getZoneRemovalImpact(zone.id)
                .then(setRemovalImpact)
                .catch((error: unknown) => {
                  setRemovalImpactError(
                    error instanceof Error
                      ? error.message
                      : "Unable to load zone removal impact",
                  );
                });
            }}
            title="Remove zone"
          >
            <Trash2 className="size-3.5" />
          </Button>
        </span>
      </div>
      <div className="text-xs text-muted-foreground">
        {zone.ownerKind === "environment"
          ? "Environment-owned"
          : "Backing Project-owned"}{" "}
        · {zone.internal ? "internal" : "egress allowed"}
        {zone.allowGPDNS && " · GP DNS"}
      </div>
      <div className="mt-1 flex flex-col gap-1.5">
        {services.length === 0 && (
          <div className="text-xs text-muted-foreground/60">no services</div>
        )}
        {services.map((s) => (
          <ServiceCard key={s.id} service={s} env={env} selection={selection} />
        ))}
        {attaches.map((a) => (
          <div
            key={a.id}
            className="flex flex-wrap items-start gap-1 rounded-lg border border-dashed border-border bg-surface/40 px-2 py-1.5"
          >
            <Link
              to={`/platform/backing-services/${a.projectId}`}
              className="flex min-w-0 flex-1 items-start gap-2 transition-colors hover:border-ring/50"
            >
              <Database className="mt-0.5 size-3.5 shrink-0 text-muted-foreground" />
              <div className="flex min-w-0 flex-col">
                <span className="font-mono text-xs font-medium">
                  {a.projectId}
                </span>
                <span className="truncate font-mono text-xs text-muted-foreground">
                  {a.database !== "—"
                    ? `db ${a.database} · role ${a.role}`
                    : "attached"}
                  {a.service ? ` · for ${a.service}` : ""} · open backing
                  service →
                </span>
              </div>
            </Link>
            <RenameAttach env={env} attach={a} inline />
            <DetachAttach env={env} attach={a} />
          </div>
        ))}
      </div>

      <ResourceForm
        editing={false}
        open={detailOpen}
        onOpenChange={setDetailOpen}
      >
        <DialogHeader>
          <DialogTitle>Zone details · {zone.name}</DialogTitle>
        </DialogHeader>
        {!detailZone && !detailError ? (
          <p role="status" className="text-sm text-muted-foreground">
            Loading Zone details...
          </p>
        ) : null}
        {detailError ? (
          <p role="alert" className="text-sm text-destructive">
            {detailError}
          </p>
        ) : null}
        {detailZone ? (
          <div className="flex flex-col">
            <DetailRow label="ID" value={detailZone.id} mono />
            <DetailRow
              label="Environment"
              value={detailZone.environmentId}
              mono
            />
            <DetailRow label="Name" value={detailZone.name} mono />
            <DetailRow label="Subnet" value={detailZone.subnet} mono />
            <DetailRow
              label="Internal"
              value={detailZone.internal ? "yes" : "no"}
            />
            <DetailRow label="Owner kind" value={detailZone.ownerKind} />
            <DetailRow label="Owner ID" value={detailZone.ownerId} mono />
          </div>
        ) : null}
        <DialogFooter>
          <Button variant="outline" onClick={() => setDetailOpen(false)}>
            Close
          </Button>
        </DialogFooter>
      </ResourceForm>

      <DNSProtectedRemoval
        open={removeOpen}
        onOpenChange={setRemoveOpen}
        zoneId={zone.id}
        onReferencesRemoved={async () => {
          const impact = await store.getZoneRemovalImpact(zone.id);
          setRemovalImpact(impact);
        }}
      >
        <TaskRunnerDialog
          open={removeOpen}
          onOpenChange={setRemoveOpen}
          title={`Remove zone · ${zone.name}`}
          description={`Removes ${zone.name} (${zone.subnet}) and disconnects ${services.length} joined service${services.length === 1 ? "" : "s"}.`}
          type="destroy"
          target={zone.id}
          workspace={params.tenant}
          destructive
          confirmText={zone.name}
          startLabel="Remove zone"
          runAfter
          review={
            <div className="flex flex-col gap-2 text-xs">
              {removalImpactError ? (
                <p className="text-destructive">{removalImpactError}</p>
              ) : null}
              {!removalImpact && !removalImpactError ? (
                <p className="text-muted-foreground">
                  Loading exact removal impact...
                </p>
              ) : null}
              {removalImpact ? (
                <>
                  <p>
                    {impactServices.length} affected service
                    {impactServices.length === 1 ? "" : "s"}
                  </p>
                  {impactServices.map((service) => (
                    <p key={service.id} className="font-mono">
                      {service.name} ({service.id})
                    </p>
                  ))}
                  <p>
                    {impactAttaches.length} detach
                    {impactAttaches.length === 1 ? "" : "es"}
                  </p>
                  {impactAttaches.map((attach) => (
                    <p key={attach.id} className="font-mono">
                      {attach.name} ({attach.id})
                    </p>
                  ))}
                  <p>
                    {impactDatabases.length} provisioned database
                    {impactDatabases.length === 1 ? "" : "s"}
                  </p>
                  {impactDatabases.map((database) => (
                    <p key={database.attach_id} className="font-mono">
                      {database.name}
                    </p>
                  ))}
                </>
              ) : null}
            </div>
          }
          onDispatch={(after) => {
            if (!removalImpact)
              return Promise.reject(
                new Error("Exact zone removal impact is not loaded"),
              );
            return store.removeZone(
              env.id,
              zone.id,
              removalImpact.impact_token,
              after,
            );
          }}
        />
      </DNSProtectedRemoval>
    </div>
  );
}
