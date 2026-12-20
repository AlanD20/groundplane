import { Activity, Boxes, Server, ServerCog } from "lucide-react";
import { Link } from "react-router-dom";
import { PageHeader } from "@/components/common/page-header";
import { ResourceMeter } from "@/components/common/resource-meter";
import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
import { StatusBadge } from "@/components/common/status-badge";
import { buttonVariants } from "@/components/ui/button";
import {
  ContainerSoftwareIdentity,
  SoftwareIdentity,
} from "@/features/image-delivery/software-identity";
import { ConnectedPublicIngress } from "@/features/public-ingress/connected-public-ingress";
import { useStore } from "@/lib/store";
import type { HostInfo } from "./host-model";

const rowAction = buttonVariants({ variant: "outline", size: "sm" });

export default function PlatformHostPage() {
  const { host, hostLoading, hostError, platform, platformComponentError } =
    useStore();
  return (
    <div className="@container min-w-0 space-y-4 pb-8">
      <PageHeader
        title="Host"
        eyebrow="Platform"
        description={host?.hostname}
        icon={<Server aria-hidden />}
        actions={
          <>
            <Link
              to="/platform/host/monitoring"
              className={buttonVariants({ variant: "outline" })}
            >
              <Activity aria-hidden />
              Monitoring
            </Link>
            <Link
              to="/platform/host/images"
              className={buttonVariants({ variant: "outline" })}
            >
              <Boxes aria-hidden />
              Manage images
            </Link>
          </>
        }
      />
      {hostError && (
        <p role="alert" className="text-sm text-warning">
          {host ? "Host health may be stale. " : ""}
          {hostError}
        </p>
      )}
      <SettingsGroup title="Live status" icon={Activity}>
        {host ? (
          <HostSnapshot host={host} />
        ) : (
          <p role="status" className="px-4 py-3 text-sm text-muted-foreground">
            {hostLoading
              ? "Loading Host health…"
              : "Host health is unavailable."}
          </p>
        )}
      </SettingsGroup>
      <SettingsGroup title="Control plane" icon={ServerCog}>
        <SettingRow
          label="Controller"
          detail="Startup settings take effect on Controller restart. Applications continue serving."
          value={
            host && (
              <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                <StatusBadge status={host.controller.status} />
                <SoftwareIdentity
                  version={host.controller.version}
                  sourceBuild={host.controller.source?.kind === "source_ref"}
                  sourceCommit={host.controller.source?.commit}
                  digest={host.controller.update.running_sha256}
                  showReferences={false}
                  unavailable="Installed identity unavailable"
                />
              </div>
            )
          }
          action={
            <Link to="/platform/host/controller" className={rowAction}>
              Controller settings
            </Link>
          }
        />
        {host && (
          <>
            <SettingRow
              label="etcd"
              detail="Save stages configuration. Apply restarts etcd independently."
              value={
                <div className="space-y-1">
                  <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                    <StatusBadge status={host.etcd.status} />
                    <ContainerSoftwareIdentity
                      software={host.etcd.software}
                      showReferences={false}
                      unavailable="Installed identity not reported"
                    />
                  </div>
                  <p className="text-xs">
                    {host.etcd.version && <>Server {host.etcd.version} · </>}
                    {host.etcd.dbSize} stored
                  </p>
                </div>
              }
              action={
                <Link to="/platform/host/etcd" className={rowAction}>
                  etcd settings
                </Link>
              }
            />
            {platform.components
              .filter((component) => component.kind === "coredns")
              .map((component) => (
                <SettingRow
                  key={component.id}
                  label="CoreDNS"
                  detail={
                    platform.dns.enabled
                      ? "DNS records and upstream resolvers."
                      : "Resolver disabled."
                  }
                  value={
                    <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
                      <StatusBadge status={component.status} />
                      <ContainerSoftwareIdentity
                        software={component.software}
                        showReferences={false}
                        unavailable="Installed identity not reported"
                      />
                    </div>
                  }
                  action={
                    <Link
                      to="/platform/components/coredns"
                      className={rowAction}
                    >
                      CoreDNS settings
                    </Link>
                  }
                />
              ))}
            {platformComponentError && (
              <p role="status" className="px-4 py-3 text-sm text-warning">
                Component health unavailable. {platformComponentError}
              </p>
            )}
          </>
        )}
      </SettingsGroup>
      {host && (
        <ConnectedPublicIngress
          key={host.id ?? "unavailable"}
          hostId={host.id}
        />
      )}
    </div>
  );
}

function HostSnapshot({ host }: { host: HostInfo }) {
  const inventory = [
    { label: "Uptime", value: host.uptime },
    { label: "System", value: `${host.os} · ${host.arch}` },
    { label: "CPU", value: `${host.cpu.cores} cores · ${host.cpu.model}` },
    { label: "Docker / Compose", value: host.docker },
  ];

  return (
    <>
      <div className="grid gap-4 px-4 py-3 @[24rem]:grid-cols-2 @[48rem]:grid-cols-4">
        <ResourceMeter
          label="CPU load"
          pct={host.cpu.load}
          detail={`${host.cpu.load}%`}
        />
        <ResourceMeter
          label="Memory"
          pct={host.memory.usedPct}
          detail={`${host.memory.used} / ${host.memory.total}`}
        />
        <ResourceMeter
          label="Disk"
          pct={host.disk.usedPct}
          detail={`${host.disk.used} / ${host.disk.total}`}
        />
        <ResourceMeter
          label="Swap"
          pct={host.swap.usedPct}
          detail={`${host.swap.used} / ${host.swap.total}`}
        />
      </div>
      <dl className="grid grid-cols-2 gap-3 px-4 py-3 @[48rem]:grid-cols-4">
        {inventory.map(({ label, value }) => (
          <div key={label} className="min-w-0">
            <dt className="text-xs text-muted-foreground">{label}</dt>
            <dd className="mt-1 text-sm [overflow-wrap:anywhere]">{value}</dd>
          </div>
        ))}
      </dl>
    </>
  );
}
