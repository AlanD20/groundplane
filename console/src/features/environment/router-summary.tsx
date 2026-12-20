import type { ReactNode } from "react";
import {
  ArrowRight,
  Cloud,
  Globe2,
  Network,
  Router,
  Settings2,
} from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import { Disclosure } from "@/components/common/disclosure";
import { InlineEditorRegion } from "@/components/common/inline-editor-region";
import { StatusBadge } from "@/components/common/status-badge";
import { workspaceSectionClassName } from "@/components/common/workspace-section";
import { Button } from "@/components/ui/button";
import { ContainerSoftwareIdentity } from "@/features/image-delivery/software-identity";
import type {
  CloudflareTunnelComponent,
  Environment,
  EnvironmentComponent,
  HTTPRouterComponent,
} from "@/lib/types";
import { HostIngressLink } from "./route-exposure";
import { formatPublicHostnames } from "./tunnel-hostnames";

function ComponentStatus({ component }: { component: EnvironmentComponent }) {
  return (
    <StatusBadge
      status={component.status}
      label={
        !component.enabled && component.status === "stopped"
          ? "Disabled"
          : undefined
      }
    />
  );
}

export function RouterIngressPaths({
  tunnel,
  proxy,
  editingId,
  onConfigure,
}: {
  tunnel?: CloudflareTunnelComponent;
  proxy?: HTTPRouterComponent;
  editingId?: string;
  onConfigure: (component: EnvironmentComponent) => void;
}) {
  const paths = [
    {
      label: "Cloudflare ingress",
      source: formatPublicHostnames(tunnel?.config?.public_hostnames),
      component: tunnel,
      name: "Cloudflare Tunnel",
      icon: Cloud,
      destination: "Mapped in Cloudflare",
    },
    {
      label: "Direct ingress",
      source: <HostIngressLink />,
      component: proxy,
      name: "Environment proxy",
      icon: Router,
      destination: proxy?.enabled
        ? "Published Route targets"
        : "Service proxy path",
    },
  ];
  const step =
    "flex min-w-0 items-start gap-1.5 rounded-md bg-muted/40 p-2 text-left @min-[36rem]:items-center @min-[36rem]:gap-2";
  const icon =
    "hidden size-4 shrink-0 text-muted-foreground @min-[36rem]:block";
  const arrow =
    "hidden size-3.5 shrink-0 text-muted-foreground @min-[36rem]:block";
  return (
    <section
      aria-label="Ingress paths"
      className="divide-y divide-border rounded-lg border border-border bg-card p-2"
    >
      {paths.map(
        ({ label, source, component, name, icon: Icon, destination }) => {
          const details = (
            <>
              <Icon aria-hidden className={icon} />
              <span className="min-w-0 space-y-0.5 [overflow-wrap:anywhere]">
                <span className="block text-xs font-medium">{name}</span>
                {component ? (
                  <ComponentStatus component={component} />
                ) : (
                  <span className="block text-xs text-muted-foreground">
                    Unavailable
                  </span>
                )}
              </span>
            </>
          );
          return (
            <div
              key={label}
              className="grid grid-cols-3 items-center gap-1.5 py-1.5 @min-[36rem]:grid-cols-[minmax(0,1fr)_auto_minmax(0,1fr)_auto_minmax(0,0.8fr)]"
            >
              <div className={step}>
                <Globe2 aria-hidden className={icon} />
                <div className="min-w-0 text-xs [overflow-wrap:anywhere]">
                  <p className="font-medium">{label}</p>
                  <p className="text-muted-foreground">{source}</p>
                </div>
              </div>
              <ArrowRight aria-hidden className={arrow} />
              {component ? (
                <button
                  type="button"
                  className={`${step} hover:bg-muted focus-visible:outline-2 focus-visible:outline-ring`}
                  aria-label={`Configure ${name}`}
                  aria-expanded={editingId === component.id}
                  onClick={() => {
                    onConfigure(component);
                    if (editingId !== component.id) {
                      document
                        .getElementById(`router-component-${component.id}`)
                        ?.scrollIntoView({ block: "nearest" });
                    }
                  }}
                >
                  {details}
                </button>
              ) : (
                <div className={step}>{details}</div>
              )}
              <ArrowRight aria-hidden className={arrow} />
              <div className={step}>
                <Network aria-hidden className={icon} />
                <div className="min-w-0 text-xs [overflow-wrap:anywhere]">
                  <p className="font-medium">Origin Services</p>
                  <p className="text-muted-foreground">{destination}</p>
                </div>
              </div>
            </div>
          );
        },
      )}
    </section>
  );
}

export function RouterComponentSummary({
  component,
  zones,
  editing,
  onConfigure,
  onReapply,
  onToggle,
  children,
}: {
  component: EnvironmentComponent;
  zones: Environment["zones"];
  editing: boolean;
  onConfigure: () => void;
  onReapply: () => void;
  onToggle: () => void;
  children?: ReactNode;
}) {
  const isTunnel = component.kind === "cloudflare-tunnel";
  const name = isTunnel ? "Cloudflare Tunnel" : "Environment proxy";
  const Icon = isTunnel ? Cloud : Router;
  const networks = component.config?.zone_ids
    .map((id) => zones.find((zone) => zone.id === id)?.name ?? id)
    .join(", ");
  return (
    <InlineEditorRegion editing={editing}>
      <section
        id={`router-component-${component.id}`}
        aria-label={name}
        className={workspaceSectionClassName(
          editing,
          "flex flex-col gap-3 bg-card",
        )}
      >
        <div className="flex flex-wrap items-start justify-between gap-2">
          <div className="flex min-w-0 items-center gap-2.5">
            <span className="grid size-8 shrink-0 place-items-center rounded-md border border-border bg-muted/50">
              <Icon aria-hidden className="size-4 text-muted-foreground" />
            </span>
            <div className="min-w-0">
              <h3 className="text-sm font-semibold">{name}</h3>
              <p className="text-xs text-muted-foreground">
                {isTunnel
                  ? "cloudflared · Outbound connector"
                  : component.kind === "envoy"
                    ? "Envoy · HTTP, TCP, UDP"
                    : "Caddy · HTTP"}
              </p>
            </div>
          </div>
          <ComponentStatus component={component} />
        </div>
        <dl className="grid grid-cols-2 gap-3 text-sm [overflow-wrap:anywhere]">
          <div>
            <dt className="text-xs text-muted-foreground">Network access</dt>
            <dd>{networks || "Not configured"}</dd>
          </div>
          {isTunnel ? (
            <>
              <div>
                <dt className="text-xs text-muted-foreground">
                  Public hostnames
                </dt>
                <dd>
                  {formatPublicHostnames(component.config?.public_hostnames)}
                </dd>
              </div>
              <div className="col-span-2">
                <dt className="text-xs text-muted-foreground">
                  Credential reference
                </dt>
                <dd className="font-mono text-xs">
                  {component.config?.token_entry
                    ? `${component.config.token_entry} · Environment`
                    : component.config?.secret_id || "Not configured"}
                </dd>
              </div>
            </>
          ) : (
            <div>
              <dt className="text-xs text-muted-foreground">IP address</dt>
              <dd className="font-mono text-xs">
                {component.state.pinnedIPv4 || "Not allocated"}
              </dd>
            </div>
          )}
        </dl>
        <Disclosure
          summary="Installed identity"
          summaryClassName="text-xs text-muted-foreground hover:text-foreground"
        >
          <div className="space-y-1.5 pt-2">
            <CompactReference value={component.id} label="Component ID" />
            <ContainerSoftwareIdentity
              software={component.software}
              className="text-xs"
              showReferences={false}
              unavailable="Installed identity not reported by the Controller"
            />
          </div>
        </Disclosure>
        <div className="flex flex-wrap items-center gap-1.5">
          <Button
            variant="outline"
            size="sm"
            aria-expanded={editing}
            onClick={onConfigure}
          >
            <Settings2 aria-hidden className="size-3.5" /> Configure
          </Button>
          {!editing && (
            <>
              <Button variant="ghost" size="sm" onClick={onReapply}>
                Reapply configuration
              </Button>
              <Button variant="ghost" size="sm" onClick={onToggle}>
                {component.enabled ? "Disable" : "Enable"}
              </Button>
            </>
          )}
        </div>
        {editing && (
          <div className="border-t border-primary/25 pt-4">{children}</div>
        )}
      </section>
    </InlineEditorRegion>
  );
}
