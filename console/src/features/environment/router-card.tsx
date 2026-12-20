import { useState } from "react";
import { useRequiredParams } from "@/lib/router";
import { Globe2 } from "lucide-react";
import { useStore } from "@/lib/store";
import { EnvironmentRouterUnavailable } from "@/features/environment/router-unavailable";
import { Select } from "@/components/ui/select";
import { Label } from "@/components/ui/label";
import { Input } from "@/components/ui/input";
import { FormSection } from "@/components/ui/form-section";
import { AdvancedDetails } from "@/components/common/resource-panel";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { ComponentZonePicker } from "@/features/environment/component-zone-picker";
import { CaddyTemplateEditor } from "@/features/environment/caddy-template-editor";
import { TunnelAccessCheck } from "@/features/environment/tunnel-check-panel";
import {
  TunnelCredentialFields,
  type TunnelCredentialMode,
} from "@/features/environment/tunnel-credential-fields";
import {
  TunnelHostnameFields,
  formatPublicHostnames,
  tunnelHostnameDeclaration,
  type TunnelHostnamesDraft,
} from "@/features/environment/tunnel-hostnames";
import type { Environment, EnvironmentComponent, Zone } from "@/lib/types";
import { RouterComponentSummary, RouterIngressPaths } from "./router-summary";

// C07 may summarize Route desired state, but live Router component state and
// controls belong to the C12/C14 capability surfaces.
export function RouterCard({ env }: { env: Environment }) {
  const store = useStore();
  const params = useRequiredParams("tenant");
  const publicHosts = new Set(
    env.routes.flatMap((route) =>
      route.exposure === "public" && route.host ? [route.host] : [],
    ),
  );
  const proxy = env.components.find(
    (component) => component.kind === "caddy" || component.kind === "envoy",
  );
  const tunnel = env.components.find(
    (component) => component.kind === "cloudflare-tunnel",
  );
  const tunnelEntries = env.entries.filter(
    (entry) =>
      entry.type === "env" &&
      entry.secret &&
      entry.source.kind === "literal" &&
      entry.exposure.length === 1 &&
      entry.exposure[0] === "component:edge-tunnel",
  );
  const tunnelSecrets = store.reusableSecrets.filter(
    (secret) =>
      secret.kind === "env" &&
      (secret.scope === "platform" || secret.projectId === env.projectId),
  );
  const [operation, setOperation] = useState<{
    component: EnvironmentComponent;
    action: "enable" | "disable" | "update" | "config";
  } | null>(null);
  const [selectedZoneIds, setSelectedZoneIds] = useState<string[]>([]);
  const [createdComponentZones, setCreatedComponentZones] = useState<Zone[]>(
    [],
  );
  const [creatingComponentZone, setCreatingComponentZone] = useState(false);
  const [routerAlias, setRouterAlias] = useState(proxy?.config?.alias ?? "");
  const [routerImplementation, setRouterImplementation] = useState<
    "caddy" | "envoy"
  >(proxy?.kind === "envoy" ? "envoy" : "caddy");
  const [caddyTemplate, setCaddyTemplate] = useState(
    proxy?.kind === "caddy" ? (proxy.config?.caddyfile_template ?? "") : "",
  );
  const [caddyTemplateBlocked, setCaddyTemplateBlocked] = useState(false);
  const [tunnelCredentialMode, setTunnelCredentialMode] =
    useState<TunnelCredentialMode>(
      tunnel?.config?.token_entry || !tunnel?.config?.secret_id
        ? "environment"
        : "existing",
    );
  const [tunnelEntry, setTunnelEntry] = useState(
    tunnel?.config?.token_entry ?? "",
  );
  const [tunnelSecret, setTunnelSecret] = useState(
    tunnel?.config?.secret_id ?? "",
  );
  const [tunnelSecretName, setTunnelSecretName] = useState(
    "CLOUDFLARE_TUNNEL_TOKEN",
  );
  const [tunnelToken, setTunnelToken] = useState("");
  const [tunnelHostnames, setTunnelHostnames] = useState<TunnelHostnamesDraft>({
    mode: "keep",
    text: "",
  });
  if (!proxy && !tunnel) return <EnvironmentRouterUnavailable />;

  const openConfig = (
    component: EnvironmentComponent,
    action: "config" | "enable" = "config",
  ) => {
    setSelectedZoneIds(component.config?.zone_ids ?? []);
    setCreatedComponentZones([]);
    if (component.kind !== "cloudflare-tunnel") {
      setRouterImplementation(component.kind === "envoy" ? "envoy" : "caddy");
      setRouterAlias(component.config?.alias ?? "");
      setCaddyTemplate(
        component.kind === "caddy"
          ? (component.config?.caddyfile_template ?? "")
          : "",
      );
      setCaddyTemplateBlocked(false);
    } else {
      setTunnelCredentialMode(
        component.config?.token_entry || !component.config?.secret_id
          ? "environment"
          : "existing",
      );
      setTunnelEntry(component.config?.token_entry ?? "");
      setTunnelSecret(component.config?.secret_id ?? "");
      setTunnelToken("");
      setTunnelHostnames({
        mode: "keep",
        text: component.config?.public_hostnames?.join("\n") ?? "",
      });
    }
    setOperation({ component, action });
  };

  const configuring =
    operation?.action === "config" || operation?.action === "enable";
  const editingId = configuring ? operation.component.id : undefined;

  function toggleConfiguration(component: EnvironmentComponent) {
    if (editingId === component.id) setOperation(null);
    else openConfig(component);
  }

  const availableComponentZones = [
    ...env.zones,
    ...createdComponentZones.filter(
      (zone) => !env.zones.some((current) => current.id === zone.id),
    ),
  ];
  const tunnelHasEgress = selectedZoneIds.some((id) =>
    availableComponentZones.some((zone) => zone.id === id && !zone.internal),
  );
  const hostnameDeclaration = tunnelHostnameDeclaration(tunnelHostnames);
  const operationDisabled =
    configuring &&
    (creatingComponentZone ||
      selectedZoneIds.length === 0 ||
      (operation.component.kind !== "cloudflare-tunnel"
        ? (routerAlias !== "" &&
            !/^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/.test(routerAlias)) ||
          (routerImplementation === "caddy" && caddyTemplateBlocked)
        : !tunnelHasEgress ||
          Boolean(hostnameDeclaration.error) ||
          (tunnelCredentialMode === "environment"
            ? !tunnelEntry
            : tunnelCredentialMode === "existing"
              ? !tunnelSecret
              : !tunnelSecretName || !tunnelToken)));
  const componentName =
    operation?.component.kind === "cloudflare-tunnel"
      ? "Cloudflare Tunnel"
      : "Environment proxy";

  const operationView = operation && (
    <TaskRunnerDialog
      runAfter
      key={operation.component.id + operation.action}
      open
      onOpenChange={(open) => {
        if (!open) setOperation(null);
      }}
      variant={configuring ? "embedded" : "dialog"}
      title={`${operation.action === "config" ? "Configure" : operation.action === "enable" ? "Enable" : operation.action === "disable" ? "Disable" : "Reapply configuration for"} ${componentName} · ${env.name}`}
      description={
        operation.action === "disable"
          ? "Traffic using this component will be interrupted."
          : operation.action === "update"
            ? "Apply the saved component configuration again."
            : undefined
      }
      destructive={operation.action === "disable"}
      type="run"
      target={operation.component.id}
      workspace={params.tenant}
      startLabel={
        operation.action === "config"
          ? "Save and apply"
          : `${operation.action === "enable" ? "Enable" : operation.action === "disable" ? "Disable" : "Reapply configuration for"} ${componentName}`
      }
      startDisabled={operationDisabled}
      review={
        configuring ? (
          <div className="flex flex-col gap-4">
            {operation.component.kind !== "cloudflare-tunnel" && (
              <FormSection title="Environment proxy">
                <div className="flex flex-col gap-2 sm:col-span-2">
                  <Label htmlFor="router-implementation">Implementation</Label>
                  <Select
                    id="router-implementation"
                    value={routerImplementation}
                    options={[
                      { value: "caddy", label: "Caddy · HTTP" },
                      { value: "envoy", label: "Envoy · HTTP, TCP, UDP" },
                    ]}
                    onValueChange={(value) => {
                      if (value === "caddy" || value === "envoy") {
                        setRouterImplementation(value);
                        setCaddyTemplateBlocked(false);
                      }
                    }}
                  />
                  {routerImplementation !== operation.component.kind && (
                    <p className="text-xs text-muted-foreground">
                      Engine changes require Recreate for affected running
                      Services. Routes stay in this Environment.
                    </p>
                  )}
                </div>
              </FormSection>
            )}
            <FormSection
              title="Network access"
              description={
                operation.component.kind !== "cloudflare-tunnel"
                  ? ""
                  : "Requires a Zone with outbound internet access."
              }
            >
              <div className="sm:col-span-2">
                <ComponentZonePicker
                  zones={availableComponentZones}
                  selectedZoneIds={selectedZoneIds}
                  onChange={setSelectedZoneIds}
                  networkPool={env.networkPool}
                  onCreate={async (input) => {
                    setCreatingComponentZone(true);
                    try {
                      const zone = await store.addZone(env.id, input);
                      setCreatedComponentZones((current) => [...current, zone]);
                      return zone;
                    } finally {
                      setCreatingComponentZone(false);
                    }
                  }}
                />
              </div>
              {operation.component.kind !== "cloudflare-tunnel" ? (
                <div className="flex flex-col gap-1 sm:col-span-2">
                  <Label htmlFor="component-primary-zone">
                    Primary network
                  </Label>
                  <Select
                    searchable
                    id="component-primary-zone"
                    value={selectedZoneIds[0] ?? ""}
                    onValueChange={(id) =>
                      setSelectedZoneIds((current) => [
                        id,
                        ...current.filter((value) => value !== id),
                      ])
                    }
                    options={selectedZoneIds.map((id) => ({
                      value: id,
                      label:
                        availableComponentZones.find((zone) => zone.id === id)
                          ?.name ?? id,
                    }))}
                  />
                  <p className="text-xs text-muted-foreground">
                    The router keeps a stable IP address on this Zone.
                  </p>
                </div>
              ) : (
                <p className="text-xs text-muted-foreground sm:col-span-2">
                  Select at least one non-internal Zone. The first selected
                  non-internal Zone supplies outbound connectivity.
                </p>
              )}
            </FormSection>
            {operation.component.kind !== "cloudflare-tunnel" ? (
              <div className="flex flex-col gap-3">
                {routerImplementation === "caddy" && (
                  <CaddyTemplateEditor
                    key={operation.component.id}
                    componentId={operation.component.id}
                    enabled={operation.component.enabled}
                    value={caddyTemplate}
                    onChange={setCaddyTemplate}
                    onBlockedChange={setCaddyTemplateBlocked}
                  />
                )}
                <AdvancedDetails title="Network alias (optional)">
                  <div className="flex flex-col gap-1">
                    <Label htmlFor="router-alias">
                      Router alias (optional)
                    </Label>
                    <Input
                      id="router-alias"
                      value={routerAlias}
                      maxLength={63}
                      onChange={(event) => setRouterAlias(event.target.value)}
                    />

                    {routerAlias !== "" &&
                      !/^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/.test(
                        routerAlias,
                      ) && (
                        <p role="alert" className="text-xs text-destructive">
                          Use a lowercase name with letters, numbers and
                          hyphens, up to 63 characters.
                        </p>
                      )}
                  </div>
                </AdvancedDetails>
              </div>
            ) : (
              <TunnelCredentialFields
                tunnelCredentialMode={tunnelCredentialMode}
                setTunnelCredentialMode={setTunnelCredentialMode}
                tunnelEntry={tunnelEntry}
                setTunnelEntry={setTunnelEntry}
                tunnelSecret={tunnelSecret}
                setTunnelSecret={setTunnelSecret}
                tunnelSecretName={tunnelSecretName}
                setTunnelSecretName={setTunnelSecretName}
                tunnelToken={tunnelToken}
                setTunnelToken={setTunnelToken}
                tunnelEntries={tunnelEntries}
                tunnelSecrets={tunnelSecrets}
              />
            )}
            {operation.component.kind === "cloudflare-tunnel" && (
              <TunnelHostnameFields
                draft={tunnelHostnames}
                error={hostnameDeclaration.error}
                onChange={setTunnelHostnames}
              />
            )}
          </div>
        ) : undefined
      }
      onDispatch={(after) => {
        if (operation.action === "disable")
          return store.setComponentEnabled(
            operation.component.id,
            false,
            undefined,
            after,
          );
        if (operation.action === "update")
          return store.reconcileEnvironmentComponent(
            operation.component.id,
            after,
          );
        const config =
          operation.component.kind !== "cloudflare-tunnel" &&
          routerImplementation === "caddy"
            ? {
                implementation: "caddy" as const,
                zone_ids: selectedZoneIds,
                alias: routerAlias,
                ...(caddyTemplate ? { caddyfile_template: caddyTemplate } : {}),
              }
            : operation.component.kind !== "cloudflare-tunnel" &&
                routerImplementation === "envoy"
              ? {
                  implementation: "envoy" as const,
                  zone_ids: selectedZoneIds,
                  alias: routerAlias,
                }
              : {
                  implementation: "cloudflare-tunnel" as const,
                  zone_ids: selectedZoneIds,
                  ...(hostnameDeclaration.hostnames === undefined
                    ? {}
                    : { public_hostnames: hostnameDeclaration.hostnames }),
                  credential:
                    tunnelCredentialMode === "environment"
                      ? {
                          mode: "environment" as const,
                          token_entry: tunnelEntry,
                        }
                      : tunnelCredentialMode === "existing"
                        ? { mode: "existing" as const, secret_id: tunnelSecret }
                        : {
                            mode: "new" as const,
                            secret_name: tunnelSecretName,
                            token: tunnelToken,
                          },
                };
        return operation.action === "enable"
          ? store.setComponentEnabled(
              operation.component.id,
              true,
              config,
              after,
            )
          : store.updateComponentConfig(operation.component.id, config, after);
      }}
      onCommit={() => {
        void store.refreshEnvironmentComponents(env.id).catch(() => undefined);
      }}
    />
  );
  return (
    <div className="@container grid min-w-0 gap-4">
      <RouterIngressPaths
        tunnel={tunnel}
        proxy={proxy}
        editingId={editingId}
        onConfigure={toggleConfiguration}
      />
      <div className="grid items-start gap-3 @min-[54rem]:grid-cols-2">
        {[tunnel, proxy].map((component) =>
          component ? (
            <RouterComponentSummary
              key={component.id}
              component={component}
              zones={env.zones}
              editing={editingId === component.id}
              onConfigure={() => toggleConfiguration(component)}
              onReapply={() => setOperation({ component, action: "update" })}
              onToggle={() => {
                if (component.enabled)
                  setOperation({ component, action: "disable" });
                else openConfig(component, "enable");
              }}
            >
              {operationView}
            </RouterComponentSummary>
          ) : null,
        )}
      </div>
      {tunnel && (
        <TunnelAccessCheck
          key={tunnel.id}
          env={env}
          connectorId={tunnel.id}
          enabled={tunnel.enabled}
        />
      )}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 rounded-lg border border-border bg-card px-4 py-3 text-xs">
        <span className="flex items-center gap-2 font-medium">
          <Globe2 aria-hidden className="size-4 text-muted-foreground" />
          Public Route definitions
        </span>
        <span className="min-w-0 [overflow-wrap:anywhere]">
          {publicHosts.size
            ? formatPublicHostnames([...publicHosts])
            : "None declared"}
        </span>
        <span className="text-muted-foreground @min-[54rem]:ml-auto">
          Cloudflare manages Tunnel routing.
        </span>
      </div>
      {!configuring && operationView}
    </div>
  );
}
