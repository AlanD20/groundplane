import { Globe, Layers } from "lucide-react";
import {
  SettingRow,
  SettingsGroup,
  SettingsScope,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { InlineEditorRegion } from "@/components/common/inline-editor-region";
import { useRef, useState, type ReactNode } from "react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import { ServiceFormBody } from "@/components/common/service-form-body";
import type { ServiceFormSection } from "@/components/common/service-form-types";
import { ImageReference } from "@/components/common/image-reference";
import type { Environment, Service } from "@/lib/types";
import { ServiceWorkloadSettingsForm } from "./service-workload-settings";
import { describeHealthcheck } from "./healthcheck";

type ServiceSettingsSection = ServiceFormSection | "process" | "relationships";

export function ServiceSettings({
  env,
  service,
  workspace,
  imageEditor,
  onSaved,
  sections,
}: {
  env: Environment;
  service: Service;
  workspace: string;
  imageEditor?: (controls: {
    onClose: () => void;
    onDispatchingChange: (busy: boolean) => void;
  }) => ReactNode;
  onSaved?: () => void;
  sections?: ServiceFormSection[];
}) {
  const [dispatchingImage, setDispatchingImage] = useState(false);
  const [saved, setSaved] = useState<ServiceSettingsSection | null>(null);
  const [editing, setEditing] = useState<ServiceSettingsSection | null>(null);
  const editButtons = useRef<
    Partial<Record<ServiceSettingsSection, HTMLButtonElement | null>>
  >({});
  const rows: {
    section: ServiceSettingsSection;
    ownerSection: ServiceFormSection;
    label: string;
    detail: string;
    value: ReactNode;
    tenantOnly?: boolean;
  }[] = [
    {
      section: "workload",
      ownerSection: "workload",
      label: "Container image",
      detail: imageEditor
        ? "Save and deploy restarts the container and briefly interrupts connections."
        : "Image reference for the next deployment.",
      value: <ImageReference value={service.image} details />,
    },
    {
      section: "process",
      ownerSection: "workload",
      label: "Process & log rotation",
      detail: "Entrypoint, command arguments and log retention.",
      tenantOnly: true,
      value: (
        <dl className="grid gap-x-4 gap-y-2 min-[390px]:grid-cols-2">
          <div>
            <dt className="text-xs text-muted-foreground">Command</dt>
            <dd className="mt-1 break-all font-mono text-sm">
              {argumentSummary(service.command)}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-muted-foreground">Entrypoint</dt>
            <dd className="mt-1 break-all font-mono text-sm">
              {argumentSummary(service.entrypoint)}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-muted-foreground">Working directory</dt>
            <dd className="mt-1 break-all font-mono text-sm">
              {service.workingDir || "Image default"}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-muted-foreground">Container user</dt>
            <dd className="mt-1 break-all font-mono text-sm">
              {service.user || "Image default"}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-muted-foreground">Log file size</dt>
            <dd className="mt-1 text-sm">
              {service.logging.maxSize || "Runtime default"}
            </dd>
          </div>
          <div>
            <dt className="text-xs text-muted-foreground">Retained files</dt>
            <dd className="mt-1 text-sm">
              {service.logging.maxFile > 0
                ? service.logging.maxFile
                : "Runtime default"}
            </dd>
          </div>
        </dl>
      ),
    },
    {
      section: "runtime",
      ownerSection: "runtime",
      label: "Runtime & resources",
      detail: "Replicas, resources and deployment strategy.",
      value: (
        <dl className="grid gap-x-4 gap-y-2 min-[390px]:grid-cols-2">
          {[
            ["Replicas", String(service.replicas)],
            ["Memory limit", service.resources.mem || "No limit"],
            [
              "CPU limit",
              Number(service.resources.cpus) > 0
                ? `${service.resources.cpus} cores`
                : "No limit",
            ],
            ["Restart", service.restart],
            ["Deployment strategy", service.strategy],
            ["Failure policy", service.onFailure],
          ].map(([label, value]) => (
            <div key={label}>
              <dt className="text-xs text-muted-foreground">{label}</dt>
              <dd className="mt-1 text-sm">{value}</dd>
            </div>
          ))}
        </dl>
      ),
    },
    {
      section: "healthcheck",
      ownerSection: "healthcheck",
      label: "Healthcheck",
      detail: "Command and timing used to assess availability.",
      value: service.healthcheck
        ? describeHealthcheck(service.healthcheck)
        : "Not configured",
    },
    {
      section: "network",
      ownerSection: "network",
      label: "Networks & ports",
      detail: "Network Zones and exposed container ports.",
      value: (
        <div className="space-y-4">
          <div>
            <p className="mb-2 text-xs text-muted-foreground">Network Zones</p>
            <div className="flex flex-wrap gap-2">
              {service.zones.length ? (
                service.zones.map((id) => (
                  <Badge
                    key={id}
                    variant="muted"
                    className="max-w-full whitespace-normal break-all"
                  >
                    {env.zones.find((zone) => zone.id === id)?.name ?? id}
                  </Badge>
                ))
              ) : (
                <span className="text-sm">No Zones</span>
              )}
            </div>
          </div>
          <div>
            <p className="mb-2 text-xs text-muted-foreground">Exposed ports</p>
            <p className="font-mono text-sm">
              {service.expose.join(", ") || "No exposed ports"}
            </p>
          </div>
        </div>
      ),
    },
    {
      section: "relationships",
      ownerSection: "network",
      label: "Aliases & dependencies",
      detail: "Network aliases and startup ordering.",
      tenantOnly: true,
      value: (
        <div className="space-y-4">
          <div>
            <p className="mb-2 text-xs text-muted-foreground">
              Network aliases
            </p>
            {Object.keys(service.aliasesByZone).length > 0 ? (
              <div className="space-y-1">
                {Object.entries(service.aliasesByZone).map(
                  ([zone, aliases]) => (
                    <p key={zone} className="text-sm [overflow-wrap:anywhere]">
                      <span className="font-medium">
                        {env.zones.find(
                          (candidate) =>
                            candidate.id === zone || candidate.name === zone,
                        )?.name ?? zone}
                      </span>
                      {" · "}
                      {aliases.join(", ")}
                    </p>
                  ),
                )}
              </div>
            ) : (
              <p className="text-sm">None</p>
            )}
          </div>
          <div>
            <p className="mb-2 text-xs text-muted-foreground">Dependencies</p>
            {Object.keys(service.dependencies).length > 0 ? (
              <div className="space-y-1">
                {Object.entries(service.dependencies).map(
                  ([name, dependency]) => (
                    <p key={name} className="text-sm [overflow-wrap:anywhere]">
                      <span className="font-medium">{name}</span>
                      {" · "}
                      {dependency.condition.replaceAll("_", " ")}
                      {dependency.phases.length > 0
                        ? ` · ${dependency.phases.join(", ")}`
                        : " · startup ordering"}
                    </p>
                  ),
                )}
              </div>
            ) : (
              <p className="text-sm">None</p>
            )}
          </div>
        </div>
      ),
    },
    {
      section: "hooks",
      ownerSection: "hooks",
      label: "Lifecycle hooks",
      detail: "Commands to run during deployment.",
      value: "Custom backing lifecycle commands",
    },
  ];
  const visibleRows = rows.filter(
    (row) =>
      (!sections || sections.includes(row.ownerSection)) &&
      (!row.tenantOnly || !service.adapter) &&
      (row.section !== "hooks" || service.adapter === "custom"),
  );

  function renderRow(row: (typeof rows)[number]) {
    const active = editing === row.section;
    const updateImage = row.section === "workload" ? imageEditor : undefined;
    return (
      <SettingRow
        key={row.section}
        label={row.label}
        detail={row.detail}
        value={row.value}
        action={
          <Button
            variant="outline"
            size="sm"
            aria-label={
              updateImage ? "Update image" : `Edit ${row.label.toLowerCase()}`
            }
            aria-expanded={active}
            disabled={dispatchingImage || (editing !== null && !active)}
            ref={(node) => {
              editButtons.current[row.section] = node;
            }}
            onClick={() => {
              setSaved(null);
              setEditing(active ? null : row.section);
            }}
          >
            {updateImage ? "Update image" : "Edit"}
          </Button>
        }
      >
        {active &&
          updateImage &&
          updateImage({
            onDispatchingChange: setDispatchingImage,
            onClose: () => {
              setEditing(null);
              requestAnimationFrame(() =>
                editButtons.current.workload?.focus({ preventScroll: true }),
              );
            },
          })}
        {active && !updateImage && (
          <div className="mt-3">
            <InlineEditorRegion editing={editing === row.section}>
              {editing === row.section ? (
                editing === "process" || editing === "relationships" ? (
                  <ServiceWorkloadSettingsForm
                    key={`${service.id}/${editing}`}
                    env={env}
                    service={service}
                    kind={editing}
                    onSaved={() => {
                      setSaved(row.section);
                      onSaved?.();
                    }}
                    onClose={() => {
                      setEditing(null);
                      requestAnimationFrame(() =>
                        editButtons.current[row.section]?.focus({
                          preventScroll: true,
                        }),
                      );
                    }}
                  />
                ) : (
                  <ServiceFormBody
                    inline
                    key={`${service.id}/${editing}`}
                    env={env}
                    workspace={workspace}
                    initial={service}
                    section={editing}
                    onSaved={() => {
                      setSaved(row.section);
                      onSaved?.();
                    }}
                    onClose={() => {
                      setEditing(null);
                      requestAnimationFrame(() =>
                        editButtons.current[row.section]?.focus({
                          preventScroll: true,
                        }),
                      );
                    }}
                  />
                )
              ) : null}
            </InlineEditorRegion>
          </div>
        )}
        {saved === row.section && !active && (
          <p role="status" className="mt-2 text-xs text-success">
            Saved configuration. Deploy to apply changes.
          </p>
        )}
      </SettingRow>
    );
  }

  const workload = visibleRows.filter((row) => row.ownerSection !== "network");
  const connectivity = visibleRows.filter(
    (row) => row.ownerSection === "network",
  );
  return (
    <div className={settingsLayoutClassName}>
      <SettingsScope scope="Service">
        {workspace} / {env.name} / {service.name}
      </SettingsScope>
      <p className="text-sm text-muted-foreground">
        {imageEditor
          ? "Image updates deploy immediately. Other changes apply on the next deploy."
          : "Changes apply on the next deploy."}
      </p>
      {workload.length > 0 && (
        <SettingsGroup title="Workload" icon={Layers}>
          {workload.map(renderRow)}
        </SettingsGroup>
      )}
      {connectivity.length > 0 && (
        <SettingsGroup title="Connectivity" icon={Globe}>
          {connectivity.map(renderRow)}
        </SettingsGroup>
      )}
    </div>
  );
}

function argumentSummary(arguments_: string[]) {
  return arguments_.length > 0 ? JSON.stringify(arguments_) : "Image default";
}
