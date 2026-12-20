import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import {
  backupConnectorEntryGrant,
  referencesEntryGrant,
  tunnelEntryGrant,
} from "@/lib/entry-types";
import type { Service } from "@/lib/types";

export function EntryExposure({
  services,
  value,
  allowTunnel,
  allowBackup,
  allowReferences,
  onChange,
  onTunnelSelect,
  onBackupSelect,
  label = "Available to",
}: {
  services: Service[];
  value: string[];
  allowTunnel: boolean;
  allowBackup: boolean;
  allowReferences: boolean;
  onChange: (value: string[]) => void;
  onTunnelSelect?: () => void;
  onBackupSelect?: () => void;
  label?: string;
}) {
  function toggleService(name: string) {
    const selected = value.filter((candidate) =>
      services.some((service) => service.name === candidate),
    );
    onChange(
      selected.includes(name)
        ? selected.filter((candidate) => candidate !== name)
        : [...selected, name],
    );
  }

  return (
    <div className="flex flex-col gap-1.5 md:col-span-2">
      <Label>{label}</Label>
      <div className="flex flex-wrap gap-2">
        <Button
          variant={value.includes("all") ? "default" : "outline"}
          aria-pressed={value.includes("all")}
          size="sm"
          onClick={() => onChange(["all"])}
        >
          All services
        </Button>
        {allowReferences && (
          <Button
            variant={
              value.includes(referencesEntryGrant) ? "default" : "outline"
            }
            aria-pressed={value.includes(referencesEntryGrant)}
            size="sm"
            onClick={() => onChange([referencesEntryGrant])}
          >
            References only
          </Button>
        )}
        {allowTunnel && (
          <Button
            variant={value.includes(tunnelEntryGrant) ? "default" : "outline"}
            aria-pressed={value.includes(tunnelEntryGrant)}
            size="sm"
            onClick={() => {
              onChange([tunnelEntryGrant]);
              onTunnelSelect?.();
            }}
          >
            Cloudflare Tunnel only
          </Button>
        )}
        {allowBackup && (
          <Button
            variant={
              value.includes(backupConnectorEntryGrant) ? "default" : "outline"
            }
            aria-pressed={value.includes(backupConnectorEntryGrant)}
            size="sm"
            onClick={() => {
              onChange([backupConnectorEntryGrant]);
              onBackupSelect?.();
            }}
          >
            Backup Connectors only
          </Button>
        )}
        {services.map((service) => (
          <Button
            key={service.id}
            variant={value.includes(service.name) ? "default" : "outline"}
            aria-pressed={value.includes(service.name)}
            size="sm"
            onClick={() => toggleService(service.name)}
          >
            {service.name}
          </Button>
        ))}
      </div>
      {value.includes(referencesEntryGrant) && (
        <p className="text-xs text-muted-foreground">
          Services receive this value through aliases.
        </p>
      )}
    </div>
  );
}

export function entryExposureLabel(
  exposure: string[],
  compact = false,
): string {
  if (exposure.includes(referencesEntryGrant)) return "References only";
  if (exposure.includes(backupConnectorEntryGrant))
    return "Backup Connectors only";
  if (exposure.includes(tunnelEntryGrant)) return "Cloudflare Tunnel only";
  if (exposure.includes("all")) return "All Services";
  if (exposure.length === 0) return "No Services";
  if (exposure.length === 1) return `Only ${exposure[0]}`;
  return compact ? `Shared · ${exposure.length} Services` : exposure.join(", ");
}
