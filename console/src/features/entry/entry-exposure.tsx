import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { backupConnectorEntryGrant, tunnelEntryGrant } from "@/lib/entry-types";
import type { Service } from "@/lib/types";

export function EntryExposure({
  services, value, allowTunnel, allowBackup, onChange, onTunnelSelect, onBackupSelect,
}: {
  services: Service[];
  value: string[];
  allowTunnel: boolean;
  allowBackup: boolean;
  onChange: (value: string[]) => void;
  onTunnelSelect: () => void;
  onBackupSelect: () => void;
}) {
  function toggleService(name: string) {
    const selected = value.filter((candidate) =>
      candidate !== "all" && candidate !== tunnelEntryGrant && candidate !== backupConnectorEntryGrant,
    );
    onChange(selected.includes(name)
      ? selected.filter((candidate) => candidate !== name)
      : [...selected, name]);
  }

  return (
    <div className="flex flex-col gap-1.5 md:col-span-2">
      <Label>Available to</Label>
      <div className="flex flex-wrap gap-2">
        <Button
          variant={value.includes("all") ? "default" : "outline"}
          aria-pressed={value.includes("all")}
          size="sm"
          onClick={() => onChange(["all"])}
        >
          All services
        </Button>
        {allowTunnel && (
          <Button
            variant={value.includes(tunnelEntryGrant) ? "default" : "outline"}
            aria-pressed={value.includes(tunnelEntryGrant)}
            size="sm"
            onClick={() => {
              onChange([tunnelEntryGrant]);
              onTunnelSelect();
            }}
          >
            Cloudflare Tunnel only
          </Button>
        )}
        {allowBackup && (
          <Button
            variant={value.includes(backupConnectorEntryGrant) ? "default" : "outline"}
            aria-pressed={value.includes(backupConnectorEntryGrant)}
            size="sm"
            onClick={() => {
              onChange([backupConnectorEntryGrant]);
              onBackupSelect();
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
    </div>
  );
}
