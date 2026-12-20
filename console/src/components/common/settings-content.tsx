import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel, SettingsRow } from "@/components/common/resource-panel";
import { Switch } from "@/components/ui/switch";
import { Select } from "@/components/ui/select";
import { tablePageSizes } from "@/lib/console-preferences";
import { useStore } from "@/lib/store";
import { Monitor, Settings, Shield } from "lucide-react";
import { ThemeToggle } from "./theme-toggle";
import { HostTerminalSettings } from "@/features/host-terminal/terminal-settings";
import { TaskAlertSettings } from "@/features/task-alerts/task-alert-settings";

export function SettingsContent({
  workspace,
}: {
  workspace: "platform" | string;
}) {
  const {
    requireRevealConfirm,
    setRequireRevealConfirm,
    showEmptySecretBadges,
    setShowEmptySecretBadges,
    defaultTablePageSize,
    setDefaultTablePageSize,
  } = useStore();
  const platform = workspace === "platform";
  return (
    <div className="@container flex min-w-0 flex-col gap-5">
      <PageHeader
        eyebrow={platform ? "Platform" : `Tenant · ${workspace}`}
        title={platform ? "Platform settings" : "Console preferences"}
        icon={<Settings />}
      />
      <div className="grid items-start gap-5 @[52rem]:grid-cols-2">
        {platform && (
          <section
            aria-label="Platform configuration"
            className="min-w-0 space-y-4"
          >
            <h2 className="text-sm font-semibold">Platform configuration</h2>
            <HostTerminalSettings />
            <TaskAlertSettings scope="platform" />
          </section>
        )}
        <section
          aria-label="Console preferences"
          className={
            platform
              ? "min-w-0 space-y-4"
              : "min-w-0 space-y-4 @[52rem]:col-span-2 @[52rem]:grid @[52rem]:grid-cols-2 @[52rem]:items-start @[52rem]:gap-5 @[52rem]:space-y-0"
          }
        >
          {platform && (
            <h2 className="text-sm font-semibold">Console preferences</h2>
          )}
          <ResourcePanel
            title={
              <span className="flex items-center gap-2">
                <Monitor aria-hidden className="size-4 text-muted-foreground" />{" "}
                Display
              </span>
            }
          >
            <div>
              <SettingsRow title="Appearance">
                <ThemeToggle />
              </SettingsRow>
              <SettingsRow
                title="Default rows per page"
                help="Used by paginated tables, including Tasks. Each table can use a different size."
              >
                <Select
                  aria-label="Default rows per page"
                  className="w-24"
                  value={String(defaultTablePageSize)}
                  options={tablePageSizes.map((size) => ({
                    value: String(size),
                    label: String(size),
                  }))}
                  onValueChange={(value) => {
                    const size = tablePageSizes.find(
                      (size) => String(size) === value,
                    );
                    if (size !== undefined) setDefaultTablePageSize(size);
                  }}
                />
              </SettingsRow>
              <SettingsRow
                title="Show empty-value secret badges"
                help="Mark secrets with no value in Entries and Blueprint reviews."
              >
                <Switch
                  aria-label="Show empty-value secret badges"
                  checked={showEmptySecretBadges}
                  onCheckedChange={setShowEmptySecretBadges}
                />
              </SettingsRow>
            </div>
          </ResourcePanel>
          <ResourcePanel
            title={
              <span className="flex items-center gap-2">
                <Shield aria-hidden className="size-4 text-muted-foreground" />{" "}
                Secret reveal
              </span>
            }
          >
            <SettingsRow
              title="Confirm before revealing secrets"
              help="Require typed confirmation before showing a sensitive value. Revealed values are not cached or logged."
            >
              <Switch
                aria-label="Confirm before revealing secrets"
                checked={requireRevealConfirm}
                onCheckedChange={setRequireRevealConfirm}
              />
            </SettingsRow>
          </ResourcePanel>
        </section>
      </div>
    </div>
  );
}
