import { Link } from "react-router-dom";
import { Download, Settings, Settings2 } from "lucide-react";
import { PageHeader } from "@/components/common/page-header";
import {
  SettingRow,
  SettingsGroup,
  SettingsScope,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { Button } from "@/components/ui/button";
import { Switch } from "@/components/ui/switch";
import { Select } from "@/components/ui/select";
import { tablePageSizes } from "@/lib/console-preferences";
import { useStore } from "@/lib/store";
import { ThemeToggle } from "./theme-toggle";
import { HostTerminalSettings } from "@/features/host-terminal/terminal-settings";
import { TaskAlertSettings } from "@/features/task-alerts/task-alert-settings";

export function SettingsContent() {
  const {
    requireRevealConfirm,
    setRequireRevealConfirm,
    showEmptySecretBadges,
    setShowEmptySecretBadges,
    defaultTablePageSize,
    setDefaultTablePageSize,
  } = useStore();
  return (
    <div className={settingsLayoutClassName}>
      <PageHeader title="Platform settings" icon={<Settings />} />
      <SettingsScope scope="Platform">This installation</SettingsScope>
      <SettingsGroup title="Console preferences" icon={Settings2}>
        <SettingRow
          label="Appearance"
          detail="Color theme for this browser. Applies immediately."
          value={
            <>
              <span className="dark:hidden">Light</span>
              <span className="hidden dark:inline">Dark</span>
            </>
          }
          action={<ThemeToggle />}
        />
        <SettingRow
          label="Default rows per page"
          detail="Default for paginated tables in this browser. Individual tables can use a different size."
          value={defaultTablePageSize}
          action={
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
          }
        />
        <SettingRow
          label="Show empty-value secret badges"
          detail="Mark secrets with no value in Entries and Blueprint reviews."
          value={showEmptySecretBadges ? "Enabled" : "Disabled"}
          action={
            <Switch
              aria-label="Show empty-value secret badges"
              checked={showEmptySecretBadges}
              onCheckedChange={setShowEmptySecretBadges}
            />
          }
        />
        <SettingRow
          label="Confirm before revealing secrets"
          detail="Require typed confirmation before showing a sensitive value."
          value={requireRevealConfirm ? "Enabled" : "Disabled"}
          action={
            <Switch
              aria-label="Confirm before revealing secrets"
              checked={requireRevealConfirm}
              onCheckedChange={setRequireRevealConfirm}
            />
          }
        />
      </SettingsGroup>
      <HostTerminalSettings />
      <TaskAlertSettings scope="platform" />
      <SettingsGroup title="Software updates" icon={Download}>
        <SettingRow
          label="Installed software and updates"
          detail="Inspect installed versions, prepare releases and review component updates."
          action={
            <Button
              size="sm"
              variant="outline"
              nativeButton={false}
              render={<Link to="/platform/settings?tab=updates" />}
            >
              Review
            </Button>
          }
        />
      </SettingsGroup>
    </div>
  );
}
