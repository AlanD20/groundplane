import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
import {
  ResourceForm,
  ResourceFormFooter,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { useStore } from "@/lib/store";
import { SquareTerminal } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { parseDocument } from "yaml";

const defaultMinutes = 15;

export function HostTerminalSettings() {
  const {
    controllerConfig,
    controllerConfigLoading,
    controllerConfigError,
    refreshControllerConfig,
    setControllerConfig,
  } = useStore();
  const configuredMinutes = useMemo(
    () => readMinutes(controllerConfig?.content),
    [controllerConfig?.content],
  );
  const [editing, setEditing] = useState(false);
  const [minutes, setMinutes] = useState(configuredMinutes);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    void refreshControllerConfig(controller.signal).catch(() => undefined);
    return () => controller.abort();
  }, [refreshControllerConfig]);

  useEffect(() => setMinutes(configuredMinutes), [configuredMinutes]);

  async function save() {
    if (!controllerConfig || minutes < 1 || minutes > 480) return;
    setSaving(true);
    setSaveError(null);
    try {
      const document = parseDocument(controllerConfig.content);
      if (document.errors.length > 0) throw document.errors[0];
      document.setIn(["host_terminal", "input_inactivity"], `${minutes}m`);
      await setControllerConfig({
        content: String(document),
        expected_revision: controllerConfig.revision,
      });
      setEditing(false);
    } catch (cause) {
      setSaveError(
        cause instanceof Error
          ? cause.message
          : "Unable to save host terminal settings.",
      );
    } finally {
      setSaving(false);
    }
  }

  return (
    <SettingsGroup title="Host terminal" icon={SquareTerminal}>
      <SettingRow
        label="Inactivity timeout"
        detail="Keyboard inactivity before disconnecting. Applies after the next Controller restart. Existing sessions keep their original timeout."
        value={
          controllerConfig
            ? `${configuredMinutes} minutes`
            : controllerConfigLoading
              ? "Loading…"
              : "Unavailable"
        }
        action={
          <Button
            size="sm"
            variant="outline"
            aria-label="Edit terminal inactivity timeout"
            aria-expanded={editing}
            disabled={!controllerConfig || saving}
            onClick={() => {
              if (editing) return;
              setMinutes(configuredMinutes);
              setSaveError(null);
              setEditing(true);
            }}
          >
            Edit
          </Button>
        }
      >
        <ResourceForm
          open={editing}
          onOpenChange={(open) => {
            if (!saving) setEditing(open);
          }}
        >
          <form
            aria-label="Edit terminal inactivity timeout"
            onSubmit={(event) => {
              event.preventDefault();
              if (minutes !== configuredMinutes) void save();
            }}
          >
            <Input
              type="number"
              min={1}
              max={480}
              className="w-24"
              aria-label="Terminal inactivity minutes"
              value={minutes}
              disabled={controllerConfigLoading || saving || !controllerConfig}
              onChange={(event) => setMinutes(Number(event.target.value))}
            />
            {saveError && (
              <p role="alert" className="mt-2 text-sm text-destructive">
                {saveError}
              </p>
            )}
            <ResourceFormFooter>
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={saving}
                onClick={() => setEditing(false)}
              >
                Cancel
              </Button>
              <Button
                type="submit"
                size="sm"
                disabled={
                  !controllerConfig ||
                  saving ||
                  minutes < 1 ||
                  minutes > 480 ||
                  minutes === configuredMinutes
                }
              >
                {saving ? "Saving…" : "Save"}
              </Button>
            </ResourceFormFooter>
          </form>
        </ResourceForm>
      </SettingRow>
      {controllerConfigError && !controllerConfig && (
        <p role="alert" className="px-4 py-3 text-sm text-destructive">
          {controllerConfigError}
        </p>
      )}
    </SettingsGroup>
  );
}

function readMinutes(content?: string) {
  if (!content) return defaultMinutes;
  try {
    const document = parseDocument(content);
    const value = document.getIn(["host_terminal", "input_inactivity"]);
    const match =
      typeof value === "string"
        ? value.match(/^(?:(\d+)h)?(?:(\d+)m)?$/)
        : null;
    const parsed =
      match && (match[1] || match[2])
        ? Number(match[1] ?? 0) * 60 + Number(match[2] ?? 0)
        : defaultMinutes;
    return parsed >= 1 && parsed <= 480 ? parsed : defaultMinutes;
  } catch {
    return defaultMinutes;
  }
}
