import { useEffect, useState } from "react";
import { Link } from "react-router-dom";
import { RefreshCw, Save, ServerCog } from "lucide-react";
import { PageHeader } from "@/components/common/page-header";
import { SettingsDraft } from "@/components/common/settings-draft";
import {
  SettingRow,
  SettingsGroup,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { StatusBadge } from "@/components/common/status-badge";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { CodeEditor } from "@/components/ui/code-editor";
import { useStore } from "@/lib/store";

export default function PlatformControllerPage() {
  const {
    host,
    controllerConfig,
    controllerConfigLoading,
    controllerConfigError,
    refreshControllerConfig,
    setControllerConfig,
  } = useStore();
  const [configurationOpen, setConfigurationOpen] = useState(false);
  const [draft, setDraft] = useState<{
    content: string;
    baseContent: string;
    revision: string;
  } | null>(null);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    void refreshControllerConfig(controller.signal).catch(() => undefined);
    return () => controller.abort();
  }, [refreshControllerConfig]);

  const dirty = draft !== null;

  function edit(content: string) {
    if (!controllerConfig) return;
    setDraft((current) => {
      const baseContent = current?.baseContent ?? controllerConfig.content;
      if (content === baseContent) return null;
      return {
        content,
        baseContent,
        revision: current?.revision ?? controllerConfig.revision,
      };
    });
  }

  async function save() {
    if (!draft || saving || controllerConfigLoading) return;
    setSaving(true);
    setSaveError(null);
    try {
      await setControllerConfig({
        content: draft.content,
        expected_revision: draft.revision,
      });
      setDraft(null);
    } catch (cause) {
      setSaveError(
        cause instanceof Error
          ? cause.message
          : "Unable to save Controller configuration",
      );
    } finally {
      setSaving(false);
    }
  }

  const candidate = host?.controller.update.candidate;
  return (
    <div className={settingsLayoutClassName}>
      <PageHeader
        title="Controller"
        icon={<ServerCog />}
        eyebrow="Infrastructure"
        meta={host && <StatusBadge status={host.controller.status} />}
      />
      <SettingsGroup title="Controller runtime" icon={ServerCog}>
        <SettingRow
          label="Service"
          value={host?.controller.service ?? "Unavailable"}
        />
        <SettingRow
          label="Installed software"
          value={
            <SoftwareIdentity
              version={host?.controller.version}
              sourceBuild={host?.controller.source?.kind === "source_ref"}
              sourceCommit={host?.controller.source?.commit}
              digest={host?.controller.update.running_sha256}
              unavailable="Installed identity unavailable"
            />
          }
        />
        <SettingRow
          label="Staged candidate"
          detail="A staged build takes effect only after you apply it."
          value={
            <SoftwareIdentity
              version={candidate?.controller_version}
              sourceBuild={candidate?.controller_source?.kind === "source_ref"}
              sourceCommit={candidate?.controller_source?.commit}
              digest={candidate?.controller_sha256}
              unavailable={host ? "No release staged" : "Unavailable"}
            />
          }
          action={
            <Button
              nativeButton={false}
              variant="outline"
              size="sm"
              render={<Link to="/platform/settings?tab=updates" />}
            >
              Manage updates
            </Button>
          }
        />
        <SettingRow
          label="Startup configuration"
          detail="Changes apply on the next Controller restart."
          value={
            controllerConfigError
              ? "Unavailable"
              : !controllerConfig
                ? controllerConfigLoading
                  ? "Loading…"
                  : "Unavailable"
                : controllerConfig.restart_required
                  ? "Restart required"
                  : "Matches running configuration"
          }
          action={
            <Button
              variant="outline"
              size="sm"
              aria-expanded={configurationOpen}
              aria-controls="controller-startup-configuration"
              disabled={dirty || saving}
              onClick={() => setConfigurationOpen((open) => !open)}
            >
              {configurationOpen ? "Hide settings" : "View settings"}
            </Button>
          }
        >
          <div
            id="controller-startup-configuration"
            hidden={!configurationOpen}
          >
            {configurationOpen && (
              <div className="mt-4 flex flex-col gap-4">
                <Button
                  size="sm"
                  variant="outline"
                  className="self-end"
                  disabled={dirty || controllerConfigLoading || saving}
                  onClick={() => {
                    setSaveError(null);
                    void refreshControllerConfig().catch(() => undefined);
                  }}
                >
                  <RefreshCw className="size-4" /> Reload file
                </Button>
                {controllerConfigLoading && !controllerConfig ? (
                  <p className="text-sm text-muted-foreground">
                    Loading Controller configuration…
                  </p>
                ) : null}
                {controllerConfigError && (
                  <p role="alert" className="text-sm text-destructive">
                    {controllerConfigError}
                  </p>
                )}
                {controllerConfig ? (
                  <SettingsDraft
                    dirty={dirty}
                    busy={saving}
                    onCancel={() => {
                      setDraft(null);
                      setSaveError(null);
                    }}
                    actions={
                      <Button
                        size="sm"
                        disabled={saving || controllerConfigLoading}
                        onClick={() => void save()}
                      >
                        <Save className="size-4" />{" "}
                        {saving ? "Saving…" : "Save Controller config"}
                      </Button>
                    }
                  >
                    <div className="grid gap-3 rounded-lg border border-border bg-surface p-3 text-xs sm:grid-cols-2">
                      <div>
                        <p className="text-muted-foreground">File</p>
                        <p className="break-all font-mono">
                          {controllerConfig.path}
                        </p>
                      </div>
                      <div>
                        <p className="text-muted-foreground">Revision</p>
                        <p className="break-all font-mono">
                          {draft?.revision ?? controllerConfig.revision}
                        </p>
                      </div>
                    </div>
                    <div className="flex flex-col gap-1.5">
                      <Label htmlFor="controller-config-document">
                        Controller YAML
                      </Label>
                      <CodeEditor
                        id="controller-config-document"
                        label="Controller YAML"
                        language="yaml"
                        value={draft?.content ?? controllerConfig.content}
                        onValueChange={edit}
                        disabled={saving || controllerConfigLoading}
                      />
                    </div>
                    {controllerConfig.restart_required ? (
                      <p
                        role="status"
                        className="rounded-lg border border-warning/40 bg-warning/10 px-3 py-2 text-xs text-foreground"
                      >
                        Restart required to apply these settings.
                      </p>
                    ) : null}
                    {saveError ? (
                      <p role="alert" className="text-xs text-destructive">
                        {saveError}
                      </p>
                    ) : null}
                  </SettingsDraft>
                ) : null}
              </div>
            )}
          </div>
        </SettingRow>
      </SettingsGroup>
    </div>
  );
}
