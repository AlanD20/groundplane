import { useState } from "react";
import { Settings } from "lucide-react";
import { InlineEditorRegion } from "@/components/common/inline-editor-region";
import {
  settingsLayoutClassName,
  SettingRow,
  SettingsGroup,
  SettingsDanger,
} from "@/components/common/settings-layout";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useStore } from "@/lib/store";
import type { Runner } from "@/lib/types";

export function RunnerSettingsPanel({
  runner,
  onRemove,
}: {
  runner: Runner;
  onRemove: () => void;
}) {
  const { runners, editRunner } = useStore();
  const [draft, setDraft] = useState<{
    slug: string;
    autoUpdate: boolean;
  } | null>(null);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const settings = draft ?? runner;
  const slug = settings.slug.trim();
  const validSlug =
    /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(slug) && !slug.includes("--");
  const slugTaken = runners.some(
    (other) =>
      other.id !== runner.id &&
      other.tenantId === runner.tenantId &&
      other.slug === slug,
  );
  const editable =
    runner.lifecycle !== "provisioning" && runner.lifecycle !== "deleting";
  const canSave =
    editable &&
    !saving &&
    validSlug &&
    !slugTaken &&
    (slug !== runner.slug || settings.autoUpdate !== runner.autoUpdate);

  function closeEditor() {
    setDraft(null);
    setError(null);
  }

  async function save() {
    if (!canSave) return;
    setSaving(true);
    setError(null);
    try {
      await editRunner(runner.id, slug, settings.autoUpdate);
      setDraft(null);
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to save Runner settings",
      );
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className={settingsLayoutClassName}>
      <SettingsGroup title="Runner settings" icon={Settings}>
        <SettingRow
          label="Slug and updates"
          detail="Automatic updates apply to the GitHub runner application only."
          value={
            <>
              <code>{runner.slug}</code> ·{" "}
              {runner.autoUpdate ? "Automatic updates" : "Manual updates"}
            </>
          }
          action={
            <Button
              type="button"
              size="sm"
              variant="outline"
              aria-label="Edit Runner settings"
              aria-expanded={!!draft}
              disabled={saving || (!draft && !editable)}
              onClick={() =>
                draft
                  ? closeEditor()
                  : setDraft({
                      slug: runner.slug,
                      autoUpdate: runner.autoUpdate,
                    })
              }
            >
              Edit
            </Button>
          }
        >
          {draft && (
            <InlineEditorRegion editing>
              <form
                aria-label="Edit Runner settings"
                className="max-w-lg space-y-4"
                onSubmit={(event) => {
                  event.preventDefault();
                  void save();
                }}
              >
                <div className="space-y-2">
                  <Label htmlFor="runner-edit-slug">Slug</Label>
                  <Input
                    id="runner-edit-slug"
                    value={settings.slug}
                    disabled={!editable || saving}
                    onChange={(event) =>
                      setDraft({
                        slug: event.target.value,
                        autoUpdate: settings.autoUpdate,
                      })
                    }
                  />
                  {slugTaken && (
                    <p className="text-sm text-destructive">
                      This Tenant already has a Runner with that slug.
                    </p>
                  )}
                </div>
                <div className="flex items-center gap-2">
                  <Checkbox
                    id="runner-edit-auto-update"
                    checked={settings.autoUpdate}
                    disabled={!editable || saving}
                    onChange={(event) =>
                      setDraft({
                        slug: settings.slug,
                        autoUpdate: event.target.checked,
                      })
                    }
                  />
                  <Label htmlFor="runner-edit-auto-update">
                    Automatically update GitHub runner software
                  </Label>
                </div>
                {error && (
                  <p role="alert" className="text-sm text-destructive">
                    {error}
                  </p>
                )}
                <div className="flex flex-wrap gap-2">
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    disabled={saving}
                    onClick={closeEditor}
                  >
                    Cancel
                  </Button>
                  <Button size="sm" type="submit" disabled={!canSave}>
                    {saving ? "Saving…" : "Save settings"}
                  </Button>
                </div>
              </form>
            </InlineEditorRegion>
          )}
        </SettingRow>
      </SettingsGroup>
      <SettingsDanger
        label="Remove Runner"
        detail="Remove this Runner and its local runtime. Deregister it in GitHub as well."
        disabled={runner.lifecycle === "provisioning" || saving}
        onReview={onRemove}
      />
    </div>
  );
}
