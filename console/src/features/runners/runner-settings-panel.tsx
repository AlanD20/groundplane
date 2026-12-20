import { useState } from "react";
import { Trash2 } from "lucide-react";
import { ResourcePanel } from "@/components/common/resource-panel";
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
    <div className="space-y-4">
      <ResourcePanel title="Runner settings">
        <form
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
              disabled={!draft || saving}
              onClick={() => {
                setDraft(null);
                setError(null);
              }}
            >
              Cancel
            </Button>
            <Button size="sm" type="submit" disabled={!canSave}>
              {saving ? "Saving…" : "Save settings"}
            </Button>
          </div>
        </form>
      </ResourcePanel>
      <ResourcePanel
        title="Remove Runner"
        actions={
          <Button
            size="sm"
            variant="outline"
            className="text-destructive"
            disabled={runner.lifecycle === "provisioning" || saving}
            onClick={onRemove}
          >
            <Trash2 /> Remove Runner
          </Button>
        }
      >
        <p className="text-sm text-muted-foreground">
          Remove this Runner and its local runtime. Deregister it in GitHub as
          well.
        </p>
      </ResourcePanel>
    </div>
  );
}
