import { useConfigurationLock } from "@/components/common/configuration-actions";
import { FormActions } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import { useStore } from "@/lib/store";
import { ArrowRight, X } from "lucide-react";
import { useState } from "react";
import {
  ConfigurationFields,
  newConfigurationDraft,
} from "./configuration-fields";
import { ConfigurationReview } from "@/components/common/configuration-review";

export function ConfigurationCreateEditor({
  projectId,
  onClose,
  onLockChange,
}: {
  projectId?: string;
  onClose: () => void;
  onLockChange: (locked: boolean) => void;
}) {
  const { createReusableSecret } = useStore();
  const [draft, setDraft] = useState(newConfigurationDraft);
  const [review, setReview] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const { kind, key, value, path, sensitive, encryption } = draft;
  const file = kind === "file";
  const oversized = new TextEncoder().encode(value).length > 255 * 1024;
  const canSubmit =
    !saving && !oversized && !!key.trim() && (!file || !!path.trim());
  useConfigurationLock(saving, onLockChange);
  const close = () => {
    if (!saving) onClose();
  };

  async function submit() {
    if (!canSubmit) return;
    setError(null);
    if (!review) {
      setReview(true);
      return;
    }
    setSaving(true);
    try {
      await createReusableSecret({
        ...(projectId ? { projectId } : { platform: true }),
        key: key.trim(),
        kind,
        path: file ? path.trim() : undefined,
        value,
        sensitive,
        encryption,
      });
      onClose();
    } catch (cause) {
      setDraft((current) => ({ ...current, value: "" }));
      setReview(false);
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to create configuration",
      );
      setSaving(false);
    }
  }

  return (
    <ResourceForm
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
    >
      <form
        className="min-w-0 space-y-4"
        onSubmit={(event) => {
          event.preventDefault();
          void submit();
        }}
      >
        <ResourceFormHeader className="flex items-center justify-between gap-2 space-y-0 pb-2">
          <ResourceFormTitle>
            {review ? "Review changes" : "Add configuration"}
          </ResourceFormTitle>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label="Close configuration editor"
            disabled={saving}
            onClick={close}
          >
            <X className="size-4" />
          </Button>
        </ResourceFormHeader>
        {review ? (
          <ConfigurationReview
            name={key.trim()}
            file={file}
            path={file ? path.trim() : undefined}
            value={value}
            sensitive={sensitive}
            encryption={encryption}
          />
        ) : (
          <ConfigurationFields draft={draft} onChange={setDraft} />
        )}
        {oversized && (
          <p role="alert" className="text-sm text-destructive">
            Values must not exceed 255 KiB.
          </p>
        )}
        {error && (
          <p
            role="alert"
            className="whitespace-pre-wrap text-sm text-destructive"
          >
            {error}
          </p>
        )}
        <FormActions pinned={false} className="border-t border-border pt-3">
          <Button
            type="button"
            variant="outline"
            disabled={saving}
            onClick={review ? () => setReview(false) : close}
          >
            {review ? "Back" : "Cancel"}
          </Button>
          <Button type="submit" disabled={!canSubmit}>
            {saving ? "Saving…" : review ? "Save changes" : "Review"}
            {!review && <ArrowRight className="size-4" />}
          </Button>
        </FormActions>
      </form>
    </ResourceForm>
  );
}
