import { useId, useState, type ReactNode } from "react";
import { CircleAlert, type LucideIcon } from "lucide-react";
import { Card } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useEditorSession } from "./editor-session";
import { ResourceForm, ResourceFormFooter } from "./resource-form";

export const settingsLayoutClassName =
  "@container w-full min-w-0 space-y-4 pb-8";

export function SettingsScope({
  scope,
  children,
}: {
  scope: string;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 border-b border-border pb-3 text-sm">
      <span className="font-medium">{scope}</span>
      <span className="min-w-0 text-muted-foreground [overflow-wrap:anywhere]">
        {children}
      </span>
    </div>
  );
}

export function SettingsGroup({
  title,
  icon: Icon,
  children,
}: {
  title: string;
  icon: LucideIcon;
  children: ReactNode;
}) {
  return (
    <Card>
      <div className="flex items-center gap-2 border-b border-border bg-muted/35 px-4 py-3">
        <Icon className="size-4 text-muted-foreground" aria-hidden />
        <h2 className="text-sm font-semibold">{title}</h2>
      </div>
      <div className="divide-y divide-border">{children}</div>
    </Card>
  );
}

export function SettingEditButton({
  label,
  open,
  disabled,
  onOpen,
  onClose,
}: {
  label: string;
  open: boolean;
  disabled: boolean;
  onOpen: () => void;
  onClose: () => void;
}) {
  return (
    <Button
      type="button"
      size="sm"
      variant="outline"
      aria-label={label}
      aria-expanded={open}
      disabled={disabled}
      onClick={open ? onClose : onOpen}
    >
      Edit
    </Button>
  );
}

export function SettingRow({
  label,
  detail,
  value,
  action,
  children,
}: {
  label: string;
  detail?: ReactNode;
  value?: ReactNode;
  action?: ReactNode;
  children?: ReactNode;
}) {
  return (
    <section aria-label={label} className="min-w-0 px-4 py-3">
      <div className="grid grid-cols-[minmax(0,1fr)_auto] items-center gap-x-4 gap-y-2 @[43rem]:grid-cols-[minmax(0,40%)_minmax(0,1fr)_auto]">
        <div className="col-span-2 min-w-0 @[43rem]:col-span-1">
          <h3 className="text-sm font-medium">{label}</h3>
          {detail && (
            <div className="mt-0.5 text-xs leading-relaxed text-muted-foreground">
              {detail}
            </div>
          )}
        </div>
        <div className="min-w-0 text-sm text-muted-foreground [overflow-wrap:anywhere]">
          {value}
        </div>
        <div className="min-w-0 justify-self-end text-right @[43rem]:min-w-16">
          {action}
        </div>
      </div>
      {children}
    </section>
  );
}

export function SettingsDanger({
  label,
  detail,
  disabled,
  onReview,
}: {
  label: string;
  detail: ReactNode;
  disabled?: boolean;
  onReview: () => void;
}) {
  return (
    <SettingsGroup title="Danger zone" icon={CircleAlert}>
      <SettingRow
        label={label}
        detail={detail}
        value="Confirmation required"
        action={
          <Button
            size="sm"
            variant="destructive"
            aria-label={`Review ${label.toLowerCase()}`}
            disabled={disabled}
            onClick={onReview}
          >
            Review
          </Button>
        }
      />
    </SettingsGroup>
  );
}

export function TextSetting({
  label,
  detail,
  value,
  normalize,
  validate,
  saveLabel = "Save",
  onSave,
}: {
  label: string;
  detail: string;
  value: string;
  normalize?: (value: string) => string;
  validate?: (value: string) => string | undefined;
  saveLabel?: string;
  onSave: (value: string) => Promise<void>;
}) {
  const editorSession = useEditorSession();
  const id = useId();
  const [editing, setEditing] = useState(false);
  const [draft, setDraft] = useState(value);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string>();
  const nextValue = draft.trim();
  const issue = editing ? validate?.(nextValue) : undefined;
  return (
    <SettingRow
      label={label}
      detail={detail}
      value={value || "Not set"}
      action={
        <SettingEditButton
          label={`Edit ${label.toLowerCase()}`}
          open={editing}
          disabled={saving}
          onClose={() => setEditing(false)}
          onOpen={() => {
            setDraft(value);
            setError(undefined);
            setEditing(true);
          }}
        />
      }
    >
      <ResourceForm
        open={editing}
        onOpenChange={(open) => {
          if (!saving) setEditing(open);
        }}
      >
        <form
          aria-label={`Edit ${label.toLowerCase()}`}
          className="space-y-3"
          onSubmit={async (event) => {
            event.preventDefault();
            if (saving || issue || nextValue === value) return;
            setSaving(true);
            setError(undefined);
            try {
              await onSave(nextValue);
              editorSession?.finish();
              setEditing(false);
            } catch (cause) {
              setError(
                cause instanceof Error
                  ? cause.message
                  : `Unable to save ${label.toLowerCase()}.`,
              );
            } finally {
              setSaving(false);
            }
          }}
        >
          <div className="space-y-1.5">
            <Label htmlFor={id}>{label}</Label>
            <Input
              id={id}
              value={draft}
              disabled={saving}
              aria-invalid={Boolean(issue) || undefined}
              aria-describedby={issue || error ? `${id}-error` : undefined}
              onChange={(event) =>
                setDraft(
                  normalize
                    ? normalize(event.target.value)
                    : event.target.value,
                )
              }
            />
          </div>
          {(error || issue) && (
            <p
              id={`${id}-error`}
              role="alert"
              className="text-xs text-destructive"
            >
              {error || issue}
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
              disabled={saving || Boolean(issue) || nextValue === value}
            >
              {saving ? "Saving…" : saveLabel}
            </Button>
          </ResourceFormFooter>
        </form>
      </ResourceForm>
    </SettingRow>
  );
}
