import { ArrowRight, Upload } from "lucide-react";
import { useEffect, useId, useRef, type ReactNode } from "react";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { FormActions } from "@/components/common/form-actions";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Segment, SegmentedControl } from "@/components/ui/segmented-control";
import { Textarea } from "@/components/ui/textarea";
import type { BulkConfigurationKind } from "./configuration-actions";

export type BulkConfigurationChange = {
  key: string;
  action: "Add" | "Update" | "Unchanged";
  access?: string;
  storage?: string;
  value?: string;
  previous?: string;
  hidden?: boolean;
};

function ChangeList({
  changes,
  reviewing,
}: {
  changes: BulkConfigurationChange[];
  reviewing: boolean;
}) {
  return (
    <ul className="max-h-72 divide-y divide-border overflow-auto rounded-lg border border-border">
      {changes.map((change) => (
        <li key={change.key} className="space-y-1 px-3 py-2">
          <div className="flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1 text-sm">
            <code className="min-w-0 break-all">{change.key}</code>
            <span
              className={
                change.action === "Unchanged"
                  ? "text-muted-foreground"
                  : "font-medium text-primary"
              }
            >
              {change.action}
            </span>
          </div>
          {reviewing && (
            <div className="space-y-1 text-xs text-muted-foreground">
              <div className="whitespace-pre-wrap break-all font-mono">
                {change.hidden ? (
                  <span aria-label="Hidden value">••••••</span>
                ) : (
                  <>
                    {change.previous !== undefined && (
                      <>
                        {change.previous || <i>Empty</i>} {" → "}
                      </>
                    )}
                    {change.value || <i>Empty</i>}
                  </>
                )}
              </div>
              <div className="break-words">
                {[change.access, change.storage].filter(Boolean).join(" · ")}
              </div>
            </div>
          )}
        </li>
      ))}
    </ul>
  );
}

export function BulkConfigurationPanel({
  open,
  close,
  scope,
  kind,
  onKindChange,
  text,
  onTextChange,
  onImport,
  changes,
  reviewing,
  disabled,
  blocked,
  reviewDisabled,
  inputError,
  error,
  tools,
  options,
  details,
  onBack,
  onReview,
  onSave,
  saveLabel = "Save changes",
}: {
  open: boolean;
  close: () => void;
  scope: string;
  kind: BulkConfigurationKind;
  onKindChange?: (kind: BulkConfigurationKind) => void;
  text: string;
  onTextChange: (text: string) => void;
  onImport: (file: File) => void;
  changes: BulkConfigurationChange[];
  reviewing: boolean;
  disabled: boolean;
  blocked: boolean;
  reviewDisabled?: boolean;
  inputError?: string | null;
  error?: string | null;
  tools?: ReactNode;
  options?: ReactNode;
  details?: ReactNode;
  onBack?: () => void;
  onReview: () => void;
  onSave: () => void;
  saveLabel?: string;
}) {
  const fieldId = useId();
  const fileInput = useRef<HTMLInputElement>(null);
  const textarea = useRef<HTMLTextAreaElement>(null);
  const reviewHeading = useRef<HTMLSpanElement>(null);
  useEffect(() => {
    if (open && reviewing)
      reviewHeading.current?.focus({ preventScroll: true });
  }, [open, reviewing]);
  const changed = changes.filter((change) => change.action !== "Unchanged");

  return (
    <ResourceForm
      open={open}
      onOpenChange={(next) => {
        if (!next) close();
      }}
    >
      <ResourceFormHeader>
        <ResourceFormTitle>
          {reviewing ? (
            <span ref={reviewHeading} tabIndex={-1}>
              Review changes · {scope}
            </span>
          ) : (
            "Bulk edit · " + scope
          )}
        </ResourceFormTitle>
      </ResourceFormHeader>
      {reviewing ? (
        <ChangeList changes={changed} reviewing />
      ) : (
        <>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <SegmentedControl label="Configuration type">
              <Segment
                selected={kind === "variables"}
                disabled={blocked || !onKindChange}
                onClick={() => onKindChange?.("variables")}
              >
                Variables
              </Segment>
              <Segment
                selected={kind === "secrets"}
                disabled={blocked || !onKindChange}
                onClick={() => onKindChange?.("secrets")}
              >
                Secrets
              </Segment>
            </SegmentedControl>
            <div className="flex flex-wrap items-center gap-2">
              {tools}
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={disabled}
                onClick={() => fileInput.current?.click()}
              >
                <Upload aria-hidden /> Import .env
              </Button>
            </div>
          </div>
          <div className="grid min-w-0 gap-4 lg:grid-cols-[minmax(0,3fr)_minmax(0,2fr)]">
            <div className="min-w-0 space-y-2">
              <Label htmlFor={fieldId}>Paste KEY=value</Label>
              <Textarea
                id={fieldId}
                ref={textarea}
                value={text}
                onChange={(event) => onTextChange(event.target.value)}
                placeholder="KEY=value"
                rows={8}
                spellCheck={false}
                autoCapitalize="off"
                autoComplete="off"
                aria-describedby={fieldId + "-help"}
                aria-invalid={!!inputError}
                disabled={disabled}
                className="font-mono"
              />
              <input
                ref={fileInput}
                type="file"
                hidden
                accept=".env,text/plain"
                disabled={disabled}
                onChange={(event) => {
                  const file = event.currentTarget.files?.[0];
                  event.currentTarget.value = "";
                  if (file) onImport(file);
                }}
              />
              <p
                id={fieldId + "-help"}
                className="text-xs text-muted-foreground"
              >
                Omitted keys stay unchanged. Multiline values use quoted {"\\n"}{" "}
                escapes.
              </p>
            </div>
            <div className="min-w-0 space-y-2">
              <h4 className="text-sm font-medium">
                Preview · {changed.length}{" "}
                {changed.length === 1 ? "change" : "changes"}
              </h4>
              {changes.length ? (
                <ChangeList changes={changes} reviewing={false} />
              ) : (
                <p className="text-sm text-muted-foreground">
                  {kind === "secrets"
                    ? "Paste secrets to add or replace them. Existing values stay hidden until revealed."
                    : "Paste variables to see what will be added or updated."}
                </p>
              )}
            </div>
          </div>
          {options}
        </>
      )}
      {details}
      {(error || inputError) && (
        <p
          role="alert"
          className="whitespace-pre-wrap break-words text-sm text-destructive"
        >
          {error || inputError}
        </p>
      )}
      <FormActions
        pinned={false}
        dirty={!!changed.length || !!inputError || blocked}
        className="border-t border-border pt-3"
      >
        <Button
          type="button"
          variant="outline"
          disabled={blocked}
          onClick={close}
        >
          Cancel
        </Button>
        {reviewing && onBack && (
          <Button
            type="button"
            variant="outline"
            disabled={blocked}
            onClick={() => {
              onBack();
              requestAnimationFrame(() =>
                textarea.current?.focus({ preventScroll: true }),
              );
            }}
          >
            Back
          </Button>
        )}
        <Button
          type="button"
          disabled={
            disabled || reviewDisabled || !changed.length || !!inputError
          }
          onClick={reviewing ? onSave : onReview}
        >
          {reviewing ? (
            saveLabel
          ) : (
            <>
              Review {changed.length}{" "}
              {changed.length === 1 ? "change" : "changes"}{" "}
              <ArrowRight aria-hidden />
            </>
          )}
        </Button>
      </FormActions>
    </ResourceForm>
  );
}
