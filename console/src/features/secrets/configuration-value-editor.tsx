import { useConfigurationLock } from "@/components/common/configuration-actions";
import { useEffect, useId, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { CodeEditor } from "@/components/ui/code-editor";
import { ConfigurationEncryption } from "@/components/common/configuration-encryption";
import { FormActions } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormDescription,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { controllerRequest } from "@/lib/controller-json-request";
import { controllerUpdateRejected } from "@/lib/controller-request-errors";
import { useStore } from "@/lib/store";
import type { operations } from "@/lib/api.generated";
import type { ReusableSecret } from "@/lib/types";
import { ArrowRight, X } from "lucide-react";
import { ConfigurationReview } from "@/components/common/configuration-review";

type Metadata =
  operations["secret.show"]["responses"][200]["content"]["application/json"];
type Value =
  operations["secret.reveal"]["responses"][200]["content"]["application/json"];
type Edit =
  operations["secret.edit"]["requestBody"]["content"]["application/json"];
type Submission = { body: Edit; key: string };

export function ConfigurationValueEditor({
  secret,
  onClose,
  onLockChange,
  onSaved,
}: {
  secret: ReusableSecret;
  onClose: () => void;
  onLockChange: (locked: boolean) => void;
  onSaved: () => Promise<void>;
}) {
  const { requireRevealConfirm } = useStore();
  const id = useId();
  const [authorized, setAuthorized] = useState(
    !secret.sensitive || !requireRevealConfirm,
  );
  const [typed, setTyped] = useState("");
  const [draft, setDraft] = useState("");
  const [initial, setInitial] = useState("");
  const [encryption, setEncryption] = useState(secret.encryption);
  const [initialEncryption, setInitialEncryption] = useState(secret.encryption);
  const [revision, setRevision] = useState<number>();
  const [loading, setLoading] = useState(authorized);
  const [saving, setSaving] = useState(false);
  const [review, setReview] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reload, setReload] = useState(0);
  const pending = useRef<Submission | null>(null);
  const mounted = useRef(true);
  const path = `/secrets/${encodeURIComponent(secret.id)}`;
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      pending.current = null;
    };
  }, []);
  useEffect(() => {
    if (!authorized) return;
    const abort = new AbortController();
    setLoading(true);
    setError(null);
    setDraft("");
    setInitial("");
    setRevision(undefined);
    void (async () => {
      try {
        const before = await controllerRequest<Metadata>(path, 200, {
          signal: abort.signal,
        });
        const value = await controllerRequest<Value>(`${path}/value`, 200, {
          signal: abort.signal,
        });
        const after = await controllerRequest<Metadata>(path, 200, {
          signal: abort.signal,
        });
        if (
          before.id !== secret.id ||
          before.kind !== (secret.kind === "file" ? "file" : "env_var") ||
          before.revision !== after.revision
        )
          throw new Error(
            "This configuration value changed while loading. Reload its current contents.",
          );
        if (!abort.signal.aborted) {
          setDraft(value.value);
          setInitial(value.value);
          setRevision(after.revision);
          setEncryption(after.encryption);
          setInitialEncryption(after.encryption);
        }
      } catch (cause) {
        if (!abort.signal.aborted)
          setError(
            cause instanceof Error
              ? cause.message
              : "Unable to load the current value",
          );
      } finally {
        if (!abort.signal.aborted) setLoading(false);
      }
    })();
    return () => abort.abort();
  }, [authorized, path, reload, secret.id, secret.kind]);

  const oversized = new TextEncoder().encode(draft).length > 255 * 1024;
  const changed = draft !== initial || encryption !== initialEncryption;
  const canSubmit = !loading && !saving && !!revision && !oversized && changed;
  const locked = saving || pending.current !== null;
  useConfigurationLock(locked, onLockChange);
  const close = () => {
    if (!saving && !pending.current) onClose();
  };
  async function save() {
    if (!canSubmit || !revision) return;
    setSaving(true);
    setError(null);
    const submission = pending.current ?? {
      body: { revision, value: draft, encryption },
      key: crypto.randomUUID(),
    };
    pending.current = submission;
    try {
      await controllerRequest<Metadata>(path, 200, {
        method: "PATCH",
        body: submission.body,
        idempotencyKey: submission.key,
      });
    } catch (cause) {
      if (mounted.current) {
        const rejected = controllerUpdateRejected(cause);
        if (rejected) pending.current = null;
        const reason =
          cause instanceof Error ? cause.message : "Unable to save the value";
        setError(
          rejected
            ? reason
            : `${reason}. Save outcome is unknown; retry the same submission to resolve it.`,
        );
        setSaving(false);
      }
      return;
    }
    pending.current = null;
    void onSaved().catch(() => undefined);
    if (mounted.current) onClose();
  }
  return (
    <ResourceForm
      open
      onOpenChange={(open) => {
        if (!open) close();
      }}
      className="p-0"
    >
      <form
        className="min-w-0 space-y-4"
        onSubmit={(event) => {
          event.preventDefault();
          if (!authorized) {
            if (typed === "reveal") setAuthorized(true);
          } else if (canSubmit) {
            if (review) void save();
            else {
              setError(null);
              setReview(true);
            }
          }
        }}
      >
        <ResourceFormHeader className="flex items-start justify-between gap-2 space-y-0 pb-2">
          <div className="min-w-0 space-y-1">
            <ResourceFormTitle className="[overflow-wrap:anywhere]">
              {review ? "Review changes" : `Edit ${secret.key}`}
            </ResourceFormTitle>
            {!review && (
              <ResourceFormDescription>
                {secret.kind === "file"
                  ? secret.ref
                  : secret.sensitive
                    ? "Secret"
                    : "Variable"}
              </ResourceFormDescription>
            )}
          </div>
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label="Close configuration editor"
            disabled={locked}
            onClick={close}
          >
            <X className="size-4" />
          </Button>
        </ResourceFormHeader>
        {review ? (
          <ConfigurationReview
            name={secret.key}
            file={secret.kind === "file"}
            path={secret.kind === "file" ? secret.ref : undefined}
            sensitive={secret.sensitive}
            encryption={encryption}
            value={draft}
          />
        ) : !authorized ? (
          <div className="space-y-2">
            <Label htmlFor={`${id}-confirm`}>
              Type reveal to load the current value
            </Label>
            <Input
              id={`${id}-confirm`}
              value={typed}
              onChange={(event) => setTyped(event.target.value)}
              autoFocus
              autoComplete="off"
            />
          </div>
        ) : loading ? (
          <p role="status" className="text-sm text-muted-foreground">
            Loading current value…
          </p>
        ) : revision ? (
          <CodeEditor
            id={id}
            label={secret.key}
            value={draft}
            onValueChange={setDraft}
            className="[&_.cm-content]:min-h-28!"
            disabled={locked}
          />
        ) : null}
        {!review && authorized && revision && (
          <ConfigurationEncryption
            value={encryption}
            sensitive={secret.sensitive}
            disabled={loading || locked}
            onChange={setEncryption}
          />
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
        <FormActions
          pinned={false}
          dirty={locked || changed}
          className="border-t border-border pt-3"
        >
          <Button
            type="button"
            variant="outline"
            disabled={locked}
            onClick={review ? () => setReview(false) : close}
          >
            {review ? "Back" : "Cancel"}
          </Button>
          {authorized && !review && (
            <Button
              type="button"
              variant="ghost"
              className="order-first mr-auto"
              disabled={loading || locked}
              onClick={() => setReload((value) => value + 1)}
            >
              Reload
            </Button>
          )}
          {!authorized ? (
            <Button type="submit" disabled={typed !== "reveal"}>
              Load contents
            </Button>
          ) : (
            <Button type="submit" disabled={!canSubmit}>
              {saving
                ? "Saving…"
                : pending.current
                  ? "Retry save"
                  : review
                    ? "Save changes"
                    : "Review"}
              {!review && <ArrowRight className="size-4" />}
            </Button>
          )}
        </FormActions>
      </form>
    </ResourceForm>
  );
}
