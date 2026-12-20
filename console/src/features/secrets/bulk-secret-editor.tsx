import { useMemo, useState } from "react";
import {
  BulkConfigurationPanel,
  type BulkConfigurationChange,
} from "@/components/common/bulk-configuration-panel";
import { BulkRevealConfirmation } from "@/components/common/bulk-reveal-confirmation";
import {
  useConfigurationLock,
  type BulkConfigurationKind,
} from "@/components/common/configuration-actions";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { useStore } from "@/lib/store";
import { controllerRequest } from "@/lib/controller-json-request";
import { controllerUpdateRejected } from "@/lib/controller-request-errors";
import type { operations } from "@/lib/api.generated";
import type { ReusableSecret } from "@/lib/types";
import {
  parseBulkEnvironmentEntries,
  formatBulkEnvironmentEntries,
} from "@/features/entry/bulk-entry-input";

type SecretResponse =
  operations["secret.show"]["responses"][200]["content"]["application/json"];
type CreateRequest =
  operations["secret.create"]["requestBody"]["content"]["application/json"];
type EditRequest =
  operations["secret.edit"]["requestBody"]["content"]["application/json"];
type Write = {
  key: string;
  value: string;
  existing?: ReusableSecret;
  idempotencyKey: string;
  done: boolean;
  encryption: "age" | "none";
};
const maximumBytes = 1024 * 1024;
const encoder = new TextEncoder();

type Props = {
  onLockChange: (locked: boolean) => void;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  secrets: ReusableSecret[];
  projectId?: string;
  ownerName?: string;
  kind: BulkConfigurationKind;
  onKindChange?: (kind: BulkConfigurationKind) => void;
};

export function BulkSecretEditor({ open, ...props }: Props) {
  if (!open) return null;
  const scopeKey = props.projectId ?? "platform";
  return (
    <>
      <BulkSecretMode
        {...props}
        key={scopeKey + "/variables"}
        kind="variables"
        visible={props.kind === "variables"}
      />
      <BulkSecretMode
        {...props}
        key={scopeKey + "/secrets"}
        kind="secrets"
        visible={props.kind === "secrets"}
      />
    </>
  );
}

// Each accepted write is retained if a later one fails; uncertain retries keep exact inputs.
function BulkSecretMode({
  visible,
  onLockChange,
  onOpenChange,
  secrets,
  projectId,
  ownerName,
  kind,
  onKindChange,
}: Omit<Props, "open"> & { visible: boolean }) {
  const store = useStore();
  const sensitive = kind === "secrets";
  const scope = ownerName ?? (projectId ? "Project" : "Platform");
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [completed, setCompleted] = useState<string[]>([]);
  const [uncertain, setUncertain] = useState(false);
  const [encryption, setEncryption] = useState<"age" | "none">("age");
  const [confirmReveal, setConfirmReveal] = useState(false);
  const [revealed, setRevealed] = useState<
    Map<string, { revision: number; value: string }>
  >(new Map());
  const [review, setReview] = useState<{
    writes: Write[];
    changes: BulkConfigurationChange[];
  } | null>(null);
  const scoped = useMemo(
    () =>
      new Map(
        secrets
          .filter((secret) =>
            projectId
              ? secret.scope === "project" && secret.projectId === projectId
              : secret.scope === "platform",
          )
          .map((secret) => [secret.key, secret]),
      ),
    [secrets, projectId],
  );
  const owned = useMemo(
    () =>
      [...scoped.values()].filter(
        (secret) => secret.kind === "env" && secret.sensitive === sensitive,
      ),
    [scoped, sensitive],
  );
  const preview = useMemo(() => {
    if (!text.trim()) return { changes: [], writes: [], error: null };
    try {
      if (encoder.encode(text).length > maximumBytes)
        throw new Error("Enter at most 1 MiB per batch.");
      const entries = parseBulkEnvironmentEntries(text);
      if (entries.length > 256)
        throw new Error("Enter at most 256 keys per batch.");
      const changes: BulkConfigurationChange[] = [];
      const writes: Omit<Write, "idempotencyKey" | "done">[] = [];
      for (const { key, value } of entries) {
        if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key))
          throw new Error(key + " must be an environment-variable key.");
        if (encoder.encode(value).length > 255 * 1024)
          throw new Error(key + " exceeds the 255 KiB value limit.");
        const existing = scoped.get(key);
        if (existing?.kind === "file")
          throw new Error(key + " is a file. Edit it individually.");
        if (existing && existing.sensitive !== sensitive)
          throw new Error(
            key +
              " belongs to " +
              (existing.sensitive ? "Secrets." : "Variables."),
          );
        const storage = sensitive
          ? encryption
          : (existing?.encryption ?? "none");
        const prior = existing ? revealed.get(existing.id) : undefined;
        const previous =
          prior && prior.revision === existing?.revision
            ? prior.value
            : undefined;
        const unchanged =
          previous === value && storage === existing?.encryption;
        const hidden = sensitive || storage === "age";
        changes.push({
          key,
          action: existing ? (unchanged ? "Unchanged" : "Update") : "Add",
          hidden,
          storage: storage === "age" ? "Encrypted" : "Unencrypted",
          ...(hidden ? {} : { value, previous }),
        });
        if (!unchanged) {
          if (existing && !existing.revision)
            throw new Error(
              "Refresh configuration before replacing " +
                key +
                ". Its revision is unavailable.",
            );
          writes.push({ key, value, existing, encryption: storage });
        }
      }
      return { changes, writes, error: null };
    } catch (cause) {
      return {
        changes: [],
        writes: [],
        error:
          cause instanceof Error ? cause.message : "Unable to parse input.",
      };
    }
  }, [text, scoped, sensitive, revealed, encryption]);

  function changeText(next: string) {
    setText(next);
    setError(null);
    setCompleted([]);
  }

  async function importFile(file: File) {
    if (file.size > maximumBytes) {
      setError("Import at most 1 MiB per file.");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      changeText(await file.text());
    } catch {
      setError("Unable to read selected file.");
    } finally {
      setBusy(false);
    }
  }

  async function loadValues() {
    setBusy(true);
    setError(null);
    try {
      if (owned.length > 256)
        throw new Error(
          "There are more than 256 keys. Paste a smaller batch instead.",
        );
      const snapshot = new Map<string, { revision: number; value: string }>();
      const lines: string[] = [];
      let bytes = 0;
      for (const secret of owned) {
        const value = await store.revealReusableSecret(secret.id);
        const line = formatBulkEnvironmentEntries([{ key: secret.key, value }]);
        bytes += encoder.encode(line).length + (lines.length ? 1 : 0);
        if (bytes > maximumBytes)
          throw new Error(
            "Existing values exceed the 1 MiB editor limit. Paste a smaller batch instead.",
          );
        lines.push(line);
        snapshot.set(secret.id, { revision: secret.revision, value });
      }
      setRevealed(snapshot);
      changeText(lines.join("\n"));
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to load existing values.",
      );
    } finally {
      setBusy(false);
    }
  }

  async function save() {
    if (saving || !review) return;
    setSaving(true);
    setError(null);
    setUncertain(false);
    try {
      for (const write of review.writes) {
        if (write.done) continue;
        try {
          if (write.existing) {
            const body: EditRequest = {
              revision: write.existing.revision,
              value: write.value,
              ...(sensitive ? { encryption: write.encryption } : {}),
            };
            await controllerRequest<SecretResponse>(
              "/secrets/" + encodeURIComponent(write.existing.id),
              200,
              {
                method: "PATCH",
                body,
                idempotencyKey: write.idempotencyKey,
              },
            );
          } else {
            const body: CreateRequest = {
              key: write.key,
              kind: "env_var",
              value: write.value,
              sensitive,
              encryption: write.encryption,
              ...(projectId ? { project_id: projectId } : { platform: true }),
            };
            await controllerRequest<SecretResponse>("/secrets", 201, {
              method: "POST",
              body,
              idempotencyKey: write.idempotencyKey,
            });
          }
          write.done = true;
          write.value = "";
          setCompleted((keys) => [...keys, write.key]);
        } catch (cause) {
          const known = controllerUpdateRejected(cause);
          setUncertain(!known);
          const reason =
            cause instanceof Error ? cause.message : "Write failed";
          setError(
            write.key +
              ": " +
              reason +
              ". Earlier successful keys remain saved." +
              (known
                ? " Go back to refresh and review the remaining keys."
                : " Retry to resolve this exact submission."),
          );
          return;
        }
      }
      setReview(null);
      setText("");
      setRevealed(new Map());
      await store.refreshReusableSecrets();
      onOpenChange(false);
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to refresh configuration.",
      );
    } finally {
      setSaving(false);
    }
  }

  async function back() {
    if (!review || uncertain) return;
    if (error || completed.length) {
      setBusy(true);
      try {
        await store.refreshReusableSecrets();
        const remaining = review.writes.filter((write) => !write.done);
        setText(formatBulkEnvironmentEntries(remaining));
      } catch (cause) {
        setError(
          cause instanceof Error
            ? cause.message
            : "Unable to refresh configuration.",
        );
        return;
      } finally {
        setBusy(false);
      }
    }
    setReview(null);
    setError(null);
  }

  useConfigurationLock(
    visible && (busy || saving || confirmReveal || uncertain),
    onLockChange,
  );
  const disabled = busy || saving || confirmReveal;
  return (
    <BulkConfigurationPanel
      open={visible}
      close={() => {
        if (busy || saving || uncertain) return;
        if (completed.length) void store.refreshReusableSecrets();
        onOpenChange(false);
      }}
      scope={scope}
      kind={kind}
      onKindChange={onKindChange}
      text={text}
      onTextChange={changeText}
      onImport={(file) => void importFile(file)}
      changes={review?.changes ?? preview.changes}
      reviewing={!!review}
      disabled={disabled}
      blocked={disabled || uncertain}
      inputError={review ? undefined : preview.error}
      error={error}
      tools={
        owned.length > 0 && (
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={disabled}
            onClick={() => {
              if (
                store.requireRevealConfirm &&
                (sensitive ||
                  owned.some((secret) => secret.encryption === "age"))
              )
                setConfirmReveal(true);
              else void loadValues();
            }}
          >
            {sensitive ? "Reveal existing secrets" : "Load existing values"}
          </Button>
        )
      }
      options={
        <div className="space-y-2">
          <p className="text-xs text-muted-foreground">
            {sensitive
              ? "Files and variables stay unchanged."
              : "Files and secrets stay unchanged. New variables are unencrypted. Existing variables keep their storage settings."}
          </p>
          {sensitive && (
            <label className="flex items-center gap-2 text-sm">
              <Checkbox
                checked={encryption === "age"}
                disabled={disabled}
                onChange={(event) =>
                  setEncryption(event.target.checked ? "age" : "none")
                }
              />
              Encrypt every secret in this batch
            </label>
          )}
          {sensitive && encryption === "none" && (
            <p className="text-sm text-muted-foreground">
              Secrets stay hidden in the Console and are stored unencrypted.
            </p>
          )}
          <BulkRevealConfirmation
            open={confirmReveal}
            onOpenChange={setConfirmReveal}
            subject={scope + " " + kind}
            onConfirm={() => void loadValues()}
          />
        </div>
      }
      details={
        completed.length > 0 && (
          <p role="status" className="break-words text-sm">
            Saved {completed.length} {completed.length === 1 ? "key" : "keys"}.{" "}
            {completed.join(", ")}
          </p>
        )
      }
      onReview={() => {
        setError(null);
        setCompleted([]);
        setReview({
          changes: preview.changes,
          writes: preview.writes.map((write) => ({
            ...write,
            idempotencyKey: crypto.randomUUID(),
            done: false,
          })),
        });
      }}
      onBack={uncertain ? undefined : () => void back()}
      onSave={() => void save()}
      saveLabel={
        saving ? "Saving…" : uncertain ? "Resolve submission" : "Save changes"
      }
    />
  );
}
