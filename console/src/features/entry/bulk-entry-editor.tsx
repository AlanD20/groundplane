import { useEffect, useMemo, useState } from "react";
import {
  BulkConfigurationPanel,
  type BulkConfigurationChange,
} from "@/components/common/bulk-configuration-panel";
import {
  useConfigurationLock,
  type BulkConfigurationKind,
} from "@/components/common/configuration-actions";
import { BulkRevealConfirmation } from "@/components/common/bulk-reveal-confirmation";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { useStore } from "@/lib/store";
import type { Environment } from "@/lib/types";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import {
  formatBulkEnvironmentEntries,
  parseBulkEnvironmentEntries,
} from "./bulk-entry-input";
import {
  loadBulkEntryValues,
  planBulkEntryChanges,
  type BulkEntryBaseline,
  type BulkEntryBatch,
} from "./bulk-entry-draft";
import { listAllEntries } from "./api";
import { EntryExposure, entryExposureLabel } from "./entry-exposure";

type Props = {
  onLockChange: (locked: boolean) => void;
  env: Environment;
  bulkOpen: boolean;
  serviceName?: string;
  kind: BulkConfigurationKind;
  onKindChange?: (kind: BulkConfigurationKind) => void;
  setBulkOpen: (open: boolean) => void;
};

export function BulkEntryEditor({ bulkOpen, ...props }: Props) {
  if (!bulkOpen) return null;
  const scopeKey = props.env.id + "/" + (props.serviceName ?? "");
  return (
    <>
      <BulkEntryMode
        {...props}
        key={scopeKey + "/variables"}
        kind="variables"
        visible={props.kind === "variables"}
      />
      <BulkEntryMode
        {...props}
        key={scopeKey + "/secrets"}
        kind="secrets"
        visible={props.kind === "secrets"}
      />
    </>
  );
}

function BulkEntryMode({
  env,
  serviceName,
  kind,
  onKindChange,
  setBulkOpen,
  visible,
  onLockChange,
}: Omit<Props, "bulkOpen"> & { visible: boolean }) {
  const store = useStore();
  const secretMode = kind === "secrets";
  const scope = serviceName ?? env.name;
  const [text, setText] = useState("");
  const [baseline, setBaseline] = useState<BulkEntryBaseline[]>([]);
  const [protectedKeys, setProtectedKeys] = useState<string[]>([]);
  const [outsideKeys, setOutsideKeys] = useState<string[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [loadError, setLoadError] = useState(false);
  const [loadAttempt, setLoadAttempt] = useState(0);
  const [confirmReveal, setConfirmReveal] = useState(false);
  const [busy, setBusy] = useState(false);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [exposure, setExposure] = useState<string[]>([serviceName ?? "all"]);
  const [encryption, setEncryption] = useState<"age" | "none">("age");
  const [after, setAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);
  const [review, setReview] = useState<{
    batches: BulkEntryBatch[];
    changes: BulkConfigurationChange[];
    replacedReferences: string[];
    after: string[];
  } | null>(null);
  const [acceptedCount, setAcceptedCount] = useState(0);

  useEffect(() => {
    if (!visible || loaded) return;
    const request = new AbortController();
    setLoadError(false);
    setError(null);
    void listAllEntries(env.id, request.signal)
      .then((entries) => {
        if (request.signal.aborted) return;
        const variables = entries.filter((entry) => entry.type === "env");
        const editable = variables.filter(
          (entry) =>
            entry.secret === secretMode &&
            entry.source.kind !== "entry_ref" &&
            (!serviceName ||
              (entry.exposure.length === 1 &&
                entry.exposure[0] === serviceName)),
        );
        const items = editable.map((entry) => ({
          entry,
          key: entry.key!,
          value:
            !entry.secret &&
            entry.encryption !== "age" &&
            entry.source.kind === "literal"
              ? (entry.source.literal ?? "")
              : undefined,
        }));
        setBaseline(items);
        setProtectedKeys(
          variables
            .filter((entry) => entry.source.kind === "entry_ref")
            .map((entry) => entry.key!),
        );
        setOutsideKeys(
          variables
            .filter((entry) => !editable.includes(entry))
            .map((entry) => entry.key!),
        );
        setText(
          formatBulkEnvironmentEntries(
            items.flatMap(({ key, value }) =>
              value === undefined ? [] : [{ key, value }],
            ),
          ),
        );
        setLoaded(true);
      })
      .catch(() => {
        if (request.signal.aborted) return;
        setLoadError(true);
        setError("Could not load configuration. Retry to edit safely.");
      });
    return () => request.abort();
  }, [visible, loaded, env.id, serviceName, secretMode, loadAttempt]);

  const preview = useMemo(() => {
    if (!loaded || !text.trim())
      return { batches: [], changes: [], replacedReferences: [], error: null };
    try {
      const values = parseBulkEnvironmentEntries(text);
      for (const { key } of values) {
        if (protectedKeys.includes(key))
          throw new Error(
            key + " is an alias. Edit it or its source individually.",
          );
      }
      const { batches, replacedReferences } = planBulkEntryChanges(
        values,
        baseline,
        {
          secret: secretMode,
          exposure,
          ...(secretMode ? { encryption } : {}),
        },
        outsideKeys,
      );
      const changedKeys = new Set(
        batches.flatMap((batch) => batch.entries.map(({ key }) => key)),
      );
      const priorByKey = new Map(baseline.map((item) => [item.key, item]));
      const changes: BulkConfigurationChange[] = values.map(
        ({ key, value }) => {
          const prior = priorByKey.get(key);
          const age = secretMode
            ? encryption === "age"
            : prior?.entry.encryption === "age";
          const hidden = secretMode || age;
          return {
            key,
            action: prior
              ? changedKeys.has(key)
                ? "Update"
                : "Unchanged"
              : "Add",
            access: entryExposureLabel(prior?.entry.exposure ?? exposure),
            storage: age ? "Encrypted" : "Unencrypted",
            hidden,
            ...(hidden
              ? {}
              : {
                  value,
                  previous:
                    prior?.entry.source.kind === "literal"
                      ? prior.value
                      : undefined,
                }),
          };
        },
      );
      return { batches, changes, replacedReferences, error: null };
    } catch (cause) {
      return {
        batches: [],
        changes: [],
        replacedReferences: [],
        error: cause instanceof Error ? cause.message : "Invalid input.",
      };
    }
  }, [
    loaded,
    text,
    baseline,
    exposure,
    secretMode,
    encryption,
    outsideKeys,
    protectedKeys,
  ]);

  async function loadValues() {
    setBusy(true);
    setError(null);
    try {
      const values = await loadBulkEntryValues(
        baseline.map(({ entry }) => entry),
        store.revealEntry,
      );
      setBaseline(values);
      setText(formatBulkEnvironmentEntries(values));
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Could not load existing values.",
      );
    } finally {
      setBusy(false);
    }
  }

  async function importFile(file: File) {
    if (file.size > 1024 * 1024) {
      setError("Import at most 1 MiB per file.");
      return;
    }
    setBusy(true);
    setError(null);
    try {
      setText(await file.text());
    } catch {
      setError("Unable to read selected file.");
    } finally {
      setBusy(false);
    }
  }

  async function save() {
    if (saving || !review) return;
    setSaving(true);
    setError(null);
    try {
      for (const batch of review.batches.slice(acceptedCount)) {
        await store.bulkUpsertEntries(env.id, {
          ...batch,
          after: review.after,
        });
        setAcceptedCount((count) => count + 1);
      }
      setBulkOpen(false);
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Unable to bulk edit configuration.",
      );
    } finally {
      setSaving(false);
    }
  }

  const hasAdditions = preview.changes.some(
    (change) => change.action === "Add",
  );
  useConfigurationLock(
    visible && (busy || saving || confirmReveal),
    onLockChange,
  );
  const disabled = !loaded || busy || saving || confirmReveal;
  return (
    <BulkConfigurationPanel
      open={visible}
      close={() => {
        if (!saving && !busy) setBulkOpen(false);
      }}
      scope={scope}
      kind={kind}
      onKindChange={onKindChange}
      text={text}
      onTextChange={(next) => {
        setText(next);
        setError(null);
      }}
      onImport={(file) => void importFile(file)}
      changes={review?.changes ?? preview.changes}
      reviewing={!!review}
      disabled={disabled}
      blocked={busy || saving || confirmReveal}
      reviewDisabled={afterLoading || (hasAdditions && exposure.length === 0)}
      inputError={preview.error}
      error={error}
      tools={
        baseline.some((item) => item.value === undefined) && (
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={disabled}
            onClick={() => {
              if (store.requireRevealConfirm) setConfirmReveal(true);
              else void loadValues();
            }}
          >
            {secretMode ? "Reveal existing secrets" : "Load existing values"}
          </Button>
        )
      }
      options={
        <div className="space-y-4">
          {!loaded && !loadError && (
            <p role="status" className="text-sm text-muted-foreground">
              Loading configuration…
            </p>
          )}
          {loadError && (
            <Button
              type="button"
              variant="outline"
              onClick={() => setLoadAttempt((attempt) => attempt + 1)}
            >
              Retry loading
            </Button>
          )}
          {loaded && (
            <>
              <p className="text-xs text-muted-foreground">
                {serviceName
                  ? "Edit keys exposed exclusively to " +
                    serviceName +
                    ". Shared values, files and aliases are protected."
                  : "Files and aliases are protected. Existing keys keep their exposure."}
                {!secretMode &&
                  " New variables are unencrypted. Existing variables keep their storage settings."}
              </p>
              {secretMode && (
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
              {secretMode && encryption === "none" && (
                <p className="text-sm text-muted-foreground">
                  Secrets stay hidden in the Console and are stored unencrypted.
                </p>
              )}
              {!serviceName && hasAdditions && (
                <fieldset
                  disabled={disabled}
                  className="space-y-2 rounded-lg border border-border p-3"
                >
                  <EntryExposure
                    label="Exposure for new keys"
                    services={env.services}
                    value={exposure}
                    allowReferences
                    allowTunnel={false}
                    allowBackup={secretMode}
                    onChange={setExposure}
                  />
                </fieldset>
              )}
              <TaskRunAfterSelector
                value={after}
                onChange={setAfter}
                onBusyChange={setAfterLoading}
              />
              <BulkRevealConfirmation
                open={confirmReveal}
                onOpenChange={setConfirmReveal}
                subject={scope + " " + kind}
                onConfirm={() => void loadValues()}
              />
            </>
          )}
        </div>
      }
      details={
        review && (
          <div className="space-y-1 text-sm text-muted-foreground">
            {review.replacedReferences.length > 0 && (
              <p role="status" className="break-words text-warning">
                Saving replaces linked values with literals.{" "}
                {review.replacedReferences.join(", ")}.
              </p>
            )}
            <p>
              Saving queues {review.batches.length}{" "}
              {review.batches.length === 1
                ? "configuration task"
                : "configuration tasks"}
              . Deploy to apply the saved configuration.
            </p>
            {review.after.length > 0 && (
              <p>Runs after {review.after.join(", ")}.</p>
            )}
            {acceptedCount > 0 && (
              <p role="status">
                Submitted {acceptedCount} of {review.batches.length} tasks.
              </p>
            )}
          </div>
        )
      }
      onReview={() => {
        setError(null);
        setReview({
          batches: preview.batches,
          changes: preview.changes,
          replacedReferences: preview.replacedReferences,
          after,
        });
      }}
      onBack={
        acceptedCount === 0
          ? () => {
              setReview(null);
              setError(null);
            }
          : undefined
      }
      onSave={() => void save()}
      saveLabel={
        saving
          ? "Saving…"
          : acceptedCount > 0
            ? "Save remaining changes"
            : "Save changes"
      }
    />
  );
}
