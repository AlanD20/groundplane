import { ConfigurationReview } from "@/components/common/configuration-review";
import { ConfigurationEncryption } from "@/components/common/configuration-encryption";
import { ConfigurationTypeOptions } from "@/components/common/configuration-type-options";
import { FormActions } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import {
  backupConnectorEntryGrant,
  referencesEntryGrant,
  tunnelEntryGrant,
} from "@/lib/entry-types";
import { useStore } from "@/lib/store";
import type { Environment, EnvironmentEntry, Service } from "@/lib/types";
import { ArrowRight, Trash2 } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import {
  aliasDependents,
  coversAliasExposure,
  isAliasSource,
} from "./entry-alias";
import type { EntryCreateRequest } from "./api";
import { EntryExposure, entryExposureLabel } from "./entry-exposure";
import { EntryLiteralValue } from "./entry-literal-value";
import { EntryProtection } from "./entry-protection";
import { EntryReferenceFields } from "./entry-reference-fields";
import { entrySourceLabel } from "./entry-source-label";

export type EntryEditorSeed = {
  entry?: EnvironmentEntry;
  aliasSource?: EnvironmentEntry;
  connection?: {
    attachId: string;
    grantAttachId: string;
    key: string;
    secret: boolean;
  };
};

const sourceLabels = {
  literal: "Enter value",
  entry_ref: "Alias of an Environment variable",
  secret_ref: "Project / Platform configuration",
  fact: "Connection value",
} satisfies Record<EnvironmentEntry["source"]["kind"], string>;

export function EntryEditor({
  env,
  service,
  seed,
  projectId,
  onClose,
  onRemove,
  onSavingChange,
}: {
  env: Environment;
  service?: Service;
  seed: EntryEditorSeed;
  projectId?: string;
  onClose: () => void;
  onRemove: (entry: EnvironmentEntry) => void;
  onSavingChange: (saving: boolean) => void;
}) {
  const store = useStore();
  const { entry, aliasSource, connection } = seed;
  const original = entry?.source;
  const [kind, setKind] = useState(entry?.type ?? "env");
  const [key, setKey] = useState(() => {
    if (entry || connection) return entry?.key ?? connection?.key ?? "";
    const suggested = aliasSource?.key?.match(/^APP_([A-Za-z_]\w*)$/)?.[1];
    return suggested && !env.entries.some((item) => item.key === suggested)
      ? suggested
      : "";
  });
  const [path, setPath] = useState(entry?.path ?? "");
  const [uid, setUID] = useState(String(entry?.uid ?? 0));
  const [gid, setGID] = useState(String(entry?.gid ?? 0));
  const [sourceKind, setSourceKind] = useState<
    EnvironmentEntry["source"]["kind"]
  >(
    original?.kind ??
      (aliasSource ? "entry_ref" : connection ? "fact" : "literal"),
  );
  const [secretRef, setSecretRef] = useState(
    original?.kind === "secret_ref" ? original.secretRef : "",
  );
  const [entryRef, setEntryRef] = useState(
    original?.kind === "entry_ref"
      ? original.entryRef
      : (aliasSource?.key ?? ""),
  );
  const [fact, setFact] = useState({
    attachId:
      original?.kind === "fact"
        ? original.attachId
        : (connection?.attachId ?? ""),
    grantAttachId:
      original?.kind === "fact"
        ? (original.grantAttachId ?? "")
        : (connection?.grantAttachId ?? ""),
    key: original?.kind === "fact" ? original.fact : (connection?.key ?? ""),
  });
  const [exposure, setExposure] = useState<string[]>(
    entry?.exposure ??
      (aliasSource && !aliasSource.exposure.includes(referencesEntryGrant)
        ? aliasSource.exposure
        : [service?.name ?? "all"]),
  );
  const [classification, setClassification] = useState(
    entry?.secret ?? connection?.secret ?? aliasSource?.secret ?? false,
  );
  const [storageMode, setStorageMode] = useState(
    entry?.encryption ?? (classification ? "age" : "none"),
  );
  const [valueReady, setValueReady] = useState(
    !entry?.secret && entry?.encryption !== "age",
  );
  const [value, setValue] = useState(
    original?.kind === "literal" && valueReady ? (original.literal ?? "") : "",
  );
  const [review, setReview] = useState(false);
  const [after, setAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string>();
  const reviewRegion = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (review) reviewRegion.current?.focus();
  }, [review]);

  const dependents = entry ? aliasDependents(env.entries, entry) : [];
  const dependentNames = dependents.map((item) => item.key).join(", ");
  const alias = sourceKind === "entry_ref";
  const aliasesAllowed =
    kind === "env" && (!service || original?.kind === "entry_ref");
  const candidates = env.entries.filter(
    (candidate) =>
      isAliasSource(candidate) &&
      candidate.id !== entry?.id &&
      (!entry || candidate.secret === entry.secret) &&
      (entry?.encryption !== "age" ||
        (candidate.encryption ?? (candidate.secret ? "age" : "none")) ===
          "age") &&
      coversAliasExposure(candidate.exposure, exposure),
  );
  const selectedSource = candidates.find(
    (candidate) => candidate.key === entryRef,
  );
  const secret = alias
    ? (selectedSource?.secret ?? classification)
    : classification;
  const encryption = alias
    ? (selectedSource?.encryption ?? (secret ? "age" : "none"))
    : storageMode;
  const backupOnly = exposure.includes(backupConnectorEntryGrant);
  const literalOnly =
    backupOnly ||
    exposure.includes(tunnelEntryGrant) ||
    exposure.includes(referencesEntryGrant);
  function payload(): EntryCreateRequest["source"] | string {
    const destination = kind === "env" ? key.trim() : path.trim();
    if (!destination)
      return kind === "env" ? "Enter a key." : "Enter a destination path.";
    if (
      kind === "file" &&
      [uid, gid].some((id) => !/^\d+$/.test(id) || Number(id) > 4294967294)
    ) {
      return "Enter a UID and GID from 0 to 4294967294.";
    }
    if (
      !entry &&
      env.entries.some(
        (item) => item.type === kind && (item.key ?? item.path) === destination,
      )
    ) {
      return "This configuration key or path already exists.";
    }
    if (!exposure.length) return "Choose who can use this configuration.";
    if (
      dependents.length &&
      (sourceKind !== "literal" ||
        backupOnly ||
        exposure.includes(tunnelEntryGrant) ||
        dependents.some(
          (item) => !coversAliasExposure(exposure, item.exposure),
        ))
    ) {
      return `Keep a literal source available to its aliases: ${dependentNames}.`;
    }
    if (
      entry &&
      dependents.length &&
      encryption !== (entry.encryption ?? (entry.secret ? "age" : "none"))
    ) {
      return "Repoint or remove the aliases before changing source encryption.";
    }
    switch (sourceKind) {
      case "entry_ref":
        return selectedSource && aliasesAllowed
          ? { kind: "entry_ref", entry_ref: entryRef }
          : "Choose a source variable available to these Services.";
      case "literal":
        return valueReady
          ? { kind: "literal", literal: value }
          : "Load the current value, enter a replacement, or choose Use empty value.";
      case "secret_ref":
        return secretRef.trim()
          ? { kind: "secret_ref", secret_ref: secretRef.trim() }
          : "Choose or enter a configuration reference.";
      case "fact":
        return fact.attachId && fact.key
          ? {
              kind: "fact",
              attach_id: fact.attachId,
              grant_attach_id: fact.grantAttachId || undefined,
              fact: fact.key,
            }
          : "Select a backing connection and connection value.";
    }
  }

  async function submit() {
    const source = payload();
    if (typeof source === "string") {
      setSaveError(source);
      return;
    }
    setSaveError(undefined);
    if (!review) {
      setReview(true);
      return;
    }
    setSaving(true);
    onSavingChange(true);
    try {
      const settings = {
        source,
        encryption: alias ? undefined : encryption,
        exposure,
        after,
      };
      if (entry) {
        await store.updateEntry(env.id, entry.id, settings);
      } else {
        await store.addEntry(env.id, {
          ...settings,
          type: kind,
          key: kind === "env" ? key.trim() : undefined,
          path: kind === "file" ? path.trim() : undefined,
          uid: kind === "file" ? Number(uid) : undefined,
          gid: kind === "file" ? Number(gid) : undefined,
          expected_exposure_service_id: service?.id,
          secret,
        });
      }
      onClose();
    } catch (error) {
      setSaveError(
        error instanceof Error
          ? error.message
          : "Unable to save configuration.",
      );
    } finally {
      setSaving(false);
      onSavingChange(false);
    }
  }

  const reviewSource: EnvironmentEntry["source"] =
    sourceKind === "entry_ref"
      ? { kind: "entry_ref", entryRef }
      : sourceKind === "secret_ref"
        ? { kind: "secret_ref", secretRef: secretRef.trim() }
        : sourceKind === "fact"
          ? { kind: "fact", attachId: fact.attachId, fact: fact.key }
          : { kind: "literal" };

  return (
    <ResourceForm open onOpenChange={(open) => !open && !saving && onClose()}>
      <ResourceFormHeader>
        <ResourceFormTitle>
          {review
            ? "Review changes"
            : entry
              ? "Edit configuration"
              : aliasSource
                ? "Create alias"
                : "Add configuration"}
        </ResourceFormTitle>
      </ResourceFormHeader>
      {review ? (
        <div
          className="space-y-3"
          aria-label="Configuration review"
          tabIndex={-1}
          ref={reviewRegion}
        >
          <ConfigurationReview
            name={kind === "file" ? path.trim() : key.trim()}
            file={kind === "file"}
            sensitive={secret}
            encryption={encryption}
            alias={alias}
            source={
              reviewSource.kind === "literal"
                ? undefined
                : entrySourceLabel(
                    { source: reviewSource },
                    env,
                    store.reusableSecrets,
                    projectId,
                  )
            }
            value={value}
            availableTo={entryExposureLabel(exposure)}
            ownership={kind === "file" ? uid + " / " + gid : undefined}
          />
          {dependents.length > 0 && (
            <p className="text-sm text-muted-foreground">
              Aliases use this value on deploy: {dependentNames}.
            </p>
          )}
          <p className="text-sm text-muted-foreground">
            Deploy or apply the Blueprint to activate saved changes.
          </p>
        </div>
      ) : (
        <div className="grid min-w-0 gap-4 md:grid-cols-2">
          {(!alias || entry) && (
            <div className="md:col-span-2">
              <ConfigurationTypeOptions
                value={
                  kind === "file" ? "file" : secret ? "secret" : "variable"
                }
                disabled={!!entry}
                onChange={(type) => {
                  setKind(type === "file" ? "file" : "env");
                  setClassification(type === "secret");
                  setStorageMode(type === "secret" ? "age" : "none");
                  if (literalOnly && type !== "secret")
                    setExposure([service?.name ?? "all"]);
                }}
              />
            </div>
          )}
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="entry-destination">
              {kind === "env" ? "Key" : "Destination path"}
            </Label>
            <Input
              id="entry-destination"
              value={kind === "env" ? key : path}
              disabled={!!entry}
              onChange={(event) =>
                (kind === "env" ? setKey : setPath)(event.target.value)
              }
              placeholder={kind === "env" ? "APP_ENV" : "config/app.ini"}
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="entry-value-source">Value source</Label>
            <Select
              id="entry-value-source"
              value={sourceKind}
              disabled={
                dependents.length > 0 || literalOnly || (!!service && alias)
              }
              options={Object.entries(sourceLabels)
                .filter(
                  ([candidate]) => candidate !== "entry_ref" || aliasesAllowed,
                )
                .map(([value, label]) => ({ value, label }))}
              onValueChange={(selected) =>
                setSourceKind(selected as typeof sourceKind)
              }
            />
          </div>
          {alias && (
            <div className="flex flex-col gap-1.5 md:col-span-2">
              <Label htmlFor="entry-alias-source">Source variable</Label>
              <Select
                searchable
                id="entry-alias-source"
                value={entryRef}
                placeholder="Choose a variable"
                options={[
                  ...candidates.map((item) => ({
                    value: item.key!,
                    label: `${item.key} · ${item.secret ? "Secret" : "Variable"}`,
                  })),
                  ...(entryRef && !selectedSource
                    ? [
                        {
                          value: entryRef,
                          label: `${entryRef} · unavailable for this exposure`,
                        },
                      ]
                    : []),
                ]}
                onValueChange={setEntryRef}
              />
              <p className="text-xs text-muted-foreground">
                Aliases inherit the source’s value, confidentiality and
                encryption.
              </p>
            </div>
          )}
          {sourceKind === "literal" && (
            <EntryLiteralValue
              entry={entry ?? null}
              file={kind === "file"}
              secret={secret}
              value={value}
              onChange={setValue}
              ready={valueReady}
              onReadyChange={setValueReady}
            />
          )}
          {(sourceKind === "secret_ref" || sourceKind === "fact") && (
            <EntryReferenceFields
              env={env}
              projectId={projectId}
              sourceKind={sourceKind}
              kind={kind}
              secretRef={secretRef}
              connectionSource={fact}
              onConnectionChange={setFact}
              onSecretChange={(reference) => {
                setSecretRef(reference);
                const source = store.reusableSecrets.find(
                  (item) => item.id === reference,
                );
                if (source && !entry) {
                  setClassification(source.sensitive);
                  setStorageMode(source.sensitive ? "age" : "none");
                }
              }}
            />
          )}
          {kind === "file" && (
            <>
              <div className="grid grid-cols-2 gap-3">
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="entry-uid">UID</Label>
                  <Input
                    id="entry-uid"
                    type="number"
                    min={0}
                    max={4294967294}
                    value={uid}
                    disabled={!!entry}
                    onChange={(event) => setUID(event.target.value)}
                  />
                </div>
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="entry-gid">GID</Label>
                  <Input
                    id="entry-gid"
                    type="number"
                    min={0}
                    max={4294967294}
                    value={gid}
                    disabled={!!entry}
                    onChange={(event) => setGID(event.target.value)}
                  />
                </div>
              </div>
              <EntryProtection
                secret={secret}
                editing={!!entry}
                onChange={(next) => {
                  setClassification(next);
                  setStorageMode(next || backupOnly ? "age" : "none");
                }}
              />
            </>
          )}
          {service ? (
            <p className="text-sm text-muted-foreground md:col-span-2">
              Available only to {service.name}.
            </p>
          ) : (
            <EntryExposure
              services={env.services}
              value={exposure}
              onChange={setExposure}
              allowReferences={kind === "env" && sourceKind === "literal"}
              allowTunnel={
                (dependents.length === 0 &&
                  !alias &&
                  kind === "env" &&
                  secret &&
                  env.components.some(
                    (component) => component.kind === "cloudflare-tunnel",
                  )) ||
                exposure.includes(tunnelEntryGrant)
              }
              allowBackup={!alias && !dependents.length}
              onTunnelSelect={() => setSourceKind("literal")}
              onBackupSelect={() => {
                setSourceKind("literal");
                if (!secret) setStorageMode("age");
              }}
            />
          )}
          {!alias && (
            <div className="md:col-span-2">
              <ConfigurationEncryption
                value={encryption}
                sensitive={secret}
                onChange={setStorageMode}
                disabled={
                  (backupOnly && !secret) ||
                  dependents.length > 0 ||
                  (original?.kind === "entry_ref" &&
                    entry?.encryption === "age")
                }
              />
            </div>
          )}
          {dependents.length > 0 && (
            <p className="text-sm text-muted-foreground md:col-span-2">
              Referenced by {dependentNames}. Repoint or remove these aliases to
              change the source or its encryption.
            </p>
          )}
        </div>
      )}
      {saveError && (
        <p role="alert" className="text-sm text-destructive">
          {saveError}
        </p>
      )}
      {review && (
        <TaskRunAfterSelector
          value={after}
          onChange={setAfter}
          onBusyChange={setAfterLoading}
        />
      )}
      <FormActions pinned={false} className="border-t border-border pt-3">
        <Button
          variant="outline"
          disabled={saving}
          onClick={() => {
            if (review) {
              setReview(false);
              setSaveError(undefined);
            } else onClose();
          }}
        >
          {review ? "Back" : "Cancel"}
        </Button>
        {!review && entry && !dependents.length && (
          <Button
            className="order-first mr-auto"
            variant="ghost"
            onClick={() => onRemove(entry)}
          >
            <Trash2 className="size-3.5" /> Remove
          </Button>
        )}
        <Button
          disabled={saving || (review && afterLoading)}
          onClick={() => void submit()}
        >
          {saving ? "Saving…" : review ? "Save changes" : "Review"}
          {!saving && <ArrowRight className="size-3.5" />}
        </Button>
      </FormActions>
    </ResourceForm>
  );
}
