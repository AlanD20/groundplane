"use client";

import { SecretReferencePicker } from "@/components/common/secret-reference-picker";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { SearchableSelect } from "@/components/ui/searchable-select";
import { Select, type SelectOption } from "@/components/ui/select";
import type {
  ConnectorCredential,
  ConnectorCredentialInput,
  ReusableSecret,
} from "@/lib/types";

export type CredentialDraft = {
  kind: "keep" | ConnectorCredentialInput["kind"];
  value: string;
};

export function requiredCredential(
  draft: CredentialDraft,
): ConnectorCredentialInput {
  const credential = changedCredential(draft);
  if (!credential) throw new Error("A new Connector requires both credentials");
  return credential;
}

export function changedCredential(
  draft: CredentialDraft,
): ConnectorCredentialInput | undefined {
  switch (draft.kind) {
    case "keep":
      return undefined;
    case "ref":
      return { kind: "ref", name: draft.value.trim() };
    case "entry":
      return { kind: "entry", id: draft.value };
    case "value":
      return { kind: "value", value: draft.value };
  }
}

export function ConnectorCredentialField({
  id,
  label,
  draft,
  existing,
  onChange,
  secretOptions,
  entryOptions,
}: {
  id: string;
  label: string;
  draft: CredentialDraft;
  existing?: ConnectorCredential;
  onChange: (draft: CredentialDraft) => void;
  secretOptions: ReusableSecret[];
  entryOptions: SelectOption[];
}) {
  let keepLabel = "Keep existing credential";
  if (existing?.kind === "ref") {
    keepLabel = `Keep ${existing.name} · Project / Platform`;
  } else if (existing?.kind === "entry") {
    const option = entryOptions.find((entry) => entry.value === existing.id);
    keepLabel = `Keep ${option?.label ?? existing.id} · Environment`;
  }
  return (
    <fieldset className="flex min-w-0 flex-col gap-2 rounded-lg border border-border bg-surface p-3">
      <legend className="px-1 text-xs font-medium">{label}</legend>
      <Label htmlFor={`${id}-kind`}>Source</Label>
      <Select
        id={`${id}-kind`}
        value={draft.kind}
        onValueChange={(kind) =>
          onChange({ kind: kind as CredentialDraft["kind"], value: "" })
        }
        options={[
          ...(existing ? [{ value: "keep", label: keepLabel }] : []),
          { value: "entry", label: "Environment Configuration" },
          { value: "ref", label: "Project / Platform configuration" },
          { value: "value", label: "Enter credential value" },
        ]}
      />
      {draft.kind !== "keep" && (
        <>
          <Label htmlFor={id}>
            {draft.kind === "value" ? "Credential value" : "Configuration Entry"}
          </Label>
          {draft.kind === "ref" ? (
            <SecretReferencePicker
              id={id}
              noun="configuration"
              value={draft.value}
              onChange={(value) => onChange({ ...draft, value })}
              options={secretOptions.map((secret) => ({
                value: secret.id,
                label: `${secret.key} · ${secret.scope === "platform" ? "Platform" : "Project"}`,
              }))}
            />
          ) : draft.kind === "entry" ? (
            <SearchableSelect
              id={id}
              aria-label={`${label} Environment Configuration Entry`}
              value={draft.value || null}
              options={entryOptions}
              onValueChange={(value) => onChange({ ...draft, value })}
              placeholder="Choose an Entry"
              searchPlaceholder="Search Environment Entries…"
              emptyText="Create a protected Entry available to Backup Connectors only."
            />
          ) : (
            <Input
              id={id}
              type="password"
              value={draft.value}
              autoComplete="off"
              onChange={(event) =>
                onChange({ ...draft, value: event.target.value })
              }
              placeholder="Stored encrypted at rest"
            />
          )}
        </>
      )}
      <p className="text-xs text-muted-foreground">
        {draft.kind === "keep"
          ? "The existing source remains unchanged. Its value is not read."
          : draft.kind === "ref"
            ? "The connector stores only the secret name."
            : draft.kind === "entry"
              ? "The Connector reads the Entry from this Environment when work is prepared."
              : "The Controller encrypts this value and never returns it."}
      </p>
    </fieldset>
  );
}
