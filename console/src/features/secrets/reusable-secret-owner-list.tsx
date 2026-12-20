import { CompactReference } from "@/components/common/compact-reference";
import { ConfigurationList } from "@/components/common/configuration-list";
import { ConfigurationRow } from "@/components/common/configuration-row";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { ReusableSecret } from "@/lib/types";
import { useState } from "react";
import { ConfigurationValueEditor } from "./configuration-value-editor";
function configurationType(secret: ReusableSecret) {
  return secret.kind === "file"
    ? "file"
    : secret.sensitive
      ? "secret"
      : "variable";
}

export function ReusableSecretOwnerList({
  secrets,
  loading,
  emptyTitle,
  scopeLabel,
  availability,
  onRemove,
  onRefresh,
  onReveal,
  editing,
  onEdit,
  busy = false,
}: {
  secrets: ReusableSecret[];
  loading: boolean;
  emptyTitle: string;
  scopeLabel: string;
  availability: string;
  onRemove?: (
    secret: ReusableSecret,
    after: string[],
  ) => Promise<{ task_id: string }>;
  onRefresh?: () => Promise<void>;
  onReveal: (secret: ReusableSecret) => Promise<string>;
  editing?: ReusableSecret | null;
  onEdit?: (secret: ReusableSecret | null) => void;
  busy?: boolean;
}) {
  const [confirmation, setConfirmation] = useState<ReusableSecret | null>(null);
  const [locked, setLocked] = useState(false);
  const [search, setSearch] = useState("");
  const [filter, setFilter] = useState("all");
  return (
    <>
      <ConfigurationList
        scope={scopeLabel}
        entries={secrets}
        pinned={editing ?? undefined}
        query={search}
        typeFilter={filter}
        aliases={false}
        onQueryChange={setSearch}
        onTypeFilterChange={setFilter}
        loading={loading}
        emptyTitle={emptyTitle}
        describe={(secret) => ({
          name: secret.key,
          type: configurationType(secret),
          searchText: [secret.ref, scopeLabel, availability].join(" "),
        })}
        updatedAt={(secret) => Date.parse(secret.updatedAt) || 0}
        renderEntry={(secret) => {
          const selected = editing?.id === secret.id;
          return (
            <ConfigurationRow
              key={secret.id}
              label={secret.key}
              owner={scopeLabel}
              revision={secret.revision}
              file={secret.kind === "file"}
              secret={secret.sensitive}
              encrypted={secret.encryption === "age"}
              reference={
                <CompactReference
                  value={secret.ref}
                  label="configuration reference"
                  short={secret.kind === "file" ? undefined : "Reference"}
                  hideLabel
                />
              }
              availability={availability}
              detail={
                <p className="text-xs text-muted-foreground">
                  Updated {formatTimestamp(secret.updatedAt, "Not reported")}
                </p>
              }
              editing={selected}
              disabled={busy || locked || (!!editing && !selected)}
              onEdit={
                onEdit ? () => onEdit(selected ? null : secret) : undefined
              }
              onRemove={
                onRemove && !editing ? () => setConfirmation(secret) : undefined
              }
              loadValue={() => onReveal(secret)}
              editor={
                selected &&
                editing && (
                  <ConfigurationValueEditor
                    onLockChange={setLocked}
                    secret={editing}
                    onClose={() => onEdit?.(null)}
                    onSaved={async () => {
                      await onRefresh?.();
                    }}
                  />
                )
              }
            />
          );
        }}
      />
      {confirmation && onRemove && (
        <TaskRunnerDialog
          runAfter
          open
          onOpenChange={(open) => {
            if (!open) setConfirmation(null);
          }}
          title={`Delete ${confirmation.key}?`}
          description="Delete this configuration value. Active consumers and recoverable Tasks can prevent deletion."
          type="remove"
          target={confirmation.id}
          workspace={confirmation.scope === "platform" ? "Platform" : "Project"}
          startLabel="Delete configuration value"
          destructive
          onDispatch={async (after) =>
            (await onRemove(confirmation, after)).task_id
          }
          onCommit={() => {
            void onRefresh?.().catch(() => undefined);
          }}
        />
      )}
    </>
  );
}
