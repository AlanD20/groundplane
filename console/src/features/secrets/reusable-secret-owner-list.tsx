import { CompactReference } from "@/components/common/compact-reference";
import { ConfigurationToolbar } from "@/components/common/configuration-toolbar";
import { EmptyState } from "@/components/common/empty-state";
import { ResourceTable } from "@/components/common/resource-table";
import { RevealValue } from "@/components/common/reveal-value";
import {
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { ReusableSecret } from "@/lib/types";
import {
  FileText,
  KeyRound,
  LockKeyhole,
  Pencil,
  Trash2,
  X,
} from "lucide-react";
import { Fragment, useState } from "react";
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
  const query = search.trim().toLowerCase();
  const matches = secrets.filter((secret) => {
    const type = configurationType(secret);
    return (
      (filter === "all" || type === filter) &&
      `${secret.key} ${type} ${secret.ref} ${scopeLabel}`
        .toLowerCase()
        .includes(query)
    );
  });
  const table = useTableView(
    matches,
    {
      key: (secret) => secret.key,
      updated: (secret) => Date.parse(secret.updatedAt) || 0,
    },
    "key",
    "asc",
    `${scopeLabel}/${search}/${filter}`,
  );
  // Keep the open editor mounted if a filter, page change, or refresh moves its row.
  const rows =
    editing && !table.rows.some((secret) => secret.id === editing.id)
      ? [...table.rows, editing]
      : table.rows;

  return (
    <div className="@container min-w-0 space-y-3">
      <ResourceTable>
        <div className="p-3">
          <ConfigurationToolbar
            search={search}
            onSearch={setSearch}
            filter={filter}
            onFilter={setFilter}
            total={secrets.length}
          />
        </div>
        <Table className="table-fixed">
          <TableHeader>
            <TableRow>
              <TableSortHead sort={table} field="key" className="py-2">
                Key
              </TableSortHead>
              <TableHead className="w-[36%] py-2 @lg:w-[40%]">
                Value or source
              </TableHead>
              <TableSortHead
                sort={table}
                field="updated"
                className="hidden w-40 py-2 @3xl:table-cell"
              >
                Updated
              </TableSortHead>
              {(onEdit || onRemove) && (
                <TableHead className="w-20 py-2">
                  <span className="sr-only">Actions</span>
                </TableHead>
              )}
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.map((secret) => {
              const file = secret.kind === "file";
              const typeLabel = file
                ? secret.sensitive
                  ? "Secret file"
                  : "File"
                : secret.sensitive
                  ? "Secret"
                  : "Variable";
              const Icon = file
                ? FileText
                : secret.sensitive
                  ? LockKeyhole
                  : KeyRound;
              const selected = editing?.id === secret.id;
              return (
                <Fragment key={secret.id}>
                  <TableRow
                    data-state={selected ? "selected" : undefined}
                    className={selected ? "bg-accent" : undefined}
                  >
                    <TableCell className="px-2 py-2 @sm:px-3">
                      <div className="flex items-start gap-1.5">
                        <span
                          className="mt-1 shrink-0 text-muted-foreground"
                          title={typeLabel}
                        >
                          <Icon className="size-3.5" aria-hidden />
                          <span className="sr-only">{typeLabel}</span>
                        </span>
                        <div className="min-w-0">
                          {onEdit ? (
                            <button
                              type="button"
                              className="block rounded text-left font-mono font-medium [overflow-wrap:anywhere] focus-visible:outline-ring aria-[disabled=false]:hover:text-primary aria-[disabled=false]:hover:underline"
                              aria-expanded={selected}
                              aria-disabled={
                                busy || locked || (!!editing && !selected)
                              }
                              onClick={() => {
                                if (!busy && !locked && (!editing || selected))
                                  onEdit(selected ? null : secret);
                              }}
                            >
                              {secret.key}
                            </button>
                          ) : (
                            <code className="block font-medium [overflow-wrap:anywhere]">
                              {secret.key}
                            </code>
                          )}
                          <CompactReference
                            value={secret.ref}
                            label="configuration reference"
                            short={file ? undefined : "Reference"}
                            hideLabel
                          />
                        </div>
                      </div>
                    </TableCell>
                    <TableCell className="px-1 py-1 @sm:px-3">
                      <RevealValue
                        key={secret.revision}
                        loadValue={() => onReveal(secret)}
                        label={secret.key}
                        sensitive={secret.sensitive}
                        file={file}
                        className="[&_button]:h-7 [&_div:first-child>button]:w-auto [&_code]:h-7 [&_code]:px-1 [&_code]:py-1 [&_code[aria-hidden]]:hidden [&_code+span[aria-hidden]]:hidden @max-md:[&_div:first-child]:flex-wrap @max-md:[&_code]:order-last @max-md:[&_code]:basis-full"
                      />
                      <span className="block text-xs text-muted-foreground">
                        {secret.encryption === "age"
                          ? "Encrypted"
                          : "Unencrypted"}
                      </span>
                    </TableCell>
                    <TableCell className="hidden py-2 text-xs text-muted-foreground @3xl:table-cell">
                      {formatTimestamp(secret.updatedAt, "Not reported")}
                    </TableCell>
                    {(onEdit || onRemove) && (
                      <TableCell className="px-0 py-1 pr-1 @sm:pr-2">
                        <div className="flex items-center justify-end">
                          {onEdit && (
                            <Button
                              variant="ghost"
                              size="icon-sm"
                              disabled={
                                busy || locked || (!!editing && !selected)
                              }
                              aria-expanded={selected}
                              onClick={() => onEdit(selected ? null : secret)}
                              aria-label={
                                selected ? "Close editor" : `Edit ${secret.key}`
                              }
                            >
                              {selected ? (
                                <X className="size-3.5" />
                              ) : (
                                <Pencil className="size-3.5" />
                              )}
                            </Button>
                          )}
                          {onRemove && (
                            <Button
                              variant="ghost"
                              size="icon-sm"
                              disabled={busy || !!editing}
                              className="text-muted-foreground hover:text-destructive"
                              onClick={() => setConfirmation(secret)}
                              aria-label={`Delete ${secret.key}`}
                              title={`Delete ${secret.key}`}
                            >
                              <Trash2 className="size-3.5" />
                            </Button>
                          )}
                        </div>
                      </TableCell>
                    )}
                  </TableRow>
                  {selected && editing && (
                    <TableRow className="hover:bg-transparent">
                      <TableCell colSpan={4} className="px-2 py-2 @sm:p-3">
                        <ConfigurationValueEditor
                          onLockChange={setLocked}
                          secret={editing}
                          onClose={() => onEdit?.(null)}
                          onSaved={async () => {
                            await onRefresh?.();
                          }}
                        />
                      </TableCell>
                    </TableRow>
                  )}
                </Fragment>
              );
            })}
          </TableBody>
        </Table>
        {!rows.length &&
          (loading ? (
            <p role="status" className="p-3 text-xs text-muted-foreground">
              Loading configuration…
            </p>
          ) : (
            <EmptyState
              embedded
              title={secrets.length ? "No matching configuration" : emptyTitle}
              description={
                secrets.length
                  ? "Try another search or type filter."
                  : undefined
              }
            />
          ))}
      </ResourceTable>
      <TablePagination table={table} label="Configuration values" />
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
    </div>
  );
}
