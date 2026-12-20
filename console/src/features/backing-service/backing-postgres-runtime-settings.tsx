import { useId, useState, type ReactNode } from "react";
import { ArgumentList } from "@/components/common/argument-list";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { CodeEditor } from "@/components/ui/code-editor";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Segment, SegmentedControl } from "@/components/ui/segmented-control";
import { ImagePicker } from "@/features/image-delivery/image-picker";
import {
  compactDigest,
  isDigestReference,
} from "@/features/image-delivery/image-presentation";
import { imageReferenceLabel, recordedImageTag } from "@/lib/image-reference";
import type { components } from "@/lib/api.generated";
import type { BackingPostgresRuntimeChangeReview } from "./api";
import { managedImageReferences } from "./managed-images";
import { useAdapterCatalog } from "./use-adapter-catalog";

export type PostgresRuntimeSettings =
  components["schemas"]["BackingPostgresRuntimeChangeSettings"];

const sharedMemory = {
  key: "shm_size_mib",
  label: "Shared memory size",
  unit: "MiB",
  max: 65536,
} as const;
const healthFields = [
  { key: "health_interval_seconds", label: "Interval", unit: "s", max: 300 },
  { key: "health_timeout_seconds", label: "Timeout", unit: "s", max: 300 },
  {
    key: "health_start_period_seconds",
    label: "Start period",
    unit: "s",
    max: 300,
  },
  { key: "health_retries", label: "Retries", unit: "", max: 100 },
] as const;
export const numericFields = [sharedMemory, ...healthFields] as const;
type NumericField = (typeof numericFields)[number];

export const configFields = [
  { key: "parameters", label: "PostgreSQL parameters" },
  { key: "config_file", label: "Managed postgresql.conf" },
] as const;
const supportedParameters = [
  "autovacuum",
  "checkpoint_completion_target",
  "effective_cache_size",
  "effective_io_concurrency",
  "idle_in_transaction_session_timeout",
  "jit",
  "lock_timeout",
  "log_min_duration_statement",
  "maintenance_work_mem",
  "random_page_cost",
  "shared_buffers",
  "statement_timeout",
  "work_mem",
];

type Draft = {
  image: string;
  cpus: string;
  memory: string;
  memoryUnlimited?: boolean;
  command?: { mode: "replace"; values: string[] } | { mode: "clear" };
} & Partial<
  Record<NumericField["key"] | (typeof configFields)[number]["key"], string>
>;

export const emptyPostgresRuntimeDraft: Draft = {
  image: "",
  cpus: "",
  memory: "",
  memoryUnlimited: false,
};

export function newPostgresRuntimeDraft(
  settings?: PostgresRuntimeSettings,
): Draft {
  if (!settings) return emptyPostgresRuntimeDraft;
  const draft: Draft = {
    image: settings.image ?? "",
    cpus: settings.cpus?.toString() ?? "",
    memory: settings.memory ?? "",
    memoryUnlimited: settings.memory === "",
    command:
      settings.command === undefined
        ? undefined
        : settings.command.length
          ? { mode: "replace", values: settings.command }
          : { mode: "clear" },
  };
  for (const { key } of numericFields) draft[key] = settings[key]?.toString();
  for (const { key } of configFields) draft[key] = settings[key];
  return draft;
}

type RuntimeConfig = BackingPostgresRuntimeChangeReview["config"]["current"];
export type PostgresRuntimeCurrentSettings = Partial<
  Omit<RuntimeConfig, "mounts">
> & { memory?: string; command?: string[] };

export function PostgresRuntimeSettingsFields({
  draft,
  current,
  disabled,
  onEdit,
}: {
  draft: Draft;
  current?: PostgresRuntimeCurrentSettings;
  disabled?: boolean;
  onEdit: (patch: Partial<Draft>) => void;
}) {
  const imageId = useId();
  const commandId = useId();
  const commandMode = draft.command?.mode;
  const currentCommand = current?.command;
  const { catalog, error } = useAdapterCatalog(true);
  const postgres16 = catalog?.items
    ?.find((adapter) => adapter.key === "postgres")
    ?.versions?.find((version) => version.version === "16");
  const imagePattern = postgres16 ? new RegExp(postgres16.image_pattern) : null;
  const memoryPlaceholder =
    current?.memory ??
    (current?.memory_bytes === undefined
      ? "e.g. 1GiB"
      : memoryLimit(current.memory_bytes));

  return (
    <>
      <div className="grid min-w-0 gap-1.5">
        <Label htmlFor={imageId}>PostgreSQL image</Label>
        <ImagePicker
          id={imageId}
          value={draft.image}
          placeholder={current?.image ?? "postgres:16-alpine@sha256:…"}
          onChange={(image) => onEdit({ image })}
          choicesForImage={(hostImage) => {
            if (!imagePattern) return [];
            return managedImageReferences(hostImage, imagePattern)
              .filter(isDigestReference)
              .map((reference) => ({
                value: reference,
                label: `${imageReferenceLabel(reference)} · ${compactDigest(reference)}`,
                references: [reference],
              }));
          }}
        />
        <p className="text-xs text-muted-foreground">
          Choose a fetched PostgreSQL 16 image or enter its full tag and digest.
        </p>
        {error && (
          <p role="alert" className="text-xs text-destructive">
            {error}
          </p>
        )}
      </div>
      <div className="grid items-start gap-3 sm:grid-cols-2">
        <label className="grid gap-1.5 text-sm font-medium">
          CPU limit (cores)
          <Input
            type="number"
            min={0}
            step="any"
            value={draft.cpus}
            placeholder={
              current?.cpus === 0 ? "Unlimited" : current?.cpus?.toString()
            }
            onChange={(event) => onEdit({ cpus: event.currentTarget.value })}
          />
          <span className="text-xs font-normal text-muted-foreground">
            Enter 0 for no CPU limit.
          </span>
        </label>
        <div className="grid gap-1.5">
          <label className="grid gap-1.5 text-sm font-medium">
            Memory limit
            <Input
              value={draft.memoryUnlimited ? "" : draft.memory}
              disabled={draft.memoryUnlimited}
              maxLength={32}
              placeholder={
                draft.memoryUnlimited ? "Unlimited" : memoryPlaceholder
              }
              onChange={(event) =>
                onEdit({ memory: event.currentTarget.value })
              }
            />
          </label>
          <label className="flex items-center gap-2 text-xs">
            <Checkbox
              checked={draft.memoryUnlimited ?? false}
              onChange={(event) =>
                onEdit({ memoryUnlimited: event.currentTarget.checked })
              }
            />
            Remove memory limit
          </label>
        </div>
      </div>
      <div className="space-y-1.5">
        <div className="grid items-start gap-3 sm:grid-cols-2">
          <RuntimeNumberInput
            field={sharedMemory}
            value={draft.shm_size_mib}
            current={current?.shm_size_mib}
            onChange={(value) => onEdit({ shm_size_mib: value || undefined })}
          />
        </div>
        <p className="text-xs text-muted-foreground">
          Enter 0 to use the default shared memory size.
        </p>
      </div>
      <fieldset className="min-w-0 space-y-1.5">
        <legend className="text-sm font-medium">Health check</legend>
        <div className="grid items-start gap-3 sm:grid-cols-2 lg:grid-cols-4">
          {healthFields.map((field) => (
            <RuntimeNumberInput
              key={field.key}
              field={field}
              value={draft[field.key]}
              current={current?.[field.key]}
              onChange={(value) => onEdit({ [field.key]: value || undefined })}
            />
          ))}
        </div>
        <p className="text-xs text-muted-foreground">
          Enter 0 in a health check field to use its default.
        </p>
      </fieldset>
      <fieldset disabled={disabled} className="min-w-0 space-y-2">
        <legend className="text-sm font-medium">
          Startup command arguments
        </legend>
        <SegmentedControl label="Startup command arguments">
          <Segment
            selected={draft.command === undefined}
            onClick={() => onEdit({ command: undefined })}
          >
            Keep current
          </Segment>
          <Segment
            selected={commandMode === "replace"}
            onClick={() => {
              if (commandMode !== "replace") {
                onEdit({
                  command: { mode: "replace", values: [] },
                });
              }
            }}
          >
            Replace
          </Segment>
          <Segment
            selected={commandMode === "clear"}
            onClick={() => onEdit({ command: { mode: "clear" } })}
          >
            Clear override
          </Segment>
        </SegmentedControl>
        {draft.command === undefined && Boolean(currentCommand?.length) && (
          <code className="block whitespace-pre-wrap text-xs [overflow-wrap:anywhere]">
            {JSON.stringify(currentCommand)}
          </code>
        )}
        {draft.command?.mode === "replace" && (
          <ArgumentList
            id={commandId}
            label="Command arguments"
            description="Each item is passed as one literal argument, including any spaces."
            values={draft.command.values}
            onChange={(values) =>
              onEdit({ command: { mode: "replace", values } })
            }
            emptyLabel="No arguments added"
            resetLabel={false}
            multiline
          />
        )}
      </fieldset>
      <fieldset className="min-w-0 space-y-2">
        <legend className="text-sm font-medium">Database configuration</legend>
        <p className="text-xs text-muted-foreground">
          Use each parameter name only once across both editors. Keep
          credentials in Secrets.
        </p>
        <details className="text-xs text-muted-foreground">
          <summary className="w-fit cursor-pointer">
            Supported parameters
          </summary>
          <ul className="mt-1 grid gap-x-4 gap-y-1 sm:grid-cols-2">
            {supportedParameters.map((parameter) => (
              <li key={parameter}>
                <code className="break-all">{parameter}</code>
              </li>
            ))}
          </ul>
        </details>
        {configFields.map(({ key, label }) => (
          <RuntimeConfigEditor
            key={key}
            label={label}
            value={draft[key]}
            current={current?.[key]}
            disabled={disabled}
            onChange={(value) => onEdit({ [key]: value })}
          >
            {key === "parameters" ? (
              <>
                Enter one <code>name=value</code> per line, such as{" "}
                <code>work_mem=4MB</code>.
              </>
            ) : (
              <>
                Enter assignments such as <code>shared_buffers = 128MB</code>.
                Lines beginning with <code>#</code> are comments.
              </>
            )}
          </RuntimeConfigEditor>
        ))}
      </fieldset>
    </>
  );
}

function RuntimeNumberInput({
  field,
  value,
  current,
  onChange,
}: {
  field: NumericField;
  value?: string;
  current?: number;
  onChange: (value: string) => void;
}) {
  const { label, unit, max } = field;
  return (
    <label className="grid min-w-0 gap-1.5 text-sm font-medium">
      {label}
      {unit && ` (${unit})`}
      <Input
        type="number"
        min={0}
        max={max}
        step={1}
        value={value ?? ""}
        placeholder={
          current === undefined
            ? "Unchanged"
            : current
              ? String(current)
              : "Default"
        }
        onChange={(event) => onChange(event.currentTarget.value)}
      />
    </label>
  );
}

function RuntimeConfigEditor({
  label,
  value,
  current,
  disabled,
  onChange,
  children,
}: {
  label: string;
  value?: string;
  current?: string;
  disabled?: boolean;
  onChange: (value: string | undefined) => void;
  children: ReactNode;
}) {
  const id = useId();
  const [open, setOpen] = useState(value !== undefined);
  const error = value === undefined ? undefined : configTextError(value);
  return (
    <div className="min-w-0 space-y-2 rounded-lg border border-border p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <p className="text-sm font-medium">{label}</p>
        <Button
          type="button"
          variant="outline"
          size="sm"
          aria-expanded={open}
          aria-controls={`${id}-panel`}
          aria-label={`${open ? "Hide" : "Show"} ${label} editor`}
          disabled={disabled}
          onClick={() => setOpen(!open)}
        >
          {open ? "Hide editor" : "Show editor"}
        </Button>
      </div>
      <p className="text-xs text-muted-foreground" aria-live="polite">
        {value === undefined
          ? "Keep current configuration"
          : value === ""
            ? "Clear the override"
            : "Replace the override"}
      </p>
      <div id={`${id}-panel`} hidden={!open} className="space-y-2">
        {open && (
          <>
            <p id={`${id}-hint`} className="text-xs text-muted-foreground">
              {children} Up to 8 KiB.
            </p>
            <CodeEditor
              id={id}
              label={label}
              value={value ?? current ?? ""}
              disabled={disabled}
              aria-invalid={Boolean(error)}
              aria-describedby={error ? `${id}-hint ${id}-error` : `${id}-hint`}
              onValueChange={(next) =>
                onChange(next === (current ?? "") ? undefined : next)
              }
            />
            {error && (
              <p
                id={`${id}-error`}
                role="alert"
                className="text-xs text-destructive"
              >
                {error}
              </p>
            )}
            <div className="flex flex-wrap gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                aria-label={`Keep current ${label}`}
                disabled={disabled || value === undefined}
                onClick={() => onChange(undefined)}
              >
                Keep current
              </Button>
              <Button
                type="button"
                variant="outline"
                size="sm"
                aria-label={`Clear ${label} override`}
                disabled={disabled || value === ""}
                onClick={() => onChange("")}
              >
                Clear override
              </Button>
            </div>
          </>
        )}
      </div>
    </div>
  );
}

function configTextError(value: string) {
  if (value.includes("\0")) return "Remove any NUL characters.";
  if (new TextEncoder().encode(value).length > 8192)
    return "Limit the configuration to 8 KiB.";
}

export function parsePostgresRuntimeSettings(
  draft: Draft,
): PostgresRuntimeSettings {
  const body: PostgresRuntimeSettings = {};
  const reference = draft.image.trim();
  if (reference) {
    if (
      reference.length > 256 ||
      !recordedImageTag(reference) ||
      !/@sha256:[a-f0-9]{64}$/.test(reference)
    ) {
      throw new Error(
        "Choose a fetched PostgreSQL image or enter a tag pinned to its SHA-256 digest.",
      );
    }
    body.image = reference;
  }
  if (draft.memoryUnlimited) body.memory = "";
  else if (draft.memory.trim()) body.memory = draft.memory.trim();
  if (draft.cpus.trim()) {
    const cpus = Number(draft.cpus);
    if (!Number.isFinite(cpus) || cpus < 0)
      throw new Error("Enter a nonnegative CPU limit.");
    body.cpus = cpus;
  }
  for (const { key, label, max } of numericFields) {
    const input = draft[key];
    if (!input?.trim()) continue;
    const value = Number(input);
    if (!Number.isInteger(value) || value < 0 || value > max) {
      throw new Error(
        `Enter a whole number from 0 to ${max} for ${label.toLowerCase()}.`,
      );
    }
    body[key] = value;
  }
  for (const { key, label } of configFields) {
    const value = draft[key];
    if (value === undefined) continue;
    const error = configTextError(value);
    if (error) throw new Error(`${label}. ${error}`);
    body[key] = value;
  }
  if (draft.command?.mode === "clear") body.command = [];
  if (draft.command?.mode === "replace") {
    const command = draft.command.values;
    if (command.length === 0)
      throw new Error(
        "Add a startup command argument or choose Clear override.",
      );
    if (command.length > 128)
      throw new Error("Enter up to 128 startup command arguments.");
    if (command.some((argument) => argument.includes("\0")))
      throw new Error(
        "Remove any NUL characters from startup command arguments.",
      );
    const encoder = new TextEncoder();
    if (
      command.reduce(
        (bytes, argument) => bytes + encoder.encode(argument).length,
        0,
      ) >
      16 * 1024
    ) {
      throw new Error("Startup command arguments must fit within 16 KiB.");
    }
    body.command = command;
  }
  return body;
}

export function memoryLimit(bytes: number) {
  if (!bytes) return "Unlimited";
  if (bytes % 1024 ** 3 === 0) return `${bytes / 1024 ** 3} GiB`;
  if (bytes % 1024 ** 2 === 0) return `${bytes / 1024 ** 2} MiB`;
  return `${bytes.toLocaleString()} bytes`;
}
