import { useId, type ReactNode } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import { ImagePicker } from "@/features/image-delivery/image-picker";
import {
  compactDigest,
  isDigestReference,
} from "@/features/image-delivery/image-presentation";
import { imageReferenceLabel, recordedImageTag } from "@/lib/image-reference";
import type {
  BackingPostgresRuntimeChangeReview,
  BackingPostgresRuntimeChangeReviewRequest,
} from "./api";
import { managedImageReferences } from "./managed-images";
import { useAdapterCatalog } from "./use-adapter-catalog";

export type PostgresRuntimeSettings = Omit<
  BackingPostgresRuntimeChangeReviewRequest,
  "maintenance"
>;
type Draft = {
  image: string;
  cpus: string;
  memory: string;
  memoryUnlimited?: boolean;
  command: string;
};

export const emptyPostgresRuntimeDraft: Draft = {
  image: "",
  cpus: "",
  memory: "",
  command: "",
};

type RuntimeConfig = BackingPostgresRuntimeChangeReview["config"]["current"];
type RuntimeMount = RuntimeConfig["mounts"][number];

const startupFlags = {
  entrypoint_changed: "Entrypoint",
  command_changed: "Command",
  healthcheck_changed: "Health check",
  working_directory_changed: "Working directory",
  user_changed: "Container user",
} as const satisfies Record<
  keyof BackingPostgresRuntimeChangeReview["config"]["startup"],
  string
>;

export function PostgresRuntimeSettingsFields({
  draft,
  current,
  onEdit,
}: {
  draft: Draft;
  current?: {
    image?: string;
    cpus?: number;
    memory?: string;
    memory_bytes?: number;
  };
  onEdit: (patch: Partial<Draft>) => void;
}) {
  const imageId = useId();
  const commandId = useId();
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
      <div className="grid gap-1.5">
        <Label htmlFor={commandId}>Startup command arguments</Label>
        <Textarea
          id={commandId}
          aria-describedby={`${commandId}-hint`}
          rows={2}
          className="font-mono"
          placeholder='["postgres", "-c", "max_connections=150"]'
          spellCheck={false}
          value={draft.command}
          onChange={(event) => onEdit({ command: event.currentTarget.value })}
        />
        <p id={`${commandId}-hint`} className="text-xs text-muted-foreground">
          Enter a JSON array of strings. Leave blank to keep the current
          arguments or enter <code>[]</code> to clear the override.
        </p>
      </div>
    </>
  );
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
  if (draft.command.trim()) {
    const message =
      "Enter command arguments as a JSON array of up to 128 strings.";
    let command: unknown;
    try {
      command = JSON.parse(draft.command);
    } catch {
      throw new Error(message);
    }
    if (
      !Array.isArray(command) ||
      command.length > 128 ||
      !command.every(
        (argument): argument is string =>
          typeof argument === "string" && !argument.includes("\0"),
      )
    ) {
      throw new Error(message);
    }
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

export function PostgresRuntimeConfigDiff({
  config,
  volumeNames,
}: {
  config: BackingPostgresRuntimeChangeReview["config"];
  volumeNames?: ReadonlyMap<string, string>;
}) {
  const startupChanges = (
    Object.keys(startupFlags) as (keyof typeof startupFlags)[]
  )
    .filter((flag) => config.startup[flag])
    .map((flag) => startupFlags[flag]);
  const currentMounts = new Map(
    config.current.mounts.map((mount) => [mount.target, mount]),
  );
  const proposedMounts = new Map(
    config.proposed.mounts.map((mount) => [mount.target, mount]),
  );
  const mountTargets = [
    ...new Set([...currentMounts.keys(), ...proposedMounts.keys()]),
  ].sort();

  return (
    <section aria-label="Runtime configuration" className="space-y-2">
      <div className="overflow-hidden rounded-lg border border-border">
        <table
          className="w-full table-fixed text-left text-sm"
          aria-label="Current and proposed runtime configuration"
        >
          <thead className="border-b border-border bg-muted/40 text-xs">
            <tr>
              <th scope="col" className="w-1/4 p-2 sm:px-3">
                Setting
              </th>
              <th scope="col" className="p-2 sm:px-3">
                Current
              </th>
              <th scope="col" className="p-2 sm:px-3">
                Proposed
              </th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border">
            <RuntimeComparisonRow
              label="Image"
              current={runtimeImage(config.current.image)}
              proposed={runtimeImage(config.proposed.image)}
              changed={config.current.image !== config.proposed.image}
            />
            <RuntimeComparisonRow
              label="CPU limit"
              current={
                config.current.cpus
                  ? `${config.current.cpus} cores`
                  : "Unlimited"
              }
              proposed={
                config.proposed.cpus
                  ? `${config.proposed.cpus} cores`
                  : "Unlimited"
              }
              changed={config.current.cpus !== config.proposed.cpus}
            />
            <RuntimeComparisonRow
              label="Memory limit"
              current={memoryLimit(config.current.memory_bytes)}
              proposed={memoryLimit(config.proposed.memory_bytes)}
              changed={
                config.current.memory_bytes !== config.proposed.memory_bytes
              }
            />
            {mountTargets.map((target) => {
              const current = currentMounts.get(target);
              const proposed = proposedMounts.get(target);
              return (
                <RuntimeComparisonRow
                  key={target}
                  label={<code className="break-all text-xs">{target}</code>}
                  current={mountLabel(current, volumeNames)}
                  proposed={mountLabel(proposed, volumeNames)}
                  changed={
                    current?.kind !== proposed?.kind ||
                    current?.volume_id !== proposed?.volume_id ||
                    current?.read_only !== proposed?.read_only
                  }
                />
              );
            })}
          </tbody>
        </table>
      </div>
      {startupChanges.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 text-xs">
          <span className="font-medium">Startup changes</span>
          <ul className="flex flex-wrap gap-1.5">
            {startupChanges.map((change) => (
              <li key={change} className="rounded-md bg-muted px-2 py-1">
                {change}
              </li>
            ))}
          </ul>
        </div>
      )}
    </section>
  );
}

function RuntimeComparisonRow({
  label,
  current,
  proposed,
  changed,
}: {
  label: ReactNode;
  current: ReactNode;
  proposed: ReactNode;
  changed: boolean;
}) {
  return (
    <tr className="align-top">
      <th scope="row" className="p-2 font-medium sm:px-3">
        {label}
      </th>
      <td className="p-2 break-words sm:px-3">{current}</td>
      <td
        className={
          changed
            ? "bg-accent/40 p-2 break-words sm:px-3"
            : "p-2 break-words sm:px-3"
        }
      >
        {changed && <span className="sr-only">Changed. </span>}
        {proposed}
      </td>
    </tr>
  );
}

function runtimeImage(image: string) {
  if (!image) return "Unavailable";
  const digest = isDigestReference(image) ? compactDigest(image) : null;
  return (
    <div className="min-w-0">
      <code className="block break-all text-xs">
        {imageReferenceLabel(image)}
      </code>
      {digest && (
        <CompactReference
          value={image}
          label="image reference"
          short={digest}
          hideLabel
        />
      )}
    </div>
  );
}

function memoryLimit(bytes: number) {
  if (!bytes) return "Unlimited";
  if (bytes % 1024 ** 3 === 0) return `${bytes / 1024 ** 3} GiB`;
  if (bytes % 1024 ** 2 === 0) return `${bytes / 1024 ** 2} MiB`;
  return `${bytes.toLocaleString()} bytes`;
}

function mountLabel(
  mount: RuntimeMount | undefined,
  volumeNames?: ReadonlyMap<string, string>,
) {
  if (!mount) return <span className="text-muted-foreground">No mount</span>;
  const kinds = {
    data: "Data volume",
    socket: "PostgreSQL socket",
    tools: "PostgreSQL tools",
    volume: "Additional volume",
  };
  return (
    <div className="space-y-0.5 text-xs">
      <div className="break-all">
        {mount.volume_id
          ? (volumeNames?.get(mount.volume_id) ?? mount.volume_id)
          : kinds[mount.kind]}
      </div>
      <div className="text-muted-foreground">
        {mount.read_only ? "Read-only" : "Read/write"}
      </div>
    </div>
  );
}
