import type { ReactNode } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import {
  compactDigest,
  isDigestReference,
} from "@/features/image-delivery/image-presentation";
import { imageReferenceLabel } from "@/lib/image-reference";
import type { BackingPostgresRuntimeChangeReview } from "./api";
import {
  numericFields,
  configFields,
  memoryLimit,
} from "./backing-postgres-runtime-settings";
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
            {numericFields.map(({ key, label, unit }) => {
              const current = config.current[key] || 0;
              const proposed = config.proposed[key] || 0;
              const suffix = unit ? ` ${unit}` : "";
              return (
                <RuntimeComparisonRow
                  key={key}
                  label={
                    key === "shm_size_mib"
                      ? label
                      : `Health check ${label.toLowerCase()}`
                  }
                  current={current ? `${current}${suffix}` : "Default"}
                  proposed={proposed ? `${proposed}${suffix}` : "Default"}
                  changed={current !== proposed}
                />
              );
            })}
            {configFields.map(({ key, label }) => {
              const current = config.current[key] ?? "";
              const proposed = config.proposed[key] ?? "";
              return (
                <RuntimeComparisonRow
                  key={key}
                  label={label}
                  current={runtimeConfigText(current, `Current ${label}`)}
                  proposed={runtimeConfigText(proposed, `Proposed ${label}`)}
                  changed={current !== proposed}
                />
              );
            })}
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

function runtimeConfigText(value: string, label: string) {
  if (!value) return "No override";
  return (
    <pre
      aria-label={label}
      tabIndex={0}
      className="max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted/40 p-2 text-xs"
    >
      {value}
    </pre>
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
