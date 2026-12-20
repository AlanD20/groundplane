import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import type {
  BackingPostgresRuntimeChangeReview,
  BackingPostgresRuntimeChangeReviewRequest,
} from "./api";

export type PostgresRuntimeSettings = Omit<
  BackingPostgresRuntimeChangeReviewRequest,
  "maintenance"
>;
export const emptyPostgresRuntimeDraft = {
  image: "",
  cpus: "",
  memory: "",
  command: "",
};
type Draft = typeof emptyPostgresRuntimeDraft;

type RuntimeConfig = BackingPostgresRuntimeChangeReview["config"]["current"];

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
  current?: { image?: string; cpus?: number; memory?: string };
  onEdit: (patch: Partial<Draft>) => void;
}) {
  return (
    <>
      <label className="grid gap-1.5 text-sm">
        PostgreSQL image
        <Input
          value={draft.image}
          maxLength={256}
          placeholder={current?.image}
          onChange={(event) => onEdit({ image: event.currentTarget.value })}
        />
      </label>
      <div className="grid gap-3 sm:grid-cols-2">
        <label className="grid gap-1.5 text-sm">
          CPU limit
          <Input
            type="number"
            min={0}
            step="any"
            value={draft.cpus}
            placeholder={current?.cpus?.toString()}
            onChange={(event) => onEdit({ cpus: event.currentTarget.value })}
          />
        </label>
        <label className="grid gap-1.5 text-sm">
          Memory limit
          <Input
            value={draft.memory}
            maxLength={32}
            placeholder={current?.memory ?? "1GiB"}
            onChange={(event) => onEdit({ memory: event.currentTarget.value })}
          />
        </label>
      </div>
      <label className="grid gap-1.5 text-sm">
        Command arguments
        <Textarea
          rows={2}
          className="font-mono"
          value={draft.command}
          onChange={(event) => onEdit({ command: event.currentTarget.value })}
        />
        <span className="text-xs text-muted-foreground">
          Enter a JSON array of strings. Use <code>[]</code> to clear the
          override.
        </span>
      </label>
    </>
  );
}

export function parsePostgresRuntimeSettings(
  draft: Draft,
): PostgresRuntimeSettings {
  const body: PostgresRuntimeSettings = {};
  if (draft.image.trim()) body.image = draft.image.trim();
  if (draft.memory.trim()) body.memory = draft.memory.trim();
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
        (argument): argument is string => typeof argument === "string",
      )
    ) {
      throw new Error(message);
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

  return (
    <>
      <div className="grid gap-3 sm:grid-cols-2">
        <RuntimeConfigDetails
          title="Current configuration"
          config={config.current}
          volumeNames={volumeNames}
        />
        <RuntimeConfigDetails
          title="Proposed configuration"
          config={config.proposed}
          volumeNames={volumeNames}
        />
      </div>
      {startupChanges.length > 0 && (
        <p>Startup changes include {startupChanges.join(", ")}.</p>
      )}
    </>
  );
}

function RuntimeConfigDetails({
  title,
  config,
  volumeNames,
}: {
  title: string;
  config: RuntimeConfig;
  volumeNames?: ReadonlyMap<string, string>;
}) {
  return (
    <div className="min-w-0 rounded-lg border border-border p-3">
      <p className="font-medium">{title}</p>
      <dl className="mt-2 grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1">
        <dt>Image</dt>
        <dd className="break-all font-mono text-xs">{config.image}</dd>
        <dt>CPU limit</dt>
        <dd>{config.cpus || "Unlimited"}</dd>
        <dt>Memory limit</dt>
        <dd>
          {config.memory_bytes
            ? `${config.memory_bytes.toLocaleString()} bytes`
            : "Unlimited"}
        </dd>
      </dl>
      {config.mounts.length > 0 && (
        <ul className="mt-2 space-y-1">
          {config.mounts.map((mount) => (
            <li className="break-all text-xs" key={mount.target}>
              <code>{mount.target}</code> ·{" "}
              {mount.kind === "volume" && mount.volume_id
                ? (volumeNames?.get(mount.volume_id) ?? mount.volume_id)
                : mount.kind}{" "}
              · {mount.read_only ? "read-only" : "read/write"}
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
