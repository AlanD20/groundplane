import { useRef, useState, type ReactNode } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { FormDirty } from "@/components/common/form-actions";
import {
  ResourceForm,
  ResourceFormFooter,
} from "@/components/common/resource-form";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  compactDigest,
  isDigestReference,
} from "@/features/image-delivery/image-presentation";
import type { Volume } from "@/features/volume/types";
import { imageReferenceLabel } from "@/lib/image-reference";
import type { Environment, Project, Service } from "@/lib/types";
import type { BackingPostgresRuntimeSettings } from "./api";
import {
  configFields,
  memoryLimit,
  newPostgresRuntimeDraft,
  numericFields,
  parsePostgresRuntimeSettings,
  PostgresRuntimeSettingsFields,
} from "./backing-postgres-runtime-settings";
import {
  currentPostgresVolumeMounts,
  newPostgresVolumeDraft,
  parsePostgresVolumeDraft,
  postgresDataTarget,
  PostgresVolumeFields,
  type PostgresVolumeDraft,
} from "./backing-postgres-volume-fields";

type Settings = BackingPostgresRuntimeSettings["settings"];
type Mounts = NonNullable<NonNullable<Settings>["additional_volumes"]>;
type RuntimeDraft = ReturnType<typeof newPostgresRuntimeDraft>;

export function BackingPostgresRuntimeForm({
  project,
  environment,
  service,
  saved,
  onSave,
}: {
  project: Project;
  environment: Environment;
  service: Service;
  saved: BackingPostgresRuntimeSettings;
  onSave: (settings: Settings) => Promise<void>;
}) {
  const [editor, setEditor] = useState<{ revision: string; initial: string }>();
  const [draft, setDraft] = useState(newPostgresRuntimeDraft);
  const [mountDraft, setMountDraft] = useState<PostgresVolumeDraft>();
  const [pending, setPending] = useState<"save" | "discard">();
  const editButton = useRef<HTMLButtonElement>(null);
  const writing = useRef(false);
  const [error, setError] = useState("");
  const unavailable =
    project.deletionTaskId || environment.deletionTaskId
      ? "This Backing Service is being deleted."
      : environment.provisioningState !== "ready"
        ? "Available once Backing Service provisioning succeeds."
        : undefined;
  const inventory = {
    mode: project.backingConnectionMode,
    mounts: service.mounts,
    volumes: environment.volumes,
  };
  const current = saved.current;
  const currentMounts = current
    ? current.mounts.flatMap((mount) =>
        mount.kind === "volume" && mount.volume_id
          ? [
              {
                volume_id: mount.volume_id,
                target: mount.target,
                read_only: mount.read_only,
              },
            ]
          : [],
      )
    : currentPostgresVolumeMounts(inventory).filter(
        (mount) => mount.target !== postgresDataTarget,
      );
  const stale = editor !== undefined && editor.revision !== saved.revision;
  const dirty =
    editor !== undefined &&
    editor.initial !== JSON.stringify([draft, mountDraft]);

  function startEditing() {
    const nextDraft = newPostgresRuntimeDraft(saved.settings);
    const nextMounts = newPostgresVolumeDraft(
      saved.settings?.additional_volumes,
    );
    setDraft(nextDraft);
    setMountDraft(nextMounts);
    setError("");
    setEditor({
      revision: saved.revision,
      initial: JSON.stringify([nextDraft, nextMounts]),
    });
  }

  function closeEditor() {
    if (writing.current) return;
    setEditor(undefined);
    setError("");
    requestAnimationFrame(() => editButton.current?.focus());
  }

  async function persist(operation: "save" | "discard") {
    if (writing.current || unavailable || (operation === "save" && stale))
      return;
    setError("");
    try {
      let settings: Settings;
      if (operation === "save") {
        const changes = parsePostgresRuntimeSettings(draft);
        if (mountDraft !== undefined) {
          changes.additional_volumes = parsePostgresVolumeDraft(mountDraft);
        }
        if (Object.keys(changes).length) settings = changes;
      }
      writing.current = true;
      setPending(operation);
      await onSave(settings);
      setEditor(undefined);
      requestAnimationFrame(() => editButton.current?.focus());
    } catch (failure) {
      setError(
        failure instanceof Error
          ? failure.message
          : `Unable to ${operation} runtime settings.`,
      );
    } finally {
      writing.current = false;
      setPending(undefined);
    }
  }

  function edit(patch: Partial<RuntimeDraft>) {
    setDraft((previous) => ({ ...previous, ...patch }));
    setError("");
  }

  return (
    <ResourcePanel
      title={
        <span className="flex flex-wrap items-center gap-2">
          Runtime &amp; image
          {saved.settings && <Badge variant="warning">Pending redeploy</Badge>}
        </span>
      }
      actions={
        !editor && (
          <>
            {saved.settings && (
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={Boolean(pending || unavailable)}
                onClick={() => void persist("discard")}
              >
                {pending === "discard"
                  ? "Discarding…"
                  : "Discard saved settings"}
              </Button>
            )}
            <Button
              ref={editButton}
              type="button"
              size="sm"
              variant="outline"
              disabled={Boolean(pending || unavailable)}
              onClick={startEditing}
            >
              Edit
            </Button>
          </>
        )
      }
    >
      {unavailable && (
        <p className="text-sm text-muted-foreground">{unavailable}</p>
      )}
      {!editor && (
        <>
          <RuntimeSettingsSummary
            service={service}
            current={current}
            currentMounts={currentMounts}
            volumes={environment.volumes}
            settings={saved.settings}
          />
          {saved.settings && (
            <p role="status" className="text-sm text-muted-foreground">
              Use Redeploy to review and apply the saved changes.
            </p>
          )}
          {error && (
            <p role="alert" className="text-sm text-destructive">
              {error}
            </p>
          )}
        </>
      )}
      {editor && (
        <ResourceForm open onOpenChange={closeEditor}>
          <form
            aria-label="Runtime & image settings"
            aria-busy={pending === "save"}
            className="space-y-4"
            onSubmit={(event) => {
              event.preventDefault();
              if (dirty) void persist("save");
            }}
          >
            <p className="text-sm text-muted-foreground">
              Enter the settings you want to change. Save now, then use Redeploy
              to review and apply them.
            </p>
            <fieldset
              disabled={Boolean(pending || unavailable || stale)}
              className="min-w-0 space-y-3"
            >
              <PostgresRuntimeSettingsFields
                draft={draft}
                current={
                  current
                    ? {
                        ...current,
                        image: service.image || current.image,
                        command: service.command,
                      }
                    : {
                        image: service.image,
                        cpus: Number(service.resources.cpus),
                        memory: service.resources.mem || "Unlimited",
                        command: service.command,
                      }
                }
                disabled={Boolean(pending || unavailable || stale)}
                onEdit={edit}
              />
              <PostgresVolumeFields
                inventory={inventory}
                current={currentMounts}
                dataVolumeId={
                  current?.mounts.find((mount) => mount.kind === "data")
                    ?.volume_id
                }
                draft={mountDraft}
                onEdit={(next) => {
                  setMountDraft(next);
                  setError("");
                }}
              />
            </fieldset>
            {stale && !pending && (
              <p role="alert" className="text-sm text-destructive">
                The saved settings changed while editing. Cancel and reopen the
                editor to load them.
              </p>
            )}
            {error && (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            )}
            <FormDirty.Provider value={dirty}>
              <ResourceFormFooter>
                <Button
                  type="button"
                  variant="outline"
                  disabled={Boolean(pending)}
                  onClick={closeEditor}
                >
                  Cancel
                </Button>
                <Button
                  type="submit"
                  disabled={!dirty || Boolean(pending || unavailable || stale)}
                >
                  {pending === "save" ? "Saving…" : "Save settings"}
                </Button>
              </ResourceFormFooter>
            </FormDirty.Provider>
          </form>
        </ResourceForm>
      )}
    </ResourcePanel>
  );
}

function RuntimeSettingsSummary({
  service,
  current,
  currentMounts,
  volumes,
  settings,
}: {
  service: Service;
  current: BackingPostgresRuntimeSettings["current"];
  currentMounts: Mounts;
  volumes: Volume[];
  settings: Settings;
}) {
  const volumeNames = new Map(volumes.map(({ id, slug }) => [id, slug]));
  const health = service.healthcheck;
  const [sharedMemory, ...healthFields] = numericFields;
  const pendingSharedMemory = settings?.[sharedMemory.key];
  const healthFallback = {
    health_interval_seconds: health?.interval || "Default",
    health_timeout_seconds: health?.timeout || "Default",
    health_start_period_seconds: health?.startPeriod || "Default",
    health_retries: health?.retries || "Default",
  };
  const groups: {
    title: string;
    rows: { label: string; active: ReactNode; next?: ReactNode }[];
  }[] = [
    {
      title: "Image & resources",
      rows: [
        {
          label: "Image",
          active:
            current?.image.startsWith("sha256:") &&
            service.image &&
            !service.image.startsWith("sha256:") ? (
              <>
                <div>Configured · {imageReferenceLabel(service.image)}</div>
                <CompactReference
                  value={current.image}
                  label="Running image ID"
                  short={compactDigest(current.image)}
                />
              </>
            ) : (
              runtimeImage(
                current?.image || service.image,
                "current image reference",
              )
            ),
          next:
            settings?.image &&
            runtimeImage(settings.image, "pending image reference"),
        },
        {
          label: "CPU limit",
          active: cpuLimit(current?.cpus ?? Number(service.resources.cpus)),
          next:
            settings?.cpus === undefined ? undefined : cpuLimit(settings.cpus),
        },
        {
          label: "Memory limit",
          active: current
            ? memoryLimit(current.memory_bytes)
            : service.resources.mem || "Unlimited",
          next: settings?.memory === "" ? "Unlimited" : settings?.memory,
        },
        {
          label: sharedMemory.label,
          active: current
            ? overrideNumber(current[sharedMemory.key] ?? 0, sharedMemory.unit)
            : "Unavailable",
          next:
            pendingSharedMemory === undefined
              ? undefined
              : overrideNumber(pendingSharedMemory, sharedMemory.unit),
        },
      ],
    },
    {
      title: "Health check",
      rows: healthFields.map(({ key, label, unit }) => ({
        label,
        active: current
          ? overrideNumber(current[key] ?? 0, unit)
          : healthFallback[key],
        next:
          settings?.[key] === undefined
            ? undefined
            : overrideNumber(settings[key], unit),
      })),
    },
    {
      title: "Startup & configuration",
      rows: [
        {
          label: "Startup command arguments",
          active: runtimeCommand(service.command),
          next: settings?.command && runtimeCommand(settings.command),
        },
        ...configFields.map(({ key, label }) => ({
          label,
          active: current ? runtimeText(current[key]) : "Unavailable",
          next:
            settings?.[key] === undefined
              ? undefined
              : runtimeText(settings[key]),
        })),
      ],
    },
    {
      title: "Storage",
      rows: [
        {
          label: "Additional Volume mounts",
          active: runtimeMounts(currentMounts, volumeNames),
          next:
            settings?.additional_volumes &&
            runtimeMounts(settings.additional_volumes, volumeNames),
        },
      ],
    },
  ];

  return (
    <div className="overflow-hidden rounded-lg border border-border">
      <table
        className="w-full table-fixed text-left text-sm"
        aria-label="PostgreSQL runtime settings"
      >
        <thead className="border-b border-border bg-muted/40 text-xs">
          <tr>
            <th scope="col" className="w-[32%] p-2 sm:px-3">
              Setting
            </th>
            <th scope="col" className="p-2 sm:px-3">
              Current
            </th>
            {settings && (
              <th scope="col" className="p-2 sm:px-3">
                Pending changes
              </th>
            )}
          </tr>
        </thead>
        {groups.map(({ title, rows }) => (
          <tbody
            key={title}
            className="divide-y divide-border border-b border-border last:border-b-0"
          >
            <tr>
              <th
                scope="rowgroup"
                colSpan={settings ? 3 : 2}
                className="bg-muted/25 px-2 py-1.5 text-xs font-semibold text-muted-foreground sm:px-3"
              >
                {title}
              </th>
            </tr>
            {rows.map(({ label, active, next }) => (
              <tr key={label} className="align-top">
                <th scope="row" className="break-words p-2 font-medium sm:px-3">
                  {label}
                </th>
                <td className="break-words p-2 sm:px-3">{active}</td>
                {settings && (
                  <td
                    className={
                      next === undefined
                        ? "p-2 text-muted-foreground sm:px-3"
                        : "break-words bg-accent/40 p-2 sm:px-3"
                    }
                  >
                    {next ?? (
                      <>
                        <span className="sr-only">Unchanged</span>
                        <span aria-hidden="true">—</span>
                      </>
                    )}
                  </td>
                )}
              </tr>
            ))}
          </tbody>
        ))}
      </table>
    </div>
  );
}

function cpuLimit(cpus: number) {
  return cpus === 0 ? "Unlimited" : `${cpus} ${cpus === 1 ? "core" : "cores"}`;
}

function overrideNumber(value: number, unit: string) {
  return value === 0 ? "Default" : unit ? `${value} ${unit}` : String(value);
}

function runtimeImage(image: string, label: string) {
  if (!image) return "Unavailable";
  return (
    <>
      <code className="block break-all text-xs">
        {imageReferenceLabel(image)}
      </code>
      {isDigestReference(image) && (
        <CompactReference
          value={image}
          label={label}
          short={compactDigest(image)}
          hideLabel
        />
      )}
    </>
  );
}

function runtimeText(value?: string) {
  return value ? (
    <pre
      className="max-h-40 overflow-auto whitespace-pre-wrap break-words rounded bg-muted/40 p-2 text-xs"
      tabIndex={0}
    >
      {value}
    </pre>
  ) : (
    "No override"
  );
}

function runtimeCommand(command: string[]) {
  return runtimeText(command.length ? JSON.stringify(command) : undefined);
}

function runtimeMounts(
  mounts: Mounts,
  volumeNames: ReadonlyMap<string, string>,
) {
  if (!mounts.length) return "None";
  return (
    <ul className="space-y-2">
      {mounts.map(({ volume_id, target, read_only }) => (
        <li key={target}>
          <div className="break-words">
            {volumeNames.get(volume_id) ?? volume_id}
          </div>
          <code className="block break-all text-xs">{target}</code>
          <div className="text-xs text-muted-foreground">
            {read_only ? "Read-only" : "Read/write"}
          </div>
        </li>
      ))}
    </ul>
  );
}
