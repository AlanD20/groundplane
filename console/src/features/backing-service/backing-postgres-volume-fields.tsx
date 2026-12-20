import { Plus, X } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import type { Volume } from "@/features/volume/types";
import type { components } from "@/lib/api.generated";
import type { Mount, Project } from "@/lib/types";
import { newULID } from "@/lib/utils";

type VolumeMount = components["schemas"]["BackingPostgresAdditionalVolume"];
export type PostgresVolumeDraft = (VolumeMount & { id: string })[];

export type PostgresVolumeInventory = {
  mode?: Project["backingConnectionMode"];
  mounts: Mount[];
  volumes: Volume[];
};

export const postgresDataTarget = "/var/lib/postgresql/data";

export function newPostgresVolumeDraft(mounts: VolumeMount[] | undefined) {
  return mounts?.map((mount) => ({ ...mount, id: newULID() }));
}

export function parsePostgresVolumeDraft(draft: PostgresVolumeDraft) {
  return draft.map(({ volume_id, target, read_only }) => {
    const path = target.trim();
    if (!volume_id || !path.startsWith("/")) {
      throw new Error(
        "Choose a Volume and enter an absolute container path for each mount.",
      );
    }
    return { volume_id, target: path, read_only };
  });
}

export function currentPostgresVolumeMounts(
  inventory: PostgresVolumeInventory,
) {
  return inventory.mounts.flatMap((mount) => {
    if (mount.type !== "volume") return [];
    const volume = inventory.volumes.find(
      ({ id, key }) => id === mount.volume || key === mount.volume,
    );
    return volume
      ? [
          {
            volume_id: volume.id,
            target: mount.mount,
            read_only: mount.ro ?? false,
          },
        ]
      : [];
  });
}

export function PostgresVolumeFields({
  inventory,
  current,
  dataVolumeId,
  draft,
  onEdit,
}: {
  inventory: PostgresVolumeInventory;
  current?: VolumeMount[];
  dataVolumeId?: string;
  draft: PostgresVolumeDraft | undefined;
  onEdit: (draft: PostgresVolumeDraft | undefined) => void;
}) {
  const desired = currentPostgresVolumeMounts(inventory);
  const data =
    dataVolumeId ??
    desired.find((mount) => mount.target === postgresDataTarget)?.volume_id;
  const options = inventory.volumes
    .filter((volume) => volume.state === "active" && volume.id !== data)
    .map((volume) => ({ value: volume.id, label: volume.slug }));
  const retained =
    current ?? desired.filter((mount) => mount.target !== postgresDataTarget);
  const canAdd =
    draft !== undefined &&
    draft.length < 16 &&
    draft.every((mount) => mount.volume_id) &&
    options.some(
      ({ value }) => !draft.some((mount) => mount.volume_id === value),
    );

  return (
    <fieldset className="space-y-3 rounded-lg border border-border p-3">
      <legend className="px-1 text-sm font-medium">
        Additional Volume mounts
      </legend>
      <label className="flex items-center gap-2 text-sm">
        <Checkbox
          checked={draft !== undefined}
          onChange={(event) =>
            onEdit(
              event.currentTarget.checked
                ? newPostgresVolumeDraft(retained)
                : undefined,
            )
          }
        />
        Replace additional mounts
      </label>
      {draft !== undefined && (
        <>
          <p className="text-xs text-muted-foreground">
            The replacement uses the mounts listed here. An empty list clears
            all additional mounts.
          </p>
          {draft.map((mount, index) => {
            const choices = options.filter(
              ({ value }) =>
                !draft.some(
                  (other) => other.id !== mount.id && other.volume_id === value,
                ),
            );
            if (
              mount.volume_id &&
              !choices.some(({ value }) => value === mount.volume_id)
            ) {
              choices.push({
                value: mount.volume_id,
                label:
                  inventory.volumes.find(({ id }) => id === mount.volume_id)
                    ?.slug ?? mount.volume_id,
              });
            }
            const edit = (patch: Partial<VolumeMount>) => {
              onEdit(
                draft.map((row) =>
                  row.id === mount.id ? { ...row, ...patch } : row,
                ),
              );
            };

            return (
              <div
                key={mount.id}
                className="grid gap-2 rounded-md border border-border p-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto]"
              >
                <Select
                  aria-label={`Volume for mount ${index + 1}`}
                  placeholder="Select Volume"
                  value={mount.volume_id || null}
                  options={choices}
                  onValueChange={(volume_id) => edit({ volume_id })}
                />
                <Input
                  aria-label={`Container path for mount ${index + 1}`}
                  placeholder="/mnt/data"
                  maxLength={1024}
                  value={mount.target}
                  onChange={(event) =>
                    edit({ target: event.currentTarget.value })
                  }
                />
                <Button
                  type="button"
                  size="icon-sm"
                  variant="ghost"
                  aria-label={`Remove mount ${index + 1}`}
                  onClick={() =>
                    onEdit(draft.filter((row) => row.id !== mount.id))
                  }
                >
                  <X aria-hidden="true" />
                </Button>
                <label className="flex items-center gap-2 text-sm sm:col-span-3">
                  <Checkbox
                    checked={mount.read_only}
                    onChange={(event) =>
                      edit({ read_only: event.currentTarget.checked })
                    }
                  />
                  Read-only
                </label>
              </div>
            );
          })}
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={!canAdd}
            onClick={() =>
              onEdit([
                ...draft,
                { id: newULID(), volume_id: "", target: "", read_only: true },
              ])
            }
          >
            <Plus aria-hidden="true" /> Add mount
          </Button>
        </>
      )}
    </fieldset>
  );
}
