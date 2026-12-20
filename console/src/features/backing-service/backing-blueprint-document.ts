import { isMap, isScalar, parseDocument, visit } from "yaml";
import { BLUEPRINT_BUNDLE_LIMITS } from "@/lib/blueprint-bundle";
import type { Environment, Project, Service } from "@/lib/types";
import {
  configFields,
  emptyPostgresRuntimeDraft,
  numericFields,
  parsePostgresRuntimeSettings,
  type PostgresRuntimeSettings,
} from "./backing-postgres-runtime-settings";

type Mapping = Record<string, unknown>;
type BackingBlueprintDocument = {
  kind: "backing";
  schema: 1;
  metadata: { name: string; project: string; label: string };
  backing: Mapping;
};

const dataTarget = "/var/lib/postgresql/data";
const managedConfigArgument = "config_file=/etc/groundplane/postgresql.conf";

const editableFields = new Set<string>([
  "image",
  "cpus",
  "mem_limit",
  "command",
  "additional_volumes",
  ...numericFields.map(({ key }) => key),
  ...configFields.map(({ key }) => key),
]);

export function projectBackingBlueprint(
  project: Project,
  environment: Environment,
  service: Service,
): BackingBlueprintDocument {
  const postgres16 =
    service.adapter === "postgres" && service.adapterVersion === "16";
  const health = service.healthcheck;
  const healthTiming = {
    health_interval_seconds: seconds(health?.interval),
    health_timeout_seconds: seconds(health?.timeout),
    health_start_period_seconds: seconds(health?.startPeriod),
    health_retries: health?.retries ?? 0,
  };
  const additionalVolumes = service.mounts.flatMap((mount) => {
    if (mount.type !== "volume" || (postgres16 && mount.mount === dataTarget))
      return [];
    const volume = environment.volumes.find(
      ({ id, key }) => id === mount.volume || key === mount.volume,
    );
    return volume
      ? [
          {
            volume: volume.slug,
            target: mount.mount,
            read_only: mount.ro ?? false,
          },
        ]
      : [];
  });

  return {
    kind: "backing",
    schema: 1,
    metadata: {
      name: service.name,
      project: project.slug,
      label: project.name,
    },
    backing: {
      adapter: service.adapter,
      adapter_version: service.adapterVersion,
      connection_mode: project.backingConnectionMode,
      authentication: service.authentication || undefined,
      prefix: service.prefix,
      image: service.image,
      cpus: Number(service.resources.cpus),
      mem_limit: service.resources.mem,
      command:
        service.adapter === "custom" ||
        (postgres16 && !service.command.includes(managedConfigArgument))
          ? service.command
          : undefined,
      ...(postgres16 && {
        shm_size_mib: desiredSharedMemoryMiB(service),
        ...healthTiming,
        additional_volumes: additionalVolumes,
      }),
      restart: service.restart,
      replicas: service.replicas,
      healthcheck: health
        ? {
            test: health.test,
            disable: health.disable || undefined,
            interval:
              !postgres16 || healthTiming.health_interval_seconds === undefined
                ? health.interval || undefined
                : undefined,
            timeout:
              !postgres16 || healthTiming.health_timeout_seconds === undefined
                ? health.timeout || undefined
                : undefined,
            start_period:
              !postgres16 ||
              healthTiming.health_start_period_seconds === undefined
                ? health.startPeriod || undefined
                : undefined,
            start_interval: health.startInterval || undefined,
            retries: !postgres16 ? health.retries || undefined : undefined,
          }
        : undefined,
      mounts:
        service.adapter === "custom" && additionalVolumes.length
          ? additionalVolumes
          : undefined,
      hooks: service.hooks,
    },
  };
}

function seconds(duration: string | undefined) {
  if (!duration) return 0;
  const match = /^(?:(\d+)m)?(?:(\d+)s)?$/.exec(duration);
  return match ? 60 * Number(match[1] ?? 0) + Number(match[2] ?? 0) : undefined;
}

function desiredSharedMemoryMiB(service: Service) {
  if (!service.nativeCompose) return undefined;
  const yaml = parseDocument(service.nativeCompose);
  if (yaml.errors.length || yaml.warnings.length) return undefined;
  const value = yaml.getIn(["services", service.name, "shm_size"]);
  if (value === undefined) return 0;
  if (typeof value !== "string" && typeof value !== "number") return undefined;
  const match = /^(\d+)([mg])?(?:i?b)?$/i.exec(String(value));
  if (!match) return undefined;
  const count = Number(match[1]);
  const unit = match[2]?.toLowerCase();
  const mib =
    unit === "m" ? count : unit === "g" ? count * 1024 : count / 1024 ** 2;
  return Number.isSafeInteger(mib) && mib <= 65536 ? mib : undefined;
}

function mapping(value: unknown, path: string): Mapping {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw new Error(`${path} must be a YAML mapping.`);
  }
  return value as Mapping;
}

function readProjection(source: string) {
  if (
    new TextEncoder().encode(source).length > BLUEPRINT_BUNDLE_LIMITS.fileBytes
  ) {
    throw new Error(
      `Use a Blueprint of at most ${BLUEPRINT_BUNDLE_LIMITS.fileBytes / 1024} KiB.`,
    );
  }
  const document = parseDocument(source, { schema: "core", merge: false });
  const issue = document.errors[0] ?? document.warnings[0];
  if (issue) {
    const line = issue.linePos?.[0]?.line;
    throw new Error(
      `Use one valid YAML document with unique keys.${line ? ` Check line ${line}.` : ""}`,
    );
  }
  if (!isMap(document.contents))
    throw new Error("Use a Backing Blueprint mapping.");
  visit(document, {
    Alias() {
      throw new Error("Use literal YAML values for this Blueprint.");
    },
    Pair(_index, pair) {
      if (!isScalar(pair.key) || typeof pair.key.value !== "string") {
        throw new Error("Use string keys in each YAML mapping.");
      }
    },
  });
  return mapping(document.toJS({ maxAliasCount: 0 }), "Blueprint");
}

function sameValue(before: unknown, after: unknown): boolean {
  if (before === after) return true;
  if (Array.isArray(before) && Array.isArray(after)) {
    return (
      before.length === after.length &&
      before.every((value, index) => sameValue(value, after[index]))
    );
  }
  if (
    !before ||
    !after ||
    typeof before !== "object" ||
    typeof after !== "object" ||
    Array.isArray(before) ||
    Array.isArray(after)
  ) {
    return false;
  }
  const left = before as Mapping;
  const right = after as Mapping;
  const keys = Object.keys(left);
  return (
    keys.length === Object.keys(right).length &&
    keys.every(
      (key) => Object.hasOwn(right, key) && sameValue(left[key], right[key]),
    )
  );
}

function requireUnchanged(
  before: Mapping,
  after: Mapping,
  editable: ReadonlySet<string> = new Set(),
  path = "",
) {
  for (const key of new Set([...Object.keys(before), ...Object.keys(after)])) {
    if (!editable.has(key) && !sameValue(before[key], after[key])) {
      throw new Error(`Keep ${path}${key} as shown in the saved Blueprint.`);
    }
  }
}

export function backingBlueprintChanges(
  source: string,
  savedSource: string,
  environment: Environment,
  service: Service,
): PostgresRuntimeSettings {
  if (service.adapter !== "postgres" || service.adapterVersion !== "16") {
    throw new Error("Blueprint editing is available for PostgreSQL 16.");
  }
  const saved = readProjection(savedSource);
  const proposed = readProjection(source);
  requireUnchanged(saved, proposed, new Set(["backing"]));
  const before = mapping(saved.backing, "backing");
  const after = mapping(proposed.backing, "backing");
  requireUnchanged(before, after, editableFields, "backing.");
  const changed = (key: string) =>
    Object.hasOwn(after, key) && !sameValue(before[key], after[key]);
  const draft = { ...emptyPostgresRuntimeDraft };

  if (changed("image")) {
    if (typeof after.image !== "string" || !after.image.trim()) {
      throw new Error("Use a pinned PostgreSQL 16 image in backing.image.");
    }
    draft.image = after.image;
  }
  if (changed("cpus")) {
    if (typeof after.cpus !== "number")
      throw new Error("Use a number in backing.cpus.");
    draft.cpus = String(after.cpus);
  }
  if (changed("mem_limit")) {
    if (
      typeof after.mem_limit !== "string" ||
      (after.mem_limit !== "" && !after.mem_limit.trim())
    ) {
      throw new Error(
        "Use a memory size or an empty string in backing.mem_limit.",
      );
    }
    draft.memory = after.mem_limit;
    draft.memoryUnlimited = after.mem_limit === "";
  }
  if (changed("command")) {
    if (
      !Array.isArray(after.command) ||
      after.command.some((argument) => typeof argument !== "string")
    )
      throw new Error("Use an argument list in backing.command.");
    draft.command = after.command.length
      ? { mode: "replace", values: after.command }
      : { mode: "clear" };
  }
  for (const { key } of numericFields) {
    if (!changed(key)) continue;
    if (typeof after[key] !== "number")
      throw new Error(`Use a number in backing.${key}.`);
    draft[key] = String(after[key]);
  }
  for (const { key } of configFields) {
    if (!changed(key)) continue;
    const value = after[key];
    if (typeof value !== "string")
      throw new Error(`Use text in backing.${key}.`);
    draft[key] = value;
  }
  const changes = parsePostgresRuntimeSettings(draft);
  if (changed("additional_volumes")) {
    changes.additional_volumes = additionalVolumeChanges(
      after.additional_volumes,
      environment,
      service,
    );
  }
  if (!Object.keys(changes).length) {
    throw new Error(
      "Change a PostgreSQL runtime setting before requesting review.",
    );
  }
  return changes;
}

function additionalVolumeChanges(
  value: unknown,
  environment: Environment,
  service: Service,
) {
  if (!Array.isArray(value) || value.length > 16) {
    throw new Error(
      "Use a list of up to 16 mounts in backing.additional_volumes.",
    );
  }
  const data = service.mounts.find(
    (mount) => mount.type === "volume" && mount.mount === dataTarget,
  );
  const dataVolume = data?.type === "volume" && data.volume;
  if (
    !dataVolume ||
    !service.mounts.every(
      (mount) =>
        mount.type === "volume" &&
        environment.volumes.some(
          ({ id, key }) => id === mount.volume || key === mount.volume,
        ),
    )
  ) {
    throw new Error(
      "Refresh the Backing Blueprint to verify its current Volume mounts.",
    );
  }
  const selectedVolumes = new Set<string>();
  const selectedTargets = new Set<string>();

  return value.map((item) => {
    const mount = mapping(item, "Additional Volume mount");
    const { volume, target, read_only } = mount;
    if (
      Object.keys(mount).length !== 3 ||
      typeof volume !== "string" ||
      typeof target !== "string" ||
      typeof read_only !== "boolean"
    ) {
      throw new Error(
        "Give each additional mount a Volume slug, target path and read_only boolean.",
      );
    }
    const backingVolume = environment.volumes.find(
      ({ slug, state }) => slug === volume && state === "active",
    );
    if (
      !backingVolume ||
      backingVolume.id === dataVolume ||
      backingVolume.key === dataVolume
    ) {
      throw new Error(
        "Choose an active additional Volume owned by this Backing Service.",
      );
    }
    if (
      !target.startsWith("/") ||
      target === dataTarget ||
      selectedTargets.has(target) ||
      selectedVolumes.has(backingVolume.id)
    ) {
      throw new Error(
        "Use a distinct Volume and absolute container path for each additional mount.",
      );
    }
    selectedVolumes.add(backingVolume.id);
    selectedTargets.add(target);
    return { volume_id: backingVolume.id, target, read_only };
  });
}
