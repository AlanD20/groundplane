import type { EnvironmentEntry } from "@/lib/entry-types";

export type BulkEntryValue = {
  entry: EnvironmentEntry;
  key: string;
  value: string;
};
export type BulkEntryBaseline = Omit<BulkEntryValue, "value"> & {
  value?: string;
};
export type BulkEntryBatch = {
  entries: { key: string; value: string }[];
  secret: boolean;
  encryption?: "age" | "none";
  exposure: string[];
};

export async function loadBulkEntryValues(
  entries: EnvironmentEntry[],
  reveal: (id: string) => Promise<string>,
): Promise<BulkEntryValue[]> {
  const variables = entries.filter(
    (entry) => entry.type === "env" && entry.source.kind !== "entry_ref",
  );
  const values: BulkEntryValue[] = [];
  for (let offset = 0; offset < variables.length; offset += 8) {
    values.push(
      ...(await Promise.all(
        variables.slice(offset, offset + 8).map(async (entry) => ({
          entry,
          key: entry.key!,
          value:
            entry.source.kind === "literal" &&
            !entry.secret &&
            entry.encryption !== "age"
              ? (entry.source.literal ?? "")
              : await reveal(entry.id),
        })),
      )),
    );
  }
  return values;
}

// Existing keys retain their own protection and exposure. Only additions use defaults.
export function planBulkEntryChanges(
  values: { key: string; value: string }[],
  baseline: BulkEntryBaseline[],
  defaults: {
    secret: boolean;
    exposure: string[];
    encryption?: "age" | "none";
  },
  outsideKeys: string[] = [],
) {
  const existing = new Map(baseline.map((item) => [item.key, item]));
  const batches: BulkEntryBatch[] = [];
  const groups = new Map<string, { batch: BulkEntryBatch; bytes: number }>();
  const encoder = new TextEncoder();
  const replacedReferences: string[] = [];
  for (const value of values) {
    const prior = existing.get(value.key);
    if (prior?.entry.source.kind === "entry_ref") {
      throw new Error(
        value.key + " is an Entry reference. Edit its source instead.",
      );
    }
    const encryptionChanged =
      prior &&
      defaults.encryption !== undefined &&
      defaults.encryption !==
        (prior.entry.encryption ?? (prior.entry.secret ? "age" : "none"));
    if (prior?.value === value.value && !encryptionChanged) continue;
    if (!prior && outsideKeys.includes(value.key)) {
      throw new Error(
        `${value.key} belongs to another Service or configuration type. Open its matching bulk editor.`,
      );
    }
    if (prior && prior.entry.source.kind !== "literal")
      replacedReferences.push(value.key);
    const valueBytes = encoder.encode(value.value).length;
    if (valueBytes > 256 * 1024)
      throw new Error(value.key + " exceeds the 256 KiB value limit.");
    const bytes = encoder.encode(value.key).length + valueBytes;
    if (bytes > 1024 * 1024)
      throw new Error("An Entry exceeds the 1 MiB bulk payload limit.");
    const secret = prior?.entry.secret ?? defaults.secret;
    const exposure = prior?.entry.exposure ?? defaults.exposure;
    const group = JSON.stringify([secret, ...[...exposure].sort()]);
    let active = groups.get(group);
    if (
      !active ||
      active.batch.entries.length >= 200 ||
      active.bytes + bytes > 1024 * 1024
    ) {
      const batch = {
        entries: [],
        secret,
        exposure: [...exposure],
        ...(defaults.encryption === undefined
          ? {}
          : { encryption: defaults.encryption }),
      };
      active = { batch, bytes: 0 };
      groups.set(group, active);
      batches.push(batch);
    }
    active.batch.entries.push(value);
    active.bytes += bytes;
  }
  return { batches, replacedReferences };
}
