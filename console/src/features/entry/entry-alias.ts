import {
  backupConnectorEntryGrant,
  referencesEntryGrant,
  tunnelEntryGrant,
  type EnvironmentEntry,
} from "@/lib/entry-types";

export function isAliasSource(entry: EnvironmentEntry): boolean {
  return (
    entry.type === "env" &&
    !!entry.key &&
    entry.source.kind === "literal" &&
    !entry.exposure.includes(backupConnectorEntryGrant) &&
    !entry.exposure.includes(tunnelEntryGrant)
  );
}

export function aliasDependents(
  entries: EnvironmentEntry[],
  entry: EnvironmentEntry,
) {
  if (!entry.key || entry.type !== "env") return [];
  return entries.filter(
    (candidate) =>
      candidate.source.kind === "entry_ref" &&
      candidate.source.entryRef === entry.key,
  );
}

export function coversAliasExposure(
  source: string[],
  alias: string[],
): boolean {
  if (
    !alias.length ||
    alias.some(
      (grant) =>
        grant === referencesEntryGrant ||
        grant === backupConnectorEntryGrant ||
        grant === tunnelEntryGrant,
    )
  )
    return false;
  return (
    (source.length === 1 &&
      (source[0] === "all" || source[0] === referencesEntryGrant)) ||
    alias.every((grant) => source.includes(grant))
  );
}
