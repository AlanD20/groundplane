const digestReference = /(?:^|@)((sha256:|sha-)[a-f0-9]{64})$/i;

/** Require a tag in the recorded reference, ignoring a registry port and digest. */
export function recordedImageTag(value: string) {
  const [name, digest] = value.split("@");
  if (digest !== undefined && !digestReference.test(digest)) return undefined;
  if (digestReference.test(name)) return undefined;
  const colon = name.lastIndexOf(":");
  if (colon <= name.lastIndexOf("/")) return undefined;
  const tag = name.slice(colon + 1);
  return /^[\w][\w.-]{0,127}$/.test(tag) ? tag : undefined;
}

export function imageReferenceLabel(value: string, tagOnly = false) {
  const tag = recordedImageTag(value);
  if (tag) return tagOnly ? tag : value.split("@", 1)[0];
  const digest = digestReference.exec(value);
  if (!digest) return value;
  const repository = value.includes("@") ? value.split("@", 1)[0] : "";
  if (repository && !tagOnly) return `${repository} · Pinned`;
  return `Pinned · ${digest[1].slice(0, digest[2].length + 12)}`;
}
