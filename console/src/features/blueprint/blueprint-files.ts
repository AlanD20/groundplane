import { isMap, parseDocument } from "yaml";
import {
  BLUEPRINT_BUNDLE_LIMITS,
  validateBlueprintPath,
  type BlueprintBundleFile,
} from "@/lib/blueprint-bundle";

export type { BlueprintBundleFile } from "@/lib/blueprint-bundle";

export type BlueprintFileDocument = {
  rootPath: string;
  document: string;
  companions?: readonly BlueprintBundleFile[];
};

export type BlueprintFileScope = "environment" | "service" | "backing";
export type BlueprintFileSource = "files" | "folder" | "zip" | "tar";
export type BlueprintExportFormat = "yaml" | "zip" | "tar";

// Archive headers, padding and directories occupy space beyond the file bytes.
const archiveBytes = 2 * 1024 * 1024;
const archiveEntries = BLUEPRINT_BUNDLE_LIMITS.files * 4;
const yamlExtension = /\.ya?ml$/i;
const fileName = (path: string) => path.slice(path.lastIndexOf("/") + 1);

function safePath(path: string) {
  const error = /^[a-z]:/i.test(path)
    ? "Path must be relative and slash-separated."
    : validateBlueprintPath(path);
  if (error)
    throw new Error(`Invalid bundle path ${JSON.stringify(path)}. ${error}`);
  return path;
}

function fileSizes() {
  let count = 0;
  let total = 0;
  return (path: string, size: number) => {
    if (++count > BLUEPRINT_BUNDLE_LIMITS.files)
      throw new Error(
        `Use at most ${BLUEPRINT_BUNDLE_LIMITS.files} files per bundle.`,
      );
    if (
      !Number.isSafeInteger(size) ||
      size < 0 ||
      size > BLUEPRINT_BUNDLE_LIMITS.fileBytes
    )
      throw new Error(
        `File ${path} must be at most ${BLUEPRINT_BUNDLE_LIMITS.fileBytes / 1024} KiB.`,
      );
    if ((total += size) > BLUEPRINT_BUNDLE_LIMITS.totalBytes)
      throw new Error(
        `Use at most ${BLUEPRINT_BUNDLE_LIMITS.totalBytes / 1024} KiB of file content per bundle.`,
      );
  };
}

function archivePaths() {
  const seen = new Set<string>();
  let count = 0;
  return (name: string, directory: boolean) => {
    if (++count > archiveEntries)
      throw new Error("Archive contains too many entries.");
    const path = name.replace(/^(\.\/)+/, "");
    if (directory && (name === "." || (name.startsWith("./") && path === "")))
      return "";
    const normalized = safePath(directory ? path.replace(/\/$/, "") : path);
    if (seen.has(normalized))
      throw new Error(`Duplicate bundle path ${normalized}.`);
    seen.add(normalized);
    return normalized;
  };
}

async function zipFiles(file: File): Promise<BlueprintBundleFile[]> {
  const { unzipSync } = await import("fflate");
  const paths = archivePaths();
  const count = fileSizes();
  const members = new Map<string, { path: string; size: number }>();
  const entries = unzipSync(new Uint8Array(await file.arrayBuffer()), {
    filter: ({ name, attrs, originalSize, size, compression }) => {
      const unixType = attrs >>> 28;
      const directory =
        name.endsWith("/") || unixType === 4 || (attrs & 0x10) !== 0;
      if (unixType !== 0 && unixType !== 4 && unixType !== 8)
        throw new Error(
          `ZIP entry ${name} must be a regular file or directory.`,
        );
      if (directory && originalSize !== 0)
        throw new Error(`ZIP directory ${name} contains file data.`);
      const path = paths(name, directory);
      if (directory) return false;
      if (compression === 0 && size !== originalSize)
        throw new Error(`ZIP file ${path} has an inconsistent size.`);
      count(path, originalSize);
      members.set(name, { path, size: originalSize });
      return true;
    },
  });
  return Array.from(members, ([name, { path, size }]) => {
    const bytes = entries[name];
    if (!bytes || bytes.byteLength !== size)
      throw new Error(`ZIP file ${path} has an inconsistent size.`);
    return { path, content: new File([new Uint8Array(bytes)], fileName(path)) };
  });
}

async function readTarBytes(file: File) {
  if (!/\.(?:tar\.gz|tgz)$/i.test(file.name)) return file.arrayBuffer();
  let size = 0;
  const bounded = file
    .stream()
    .pipeThrough(new DecompressionStream("gzip"))
    .pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          size += chunk.byteLength;
          if (size > archiveBytes)
            throw new Error("Uncompressed TAR archive exceeds 2 MiB.");
          controller.enqueue(chunk);
        },
      }),
    );
  return new Response(bounded).arrayBuffer();
}

async function tarFiles(file: File): Promise<BlueprintBundleFile[]> {
  const { unpackTar } = await import("modern-tar");
  const paths = archivePaths();
  const count = fileSizes();
  const entries = await unpackTar(await readTarBytes(file), {
    strict: true,
    filter: (header) => {
      const directory = header.type === "directory";
      if (!directory && header.type !== "file")
        throw new Error(
          `TAR entry ${header.name} must be a regular file or directory.`,
        );
      const path = paths(header.name, directory);
      if (directory) return false;
      header.name = path;
      count(path, header.size);
      return true;
    },
  });
  return entries.map(({ header, data }) => {
    if (!data || data.byteLength !== header.size)
      throw new Error(`TAR file ${header.name} has an inconsistent size.`);
    return {
      path: header.name,
      content: new File([data], fileName(header.name)),
    };
  });
}

export async function readBlueprintFiles(
  files: File[],
  source: BlueprintFileSource,
): Promise<BlueprintBundleFile[]> {
  if (source === "zip" || source === "tar") {
    const [archive] = files;
    if (files.length !== 1) throw new Error("Select one archive.");
    const extension = source === "zip" ? /\.zip$/i : /\.(?:tar|tar\.gz|tgz)$/i;
    if (!extension.test(archive.name))
      throw new Error(`Select a ${source.toUpperCase()} archive.`);
    if (archive.size > archiveBytes) throw new Error("Archive exceeds 2 MiB.");
    return source === "zip" ? zipFiles(archive) : tarFiles(archive);
  }

  const seen = new Set<string>();
  const count = fileSizes();
  return files.map((content) => {
    const relative = source === "folder" ? content.webkitRelativePath : "";
    const path = safePath(
      relative ? relative.slice(relative.indexOf("/") + 1) : content.name,
    );
    if (seen.has(path)) throw new Error(`Duplicate bundle path ${path}.`);
    seen.add(path);
    count(path, content.size);
    return { path, content };
  });
}

export function blueprintRootCandidates(files: readonly BlueprintBundleFile[]) {
  return files
    .map(({ path }) => path)
    .filter((path) => yamlExtension.test(path))
    .sort();
}

export async function openBlueprintFile(
  files: readonly BlueprintBundleFile[],
  rootPath: string,
  scope: BlueprintFileScope,
): Promise<BlueprintFileDocument> {
  const root = files.find(({ path }) => path === rootPath);
  if (!root || !yamlExtension.test(root.path))
    throw new Error("Select the root YAML file.");
  const companions = files.filter(({ path }) => path !== rootPath);
  if (companions.length && scope !== "environment")
    throw new Error("Select a single YAML file for this Blueprint.");

  const document = new TextDecoder("utf-8", { fatal: true }).decode(
    await root.content.arrayBuffer(),
  );
  const yaml = parseDocument(document);
  if (yaml.errors.length) throw new Error(yaml.errors[0].message);
  if (!isMap(yaml.contents))
    throw new Error("The root YAML must contain a mapping.");

  if (scope === "environment" && yaml.get("kind") !== "environment")
    throw new Error("Select an Environment Blueprint with kind: environment.");
  if (scope === "service") {
    const services = yaml.get("services", true);
    if (
      yaml.contents.items.length !== 1 ||
      !isMap(services) ||
      services.items.length !== 1
    )
      throw new Error(
        "Select a Service Blueprint with exactly one Service under services.",
      );
  }
  return { rootPath, document, companions };
}

export async function exportBlueprintFile(
  { rootPath, document, companions = [] }: BlueprintFileDocument,
  format: BlueprintExportFormat,
): Promise<{ blob: Blob; name: string }> {
  const name = fileName(safePath(rootPath));
  if (format === "yaml")
    return { blob: new Blob([document], { type: "application/yaml" }), name };

  const entries = [
    { path: rootPath, bytes: new TextEncoder().encode(document) },
    ...(await Promise.all(
      companions.map(async ({ path, content }) => ({
        path: safePath(path),
        bytes: new Uint8Array(await content.arrayBuffer()),
      })),
    )),
  ];
  if (new Set(entries.map(({ path }) => path)).size !== entries.length)
    throw new Error("Bundle paths must be unique.");
  const filename = `${name.replace(yamlExtension, "")}.${format}`;

  if (format === "zip") {
    const { zipSync } = await import("fflate");
    const bytes = zipSync(
      Object.fromEntries(entries.map(({ path, bytes }) => [path, bytes])),
    );
    return {
      blob: new Blob([new Uint8Array(bytes)], { type: "application/zip" }),
      name: filename,
    };
  }
  const { packTar } = await import("modern-tar");
  const bytes = await packTar(
    entries.map(({ path, bytes }) => ({
      header: { name: path, size: bytes.byteLength },
      body: bytes,
    })),
  );
  return {
    blob: new Blob([bytes], { type: "application/x-tar" }),
    name: filename,
  };
}
