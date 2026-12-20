import { useEffect, useId, useState, type ChangeEvent } from "react";
import {
  Check,
  Download,
  FileArchive,
  FileCode2,
  FolderOpen,
  RefreshCw,
  Upload,
  X,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { cn } from "@/lib/utils";
import {
  blueprintRootCandidates,
  exportBlueprintFile,
  openBlueprintFile,
  readBlueprintFiles,
  type BlueprintBundleFile,
  type BlueprintExportFormat,
  type BlueprintFileDocument,
  type BlueprintFileScope,
  type BlueprintFileSource,
} from "./blueprint-files";

type BlueprintFileActionsProps = {
  saved: BlueprintFileDocument | null;
  draft?: BlueprintFileDocument;
  dirty: boolean;
  disabled?: boolean;
  scope: BlueprintFileScope;
  onImport?: (document: BlueprintFileDocument) => void;
  onRefresh: () => void | Promise<void>;
};

const pickers = [
  {
    source: "files",
    label: "YAML file",
    detail: ".yaml, .yml",
    icon: FileCode2,
  },
  {
    source: "folder",
    label: "Folder",
    detail: "Bundle directory",
    icon: FolderOpen,
  },
  { source: "zip", label: "ZIP archive", detail: ".zip", icon: FileArchive },
  {
    source: "tar",
    label: "TAR archive",
    detail: ".tar, .tar.gz, .tgz",
    icon: FileArchive,
  },
] as const;

const exportFormats: BlueprintExportFormat[] = ["yaml", "zip", "tar"];
const messageFrom = (cause: unknown, fallback: string) =>
  cause instanceof Error ? cause.message : fallback;

type ImportSelection = {
  files: BlueprintBundleFile[];
  candidates: string[];
  rootPath: string;
};

function BlueprintFileImport({
  preferredRoot,
  scope,
  dirty,
  disabled,
  onImport,
}: {
  preferredRoot?: string;
  scope: BlueprintFileScope;
  dirty: boolean;
  disabled: boolean;
  onImport: NonNullable<BlueprintFileActionsProps["onImport"]>;
}) {
  const rootId = useId();
  const [selection, setSelection] = useState<ImportSelection | null>(null);
  const [preview, setPreview] = useState<{
    selection: ImportSelection;
    draft?: BlueprintFileDocument;
    error?: string;
  }>();
  const [reading, setReading] = useState(false);
  const [error, setError] = useState("");
  const selectedPreview =
    preview?.selection === selection ? preview : undefined;
  const checking = !!selection?.rootPath && !selectedPreview;
  const environment = scope === "environment";

  useEffect(() => {
    if (!selection?.rootPath) return;
    let active = true;
    void openBlueprintFile(selection.files, selection.rootPath, scope).then(
      (draft) => {
        if (active) setPreview({ selection, draft });
      },
      (cause) => {
        if (active)
          setPreview({
            selection,
            error: messageFrom(cause, "Could not read the root YAML."),
          });
      },
    );
    return () => {
      active = false;
    };
  }, [scope, selection]);

  async function receive(
    event: ChangeEvent<HTMLInputElement>,
    source: BlueprintFileSource,
  ) {
    const selected = Array.from(event.currentTarget.files ?? []);
    event.currentTarget.value = "";
    if (!selected.length) return;

    setSelection(null);
    setPreview(undefined);
    setError("");
    setReading(true);
    try {
      const files = await readBlueprintFiles(selected, source);
      const candidates = blueprintRootCandidates(files);
      if (!candidates.length) throw new Error("No YAML files found.");
      const rootPath =
        candidates.find((path) => path === preferredRoot) ??
        (candidates.length === 1 ? candidates[0] : "");
      setSelection({ files, candidates, rootPath });
    } catch (cause) {
      setError(messageFrom(cause, "Could not read the selected files."));
    } finally {
      setReading(false);
    }
  }

  function accept() {
    if (!selectedPreview?.draft || disabled) return;
    try {
      onImport(selectedPreview.draft);
    } catch (cause) {
      setError(messageFrom(cause, "Could not open the Blueprint draft."));
    }
  }

  return (
    <div className="space-y-3" aria-busy={reading || checking}>
      <p className="text-sm text-muted-foreground">
        {environment
          ? "Open YAML or a bundle as a local draft. Review the draft before applying."
          : "Open a single Blueprint YAML document as a local draft."}
      </p>
      <div className="grid grid-cols-2 gap-2 lg:grid-cols-4">
        {pickers.map(({ source, label, detail, icon: Icon }) => {
          const inactive = disabled || reading;
          const multi =
            source === "folder" || (source === "files" && environment);
          return (
            <label
              key={source}
              className={cn(
                "flex min-w-0 items-center gap-2 rounded-lg border border-border bg-background p-3 focus-within:ring-2 focus-within:ring-ring",
                inactive ? "opacity-50" : "cursor-pointer hover:border-primary",
              )}
            >
              <Icon className="size-4 shrink-0 text-primary" aria-hidden />
              <span className="min-w-0 text-sm font-medium">
                {source === "files" && environment ? "YAML or files" : label}
                <small className="block text-xs font-normal text-muted-foreground">
                  {source === "files" && environment
                    ? "Root and companions"
                    : detail}
                </small>
              </span>
              <input
                type="file"
                className="sr-only"
                disabled={inactive}
                multiple={multi}
                {...(source === "folder" ? { webkitdirectory: "" } : {})}
                accept={multi ? undefined : detail.replaceAll(" ", "")}
                onChange={(event) => void receive(event, source)}
              />
            </label>
          );
        })}
      </div>
      {reading && (
        <p role="status" className="text-sm text-muted-foreground">
          Reading files…
        </p>
      )}
      {selection && (
        <div className="space-y-2 border-t border-border pt-3">
          <div className="flex flex-wrap items-end gap-3">
            <div className="min-w-0 flex-1 basis-48 space-y-1">
              <Label htmlFor={rootId}>Root YAML</Label>
              <Select
                id={rootId}
                value={selection.rootPath || null}
                options={selection.candidates.map((path) => ({
                  value: path,
                  label: path,
                }))}
                placeholder="Choose the root Blueprint…"
                disabled={disabled}
                onValueChange={(rootPath) => {
                  setError("");
                  setSelection({ ...selection, rootPath });
                }}
              />
            </div>
            <span className="py-2 text-sm text-muted-foreground">
              {selection.files.length === 1
                ? "1 file"
                : `${selection.files.length} files`}
            </span>
            <Button
              type="button"
              size="sm"
              disabled={disabled || !selectedPreview?.draft}
              onClick={accept}
            >
              {dirty ? "Replace local draft" : "Open as draft"}
            </Button>
          </div>
          {checking && (
            <p role="status" className="text-sm text-muted-foreground">
              Reading root YAML…
            </p>
          )}
          {dirty && selectedPreview?.draft && (
            <p className="text-sm text-muted-foreground">
              Replacing the draft discards its unsaved changes.
            </p>
          )}
        </div>
      )}
      {(error || selectedPreview?.error) && (
        <p
          role="alert"
          className="whitespace-pre-wrap break-words text-sm text-destructive"
        >
          {error || selectedPreview?.error}
        </p>
      )}
    </div>
  );
}

export function BlueprintFileActions({
  saved,
  draft,
  dirty,
  disabled = false,
  scope,
  onImport,
  onRefresh,
}: BlueprintFileActionsProps) {
  const panelId = useId();
  const sourceId = useId();
  const [panel, setPanel] = useState<"import" | "export" | "refresh" | null>(
    null,
  );
  const [source, setSource] = useState("saved");
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const sourceOptions = [
    ...(saved ? [{ value: "saved", label: "Saved Blueprint" }] : []),
    ...(draft ? [{ value: "draft", label: "Local draft" }] : []),
  ];
  const currentSource =
    sourceOptions.find((option) => option.value === source) ?? sourceOptions[0];
  const selected = currentSource?.value === "draft" ? draft : saved;
  const inactive = disabled || busy;

  function changePanel(next: typeof panel) {
    setMessage("");
    setError("");
    setPanel(next === panel ? null : next);
    if (next === "export")
      setSource(draft && (dirty || !saved) ? "draft" : "saved");
  }

  async function refresh() {
    setBusy(true);
    setError("");
    setMessage("");
    try {
      await onRefresh();
      setPanel(null);
    } catch (cause) {
      setError(messageFrom(cause, "Could not refresh the Blueprint."));
    } finally {
      setBusy(false);
    }
  }

  async function save(format: BlueprintExportFormat) {
    if (!selected) return;
    setBusy(true);
    setError("");
    try {
      const { blob, name } = await exportBlueprintFile(selected, format);
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = name;
      link.click();
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
      setPanel(null);
      setMessage(`Exported ${name}.`);
    } catch (cause) {
      setError(messageFrom(cause, "Could not export the Blueprint."));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={inactive}
          onClick={() => {
            if (dirty) changePanel("refresh");
            else void refresh();
          }}
        >
          <RefreshCw /> Refresh
        </Button>
        {onImport && (
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={inactive}
            aria-expanded={panel === "import"}
            aria-controls={panel === "import" ? panelId : undefined}
            onClick={() => changePanel("import")}
          >
            <Upload /> Import
          </Button>
        )}
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={inactive || !sourceOptions.length}
          aria-expanded={panel === "export"}
          aria-controls={panel === "export" ? panelId : undefined}
          onClick={() => changePanel("export")}
        >
          <Download /> Export
        </Button>
        {message && (
          <span
            role="status"
            className="flex min-w-0 items-center gap-1 break-words text-xs text-muted-foreground"
          >
            <Check className="size-3.5 shrink-0" aria-hidden /> {message}
          </span>
        )}
      </div>
      {panel && (
        <section
          id={panelId}
          aria-labelledby={`${panelId}-heading`}
          className="space-y-3 rounded-xl border border-border bg-card p-4"
        >
          <div className="flex items-center justify-between gap-2">
            <h3 id={`${panelId}-heading`} className="font-semibold">
              {panel === "import"
                ? "Import Blueprint"
                : panel === "export"
                  ? "Export Blueprint"
                  : "Refresh Blueprint?"}
            </h3>
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              aria-label="Close Blueprint file actions"
              disabled={busy}
              onClick={() => changePanel(null)}
            >
              <X />
            </Button>
          </div>
          {panel === "import" && onImport && (
            <BlueprintFileImport
              preferredRoot={draft?.rootPath ?? saved?.rootPath}
              scope={scope}
              dirty={dirty}
              disabled={inactive}
              onImport={(document) => {
                onImport(document);
                setPanel(null);
                setMessage(`Opened ${document.rootPath} as a local draft.`);
              }}
            />
          )}
          {panel === "export" && (
            <>
              <div className="flex flex-wrap items-center gap-2">
                <Select
                  id={sourceId}
                  aria-label="Blueprint to export"
                  className="w-44"
                  value={currentSource?.value ?? null}
                  options={sourceOptions}
                  disabled={inactive}
                  onValueChange={setSource}
                />
                {exportFormats.map((format) => (
                  <Button
                    key={format}
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={inactive || !selected}
                    onClick={() => void save(format)}
                  >
                    <Download /> {format.toUpperCase()}
                  </Button>
                ))}
              </div>
              {scope === "environment" && (
                <p className="text-sm text-muted-foreground">
                  {selected?.companions?.length
                    ? "ZIP and TAR include the draft's companion files. YAML exports the root document."
                    : "YAML, ZIP and TAR contain the root document. Supply any referenced companion files when importing."}
                </p>
              )}
            </>
          )}
          {panel === "refresh" && (
            <>
              <p className="text-sm text-muted-foreground">
                Refreshing reloads the saved Blueprint and discards unsaved
                changes.
              </p>
              <div className="flex flex-wrap gap-2">
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={busy}
                  onClick={() => changePanel(null)}
                >
                  Keep editing
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  size="sm"
                  disabled={inactive}
                  onClick={() => void refresh()}
                >
                  Discard and refresh
                </Button>
              </div>
            </>
          )}
        </section>
      )}
      {error && (
        <p role="alert" className="break-words text-sm text-destructive">
          {error}
        </p>
      )}
    </div>
  );
}
