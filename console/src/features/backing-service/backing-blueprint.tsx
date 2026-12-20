import { useEffect, useId, useMemo, useRef, useState } from "react";
import { ArrowRight, FileCode2, Pencil, RotateCcw } from "lucide-react";
import { stringify } from "yaml";
import { FormActions, FormDirty } from "@/components/common/form-actions";
import { ResourcePanel } from "@/components/common/resource-panel";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { CodeEditor } from "@/components/ui/code-editor";
import { BlueprintFileActions } from "@/features/blueprint/blueprint-file-actions";
import type { BlueprintFileDocument } from "@/features/blueprint/blueprint-files";
import { useStore } from "@/lib/store";
import type { Environment, Project, Service } from "@/lib/types";
import {
  backingBlueprintChanges,
  projectBackingBlueprint,
} from "./backing-blueprint-document";
import {
  ReviewedPostgresRuntimeChange,
  reviewRuntimeChange,
  type ReviewedRuntimeChange,
} from "./backing-postgres-runtime-change";

type Props = { g: Project; env: Environment; svc: Service };

export function BackingBlueprint(props: Props) {
  return (
    <BackingBlueprintWorkspace
      key={`${props.g.id}/${props.env.id}/${props.svc.id}`}
      {...props}
    />
  );
}

function BackingBlueprintWorkspace({ g, env, svc }: Props) {
  const { refreshBackingService } = useStore();
  const editorId = useId();
  const [draft, setDraft] = useState<
    BlueprintFileDocument & { base: string }
  >();
  const [maintenance, setMaintenance] = useState(false);
  const [reviewed, setReviewed] = useState<ReviewedRuntimeChange>();
  const [error, setError] = useState("");
  const [pending, setPending] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const [taskId, setTaskId] = useState("");
  const active = useRef<AbortController | null>(null);
  const replay = useRef(new Map<string, string>());
  const reviewRegion = useRef<HTMLDivElement>(null);
  const supported = svc.adapter === "postgres" && svc.adapterVersion === "16";
  const readOnlyReason = !supported
    ? "Blueprint editing is available for PostgreSQL 16."
    : g.deletionTaskId || env.deletionTaskId
      ? "This Backing Service is being deleted."
      : env.provisioningState !== "ready"
        ? "Editing becomes available after Backing Service provisioning succeeds."
        : svc.runtimeIntent !== "running"
          ? "Start this Backing Service before reviewing a runtime change."
          : undefined;
  const saved = useMemo<BlueprintFileDocument>(
    () => ({
      rootPath: `${svc.name}.yaml`,
      document: stringify(projectBackingBlueprint(g, env, svc), {
        lineWidth: 100,
      }),
    }),
    [g, env, svc],
  );
  const busy = pending || refreshing;
  const dirty = Boolean(
    draft && (draft.document !== draft.base || maintenance),
  );
  const stale = Boolean(draft && draft.base !== saved.document);
  const unavailable = stale
    ? "Saved settings changed. Refresh the Blueprint and review a new draft."
    : readOnlyReason;

  useEffect(() => () => active.current?.abort(), []);
  useEffect(() => {
    if (!reviewed) return;
    reviewRegion.current?.focus({ preventScroll: true });
    reviewRegion.current?.scrollIntoView({ block: "start" });
  }, [reviewed]);

  function discard() {
    active.current?.abort();
    active.current = null;
    setPending(false);
    setDraft(undefined);
    setReviewed(undefined);
    setMaintenance(false);
    setError("");
  }

  function refresh() {
    return refreshBackingService(g.id, env.id);
  }

  function importDraft(file: BlueprintFileDocument) {
    if (readOnlyReason) throw new Error(readOnlyReason);
    setDraft({ ...file, base: saved.document });
    setMaintenance(false);
    setError("");
  }

  async function reviewChanges() {
    if (!draft || unavailable || busy || active.current) return;
    setError("");
    let settings;
    try {
      settings = backingBlueprintChanges(draft.document, draft.base, env, svc);
      if (g.backingConnectionMode === "direct" && !maintenance) {
        throw new Error(
          "Acknowledge the maintenance window to review a Direct cutover.",
        );
      }
    } catch (failure) {
      setError(
        failure instanceof Error
          ? failure.message
          : "Check the Blueprint settings.",
      );
      return;
    }

    const request = new AbortController();
    active.current = request;
    setPending(true);
    try {
      const result = await reviewRuntimeChange(
        {
          projectId: g.id,
          environmentId: env.id,
          serviceId: svc.id,
          mode: g.backingConnectionMode,
        },
        { ...settings, maintenance },
        request.signal,
      );
      if (!request.signal.aborted) setReviewed(result);
    } catch (failure) {
      if (!request.signal.aborted) {
        setError(
          failure instanceof Error
            ? failure.message
            : "Unable to review the runtime change.",
        );
      }
    } finally {
      if (active.current === request) {
        active.current = null;
        setPending(false);
      }
    }
  }

  return (
    <section className="space-y-4" aria-label="Backing Blueprint">
      {!reviewed && (
        <div className="flex flex-wrap items-start justify-between gap-3">
          <BlueprintFileActions
            saved={saved}
            draft={draft}
            dirty={dirty}
            disabled={busy}
            scope="backing"
            onImport={readOnlyReason ? undefined : importDraft}
            onRefresh={async () => {
              setRefreshing(true);
              try {
                await refresh();
                discard();
              } finally {
                setRefreshing(false);
              }
            }}
          />
          {!draft && supported && (
            <Button
              type="button"
              size="sm"
              disabled={busy || Boolean(readOnlyReason)}
              onClick={() => setDraft({ ...saved, base: saved.document })}
            >
              <Pencil /> Edit Blueprint
            </Button>
          )}
        </div>
      )}
      <ResourcePanel
        title={
          <span className="inline-flex items-center gap-2">
            <FileCode2 className="size-4 text-primary" aria-hidden />
            {reviewed
              ? "Review Blueprint"
              : draft
                ? "Blueprint draft"
                : "Saved Blueprint"}
          </span>
        }
      >
        {!reviewed && taskId && (
          <p role="status" className="text-sm text-muted-foreground">
            Runtime change Task accepted. <TaskLink taskId={taskId} />
          </p>
        )}
        {!reviewed && (unavailable || !draft) && (
          <p
            role={stale ? "alert" : undefined}
            className="text-sm text-muted-foreground"
          >
            {unavailable ??
              "Review a replacement of the PostgreSQL primary before applying runtime changes."}
          </p>
        )}
        {reviewed ? (
          <div
            ref={reviewRegion}
            tabIndex={-1}
            className="scroll-mt-24 outline-none"
          >
            <FormDirty.Provider value={dirty}>
              <ReviewedPostgresRuntimeChange
                key={reviewed.response.review_id}
                reviewed={reviewed}
                project={g}
                volumes={env.volumes}
                unavailable={unavailable}
                replay={replay.current}
                onClose={() => setReviewed(undefined)}
                onAccepted={(id) => {
                  setTaskId(id);
                  setDraft(undefined);
                  setMaintenance(false);
                }}
                onSettled={refresh}
              />
            </FormDirty.Provider>
          </div>
        ) : draft ? (
          <form
            className="space-y-4"
            onSubmit={(event) => {
              event.preventDefault();
              void reviewChanges();
            }}
          >
            <p className="text-sm text-muted-foreground">
              Edit image, CPU, memory, command, additional Volumes, and
              PostgreSQL tuning. Omitted runtime fields keep their saved
              settings. Use zero to reset numeric overrides, empty text to clear
              memory or tuning, and an empty list to clear the command or
              additional mounts.
            </p>
            <details className="rounded-lg border border-border px-3 py-2 text-sm">
              <summary className="cursor-pointer font-medium">
                PostgreSQL tuning and Volume fields
              </summary>
              <div className="space-y-2 pt-2 text-muted-foreground">
                <p>
                  Add <code>parameters</code> or <code>config_file</code> under{" "}
                  <code>backing</code> as YAML text with one setting per line. A
                  Controller review shows the current and proposed
                  configuration. Keep secrets out of both fields.
                </p>
                <p>
                  Use <code>shm_size_mib</code> in MiB and the health timing
                  fields in seconds. Use a fetched tag with its digest for{" "}
                  <code>image</code>.
                </p>
                <p>
                  Each <code>additional_volumes</code> item needs a{" "}
                  <code>volume</code> slug, an absolute <code>target</code> path
                  and a <code>read_only</code> boolean. Use an empty list to
                  clear additional mounts.
                </p>
              </div>
            </details>
            <CodeEditor
              id={editorId}
              label={`Edit ${draft.rootPath}`}
              language="yaml"
              value={draft.document}
              disabled={busy}
              scrollWithParent
              onValueChange={(document) => {
                setDraft({ ...draft, document });
                setError("");
              }}
            />
            {g.backingConnectionMode !== "managed" && (
              <label className="flex items-start gap-2 text-sm">
                <Checkbox
                  checked={maintenance}
                  disabled={busy}
                  onChange={(event) => {
                    setMaintenance(event.currentTarget.checked);
                    setError("");
                  }}
                />
                <span>I accept a maintenance window for Direct cutover.</span>
              </label>
            )}
            {error && (
              <p role="alert" className="text-sm text-destructive">
                {error}
              </p>
            )}
            <FormActions dirty={dirty} onDiscard={discard}>
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={busy}
                onClick={discard}
              >
                <RotateCcw /> Discard draft
              </Button>
              <Button
                type="submit"
                size="sm"
                disabled={busy || !dirty || Boolean(unavailable)}
              >
                {pending ? "Reviewing…" : "Review changes"} <ArrowRight />
              </Button>
            </FormActions>
          </form>
        ) : (
          <CodeEditor
            id={editorId}
            label={saved.rootPath}
            language="yaml"
            readOnly
            scrollWithParent
            value={saved.document}
          />
        )}
      </ResourcePanel>
    </section>
  );
}
