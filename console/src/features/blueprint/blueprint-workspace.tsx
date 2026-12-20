import { useCallback, useEffect, useRef, useState } from "react";
import { ArrowRight, FileCode2, Pencil } from "lucide-react";
import { FormActions } from "@/components/common/form-actions";
import { TaskLink } from "@/components/common/task-link";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import {
  workspaceSectionClassName,
  editorFooterClassName,
} from "@/components/common/workspace-section";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { CodeEditor } from "@/components/ui/code-editor";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { createTaskDetailRefresh } from "@/features/task/task-detail-refresh";
import { subscribeTerminalTasks } from "@/features/task/task-observation";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import {
  createBlueprintApplyRequest,
  createBlueprintTextApplyRequest,
  inspectBlueprintBundleFiles,
  validateBlueprintSelection,
  type BlueprintApplyRequest,
} from "@/lib/blueprint-bundle";
import { useStore } from "@/lib/store";
import { newULID } from "@/lib/utils";
import type { Environment } from "@/lib/types";
import {
  type BlueprintDocumentResponse,
  type BlueprintValidationResponse,
  readBlueprintApplyRecovery,
  resolvePendingBlueprintApply,
  settleBlueprintApply,
} from "./api";
import { BlueprintApplyScope } from "./blueprint-apply-scope";
import {
  BlueprintBundleConfiguration,
  type BlueprintDraft,
} from "./blueprint-bundle-configuration";
import { BlueprintFileActions } from "./blueprint-file-actions";
import type { BlueprintFileDocument } from "./blueprint-files";
import {
  BlueprintTaskReview,
  validExpectedBlueprintRevision,
} from "./blueprint-task-review";
import {
  mergeServiceBlueprint,
  serviceBlueprintDocument,
} from "./service-document";

type SavedBlueprint = BlueprintDocumentResponse & {
  file: BlueprintFileDocument;
};

type PreparedBlueprint = {
  request: BlueprintApplyRequest;
  validation: BlueprintValidationResponse | null;
  revision: string;
  key: string;
  current: string;
  draft: BlueprintDraft;
};

async function draftApplyRequest(
  saved: SavedBlueprint,
  draft: BlueprintDraft,
  serviceName?: string,
) {
  if (serviceName) {
    const document = mergeServiceBlueprint(
      saved.document,
      draft.document,
      serviceName,
    );
    return createBlueprintTextApplyRequest(document);
  }
  const files = await inspectBlueprintBundleFiles([
    {
      path: draft.rootPath,
      content: new File([draft.document], draft.rootPath, {
        type: "application/yaml",
      }),
    },
    ...(draft.companions ?? []),
  ]);
  const { rootPath, composeSources, interpolation } = draft;
  const errors = validateBlueprintSelection(
    files,
    rootPath,
    composeSources,
    interpolation,
  );
  if (errors.length > 0) throw new Error(errors.join("\n"));
  return createBlueprintApplyRequest(
    files,
    rootPath,
    composeSources,
    interpolation,
  );
}

export function BlueprintWorkspace({
  environment,
  workspace,
  serviceName,
}: {
  environment: Environment;
  workspace: string;
  serviceName?: string;
}) {
  const store = useStore();
  const { getBlueprint, getTask, watchTaskEvents } = store;
  const [snapshot, setSnapshot] = useState<SavedBlueprint | null>(null);
  const [draft, setDraft] = useState<BlueprintDraft | null>(null);
  const [loading, setLoading] = useState(true);
  const [working, setWorking] = useState(false);
  const [scope, setSelectedService] = useState("");
  const selectedService = serviceName ?? scope;
  const [error, setError] = useState("");
  const errorAlert = useRef<HTMLParagraphElement>(null);
  const [after, setAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);
  const [prepared, setPrepared] = useState<PreparedBlueprint | null>(null);
  const submitted = useRef<{
    taskId: string;
    draft: BlueprintDraft;
    service: string;
    after: string[];
  } | null>(null);
  const loadGeneration = useRef(0);
  const [savedChanged, setSavedChanged] = useState(false);
  const [confirmDiscard, setConfirmDiscard] = useState(false);
  const [recovery, setRecovery] = useState(readBlueprintApplyRecovery);
  const pendingApply = recovery.pending;
  const pendingTaskId = pendingApply?.taskId;
  const applyBlocked = pendingApply !== null || recovery.error !== "";
  const refreshRecovery = useCallback(
    () => setRecovery(readBlueprintApplyRecovery()),
    [],
  );
  const [resolveError, setResolveError] = useState("");
  const [resolving, setResolving] = useState(false);
  const editorBusy = loading || working || prepared !== null;
  const dirty =
    draft !== null &&
    (draft.document !== snapshot?.file.document ||
      draft.rootPath !== snapshot?.file.rootPath ||
      !!draft.companions?.length ||
      draft.interpolation.length > 0 ||
      scope !== "" ||
      after.length > 0);

  useEffect(() => {
    if (!pendingTaskId) return;
    const controller = new AbortController();
    const refresh = createTaskDetailRefresh(async () => {
      try {
        const { task } = await getTask(pendingTaskId, controller.signal);
        if (controller.signal.aborted) return;
        if (task.id !== pendingTaskId)
          throw new Error("Controller returned a different Task.");
        setResolveError("");
        if (task.finished_at) {
          settleBlueprintApply(task.id);
          refresh.stop();
          stopEvents();
          refreshRecovery();
        }
      } catch (cause) {
        if (!controller.signal.aborted)
          setResolveError(
            cause instanceof Error
              ? cause.message
              : "Task status is unavailable.",
          );
      }
    }, 2000);
    // The fallback read also covers a quiet or disconnected event stream.
    const stopEvents = watchTaskEvents(
      pendingTaskId,
      refresh.invalidate,
      () => {},
    );
    void refresh.start();
    return () => {
      refresh.stop();
      controller.abort();
      stopEvents();
    };
  }, [getTask, pendingTaskId, refreshRecovery, watchTaskEvents]);

  async function resolveApply() {
    setResolving(true);
    setResolveError("");
    try {
      await resolvePendingBlueprintApply();
    } catch (cause) {
      setResolveError(
        cause instanceof Error
          ? cause.message
          : "Unable to resolve Blueprint Apply.",
      );
    } finally {
      refreshRecovery();
      setResolving(false);
    }
  }

  const load = useCallback(async () => {
    const generation = ++loadGeneration.current;
    setWorking(false);
    setLoading(true);
    setError("");
    try {
      const current = await getBlueprint(environment.id);
      if (generation !== loadGeneration.current) return;
      const displayed = serviceName
        ? serviceBlueprintDocument(current.document, serviceName)
        : current.document;
      setSnapshot({
        ...current,
        file: {
          rootPath: serviceName
            ? `${serviceName}.blueprint.yaml`
            : "blueprint.yaml",
          document: displayed,
        },
      });
      setDraft(null);
      setSelectedService("");
      setAfter([]);
      setAfterLoading(false);
      setSavedChanged(false);
    } catch (cause) {
      if (generation !== loadGeneration.current) return;
      setError(
        cause instanceof Error
          ? cause.message
          : "Blueprint could not be loaded.",
      );
    } finally {
      if (generation === loadGeneration.current) setLoading(false);
    }
  }, [environment.id, getBlueprint, serviceName]);

  useEffect(() => {
    void load();
    return () => {
      loadGeneration.current++;
    };
  }, [load]);

  const currentDraft = useRef({ draft, selectedService, after });
  currentDraft.current = { draft, selectedService, after };
  useEffect(
    () =>
      subscribeTerminalTasks(({ task }) => {
        if (task.scope.environment_id !== environment.id) return;
        const submission = submitted.current;
        const ownCompletedApply =
          submission &&
          task.id === submission.taskId &&
          (!submission.service || !!serviceName) &&
          task.status === "succeeded" &&
          submission.draft === currentDraft.current.draft &&
          submission.service === currentDraft.current.selectedService &&
          submission.after.join(" ") === currentDraft.current.after.join(" ");
        if (task.id === submission?.taskId) submitted.current = null;
        if (!currentDraft.current.draft || ownCompletedApply) {
          void load();
        } else {
          setSavedChanged(true);
        }
      }),
    [environment.id, load, serviceName],
  );

  function openDraft(file: BlueprintFileDocument) {
    setDraft({ ...file, id: newULID(), composeSources: [], interpolation: [] });
    setError("");
    setSelectedService("");
    setAfter([]);
    setAfterLoading(false);
  }

  function importDraft(file: BlueprintFileDocument) {
    if (!snapshot)
      throw new Error("Refresh the saved Blueprint before importing a draft.");
    if (serviceName)
      mergeServiceBlueprint(snapshot.document, file.document, serviceName);
    openDraft(file);
  }

  function discardDraft() {
    setDraft(null);
    setSelectedService("");
    setAfter([]);
    setAfterLoading(false);
    setError("");
    setConfirmDiscard(false);
  }

  async function reviewDraft() {
    if (!snapshot || !draft || editorBusy || applyBlocked) return;
    const generation = loadGeneration.current;
    setWorking(true);
    setError("");
    try {
      const request = await draftApplyRequest(snapshot, draft, serviceName);
      if (selectedService) request.manifest.service = selectedService;
      if (after.length) request.manifest.after = [...after];
      const validation = after.length
        ? null
        : await store.validateBlueprint(
            environment.id,
            request,
            snapshot.revision,
          );
      if (generation !== loadGeneration.current) return;
      setPrepared({
        request,
        validation,
        revision: snapshot.revision,
        key: newULID(),
        current: snapshot.file.document,
        draft,
      });
    } catch (cause) {
      if (generation !== loadGeneration.current) return;
      setError(
        cause instanceof Error ? cause.message : "Blueprint validation failed.",
      );
      requestAnimationFrame(() => errorAlert.current?.focus());
    } finally {
      if (generation === loadGeneration.current) setWorking(false);
    }
  }

  return (
    <>
      <Card>
        <CardHeader className="gap-4">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="min-w-0 space-y-2">
              <CardTitle className="flex items-center gap-2">
                <FileCode2 className="size-4 shrink-0 text-primary" />
                {serviceName ? "Service Blueprint" : "Environment Blueprint"}
              </CardTitle>
              {(snapshot || draft) && (
                <div className="flex flex-wrap items-center gap-2">
                  {snapshot && (
                    <Badge variant="outline">
                      Revision {snapshot.revision}
                    </Badge>
                  )}
                  {draft && <Badge>Local draft</Badge>}
                </div>
              )}
            </div>
            {!draft && (
              <Button
                size="sm"
                disabled={!snapshot || editorBusy}
                onClick={() => {
                  if (snapshot) openDraft(snapshot.file);
                }}
              >
                <Pencil />{" "}
                {serviceName ? "Edit Service Blueprint" : "Edit Blueprint"}
              </Button>
            )}
          </div>
          <BlueprintFileActions
            saved={snapshot?.file ?? null}
            draft={draft ?? undefined}
            dirty={dirty}
            disabled={editorBusy}
            scope={serviceName ? "service" : "environment"}
            onImport={importDraft}
            onRefresh={load}
          />
        </CardHeader>
        <CardContent className="space-y-3">
          {recovery.error && (
            <p role="alert" className="text-sm text-destructive">
              Apply is unavailable: {recovery.error}
            </p>
          )}
          {pendingApply && (
            <div
              role="status"
              className="space-y-2 rounded-lg border border-warning/40 p-3 text-sm"
            >
              <p>
                A Blueprint Apply is unresolved for Environment{" "}
                <code>{pendingApply.environmentId}</code>. Do not submit another
                Apply until the original Task settles.
              </p>
              {pendingApply.taskId ? (
                <TaskLink taskId={pendingApply.taskId}>
                  {pendingApply.taskId}
                </TaskLink>
              ) : (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={resolving}
                  onClick={() => void resolveApply()}
                >
                  {resolving ? "Resolving…" : "Resolve original Apply"}
                </Button>
              )}
              {resolveError && (
                <p role="alert" className="text-xs text-destructive">
                  {resolveError}
                </p>
              )}
            </div>
          )}
          {savedChanged && (
            <p role="status" className="text-sm text-warning">
              A Task finished while you were editing. Refresh to load the latest
              saved Blueprint, or export your draft to keep a copy.
            </p>
          )}
          {error && (
            <p
              ref={errorAlert}
              role="alert"
              tabIndex={-1}
              className="whitespace-pre-wrap text-sm text-destructive"
            >
              {error}
            </p>
          )}
          {loading && !snapshot && (
            <p role="status" className="text-sm text-muted-foreground">
              Loading Blueprint…
            </p>
          )}
          {snapshot && (
            <section
              data-form-owner
              aria-label={
                serviceName
                  ? "Service Blueprint editor"
                  : "Environment Blueprint editor"
              }
              className={workspaceSectionClassName(!!draft, "space-y-4")}
            >
              {draft &&
                (serviceName ? (
                  <div className="space-y-1">
                    <p className="text-sm font-medium">
                      Apply scope · {serviceName}
                    </p>
                    <p className="text-xs text-muted-foreground">
                      Running workloads follow their release strategy. Stopped
                      Services stay stopped.
                    </p>
                  </div>
                ) : (
                  <BlueprintApplyScope
                    environment={environment}
                    value={selectedService}
                    onChange={setSelectedService}
                    disabled={editorBusy || applyBlocked}
                  />
                ))}
              <CodeEditor
                key={draft?.id ?? "saved"}
                id={
                  serviceName
                    ? "service-blueprint-" + serviceName
                    : "environment-blueprint"
                }
                label={(draft ?? snapshot.file).rootPath}
                language="yaml"
                scrollWithParent
                value={draft?.document ?? snapshot.file.document}
                readOnly={!draft}
                disabled={editorBusy}
                onValueChange={(document) => {
                  setDraft((current) => current && { ...current, document });
                  if (error) setError("");
                }}
              />
              {draft && (
                <>
                  {!serviceName && (
                    <BlueprintBundleConfiguration
                      key={draft.id}
                      draft={draft}
                      onChange={setDraft}
                      disabled={editorBusy}
                    />
                  )}
                  <fieldset disabled={editorBusy}>
                    <TaskRunAfterSelector
                      key={draft.id}
                      value={after}
                      onChange={setAfter}
                      onBusyChange={setAfterLoading}
                    />
                  </fieldset>
                  <FormActions
                    onDiscard={discardDraft}
                    dirty={dirty}
                    className={editorFooterClassName}
                  >
                    <Button
                      variant="outline"
                      disabled={editorBusy}
                      onClick={() =>
                        dirty ? setConfirmDiscard(true) : discardDraft()
                      }
                    >
                      Discard draft
                    </Button>
                    <Button
                      disabled={
                        editorBusy ||
                        afterLoading ||
                        !draft.document.trim() ||
                        applyBlocked
                      }
                      onClick={() => void reviewDraft()}
                    >
                      {working
                        ? "Validating…"
                        : selectedService
                          ? "Review " + selectedService + " changes"
                          : "Review Environment changes"}
                      <ArrowRight />
                    </Button>
                  </FormActions>
                </>
              )}
            </section>
          )}
        </CardContent>
      </Card>

      {prepared && (
        <TaskRunnerDialog
          open
          onOpenChange={(open) => {
            if (!open) setPrepared(null);
          }}
          title={
            "Apply Blueprint · " +
            (prepared.request.manifest.service ?? environment.name)
          }
          type="update"
          target={environment.id}
          workspace={workspace}
          dialogClassName="max-w-3xl"
          review={
            <BlueprintTaskReview
              validation={prepared.validation}
              after={prepared.request.manifest.after ?? []}
              current={prepared.current}
              proposed={prepared.draft.document}
              manifest={prepared.request.manifest}
              revision={prepared.revision}
              onRevisionChange={(revision) =>
                setPrepared((current) =>
                  current ? { ...current, revision, key: newULID() } : null,
                )
              }
            />
          }
          startDisabled={
            !validExpectedBlueprintRevision(prepared.revision) ||
            !!recovery.error ||
            (!!pendingApply && pendingApply.key !== prepared.key)
          }
          startLabel="Confirm and apply"
          onDispatch={async () => {
            try {
              const accepted = await store.applyBlueprint(
                environment.id,
                prepared.request,
                prepared.revision,
                prepared.key,
              );
              submitted.current = {
                taskId: accepted.task_id,
                draft: prepared.draft,
                service: prepared.request.manifest.service ?? "",
                after: prepared.request.manifest.after ?? [],
              };
              return accepted.task_id;
            } finally {
              refreshRecovery();
            }
          }}
          variant="dialog"
        />
      )}
      <Dialog open={confirmDiscard} onOpenChange={setConfirmDiscard}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Discard local Blueprint changes?</DialogTitle>
            <DialogDescription>
              Your unsaved YAML and bundle settings will be discarded.
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button variant="outline" onClick={() => setConfirmDiscard(false)}>
              Keep editing
            </Button>
            <Button variant="destructive" onClick={discardDraft}>
              Discard draft
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}
