import { useCallback, useEffect, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTitle } from "@/components/ui/dialog";
import { newULID } from "@/lib/utils";
import type { Environment, Project, Service } from "@/lib/types";
import {
  getRuntimeSettings,
  saveRuntimeSettings,
  type BackingPostgresRuntimeSettings,
} from "./api";
import {
  reviewRuntimeChange,
  ReviewedPostgresRuntimeChange,
  type ReviewedRuntimeChange,
} from "./backing-postgres-runtime-change";

type Saved = BackingPostgresRuntimeSettings;

export function useRuntimeSettings(projectId?: string) {
  const [state, setState] = useState<{
    id: string;
    saved?: Saved;
    error?: string;
  }>();
  const active = useRef<AbortController | null>(null);
  const retry = useRef<{ payload: string; key: string } | undefined>(undefined);
  const saved = state?.id === projectId ? state?.saved : undefined;
  const refresh = useCallback(async () => {
    if (!projectId) return;
    active.current?.abort();
    const request = new AbortController();
    active.current = request;
    try {
      const result = await getRuntimeSettings(projectId, request.signal);
      if (!request.signal.aborted) setState({ id: projectId, saved: result });
    } catch (failure) {
      if (!request.signal.aborted)
        setState({
          id: projectId,
          error:
            failure instanceof Error
              ? failure.message
              : "Unable to read PostgreSQL settings.",
        });
    }
  }, [projectId]);
  useEffect(() => {
    void refresh();
    return () => {
      active.current?.abort();
    };
  }, [refresh]);
  async function save(settings: Saved["settings"]) {
    if (!projectId || !saved)
      throw new Error("Refresh the runtime settings first.");
    const payload = JSON.stringify([projectId, saved.revision, settings]);
    if (retry.current?.payload !== payload)
      retry.current = { payload, key: newULID() };
    const result = await saveRuntimeSettings(
      projectId,
      saved.revision,
      settings,
      retry.current.key,
    );
    retry.current = undefined;
    if (active.current?.signal.aborted) return;
    setState({ id: projectId, saved: { ...result, current: saved.current } });
  }
  return {
    saved,
    save,
    refresh,
    error: state?.id === projectId ? state?.error : undefined,
  };
}

export function PostgresRedeploy({
  project,
  environment,
  service,
  saved,
  onClose,
  onSettled,
}: {
  project: Project;
  environment: Environment;
  service: Service;
  saved: Saved;
  onClose: () => void;
  onSettled: () => Promise<void>;
}) {
  const [reviewed, setReviewed] = useState<ReviewedRuntimeChange>();
  const [error, setError] = useState("");
  const [maintenance, setMaintenance] = useState(false);
  const replay = useRef(new Map<string, string>());
  const mode = project.backingConnectionMode;
  const direct = mode === "direct";
  const { id: projectId } = project;
  const serviceId = service.id;
  const environmentId = environment.id;
  useEffect(() => {
    if (!mode || (direct && !maintenance)) return;
    const request = new AbortController();
    async function review() {
      const latest = await getRuntimeSettings(projectId, request.signal);
      if (!latest.settings || latest.revision !== saved.revision)
        throw new Error(
          "The saved settings changed. Close this review and check the latest values.",
        );
      const result = await reviewRuntimeChange(
        { projectId, serviceId, environmentId, mode },
        { ...latest.settings, maintenance },
        request.signal,
      );
      setReviewed(result);
    }
    void review().catch((e: unknown) => {
      if (!request.signal.aborted)
        setError(
          e instanceof Error ? e.message : "Unable to review this redeploy.",
        );
    });
    return () => request.abort();
  }, [
    direct,
    mode,
    maintenance,
    projectId,
    serviceId,
    environmentId,
    saved.revision,
  ]);
  if (reviewed)
    return (
      <ReviewedPostgresRuntimeChange
        redeploy
        reviewed={reviewed}
        project={project}
        volumes={environment.volumes}
        replay={replay.current}
        onClose={onClose}
        onAccepted={() => {}}
        onSettled={onSettled}
      />
    );
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DialogContent>
        <DialogTitle>Redeploy · {project.name}</DialogTitle>
        {error || !mode ? (
          <p role="alert" className="text-sm text-destructive">
            {error ||
              "Refresh to check the connection mode before redeploying."}
          </p>
        ) : direct && !maintenance ? (
          <p className="text-sm">
            Direct connections will be interrupted during switchover. Review the
            replacement only if you can allow a maintenance window. No changes
            will run until you confirm Redeploy.
          </p>
        ) : (
          <p role="status" className="text-sm">
            Checking the current primary and saved settings…
          </p>
        )}
        <div className="flex justify-end gap-2">
          <Button variant="outline" onClick={onClose}>
            Cancel
          </Button>
          {direct && !maintenance && (
            <Button onClick={() => setMaintenance(true)}>
              Accept window and review
            </Button>
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
