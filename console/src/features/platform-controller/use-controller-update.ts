import { useCallback, useEffect, useState } from "react";
import { newULID } from "@/lib/utils";
import type { HostInfo } from "../platform-host/host-model";
import type {
  ControllerRequest,
  ControllerTask,
  ControllerUpdateAccepted,
} from "./api";
import { ControllerUpdateIntent } from "./update-intent";
import { requestTask } from "@/features/task/api";

function matchesControllerTask(
  { task, work }: ControllerTask,
  expectedID: string,
  fromControllerHistory: boolean,
) {
  const { tenant_id, project_id, environment_id } = task.scope;
  if (
    task.id !== expectedID ||
    tenant_id ||
    project_id ||
    environment_id ||
    work.more
  )
    return false;

  if (task.action === "update" && task.resource_kind === "controller") {
    // A direct update can still be waiting on prerequisites without any work.
    return work.items.every((item) => item.operation === "controller_software");
  }
  if (
    !fromControllerHistory ||
    task.action !== "activate" ||
    task.resource_kind !== "software"
  )
    return false;

  // The Controller's last-update record survives collection of the work graph.
  if (task.history_expired && task.finished_at && !work.items.length)
    return true;
  const operations = new Set(work.items.map((item) => item.operation));
  // Combined Agent updates are part of Controller work. A separate Agent
  // operation belongs to an Agent-only activation.
  return (
    operations.size === work.items.length &&
    operations.has("software_staging") &&
    operations.has("controller_software") &&
    operations.size === (operations.has("console_software") ? 3 : 2)
  );
}

export function useControllerUpdate(
  request: ControllerRequest,
  rejected: (error: unknown) => boolean,
  host: HostInfo | null,
  refreshHost: (signal?: AbortSignal) => Promise<HostInfo>,
) {
  const [intent] = useState(
    () =>
      new ControllerUpdateIntent({
        getItem: (key) => sessionStorage.getItem(key),
        setItem: (key, value) => sessionStorage.setItem(key, value),
        removeItem: (key) => sessionStorage.removeItem(key),
      }),
  );
  const [pendingControllerUpdate, setPending] = useState(intent.current);
  const [controllerUpdateTask, setTask] = useState<ControllerTask | null>(null);
  const [trackedTaskID, setTrackedTaskID] = useState<string | null>(null);
  const [controllerUpdatePublishing, setPublishing] = useState(false);
  const [controllerUpdateError, setError] = useState<string | null>(null);
  const [controllerUpdateConnectionError, setConnectionError] = useState<
    string | null
  >(null);
  const latest = host?.controller.update.last_update;
  const fromControllerHistory = !pendingControllerUpdate && !trackedTaskID;
  const controllerUpdateTaskID =
    pendingControllerUpdate && !pendingControllerUpdate.taskId
      ? null
      : (pendingControllerUpdate?.taskId ??
        trackedTaskID ??
        latest?.task_id ??
        null);

  const publish = useCallback(async () => {
    setPublishing(true);
    setError(null);
    try {
      const taskID = await intent.publish(
        (release, idempotencyKey, after) =>
          request<ControllerUpdateAccepted>("/controller/update", 202, {
            method: "POST",
            body: { release, after },
            idempotencyKey,
          }),
        rejected,
      );
      setTrackedTaskID(taskID);
      return taskID;
    } catch (error) {
      setError(
        error instanceof Error
          ? error.message
          : "Unable to publish Controller update",
      );
      throw error;
    } finally {
      setPending(intent.current);
      setPublishing(false);
    }
  }, [intent, request, rejected]);

  const updateController = useCallback(
    async (release: string, after: string[] = []) => {
      try {
        intent.begin(release, newULID(), after);
        setPending(intent.current);
        setTask(null);
        setTrackedTaskID(null);
      } catch (error) {
        setError(
          error instanceof Error
            ? error.message
            : "Unable to retain Controller update request",
        );
        throw error;
      }
      return publish();
    },
    [intent, publish],
  );

  // Reads may disconnect while the native service restarts. Keep the exact ID,
  // never dispatch from this loop, and keep trying until the same Task settles.
  useEffect(() => {
    if (!controllerUpdateTaskID) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function poll() {
      try {
        const detail = await requestTask(
          controllerUpdateTaskID!,
          controller.signal,
        );
        if (controller.signal.aborted) return;
        const task = detail.task;
        if (
          !matchesControllerTask(
            detail,
            controllerUpdateTaskID!,
            fromControllerHistory,
          )
        ) {
          throw new Error("Controller returned a different update Task");
        }
        setTask(detail);
        const observedHost = await refreshHost(controller.signal);
        if (controller.signal.aborted) return;
        setConnectionError(null);
        if (task.finished_at) {
          intent.settle(task.id);
          setPending(intent.current);
          if (observedHost.controller.update.last_update?.task_id === task.id)
            setTrackedTaskID(null);
          return;
        }
      } catch (error) {
        if (controller.signal.aborted) return;
        setConnectionError(
          error instanceof Error
            ? error.message
            : "Controller is temporarily unavailable",
        );
      }
      timer = setTimeout(() => void poll(), 2000);
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [
    controllerUpdateTaskID,
    fromControllerHistory,
    intent,
    request,
    refreshHost,
  ]);

  const currentTask =
    controllerUpdateTask?.task.id === controllerUpdateTaskID
      ? controllerUpdateTask.task
      : null;
  // Until the selected Task is observed, its outcome is unknown rather than
  // inferred from a previous update or a disconnected Controller.
  const controllerUpdateActive =
    pendingControllerUpdate !== null ||
    (!!controllerUpdateTaskID && !currentTask?.finished_at);
  return {
    pendingControllerUpdate,
    controllerUpdateTask,
    controllerUpdateTaskID,
    controllerUpdatePublishing,
    controllerUpdateError,
    controllerUpdateConnectionError,
    controllerUpdateActive,
    updateController,
    resolveControllerUpdate: publish,
  };
}
