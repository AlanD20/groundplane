import {
  requestTask,
  type TaskResponse,
  type TaskWork,
} from "@/features/task/api";

export async function readGitGroupTaskProgress(
  taskId: string,
  serviceIds: readonly string[],
  signal: AbortSignal,
) {
  const limit = 100;
  const task = await requestTask(taskId, signal, { limit });
  if (task.task.id !== taskId)
    throw new Error("The Controller returned a different Task.");
  const members = new Set(serviceIds);
  const deployments = new Map<string, TaskWork>();
  const seen = new Set<string>();
  let page: TaskResponse["work"] = task.work;
  for (;;) {
    for (const work of page.items) {
      if (work.operation === "release" && members.has(work.target_id))
        deployments.set(work.target_id, work);
    }
    if (!page.more || !page.after || deployments.size === members.size) break;
    if (seen.has(page.after))
      throw new Error("The Controller repeated a Task work cursor.");
    seen.add(page.after);
    const next = await requestTask(taskId, signal, {
      limit,
      after: page.after,
      revision: task.work.revision,
    });
    if (next.task.id !== taskId || next.work.revision !== task.work.revision)
      throw new Error(
        "The Task work snapshot changed while reading the deployment.",
      );
    page = next.work;
  }
  return { taskId, status: task.task.status, deployments };
}

export type GitGroupTaskProgress = Awaited<
  ReturnType<typeof readGitGroupTaskProgress>
>;
