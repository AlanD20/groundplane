import type { TaskType } from "@/lib/types";

const taskTypes = new Set<TaskType>([
  "deploy",
  "move",
  "rollback",
  "backup",
  "backup_prune",
  "restore",
  "attach",
  "detach",
  "run",
  "script",
  "provision",
  "create",
  "update",
  "remove",
  "start",
  "stop",
  "destroy",
  "rotate",
  "fetch",
  "build",
  "prepare",
  "apply",
  "activate",
  "check",
]);

export function taskTypeFromAPI(value: string, actor: string): TaskType {
  if (!taskTypes.has(value as TaskType)) {
    throw new Error(`Controller returned unknown Task type ${value}`);
  }
  if (value === "backup_prune" && actor !== "system") {
    throw new Error(
      "Controller returned backup_prune Task with non-system actor",
    );
  }
  return value as TaskType;
}
