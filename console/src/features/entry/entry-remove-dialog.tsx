import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { useStore } from "@/lib/store";
import type { EnvironmentEntry } from "@/lib/types";

export function EntryRemoveDialog({
  entry,
  dependents,
  shared,
  environmentId,
  workspace,
  onClose,
  onAccepted,
}: {
  entry: EnvironmentEntry | null;
  dependents: EnvironmentEntry[];
  shared: boolean;
  environmentId: string;
  workspace: string;
  onClose: () => void;
  onAccepted: (id: string) => void;
}) {
  const store = useStore();
  return (
    <TaskRunnerDialog
      runAfter
      open={!!entry}
      onOpenChange={(next) => !next && onClose()}
      title={`Remove Entry · ${entry ? (entry.type === "env" ? entry.key : entry.path) : ""}`}
      description={
        shared
          ? "Manage shared values in Environment Configuration."
          : dependents.length
            ? "Remove or repoint these aliases before deleting this source. " +
              dependents.map((item) => item.key).join(", ")
            : "Remove this configuration from all exposed Services."
      }
      type="destroy"
      target={entry?.id ?? environmentId}
      workspace={workspace}
      destructive
      confirmText={
        entry
          ? entry.type === "env"
            ? (entry.key ?? entry.id)
            : (entry.path ?? entry.id)
          : ""
      }
      startLabel="Remove Entry"
      startDisabled={shared || dependents.length > 0}
      onDispatch={async (after) => {
        if (!entry) throw new Error("No Entry selected for removal");
        if (shared)
          throw new Error("Manage shared values in Environment Configuration.");
        if (dependents.length)
          throw new Error(
            "Remove or repoint the aliases before removing this source.",
          );
        const taskId = await store.removeEntry(environmentId, entry.id, after);
        onAccepted(entry.id);
        return taskId;
      }}
    />
  );
}
