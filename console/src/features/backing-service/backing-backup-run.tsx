import { useRef } from "react";
import { DatabaseBackup } from "lucide-react";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button } from "@/components/ui/button";
import type { operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { newULID } from "@/lib/utils";

type RunBackup = operations["backing-service.backup.run"];

export function BackingBackupRunButton({
  open,
  disabled,
  onToggle,
}: {
  open: boolean;
  disabled: boolean;
  onToggle: () => void;
}) {
  return (
    <Button
      type="button"
      size="sm"
      variant="outline"
      disabled={disabled}
      aria-expanded={open}
      onClick={onToggle}
    >
      <DatabaseBackup aria-hidden />
      Back up instance
    </Button>
  );
}

export function BackingBackupRun({
  projectId,
  environmentId,
  workspace,
  open,
  onOpenChange,
  disabled,
  onSettled,
}: {
  projectId: string;
  environmentId: string;
  workspace: string;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  disabled: boolean;
  onSettled: () => Promise<void>;
}) {
  const replay = useRef<{ body: string; key: string } | null>(null);

  async function runBackup(after: string[]) {
    if (disabled) throw new Error("An enabled backup policy is required.");
    const body: NonNullable<
      RunBackup["requestBody"]
    >["content"]["application/json"] = after.length ? { after } : {};
    const payload = JSON.stringify(body);
    if (replay.current?.body !== payload) {
      replay.current = { body: payload, key: newULID() };
    }
    const accepted = await controllerRequest<
      RunBackup["responses"][202]["content"]["application/json"]
    >(`/backing-services/${encodeURIComponent(projectId)}/backups`, 202, {
      method: "POST",
      body,
      idempotencyKey: replay.current.key,
    });
    if (!accepted.task_id)
      throw new Error("The Controller returned no Task ID for this backup.");
    replay.current = null;
    return accepted.task_id;
  }

  return (
    <TaskRunnerDialog
      open={open}
      onOpenChange={onOpenChange}
      title="Back up instance"
      description="Capture all databases, roles and grants in the current primary using its backup policy."
      type="backup"
      target={environmentId}
      workspace={workspace}
      runAfter
      variant="inline"
      startLabel="Run backup"
      startDisabled={disabled}
      onDispatch={runBackup}
      onSettled={onSettled}
    />
  );
}
