import { useLayoutEffect } from "react";
import { FileCode2, Plus } from "lucide-react";
import { CreationButton } from "./creation-button";

export type BulkConfigurationKind = "variables" | "secrets";

export function useConfigurationLock(
  locked: boolean,
  report: (locked: boolean) => void,
) {
  useLayoutEffect(() => {
    if (!locked) return;
    report(true);
    return () => report(false);
  }, [locked, report]);
}

export function ConfigurationActions({
  adding,
  bulk,
  disabled,
  onAdd,
  onBulk,
  size = "default",
}: {
  adding: boolean;
  bulk: boolean;
  disabled: boolean;
  onAdd: (open: boolean) => void;
  onBulk: (open: boolean) => void;
  size?: "sm" | "default";
}) {
  return (
    <div className="flex flex-wrap items-center justify-end gap-2">
      <CreationButton
        active={bulk}
        disabled={disabled || adding}
        variant="outline"
        size={size}
        onOpenChange={onBulk}
      >
        <FileCode2 aria-hidden className="size-4" /> Bulk edit
      </CreationButton>
      <CreationButton
        active={adding}
        disabled={disabled || bulk}
        size={size}
        onOpenChange={onAdd}
      >
        <Plus aria-hidden className="size-4" /> Add configuration
      </CreationButton>
    </div>
  );
}
