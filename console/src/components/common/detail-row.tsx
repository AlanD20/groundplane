export function DetailRow({
  label,
  value,
  mono,
}: {
  label: string;
  value: ReactNode;
  mono?: boolean;
}) {
  return (
    <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-3 gap-y-1 border-b border-border py-2.5 text-[13px] last:border-0">
      <span className="min-w-0 [overflow-wrap:anywhere] text-muted-foreground">
        {label}
      </span>
      <span
        className={
          mono
            ? "ml-auto min-w-0 max-w-full sm:max-w-[65%] break-all text-right font-mono"
            : "ml-auto min-w-0 max-w-full sm:max-w-[65%] break-words text-right"
        }
      >
        {value === "" ? "—" : (value ?? "—")}
      </span>
    </div>
  );
}
import type { ReactNode } from "react";
