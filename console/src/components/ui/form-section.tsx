import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

export function FormSection({
  title,
  description,
  children,
  className,
}: {
  title: string;
  description?: string;
  children: ReactNode;
  className?: string;
}) {
  return (
    <fieldset
      className={cn(
        "min-w-0 space-y-3 rounded-xl border border-border bg-card p-3 sm:p-4",
        className,
      )}
    >
      <legend className="px-1.5 text-sm font-semibold tracking-tight">{title}</legend>
      {description && (
        <p className="max-w-prose text-[13px] text-muted-foreground">{description}</p>
      )}
      <div className="grid min-w-0 items-start gap-4 sm:grid-cols-2">
        {children}
      </div>
    </fieldset>
  );
}
