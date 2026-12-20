import { cn } from "@/lib/utils";

export function PageHeader({
  title,
  description,
  icon,
  actions,
  meta,
  eyebrow,
  className,
}: {
  title: React.ReactNode;
  description?: React.ReactNode;
  icon?: React.ReactNode;
  actions?: React.ReactNode;
  meta?: React.ReactNode;
  eyebrow?: React.ReactNode;
  className?: string;
}) {
  return (
    <header className={cn("flex min-w-0 flex-col gap-3 pb-1", className)}>
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div className="flex min-w-0 items-start gap-3">
          {icon && (
            <div className="flex size-10 shrink-0 items-center justify-center rounded-xl bg-accent text-primary [&_svg]:size-5">
              {icon}
            </div>
          )}
          <div className="flex min-w-0 flex-col gap-1.5">
            {eyebrow && (
              <span className="text-[11px] font-semibold uppercase tracking-[0.085em] text-muted-foreground [overflow-wrap:anywhere]">
                {eyebrow}
              </span>
            )}
            <h1 className="[overflow-wrap:anywhere] text-2xl sm:text-[27px] font-[650] tracking-[-0.03em] leading-tight">
              {title}
            </h1>
            {description && (
              <p className="max-w-2xl [overflow-wrap:anywhere] text-[13px] leading-relaxed text-muted-foreground">
                {description}
              </p>
            )}
          </div>
        </div>
        {actions && (
          <div className="flex flex-wrap items-center gap-2">{actions}</div>
        )}
      </div>
      {meta && (
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground">
          {meta}
        </div>
      )}
    </header>
  );
}
