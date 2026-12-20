import type { LucideIcon } from "lucide-react";
import { Link } from "react-router-dom";
import { cn } from "@/lib/utils";
import { Tooltip } from "@/components/ui/tooltip";

export type NavigationGroup = {
  label: string;
  items: { label: string; href: string; icon: LucideIcon; active?: boolean }[];
};

export function WorkspaceNavigation({
  label,
  groups,
  collapsed = false,
}: {
  label: string;
  groups: NavigationGroup[];
  collapsed?: boolean;
}) {
  return (
    <nav aria-label={label} className="space-y-6">
      {groups.map((group) => (
        <section
          key={group.label}
          className="space-y-1 border-t border-border pt-5 first:border-t-0 first:pt-0"
        >
          <h2
            className={cn(
              "px-3 pb-2 text-[12px] font-semibold uppercase tracking-wider text-muted-foreground [overflow-wrap:anywhere]",
              collapsed && "sr-only",
            )}
          >
            {group.label}
          </h2>
          {group.items.map((item) => (
            <Tooltip key={item.href} content={item.label} side="right">
              <Link
                to={item.href}
                aria-label={collapsed ? item.label : undefined}
                aria-current={item.active ? "page" : undefined}
                className={cn(
                  "flex min-h-10 items-start gap-3 rounded-md px-3 py-2.5 text-sm leading-5 outline-none transition-colors hover:bg-sidebar-accent focus-visible:underline focus-visible:underline-offset-4 focus-visible:[&_svg]:stroke-[3] focus-visible:[&_svg]:text-primary [overflow-wrap:anywhere]",
                  collapsed && "justify-center px-2",
                  item.active
                    ? "bg-accent font-semibold text-accent-foreground"
                    : "text-sidebar-foreground hover:text-foreground",
                )}
              >
                <item.icon
                  aria-hidden="true"
                  className={cn(
                    "mt-0.5 size-4 shrink-0",
                    item.active ? "text-primary" : "text-muted-foreground",
                  )}
                />
                <span className={collapsed ? "sr-only" : "min-w-0"}>
                  {item.label}
                </span>
              </Link>
            </Tooltip>
          ))}
        </section>
      ))}
    </nav>
  );
}
