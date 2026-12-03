import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Tooltip } from "@/components/ui/tooltip";
import { cn } from "@/lib/utils";
import {
  Activity,
  Braces,
  Check,
  ChevronDown,
  Database,
  Layers,
  Plus,
  Server,
  Settings,
  Workflow,
} from "lucide-react";
import { Link } from "react-router-dom";

export function PlatformNavigation({
  pathname,
  onNewTenant,
}: {
  pathname: string;
  onNewTenant: () => void;
}) {
  const groups = [
    {
      label: "Workspaces",
      icon: Layers,
      action: onNewTenant,
      scopeActive: pathname.startsWith("/t/"),
      links: [
        {
          label: "Overview",
          href: "/platform/overview",
          icon: Layers,
          active: pathname === "/platform/overview",
        },
        {
          label: "Backing Services",
          href: "/platform/backing-services",
          icon: Database,
          active: pathname.startsWith("/platform/backing-services"),
        },
      ],
    },
    {
      label: "Infrastructure",
      icon: Server,
      links: [
        {
          label: "Host",
          href: "/platform/host",
          icon: Server,
          active:
            pathname.startsWith("/platform/host") ||
            pathname.startsWith("/platform/components"),
        },
        {
          label: "Agents",
          href: "/platform/agents",
          icon: Workflow,
          active: pathname.startsWith("/platform/agents"),
        },
      ],
    },
    {
      label: "Operations",
      icon: Activity,
      links: [
        {
          label: "Tasks",
          href: "/platform/activity",
          icon: Activity,
          active: pathname === "/platform/activity",
        },
        {
          label: "Configuration",
          href: "/platform/secrets",
          icon: Braces,
          active: pathname === "/platform/secrets",
        },
        {
          label: "Settings",
          href: "/platform/settings",
          icon: Settings,
          active: pathname.startsWith("/platform/settings"),
        },
      ],
    },
  ];

  return (
    <nav
      aria-label="Platform navigation"
      className="flex shrink-0 items-center gap-0.5 sm:gap-1"
    >
      {groups.map(({ label, icon: Icon, action, scopeActive, links }) => {
        const active = scopeActive || links.some((link) => link.active);

        return (
          <DropdownMenu key={label}>
            <Tooltip content={label} side="bottom">
              <DropdownMenuTrigger
                aria-label={label}
                className={cn(
                  "flex size-8 shrink-0 items-center justify-center gap-2 rounded-md text-sm font-medium outline-none hover:bg-muted hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring data-[popup-open]:bg-muted sm:size-9 @min-[980px]/header:w-auto @min-[980px]/header:px-3",
                  active ? "bg-accent text-primary" : "text-muted-foreground",
                )}
              >
                <Icon aria-hidden="true" className="size-4 shrink-0" />
                <span className="hidden @min-[980px]/header:inline">
                  {label}
                </span>
                <ChevronDown
                  aria-hidden="true"
                  className="hidden size-3.5 shrink-0 @min-[980px]/header:block"
                />
              </DropdownMenuTrigger>
            </Tooltip>
            <DropdownMenuContent align="start" className="min-w-52">
              {links.map(({ label, href, icon: ItemIcon, active }) => (
                <DropdownMenuItem
                  key={href}
                  render={<Link to={href} />}
                  aria-current={active ? "page" : undefined}
                  className={cn("cursor-pointer", active && "font-medium")}
                >
                  <ItemIcon aria-hidden="true" />
                  <span className="flex-1">{label}</span>
                  {active && <Check aria-hidden="true" />}
                </DropdownMenuItem>
              ))}
              {action && (
                <>
                  <DropdownMenuSeparator />
                  <DropdownMenuItem onClick={action}>
                    <Plus aria-hidden="true" />
                    New tenant
                  </DropdownMenuItem>
                </>
              )}
            </DropdownMenuContent>
          </DropdownMenu>
        );
      })}
    </nav>
  );
}
