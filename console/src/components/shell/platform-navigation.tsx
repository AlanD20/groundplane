import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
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
  Server,
  Settings,
  Workflow,
} from "lucide-react";
import { Link } from "react-router-dom";

export function PlatformNavigation({ pathname }: { pathname: string }) {
  const groups = [
    {
      label: "Workspaces",
      icon: Layers,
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
      {groups.map(({ label, icon: Icon, scopeActive, links }) => {
        const active = scopeActive || links.some((link) => link.active);

        return (
          <DropdownMenu key={label}>
            <Tooltip content={label} side="bottom">
              <DropdownMenuTrigger
                aria-label={label}
                className={cn(
                  "flex size-8 shrink-0 items-center justify-center gap-2 rounded-md text-sm font-medium outline-none hover:bg-[#49345f] hover:text-white focus-visible:ring-2 focus-visible:ring-[#d2aeff] data-[popup-open]:bg-[#49345f] sm:size-9 @min-[900px]/header:w-auto @min-[900px]/header:px-3",
                  active ? "bg-[#49345f] text-white" : "text-[#e0d6ed]",
                )}
              >
                <Icon aria-hidden="true" className="size-4 shrink-0" />
                <span className="hidden @min-[900px]/header:inline">
                  {label}
                </span>
                <ChevronDown
                  aria-hidden="true"
                  className="hidden size-3.5 shrink-0 @min-[900px]/header:block"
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
            </DropdownMenuContent>
          </DropdownMenu>
        );
      })}
    </nav>
  );
}
