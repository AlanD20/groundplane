import {
  deploymentRunParam,
  deploymentReleaseParam,
} from "@/features/release/deployment-run-navigation";
import {
  settingsDestinations,
  settingsDestination,
} from "@/features/platform-settings/workspace-navigation";
import {
  coreDNSDestinations,
  imageDestinations,
} from "@/features/platform-host/workspace-navigation";
import { Link, useSearchParams } from "react-router-dom";
import {
  ArrowLeft,
  Layers,
  Braces,
  GitBranch,
  GitPullRequest,
  Settings,
  FolderKanban,
  Activity,
  Server,
  Cpu,
  Database,
  Package,
  Boxes,
  Building2,
  type LucideIcon,
} from "lucide-react";
import {
  WorkspaceNavigation,
  type NavigationGroup,
} from "@/components/common/workspace-navigation";
import {
  environmentNavigation,
  environmentSections,
} from "@/features/environment/workspace-navigation";
import {
  serviceDestination,
  serviceDestinations,
  backingDestination,
  backingDestinations,
} from "@/features/service/workspace-navigation";
import { useStore } from "@/lib/store";
import { Tooltip } from "@/components/ui/tooltip";
import { cn } from "@/lib/utils";

// Global destinations with no local sections need only the Platform rail.
export function hasWorkspaceNavigation(pathname: string) {
  const [scope, section, resource] = pathname.split("/").filter(Boolean);
  return (
    scope === "t" ||
    (scope === "platform" &&
      (section === "overview" ||
        section === "host" ||
        section === "settings" ||
        section === "components" ||
        (section === "backing-services" && !!resource)))
  );
}

export function Sidebar({
  workspace,
  projectSlug,
  pathname,
  collapsed = false,
}: {
  workspace: { kind: "platform" | "tenant"; slug: string };
  projectSlug?: string;
  pathname: string;
  collapsed?: boolean;
}) {
  const store = useStore();
  const [search] = useSearchParams();
  const parts = pathname.split("/").filter(Boolean);
  const tenant = store.getTenant(workspace.slug);
  const project = projectSlug
    ? store.getProject(workspace.slug, projectSlug)
    : undefined;
  const env =
    project && parts[3]
      ? store.getEnvironment(
          workspace.slug,
          project.slug,
          decodeURIComponent(parts[3]),
        )
      : undefined;
  const service = env?.services.find(
    (entry) => entry.id === search.get("service"),
  );
  const tenantPath = `/t/${workspace.slug}`;
  const projectPath = project ? `${tenantPath}/${project.slug}` : "";
  const envPath = env ? `${projectPath}/${encodeURIComponent(env.name)}` : "";
  let parent: { label: string; href: string } | undefined;
  let groups: NavigationGroup[];
  const item = (label: string, href: string, icon: LucideIcon) => ({
    label,
    href,
    icon,
    active: pathname === href,
  });
  const integrations = (path: string): NavigationGroup => ({
    label: "Integrations",
    items: [
      {
        ...item("GitHub", `${path}?view=integrations&panel=github`, GitBranch),
        active: pathname === path && search.get("view") === "integrations",
      },
    ],
  });

  if (env) {
    parent = service
      ? {
          label: `${env.name} · Environment`,
          href: `${envPath}?${new URLSearchParams([...search].filter(([key]) => key !== "service" && key !== "serviceTab" && key !== deploymentRunParam && key !== deploymentReleaseParam))}`,
        }
      : { label: `${project!.name} · Project`, href: projectPath };
    if (service) {
      groups = [
        {
          label: `Service · ${service.name}`,
          items: serviceDestinations.map((entry) => {
            const next = new URLSearchParams(search);
            next.set("serviceTab", entry.key);
            next.delete(deploymentRunParam);
            next.delete(deploymentReleaseParam);
            return {
              label: entry.label,
              icon: entry.icon,
              href: `${envPath}?${next}`,
              active:
                pathname === envPath &&
                serviceDestination(search) === entry.key,
            };
          }),
        },
      ];
    } else {
      const current = environmentNavigation(search);
      groups = environmentSections.map((section) => ({
        label:
          section.key === "overview"
            ? `Environment · ${env.name}`
            : section.label,
        items: section.panels.map((panel) => ({
          label: panel.label,
          icon: panel.icon,
          href: `${envPath}?view=${section.key}&panel=${panel.key}`,
          active: pathname === envPath && current.panel.key === panel.key,
        })),
      }));
    }
  } else if (project) {
    parent = {
      label: `${tenant?.name ?? workspace.slug} · Tenant`,
      href: tenantPath,
    };
    groups = [
      {
        label: `Project · ${project.name}`,
        items: [
          {
            ...item("Environments", projectPath, Layers),
            active:
              pathname === projectPath &&
              !["runners", "monitoring", "previews", "integrations"].includes(
                search.get("view") ?? "",
              ),
          },
          {
            ...item("Runners", `${projectPath}?view=runners`, GitBranch),
            active:
              pathname === projectPath && search.get("view") === "runners",
          },
          {
            ...item(
              "PR previews",
              `${projectPath}?view=previews`,
              GitPullRequest,
            ),
            active:
              pathname === projectPath && search.get("view") === "previews",
          },
          {
            ...item("Monitoring", `${projectPath}?view=monitoring`, Activity),
            active:
              pathname === projectPath && search.get("view") === "monitoring",
          },
          item("Configuration", `${projectPath}/secrets`, Braces),
          item("Settings", `${projectPath}/settings`, Settings),
        ],
      },
      integrations(projectPath),
    ];
  } else if (workspace.kind === "tenant") {
    groups = [
      {
        label: `Tenant · ${tenant?.name ?? workspace.slug}`,
        items: [
          {
            ...item("Projects", tenantPath, FolderKanban),
            active:
              pathname === tenantPath &&
              !["monitoring", "integrations"].includes(search.get("view") ?? ""),
          },
          {
            ...item("Monitoring", `${tenantPath}?view=monitoring`, Activity),
            active:
              pathname === tenantPath && search.get("view") === "monitoring",
          },
          item("Runners", `${tenantPath}/runners`, GitBranch),
          item("Tasks", `${tenantPath}/activity`, Activity),
          item("Settings", `${tenantPath}/settings`, Settings),
        ],
      },
      integrations(tenantPath),
    ];
  } else if (parts[1] === "backing-services" && parts[2]) {
    const backing = store.getBackingProject(parts[2]);
    parent = {
      label: "All backing services",
      href: "/platform/backing-services",
    };
    const selected = backingDestination(search);
    groups = [
      {
        label: `Backing Service · ${backing?.name ?? parts[2]}`,
        items: backingDestinations.map((entry) => ({
          label: entry.label,
          icon: entry.icon,
          href: `${pathname}?${new URLSearchParams([...search].filter(([key]) => key !== "tab").concat([["tab", entry.key]]))}`,
          active: selected === entry.key,
        })),
      },
    ];
  } else if (
    (parts[1] === "components" && parts[2] === "coredns") ||
    (parts[1] === "host" && parts[2] === "images" && search.has("image"))
  ) {
    const isImage = parts[2] === "images";
    const key = isImage ? "imageTab" : "tab";
    const destinations = isImage ? imageDestinations : coreDNSDestinations;
    const selected = destinations.some((entry) => entry.key === search.get(key))
      ? search.get(key)
      : "overview";
    const parentSearch = new URLSearchParams(search);
    parentSearch.delete("image");
    parentSearch.delete("imageTab");
    parent = {
      label: isImage ? "All images" : "Components",
      href: isImage ? `${pathname}?${parentSearch}` : "/platform/components",
    };
    groups = [
      {
        label: isImage ? "Image" : "CoreDNS",
        items: destinations.map((entry) => {
          const next = new URLSearchParams(search);
          next.set(key, entry.key);
          return {
            ...entry,
            href: `${pathname}?${next}`,
            active: selected === entry.key,
          };
        }),
      },
    ];
  } else if (parts[1] === "host" || parts[1] === "components") {
    groups = [
      {
        label: "Host",
        items: [
          item("Overview", "/platform/host", Server),
          item("Controller", "/platform/host/controller", Cpu),
          item("etcd", "/platform/host/etcd", Database),
          item("Images", "/platform/host/images", Package),
          item("Monitoring", "/platform/host/monitoring", Activity),
          item("Components", "/platform/components", Boxes),
        ],
      },
    ];
  } else if (parts[1] === "settings") {
    groups = [
      {
        label: "Platform settings",
        items: settingsDestinations.map((entry) => ({
          ...entry,
          href: `/platform/settings?tab=${entry.key}`,
          active: settingsDestination(search) === entry.key,
        })),
      },
    ];
  } else if (parts[1] === "overview") {
    groups = [
      {
        label: "Tenants",
        items: store.tenants.map((entry) =>
          item(entry.name, `/t/${entry.slug}`, Building2),
        ),
      },
    ];
  } else return null;
  return (
    <div
      className={cn(
        "console-workspace-rail space-y-4 pb-4 pt-3",
        collapsed ? "px-2" : "px-3",
      )}
    >
      {parent && (
        <Tooltip content={parent.label} side="right">
          <Link
            to={parent.href}
            aria-label={collapsed ? parent.label : undefined}
            className={cn(
              "flex min-h-9 items-center gap-2 rounded-md text-xs text-muted-foreground outline-none hover:bg-sidebar-accent hover:text-primary focus-visible:ring-2 focus-visible:ring-ring",
              collapsed ? "justify-center" : "px-3",
            )}
          >
            <ArrowLeft className="size-4 shrink-0" aria-hidden />
            {!collapsed && (
              <span className="[overflow-wrap:anywhere]">{parent.label}</span>
            )}
          </Link>
        </Tooltip>
      )}
      <WorkspaceNavigation
        label="Selected workspace"
        groups={groups}
        collapsed={collapsed}
      />
    </div>
  );
}
