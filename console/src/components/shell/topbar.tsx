"use client";

import { StatusDot } from "@/components/common/status-badge";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { HostTerminalAction } from "@/features/host-terminal/terminal-action";
import { OperatorChatAction } from "@/features/operator-chat/operator-chat-action";
import { useStore } from "@/lib/store";
import { cn } from "@/lib/utils";
import { Check, ChevronDown, ChevronRight, Plus, Server } from "lucide-react";
import { Fragment } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import type { WorkspaceLinks } from "./sidebar";

type CrumbOption = { label: string; href: string; active?: boolean };
type Crumb = { label: string; href?: string; options: CrumbOption[] };

function buildCrumbs(
  pathname: string,
  links: WorkspaceLinks,
  store: ReturnType<typeof useStore>,
): Crumb[] {
  const parts = pathname.split("/").filter(Boolean);
  const options = links.groups.flatMap((group) => group.items);
  const active = options.find((item) => item.active);
  const workspaces = [
    { label: "Platform", href: "/platform/overview" },
    ...store.tenants.map((t) => ({ label: t.name, href: `/t/${t.slug}` })),
  ];
  if (parts[0] === "t") {
    const slug = parts[1];
    const tenant = store.getTenant(slug);
    const tenantPath = `/t/${slug}`;
    const crumbs: Crumb[] = [
      { label: tenant?.name ?? slug, href: tenantPath, options: workspaces },
    ];
    const { projectSlug, environmentName, service } = links;
    let environmentOptions: CrumbOption[] = [];
    if (projectSlug) {
      const project = store.getProject(slug, projectSlug);
      const projectPath = `${tenantPath}/${projectSlug}`;
      crumbs.push({
        label: project?.name ?? projectSlug,
        href: projectPath,
        options: store.tenantProjects
          .filter((p) => p.tenantId === tenant?.id)
          .map((p) => ({
            label: p.name,
            href: `${tenantPath}/${p.slug}`,
          })),
      });
      environmentOptions = (project?.environments ?? []).map((e) => ({
        label: e.name,
        href: `${projectPath}/${encodeURIComponent(e.name)}`,
      }));
      if (environmentName) {
        const envPath = `${projectPath}/${encodeURIComponent(environmentName)}`;
        crumbs.push({
          label: environmentName,
          href: envPath,
          options: [
            ...environmentOptions,
            { label: "Configuration", href: `${projectPath}/secrets` },
          ],
        });
        if (service) {
          const environment = store.getEnvironment(
            slug,
            projectSlug,
            environmentName,
          );
          crumbs.push({
            label: service.name,
            href: `${envPath}?view=overview&service=${service.id}`,
            options: (environment?.services ?? []).map((item) => ({
              label: item.name,
              href: `${envPath}?view=overview&service=${item.id}`,
            })),
          });
        }
      }
    }
    if (active && (!environmentName || active !== options[0])) {
      crumbs.push({
        label: active.label,
        href: active.href,
        options: environmentName
          ? options
          : [...options, ...environmentOptions],
      });
    }
    return crumbs;
  }

  const crumbs: Crumb[] = [
    { label: "Platform", href: "/platform/overview", options: workspaces },
  ];
  if (parts[0] !== "platform" || !parts[1]) return crumbs;
  const section = parts[1];
  const resource = parts[2];
  const labels: Record<string, string> = {
    overview: "Overview",
    "backing-services": "Backing services",
    components: "Components",
    activity: "Tasks",
    secrets: "Configuration",
    host: "Host",
    agents: "Agents",
    settings: "Settings",
  };
  crumbs.push({
    label: labels[section] ?? section,
    href: `/platform/${section}`,
    options: [],
  });
  if (resource && section === "agents") {
    crumbs.push({
      label:
        store.platform.agents.find((a) => a.id === resource)?.host ?? resource,
      href: pathname,
      options: store.platform.agents.map((a) => ({
        label: a.host,
        href: `/platform/agents/${a.id}`,
      })),
    });
  }
  if (resource && section === "backing-services") {
    crumbs.push({
      label:
        store.backingProjects.find((g) => g.id === resource)?.name ?? resource,
      href: pathname,
      options: store.backingProjects.map((g) => ({
        label: g.name,
        href: `/platform/backing-services/${g.id}`,
      })),
    });
  }
  if (resource && section === "components") {
    crumbs.push({
      label:
        store.platform.components.find((c) => c.kind === resource)?.name ??
        resource,
      href: pathname,
      options: [],
    });
  }
  if (
    active &&
    active.href !== crumbs.at(-1)?.href &&
    (section === "settings" || active !== options[0])
  ) {
    crumbs.push({ label: active.label, href: active.href, options });
  }
  return crumbs;
}

export function WorkspaceBreadcrumbs({
  links,
  pathname,
  onNewTenant,
}: {
  pathname: string;
  links: WorkspaceLinks;
  onNewTenant?: () => void;
}) {
  const navigate = useNavigate();
  const store = useStore();
  const crumbs = buildCrumbs(pathname, links, store);
  return (
    <nav
      aria-label="Breadcrumb"
      className="flex min-w-0 items-center gap-1 overflow-x-auto whitespace-nowrap py-1 text-[13px]"
    >
      {crumbs.map((c, i) => (
        <Fragment key={i}>
          {i > 0 && (
            <ChevronRight
              aria-hidden
              className="size-3.5 shrink-0 text-muted-foreground/65"
            />
          )}
          <div className="flex shrink-0 items-center gap-0.5">
            {c.href && i < crumbs.length - 1 ? (
              <Link
                to={c.href}
                className="rounded-md px-1.5 py-0.5 text-muted-foreground outline-none transition-colors hover:bg-accent hover:text-primary focus-visible:ring-1 focus-visible:ring-ring"
              >
                {c.label}
              </Link>
            ) : (
              <span
                aria-current={i === crumbs.length - 1 ? "page" : undefined}
                className={cn(
                  "whitespace-nowrap px-1.5 py-0.5",
                  i < crumbs.length - 1
                    ? "text-muted-foreground"
                    : "font-semibold text-foreground",
                )}
              >
                {c.label}
              </span>
            )}
            {c.options.length > 0 && (
              <DropdownMenu>
                <DropdownMenuTrigger
                  aria-label={`Open ${c.label} menu`}
                  className="flex items-center rounded-md p-1 text-muted-foreground/60 outline-none transition-colors hover:bg-muted hover:text-foreground focus-visible:ring-1 focus-visible:ring-ring"
                >
                  <ChevronDown className="size-3.5" />
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="max-w-64">
                  {c.options.map((o) => (
                    <DropdownMenuItem
                      key={o.href}
                      onClick={() => navigate(o.href)}
                    >
                      <span className="flex-1 truncate">{o.label}</span>
                      {(o.active ?? o.href === c.href) && (
                        <Check className="size-4 text-primary" />
                      )}
                    </DropdownMenuItem>
                  ))}
                  {i === 0 && onNewTenant && (
                    <>
                      <DropdownMenuSeparator />
                      <DropdownMenuItem onClick={onNewTenant}>
                        <Plus />
                        New tenant
                      </DropdownMenuItem>
                    </>
                  )}
                </DropdownMenuContent>
              </DropdownMenu>
            )}
          </div>
        </Fragment>
      ))}
    </nav>
  );
}

export function ConsoleUtilities({ pathname }: { pathname: string }) {
  const [search] = useSearchParams();
  const { host } = useStore();
  const chatContext = new URLSearchParams();
  for (const key of ["view", "panel", "service", "task"]) {
    const value = search.get(key);
    if (value) chatContext.set(key, value);
  }
  const chatPage = chatContext.size ? `${pathname}?${chatContext}` : pathname;

  return (
    <div className="flex shrink-0 items-center gap-1 sm:gap-2">
      <HostTerminalAction />
      <OperatorChatAction page={chatPage} />
      {host ? (
        <Link
          to="/platform/host"
          className="hidden items-center gap-3 rounded-md px-2 py-1.5 text-xs hover:bg-[#49345f] @min-[1280px]/header:flex"
          aria-label={`Host ${host.hostname}: Controller ${host.controller.status}, Agent ${host.agent.status}`}
        >
          <span className="flex items-center gap-1.5">
            <StatusDot status={host.controller.status} />
            <span className="text-[#e0d6ed]">Controller</span>
          </span>
          <span className="flex items-center gap-1.5">
            <StatusDot status={host.agent.status} />
            <span className="text-[#e0d6ed]">Agent</span>
          </span>
        </Link>
      ) : (
        <div className="hidden items-center gap-2 rounded-lg border border-[#5a476d] px-2.5 py-1.5 text-xs text-[#e0d6ed] @min-[1280px]/header:flex">
          <Server className="size-3.5" /> Host health unavailable
        </div>
      )}
    </div>
  );
}
