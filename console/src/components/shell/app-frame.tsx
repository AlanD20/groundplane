"use client";

import { ContextReturnLink } from "@/components/common/context-link";
import { FormActionsProvider } from "@/components/common/form-actions";
import { ThemeToggle } from "@/components/common/theme-toggle";
import { Button } from "@/components/ui/button";
import { DialogTitle } from "@/components/ui/dialog";
import { Drawer, DrawerContent } from "@/components/ui/drawer";
import { Tooltip, TooltipProvider } from "@/components/ui/tooltip";
import { HostTerminalPanel } from "@/features/host-terminal/terminal-panel";
import { HostTerminalProvider } from "@/features/host-terminal/terminal-provider";
import { TaskChatHandoffProvider } from "@/features/operator-chat/task-chat-handoff";
import { TaskNotifications } from "@/features/task/task-access";
import { useStore } from "@/lib/store";
import { cn } from "@/lib/utils";
import { Menu, PanelLeftClose, PanelLeftOpen } from "lucide-react";
import { useEffect, useState } from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { Brand } from "./brand";
import { PlatformNavigation } from "./platform-navigation";
import { Sidebar, hasWorkspaceNavigation } from "./sidebar";
import { ConsoleUtilities, WorkspaceBreadcrumbs } from "./topbar";
import { WorkspaceSwitcher } from "./workspace-switcher";
import "./shell.css";

function useWorkspace(pathname: string): {
  kind: "platform" | "tenant";
  slug: string;
} {
  const parts = pathname.split("/").filter(Boolean);
  if (parts[0] === "t" && parts[1]) return { kind: "tenant", slug: parts[1] };
  return { kind: "platform", slug: "platform" };
}

// The project the current route lives under, if any (/t/<tenant>/<project>/…).
// parts[2] is only a project when it actually names one — tenant-level
// sections (runners, activity, settings) must never trigger the project nav.
function useProjectSlug(
  pathname: string,
  projectSlugs: string[],
): string | undefined {
  const parts = pathname.split("/").filter(Boolean);
  if (
    parts[0] === "t" &&
    parts[1] &&
    parts[2] &&
    projectSlugs.includes(parts[2])
  )
    return parts[2];
  return undefined;
}

export function AppFrame({ children }: { children: React.ReactNode }) {
  return (
    <TaskChatHandoffProvider>
      <AppFrameContent>{children}</AppFrameContent>
    </TaskChatHandoffProvider>
  );
}

function AppFrameContent({ children }: { children: React.ReactNode }) {
  const { pathname, search } = useLocation();
  const workspace = useWorkspace(pathname);
  const hasLocalNavigation = hasWorkspaceNavigation(pathname);
  const navigate = useNavigate();
  function toggleTenantForm() {
    const overview = "/platform/overview";
    if (
      pathname === overview &&
      new URLSearchParams(search).get("create") === "tenant"
    ) {
      const next = new URLSearchParams(search);
      next.delete("create");
      navigate({ pathname, search: next.toString() }, { replace: true });
    } else {
      navigate(`${overview}?create=tenant`);
    }
  }
  const { tenantProjects, resourceRefreshErrors, retryResourceRefresh } =
    useStore();
  const projectSlug = useProjectSlug(
    pathname,
    tenantProjects.map((p) => p.slug),
  );

  const [collapsed, setCollapsed] = useState(() => {
    try {
      return (
        localStorage.getItem("groundplane-secondary-nav-collapsed") === "true"
      );
    } catch {
      return false;
    }
  });
  const toggleNavigation = () =>
    setCollapsed((current) => {
      try {
        localStorage.setItem(
          "groundplane-secondary-nav-collapsed",
          String(!current),
        );
      } catch {
        /* Preference storage may be unavailable. */
      }
      return !current;
    });
  const [mobileOpen, setMobileOpen] = useState(false);
  useEffect(() => setMobileOpen(false), [pathname, search]);

  return (
    <HostTerminalProvider>
      <TooltipProvider>
        <div className="grid h-dvh min-h-0 grid-rows-[minmax(0,1fr)_auto] overflow-hidden">
          <a
            href="#console-main"
            className="sr-only fixed left-4 top-4 z-[100] rounded-md bg-popover p-3 text-sm focus:not-sr-only"
          >
            Skip to content
          </a>
          <div
            className={cn(
              "console-shell relative flex min-h-0 w-full overflow-hidden",
              "[--global-header-height:54px] [--workspace-header-height:44px]",
              hasLocalNavigation
                ? collapsed
                  ? "lg:[--desktop-navigation-width:60px]"
                  : "lg:[--desktop-navigation-width:224px]"
                : "[--desktop-navigation-width:0px]",
            )}
          >
            <div className="@container/header flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
              <header className="console-global-header relative z-30 flex h-[var(--global-header-height)] shrink-0 items-center gap-2 px-2 sm:gap-4 sm:px-5">
                <Brand compact />
                <PlatformNavigation pathname={pathname} />
                <div className="console-header-utilities ml-auto flex shrink-0 items-center gap-0.5 sm:gap-1">
                  <ConsoleUtilities pathname={pathname} />
                  <TaskNotifications />
                  <ThemeToggle iconOnly />
                </div>
              </header>

              <div className="relative z-30 flex h-[var(--workspace-header-height)] shrink-0 items-center gap-2 border-b border-border bg-card px-2 sm:px-5">
                {hasLocalNavigation && (
                  <Button
                    variant="ghost"
                    size="icon-sm"
                    aria-label="Open workspace navigation"
                    aria-expanded={mobileOpen}
                    onClick={() => setMobileOpen(true)}
                    className="shrink-0 text-muted-foreground lg:hidden"
                  >
                    <Menu className="size-4" aria-hidden />
                  </Button>
                )}
                <WorkspaceBreadcrumbs
                  pathname={pathname}
                  onNewTenant={
                    hasLocalNavigation && collapsed
                      ? toggleTenantForm
                      : undefined
                  }
                />
              </div>

              <div className="flex min-h-0 flex-1">
                {hasLocalNavigation && (
                  <aside className="hidden min-h-0 w-[var(--desktop-navigation-width)] shrink-0 flex-col border-r border-border bg-sidebar lg:flex">
                    <div
                      className={cn(
                        "flex min-h-12 shrink-0 items-center pt-2",
                        collapsed ? "justify-center px-2" : "gap-1 px-3",
                      )}
                    >
                      {!collapsed && (
                        <div className="min-w-0 flex-1">
                          <WorkspaceSwitcher
                            workspace={workspace}
                            onNewTenant={toggleTenantForm}
                          />
                        </div>
                      )}
                      <Tooltip
                        content={
                          collapsed
                            ? "Expand navigation"
                            : "Collapse navigation"
                        }
                        side="right"
                      >
                        <Button
                          variant="ghost"
                          size="icon"
                          aria-label={
                            collapsed
                              ? "Expand navigation"
                              : "Collapse navigation"
                          }
                          aria-controls="desktop-workspace-navigation"
                          aria-expanded={!collapsed}
                          onClick={toggleNavigation}
                        >
                          {collapsed ? <PanelLeftOpen /> : <PanelLeftClose />}
                        </Button>
                      </Tooltip>
                    </div>
                    <div
                      id="desktop-workspace-navigation"
                      className="flex-1 overflow-y-auto"
                    >
                      <Sidebar
                        workspace={workspace}
                        projectSlug={projectSlug}
                        pathname={pathname}
                        collapsed={collapsed}
                      />
                    </div>
                  </aside>
                )}
                <div className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
                  <main
                    id="console-main"
                    data-local-navigation={hasLocalNavigation}
                    tabIndex={-1}
                    className="mx-auto w-full max-w-[1640px] flex-1 overflow-y-auto px-4 pb-12 pt-7 outline-none sm:px-6 lg:px-[clamp(24px,2.4vw,44px)] console-content"
                  >
                    <div className="console-page" key={pathname}>
                      <ContextReturnLink />
                      {resourceRefreshErrors.length > 0 && (
                        <div
                          role="alert"
                          className="mb-5 flex flex-wrap items-center justify-between gap-3 rounded-lg border border-warning/40 bg-warning/10 p-4 text-sm"
                        >
                          <div>
                            <p className="font-medium">
                              Some resource details could not be refreshed after
                              an operation.
                            </p>
                            <p className="mt-1 text-xs text-muted-foreground">
                              {resourceRefreshErrors.join(" · ")}
                            </p>
                          </div>
                          <Button
                            variant="outline"
                            size="sm"
                            onClick={retryResourceRefresh}
                          >
                            Retry refresh
                          </Button>
                        </div>
                      )}
                      <FormActionsProvider>{children}</FormActionsProvider>
                    </div>
                  </main>
                </div>
              </div>
            </div>
            <Drawer open={mobileOpen} onOpenChange={setMobileOpen}>
              <DrawerContent
                className="left-0 right-auto max-w-80 border-l-0 border-r p-0 data-[ending-style]:-translate-x-full data-[starting-style]:-translate-x-full"
                onClick={(event) => {
                  if (
                    event.target instanceof Element &&
                    event.target.closest("a")
                  ) {
                    setMobileOpen(false);
                  }
                }}
              >
                <DialogTitle className="sr-only">
                  Workspace navigation
                </DialogTitle>
                <div className="border-b border-border px-3 py-2">
                  <WorkspaceSwitcher
                    workspace={workspace}
                    onNewTenant={() => {
                      setMobileOpen(false);
                      toggleTenantForm();
                    }}
                  />
                </div>
                <div className="min-h-0 flex-1 overflow-y-auto">
                  <Sidebar
                    workspace={workspace}
                    projectSlug={projectSlug}
                    pathname={pathname}
                  />
                </div>
              </DrawerContent>
            </Drawer>
          </div>
          <HostTerminalPanel />
        </div>
      </TooltipProvider>
    </HostTerminalProvider>
  );
}
