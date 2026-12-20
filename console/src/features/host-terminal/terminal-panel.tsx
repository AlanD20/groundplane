import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Button } from "@/components/ui/button";
import {
  ContextMenu,
  ContextMenuTrigger,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
} from "@/components/ui/context-menu";
import { cn } from "@/lib/utils";
import { Input } from "@/components/ui/input";
import {
  Box,
  Eraser,
  Maximize,
  Minimize,
  Server,
  GripHorizontal,
  Minus,
  SquareTerminal,
  X,
  Plus,
  Pencil,
  Square,
} from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { useHostTerminal } from "./terminal-provider";
import { TerminalViewport } from "./terminal-viewport";

export function HostTerminalPanel() {
  const terminal = useHostTerminal();
  const activeViewport = useRef<{ clear: () => void }>(null);
  const activeTab = terminal.tabs.find((tab) => tab.id === terminal.activeId);
  const session = terminal.session;
  const target =
    session?.kind === "container"
      ? session.container_name || session.container_id?.slice(0, 12)
      : session?.host;
  const maximizeLabel = terminal.maximized
    ? "Restore terminal panel"
    : "Maximize terminal in this tab";
  const [confirmCloseAll, setConfirmCloseAll] = useState(false);
  const [confirmClose, setConfirmClose] = useState<string | null>(null);
  const [renaming, setRenaming] = useState<string | null>(null);
  const [name, setName] = useState("");
  const [closeAfterTerminate, setCloseAfterTerminate] = useState(false);
  const [pendingClose, setPendingClose] = useState<string[]>([]);
  const rename = (tab: { id: string; name: string }) => {
    setName(tab.name);
    setRenaming(tab.id);
  };
  useEffect(() => {
    if (terminal.visible && terminal.activeId) {
      document
        .getElementById(`terminal-tab-${terminal.activeId}`)
        ?.scrollIntoView({ block: "nearest", inline: "nearest" });
    }
  }, [terminal.activeId, terminal.visible]);
  const requestClose = (id: string) => {
    const tab = terminal.tabs.find((item) => item.id === id);
    if (tab?.connection.getSnapshot().session.state === "active") {
      setCloseAfterTerminate(true);
      setConfirmClose(id);
    } else terminal.closeTab(id);
  };
  useEffect(() => {
    const releases = pendingClose.map((id) => {
      const tab = terminal.tabs.find((item) => item.id === id);
      if (!tab) return () => {};
      let unsubscribe = () => {};
      const finish = () => {
        if (tab.connection.getSnapshot().session.state !== "active") {
          unsubscribe();
          terminal.closeTab(id);
          setPendingClose((current) => current.filter((item) => item !== id));
        }
      };
      unsubscribe = tab.connection.subscribe(finish);
      finish();
      return unsubscribe;
    });
    return () => {
      for (const release of releases) release();
    };
  }, [pendingClose, terminal.tabs, terminal.closeTab]);
  const renderPanel = Boolean(
    terminal.tabs.length || terminal.opening || terminal.openError,
  );

  if (!renderPanel) return null;

  const status =
    terminal.session?.state === "active"
      ? terminal.connected
        ? "Active"
        : "Reconnecting"
      : terminal.session?.reason
        ? formatReason(terminal.session.reason)
        : "Closed";

  return (
    <>
      <section
        aria-label="Terminal"
        className={cn(
          "@container flex min-h-0 min-w-0 flex-col overflow-hidden border-t border-border bg-card text-foreground",
          !terminal.visible && "hidden",
          terminal.maximized && "fixed inset-0 z-50 border-0",
        )}
        style={terminal.maximized ? undefined : { height: terminal.height }}
      >
        {!terminal.maximized ? (
          <div
            role="separator"
            aria-label="Resize terminal"
            aria-orientation="horizontal"
            tabIndex={0}
            className="group flex h-2 shrink-0 cursor-row-resize touch-none items-center justify-center outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
            onPointerDown={(event) => {
              event.currentTarget.setPointerCapture(event.pointerId);
              const startY = event.clientY;
              const startHeight = terminal.height;
              const move = (moveEvent: PointerEvent) =>
                terminal.setHeight(startHeight + startY - moveEvent.clientY);
              const stop = () => {
                window.removeEventListener("pointermove", move);
                window.removeEventListener("pointerup", stop);
              };
              window.addEventListener("pointermove", move);
              window.addEventListener("pointerup", stop);
            }}
            onKeyDown={(event) => {
              if (event.key === "ArrowUp" || event.key === "ArrowDown") {
                event.preventDefault();
                terminal.setHeight(
                  terminal.height + (event.key === "ArrowUp" ? 24 : -24),
                );
              }
            }}
          >
            <GripHorizontal className="size-4 text-muted-foreground group-hover:text-primary" />
          </div>
        ) : null}
        <div className="flex shrink-0 items-center gap-2 border-b px-2 py-1.5 text-xs @lg:gap-3 @lg:px-3">
          <span className="flex shrink-0 items-center gap-2 text-sm font-semibold">
            <SquareTerminal className="size-4 text-primary" aria-hidden />
            <span className="hidden @lg:inline">Terminal</span>
          </span>
          {session ? (
            <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-2 gap-y-0.5 @lg:gap-x-3">
              <span className="flex items-center gap-1.5">
                <span
                  className={cn(
                    "size-1.5 rounded-full",
                    session.state !== "active"
                      ? "bg-muted-foreground"
                      : terminal.connected
                        ? "bg-success"
                        : "bg-warning",
                  )}
                />
                {status}
                {session.state === "terminated" && session.exit_code != null
                  ? ` · exit ${session.exit_code}`
                  : null}
              </span>
              <code
                className="order-last w-full truncate @lg:order-none @lg:w-auto @lg:max-w-[38%]"
                title={`${session.user}@${target}`}
              >
                {session.user}@{target}
              </code>
              <span className="hidden text-muted-foreground @3xl:inline">
                {session.kind === "container"
                  ? "Container shell"
                  : "Host terminal"}
              </span>
              {session.state === "active" && (
                <span
                  className="text-muted-foreground tabular-nums @lg:ml-auto"
                  title="Time remaining before inactivity disconnect"
                >
                  <span className="hidden @lg:inline">Idle limit · </span>
                  {formatRemaining(terminal.remainingSeconds)}
                </span>
              )}
            </div>
          ) : (
            <span className="text-muted-foreground">
              {terminal.opening ? "Opening shell…" : "No active session"}
            </span>
          )}
          <div className="ml-auto flex shrink-0 items-center gap-0.5">
            {activeTab && (
              <>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  title="Rename tab"
                  aria-label="Rename tab"
                  onClick={() => rename(activeTab)}
                >
                  <Pencil />
                </Button>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  title="Clear screen"
                  aria-label="Clear screen"
                  onClick={() => activeViewport.current?.clear()}
                >
                  <Eraser />
                </Button>
                <span className="mx-1 h-4 border-l" />
              </>
            )}
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              title={maximizeLabel}
              aria-label={maximizeLabel}
              onClick={() => terminal.setMaximized(!terminal.maximized)}
            >
              {terminal.maximized ? <Minimize /> : <Maximize />}
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              title="Hide terminal"
              aria-label="Hide terminal"
              onClick={terminal.hide}
            >
              <Minus />
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="icon-sm"
              title="Close terminal"
              aria-label="Close terminal"
              onClick={() => setConfirmCloseAll(true)}
            >
              <X />
            </Button>
          </div>
        </div>
        <div
          role="tablist"
          aria-label="Host shells"
          className="flex shrink-0 items-center gap-1 overflow-x-auto bg-muted/30 px-2 py-1"
        >
          {terminal.tabs.map((tab, index) => (
            <ContextMenu key={tab.id}>
              <ContextMenuTrigger
                className={cn(
                  "flex shrink-0 items-center rounded-md",
                  terminal.activeId === tab.id
                    ? "bg-primary/10 text-primary"
                    : "text-muted-foreground hover:bg-muted",
                )}
              >
                <Button
                  id={`terminal-tab-${tab.id}`}
                  role="tab"
                  aria-selected={terminal.activeId === tab.id}
                  aria-controls={`terminal-panel-${tab.id}`}
                  tabIndex={terminal.activeId === tab.id ? 0 : -1}
                  variant="ghost"
                  size="sm"
                  className="gap-2 text-xs hover:bg-transparent hover:text-inherit"
                  title={tab.name}
                  onClick={() => terminal.selectTab(tab.id)}
                  onDoubleClick={() => rename(tab)}
                  onPointerDown={(event) => {
                    // Pointer selection returns directly to shell input; arrow-key
                    // navigation keeps focus on the tablist.
                    if (event.button === 0) event.preventDefault();
                  }}
                  onKeyDown={(event) => {
                    if (event.key === "Delete") {
                      event.preventDefault();
                      requestClose(tab.id);
                      return;
                    }
                    const next =
                      event.key === "ArrowRight"
                        ? (index + 1) % terminal.tabs.length
                        : event.key === "ArrowLeft"
                          ? (index + terminal.tabs.length - 1) %
                            terminal.tabs.length
                          : event.key === "Home"
                            ? 0
                            : event.key === "End"
                              ? terminal.tabs.length - 1
                              : -1;
                    if (next >= 0) {
                      event.preventDefault();
                      terminal.selectTab(terminal.tabs[next].id);
                      document
                        .getElementById(
                          `terminal-tab-${terminal.tabs[next].id}`,
                        )
                        ?.focus();
                    }
                  }}
                >
                  {tab.connection.getSnapshot().session.kind === "container" ? (
                    <Box aria-hidden />
                  ) : (
                    <Server aria-hidden />
                  )}
                  <span className="max-w-36 truncate">
                    {tab.name}
                    {pendingClose.includes(tab.id) ? " · Closing…" : ""}
                  </span>
                </Button>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  aria-label={`Close ${tab.name}`}
                  title={`Close ${tab.name}`}
                  onClick={() => requestClose(tab.id)}
                >
                  <X className="size-3.5" />
                </Button>
              </ContextMenuTrigger>
              <ContextMenuContent>
                <ContextMenuItem onClick={() => rename(tab)}>
                  <Pencil />
                  Rename
                </ContextMenuItem>
                <ContextMenuItem onClick={() => requestClose(tab.id)}>
                  <X />
                  Close tab
                </ContextMenuItem>
                <ContextMenuSeparator />
                <ContextMenuItem
                  variant="destructive"
                  onClick={() => {
                    setCloseAfterTerminate(false);
                    setConfirmClose(tab.id);
                  }}
                >
                  <Square />
                  Terminate session
                </ContextMenuItem>
              </ContextMenuContent>
            </ContextMenu>
          ))}
          <Button
            type="button"
            variant="ghost"
            size="icon-sm"
            aria-label="New terminal tab"
            title="New terminal tab"
            disabled={terminal.opening || pendingClose.length > 0}
            onClick={() => void terminal.newTab()}
          >
            <Plus />
          </Button>
        </div>
        {terminal.error || terminal.openError ? (
          <div
            role="alert"
            className="overflow-auto border-b border-destructive/20 bg-destructive/10 px-4 py-2 text-xs text-destructive"
          >
            {terminal.openError ?? terminal.error}
          </div>
        ) : null}
        {terminal.tabs.map((tab) => (
          <TerminalViewport
            key={tab.id}
            ref={terminal.activeId === tab.id ? activeViewport : undefined}
            id={tab.id}
            active={terminal.activeId === tab.id}
          />
        ))}
      </section>

      <Dialog open={confirmCloseAll} onOpenChange={setConfirmCloseAll}>
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Close terminal?</DialogTitle>
            <DialogDescription>
              Keep these tabs running in the background, or terminate all
              sessions in this terminal panel and their running processes.
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => {
                terminal.hide();
                setConfirmCloseAll(false);
              }}
            >
              Keep in background
            </Button>
            <Button
              variant="destructive"
              disabled={terminal.opening}
              onClick={() => {
                setPendingClose((current) => [
                  ...new Set([
                    ...current,
                    ...terminal.tabs.map((tab) => tab.id),
                  ]),
                ]);
                for (const tab of terminal.tabs) tab.connection.terminate();
                if (!terminal.tabs.length) terminal.hide();
                setConfirmCloseAll(false);
              }}
            >
              Terminate all sessions
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
      <Dialog
        open={confirmClose !== null}
        onOpenChange={(open) => {
          if (!open) setConfirmClose(null);
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>
              {closeAfterTerminate ? "Close" : "Terminate"}{" "}
              {terminal.tabs.find((tab) => tab.id === confirmClose)?.name ??
                "terminal"}
              ?
            </DialogTitle>
            <DialogDescription>
              This terminates this shell and its running processes.
              {closeAfterTerminate
                ? " The tab closes once the session ends."
                : " The tab and its output remain available."}
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => {
                setConfirmClose(null);
              }}
            >
              Cancel
            </Button>
            <Button
              variant="destructive"
              onClick={() => {
                if (closeAfterTerminate && confirmClose)
                  setPendingClose((current) =>
                    current.includes(confirmClose)
                      ? current
                      : [...current, confirmClose],
                  );
                terminal.tabs
                  .find((tab) => tab.id === confirmClose)
                  ?.connection.terminate();
                setConfirmClose(null);
              }}
            >
              Terminate session
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
      <Dialog
        open={renaming !== null}
        onOpenChange={(open) => {
          if (!open) setRenaming(null);
        }}
      >
        <DialogContent>
          <form
            className="space-y-4"
            onSubmit={(event) => {
              event.preventDefault();
              if (renaming && name.trim()) {
                terminal.renameTab(renaming, name);
                setRenaming(null);
              }
            }}
          >
            <DialogHeader>
              <DialogTitle>Rename terminal tab</DialogTitle>
              <DialogDescription>
                This label only identifies the tab.
              </DialogDescription>
            </DialogHeader>
            <Input
              aria-label="Tab name"
              value={name}
              onChange={(event) => setName(event.target.value)}
              maxLength={40}
              required
              autoFocus
            />
            <DialogFooter>
              <Button
                type="button"
                variant="outline"
                onClick={() => setRenaming(null)}
              >
                Cancel
              </Button>
              <Button type="submit" disabled={!name.trim()}>
                Rename
              </Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </>
  );
}

function formatRemaining(seconds: number) {
  const minutes = Math.floor(seconds / 60);
  const remainder = seconds % 60;
  return `${minutes}:${String(remainder).padStart(2, "0")}`;
}

function formatReason(reason: string) {
  return reason
    .replaceAll("_", " ")
    .replace(/^./, (value) => value.toUpperCase());
}
