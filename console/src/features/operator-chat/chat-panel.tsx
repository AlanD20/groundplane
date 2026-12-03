import {
  lazy,
  Suspense,
  useEffect,
  useRef,
  useState,
  type CSSProperties,
} from "react";
import {
  History,
  LockKeyhole,
  Maximize,
  Minimize,
  Send,
  Server,
  Sparkles,
  Square,
  Trash2,
  X,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";
import { cn } from "@/lib/utils";
import { initialAccess } from "./api";
import { ChatAccessForm, hostScopeLabel } from "./chat-access";
import { ChatComposerModel } from "./chat-composer-model";
import { ChatConnections } from "./chat-connections";
import { ChatHistory } from "./chat-history";
import { ChatMessageRetry } from "./chat-message-retry";
import type { useOperatorChat } from "./use-operator-chat";
import "./operator-chat.css";

const ChatTimeline = lazy(() => import("./chat-timeline"));
const widthKey = "groundplane.operator-chat.width";
const minWidth = 360;
const maxWidth = 720;
const boundWidth = (width: number) =>
  Math.min(maxWidth, Math.max(minWidth, width));

function readWidth() {
  try {
    const saved = Number(localStorage.getItem(widthKey));
    if (Number.isFinite(saved) && saved > 0) return boundWidth(saved);
  } catch {
    // The preference storage can be disabled.
  }
  return 460;
}

export function ChatPanel({
  id,
  chat,
  open,
  close,
}: {
  id: string;
  chat: ReturnType<typeof useOperatorChat>;
  open: boolean;
  close: () => void;
}) {
  const [full, setFull] = useState(false);
  const [width, setWidth] = useState(readWidth);
  const [settings, setSettings] = useState<
    "provider" | "access" | "delete" | "history" | null
  >(null);
  const pointer = useRef<{ x: number; width: number } | null>(null);
  const panel = useRef<HTMLElement>(null);
  const closeButton = useRef<HTMLButtonElement>(null);
  const providerButton = useRef<HTMLButtonElement>(null);
  const composer = useRef<HTMLTextAreaElement>(null);
  const access = chat.session ?? initialAccess;
  const connections = chat.capability?.connections ?? [];
  const selected = connections.find(
    ({ id }) => id === chat.session?.connection_id,
  );
  const [composerAccountId, setComposerAccountId] = useState<string>();
  const composerAccount =
    connections.find(({ id }) => id === composerAccountId) ??
    selected ??
    (connections.length === 1 ? connections[0] : undefined);
  const activeComposerAccount = Boolean(
    selected && composerAccount?.id === selected.id,
  );
  const browserAvailable =
    window.location.protocol === "https:" && chat.capability?.available;
  const browserReady = browserAvailable && chat.capability?.authenticated;
  const showSettings = open && browserReady ? settings : null;
  const canSend = Boolean(
    chat.session &&
    activeComposerAccount &&
    chat.draft.trim() &&
    !chat.running &&
    !chat.operation &&
    chat.stream === "connected",
  );
  const attachment = chat.attachment;

  useEffect(() => {
    if (!open) return;
    const frame = requestAnimationFrame(() => {
      if (composer.current && !composer.current.disabled)
        composer.current.focus();
      else if (!panel.current?.contains(document.activeElement))
        (providerButton.current ?? closeButton.current)?.focus();
    });
    return () => cancelAnimationFrame(frame);
  }, [open, browserReady, chat.session?.id, attachment]);

  function persistWidth(value: number) {
    try {
      localStorage.setItem(widthKey, String(value));
    } catch {
      // Saving the preference is optional.
    }
  }

  function toggleSettings(next: NonNullable<typeof settings>) {
    setSettings((current) => (current === next ? null : next));
  }

  function send() {
    if (canSend) void chat.send();
  }

  return (
    <aside
      data-operator-chat
      data-open={open ? "true" : "false"}
      data-expanded={full ? "true" : "false"}
      id={id}
      ref={panel}
      aria-label="AI Chat"
      hidden={!open}
      style={{ "--operator-chat-width": `${width}px` } as CSSProperties}
      className="operator-chat min-h-0 min-w-0 flex-col border-border bg-card"
      onKeyDown={(event) => {
        if (event.key !== "Escape" || event.defaultPrevented) return;
        if (settings) setSettings(null);
        else close();
      }}
    >
      {!full && (
        <div
          className="absolute inset-y-0 -left-1 z-10 hidden w-2 cursor-col-resize touch-none outline-none hover:bg-primary/15 focus-visible:bg-primary/25 xl:block"
          role="separator"
          aria-label="Resize AI Chat panel"
          aria-controls={id}
          aria-orientation="vertical"
          aria-valuemin={minWidth}
          aria-valuemax={maxWidth}
          aria-valuenow={width}
          tabIndex={0}
          onPointerDown={(event) => {
            if (event.button !== 0) return;
            pointer.current = {
              x: event.clientX,
              width: panel.current?.clientWidth ?? width,
            };
            event.currentTarget.setPointerCapture(event.pointerId);
          }}
          onPointerMove={(event) => {
            if (pointer.current)
              setWidth(
                boundWidth(
                  pointer.current.width + pointer.current.x - event.clientX,
                ),
              );
          }}
          onLostPointerCapture={() => {
            pointer.current = null;
            persistWidth(width);
          }}
          onKeyDown={(event) => {
            const next =
              event.key === "ArrowLeft"
                ? width + 24
                : event.key === "ArrowRight"
                  ? width - 24
                  : event.key === "Home"
                    ? minWidth
                    : event.key === "End"
                      ? maxWidth
                      : null;
            if (next === null) return;
            event.preventDefault();
            setWidth(boundWidth(next));
            persistWidth(boundWidth(next));
          }}
        />
      )}
      <div className="@container shrink-0 border-b border-border">
        <header className="mx-auto flex max-w-3xl items-center gap-2 px-4 py-3 sm:px-5">
          <div className="grid size-8 shrink-0 place-items-center rounded-lg bg-primary/10 text-primary">
            <Sparkles className="size-4" aria-hidden />
          </div>
          <h2 className="min-w-0 flex-1 text-sm font-semibold">AI Chat</h2>
          {browserReady && (
            <Button
              type="button"
              size="icon-sm"
              variant="ghost"
              aria-label="Chat history"
              title="Chat history"
              aria-expanded={showSettings === "history"}
              onClick={() => toggleSettings("history")}
            >
              <History aria-hidden />
            </Button>
          )}
          {browserReady && (
            <Button
              ref={providerButton}
              type="button"
              size="sm"
              variant="outline"
              className="max-w-[58%] min-w-0"
              aria-expanded={showSettings === "provider"}
              onClick={() => toggleSettings("provider")}
            >
              <span className="min-w-0 truncate">
                {selected
                  ? `${selected.label} · ${chat.session?.model ?? selected.model}`
                  : "Connect model"}
              </span>
            </Button>
          )}
          <Button
            type="button"
            size="icon-sm"
            variant="ghost"
            className="hidden xl:inline-flex"
            aria-label={
              full ? "Restore chat side panel" : "Expand chat to full tab"
            }
            onClick={() => setFull((value) => !value)}
          >
            {full ? <Minimize aria-hidden /> : <Maximize aria-hidden />}
          </Button>
          <Button
            ref={closeButton}
            type="button"
            size="icon-sm"
            variant="ghost"
            aria-label="Close AI Chat"
            onClick={close}
          >
            <X aria-hidden />
          </Button>
        </header>
        {browserReady && (
          <div className="mx-auto flex max-w-3xl flex-wrap items-center gap-2 border-t border-border/70 px-4 py-2 sm:px-5">
            <Button
              size="sm"
              type="button"
              variant="outline"
              aria-expanded={showSettings === "access"}
              className={cn(
                "text-xs",
                access.mode === "read_write" &&
                  "border-warning/40 bg-warning/10",
              )}
              onClick={() => toggleSettings("access")}
            >
              <LockKeyhole aria-hidden />
              {access.mode === "read_write" ? "Read + write" : "Read only"}
            </Button>
            <Button
              size="sm"
              type="button"
              variant="outline"
              className="text-xs"
              aria-expanded={showSettings === "access"}
              onClick={() => toggleSettings("access")}
            >
              <Server aria-hidden /> {hostScopeLabel(access)}
            </Button>
            {chat.session && (
              <Button
                type="button"
                size="icon-sm"
                variant="ghost"
                className="ml-auto"
                aria-label="Delete conversation"
                aria-expanded={showSettings === "delete"}
                onClick={() => toggleSettings("delete")}
              >
                <Trash2 aria-hidden />
              </Button>
            )}
          </div>
        )}
      </div>
      {!browserReady ? (
        <div className="mx-auto w-full max-w-3xl space-y-3 p-4 text-sm">
          {!browserAvailable ? (
            <p role="status">
              Open the configured private HTTPS Console to use AI Chat.
            </p>
          ) : chat.browserError ? (
            <>
              <p role="alert" className="text-destructive">
                {chat.browserError}
              </p>
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={chat.refreshConnections}
              >
                Retry
              </Button>
            </>
          ) : (
            <p role="status" className="text-muted-foreground">
              Opening AI Chat…
            </p>
          )}
        </div>
      ) : (
        <>
          {showSettings && (
            <section
              aria-label={
                showSettings === "access"
                  ? "Session access"
                  : showSettings === "provider"
                    ? "Model connections"
                    : showSettings === "history"
                      ? "Saved chats"
                      : "Delete conversation"
              }
              className="@container max-h-[45%] shrink-0 overflow-auto border-b border-border bg-muted/40"
            >
              <div className="mx-auto max-w-3xl p-4 sm:px-5">
                {showSettings === "provider" ? (
                  <ChatConnections
                    chat={chat}
                    close={() => setSettings(null)}
                  />
                ) : showSettings === "history" ? (
                  <ChatHistory
                    chat={chat}
                    close={() => setSettings(null)}
                    open={async (id) => {
                      if (await chat.openConversation(id)) {
                        setComposerAccountId(undefined);
                        setSettings(null);
                      }
                    }}
                  />
                ) : showSettings === "delete" ? (
                  <div className="space-y-3">
                    <p className="text-sm">
                      Delete this transcript and revoke its pending proposals?
                      Accepted Tasks continue.
                    </p>
                    <div className="flex flex-wrap gap-2">
                      <Button
                        type="button"
                        size="sm"
                        variant="destructive"
                        disabled={Boolean(chat.operation)}
                        onClick={async () => {
                          if (await chat.deleteConversation())
                            setSettings(null);
                        }}
                      >
                        Delete conversation
                      </Button>
                      <Button
                        type="button"
                        size="sm"
                        variant="outline"
                        onClick={() => setSettings(null)}
                      >
                        Cancel
                      </Button>
                    </div>
                  </div>
                ) : chat.session ? (
                  <ChatAccessForm
                    access={access}
                    hosts={chat.capability?.hosts ?? []}
                    busy={Boolean(chat.operation)}
                    save={chat.changeAccess}
                    close={() => setSettings(null)}
                  />
                ) : (
                  <p className="text-sm text-muted-foreground">
                    Choose a model connection to start a chat before changing
                    access.
                  </p>
                )}
              </div>
            </section>
          )}
          {chat.historyGap && (
            <p
              role="status"
              className="shrink-0 border-b border-warning/40 bg-warning/10 px-4 py-2 text-xs"
            >
              Earlier events are outside the retained chat history.
            </p>
          )}
          <Suspense fallback={<div className="min-h-0 flex-1" />}>
            <ChatTimeline
              chat={chat}
              open={open}
              revealTask={() => setFull(false)}
            />
          </Suspense>
          <footer className="shrink-0 border-t border-border bg-card">
            <form
              className="mx-auto max-w-3xl space-y-2 px-4 py-3 sm:px-5"
              onSubmit={(event) => {
                event.preventDefault();
                send();
              }}
            >
              {chat.requestError && (
                <p
                  role="alert"
                  className="text-xs text-destructive whitespace-pre-wrap"
                >
                  {chat.requestError}
                </p>
              )}
              {chat.retryPending && (
                <ChatMessageRetry
                  pendingTaskID={chat.retryTaskID}
                  draftTaskID={attachment?.taskId}
                  retry={() => void chat.retryMessage()}
                />
              )}
              {activeComposerAccount &&
                !chat.entries.length &&
                !chat.running && (
                  <div
                    className="flex flex-wrap gap-2"
                    aria-label="Suggested questions"
                  >
                    {[
                      [
                        "Check health",
                        "Which Groundplane resources need attention?",
                      ],
                      [
                        "Review deployments",
                        "Summarize recent deployments and any failed Tasks.",
                      ],
                    ].map(([label, message]) => (
                      <Button
                        key={label}
                        type="button"
                        size="xs"
                        variant="outline"
                        onClick={() => {
                          chat.setDraft(message);
                          composer.current?.focus();
                        }}
                      >
                        {label}
                      </Button>
                    ))}
                  </div>
                )}
              <div className="flex flex-wrap items-center gap-2" role="status">
                {chat.operation && (
                  <span className="text-xs text-muted-foreground">
                    {chat.operation}
                  </span>
                )}
                {chat.session && chat.stream !== "connected" && (
                  <>
                    <span className="text-xs text-muted-foreground">
                      {chat.streamError ||
                        (chat.stream === "connecting"
                          ? "Connecting to chat…"
                          : "Chat disconnected. Reconnecting…")}
                    </span>
                    <Button
                      type="button"
                      variant="ghost"
                      size="xs"
                      onClick={chat.resume}
                    >
                      Reconnect
                    </Button>
                  </>
                )}
                {chat.pendingApproval && !chat.running && (
                  <Button
                    type="button"
                    size="xs"
                    variant="outline"
                    disabled={Boolean(chat.operation)}
                    onClick={() => void chat.stop()}
                  >
                    Revoke pending proposals
                  </Button>
                )}
              </div>
              <ChatComposerModel
                visible={open}
                busy={Boolean(chat.operation) || chat.running}
                connections={connections}
                account={composerAccount}
                activeModel={
                  activeComposerAccount ? chat.session?.model : undefined
                }
                selectAccount={setComposerAccountId}
                selectModel={(model) => {
                  if (composerAccount)
                    void chat.connect(composerAccount.id, model);
                }}
              />
              {attachment && (
                <div
                  aria-label="Task attached to the next message"
                  className="flex items-center gap-2 rounded-md border border-border bg-muted px-2 py-1 text-xs"
                >
                  <span className="shrink-0 font-medium">Task</span>
                  <code className="min-w-0 flex-1 break-all">
                    {attachment.taskId}
                  </code>
                  <Button
                    type="button"
                    size="icon-sm"
                    variant="ghost"
                    aria-label="Remove Task attachment"
                    onClick={() => {
                      chat.setAttachment(undefined);
                      composer.current?.focus();
                    }}
                  >
                    <X aria-hidden />
                  </Button>
                </div>
              )}
              <div className="flex items-end gap-2">
                <Textarea
                  ref={composer}
                  aria-label="Message"
                  placeholder={
                    activeComposerAccount
                      ? "Ask about Groundplane…"
                      : connections.length
                        ? "Choose a model to send a message"
                        : "Connect a model to start chatting"
                  }
                  rows={2}
                  maxLength={8192}
                  className="min-h-12 resize-none px-3 py-2 text-sm"
                  disabled={!connections.length}
                  value={chat.draft}
                  onChange={(event) => chat.setDraft(event.target.value)}
                  onKeyDown={(event) => {
                    if (
                      event.key === "Enter" &&
                      !event.shiftKey &&
                      !event.nativeEvent.isComposing
                    ) {
                      event.preventDefault();
                      send();
                    }
                  }}
                />
                {chat.running ? (
                  <Button
                    type="button"
                    size="icon"
                    aria-label="Stop response"
                    disabled={Boolean(chat.operation)}
                    onClick={() => void chat.stop()}
                  >
                    <Square aria-hidden />
                  </Button>
                ) : (
                  <Button
                    type="submit"
                    size="icon"
                    aria-label="Send message"
                    disabled={!canSend}
                  >
                    <Send aria-hidden />
                  </Button>
                )}
              </div>
            </form>
          </footer>
        </>
      )}
    </aside>
  );
}
