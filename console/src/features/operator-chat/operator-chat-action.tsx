import { useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { Sparkles } from "lucide-react";
import { useLocation, useNavigate } from "react-router-dom";
import { Button } from "@/components/ui/button";
import { ChatPanel } from "./chat-panel";
import { useTaskChatHandoff } from "./task-chat-handoff";
import { useOperatorChat } from "./use-operator-chat";

export const operatorChatHash = "#ai-chat";

export function OperatorChatAction({ page }: { page: string }) {
  const { pathname, search, hash, state } = useLocation();
  const navigate = useNavigate();
  const [dock, setDock] = useState<Element>();
  const [open, setOpen] = useState(false);
  const chat = useOperatorChat(page, open);
  const handoff = useTaskChatHandoff();
  const { request, setRequest, setAvailable } = handoff ?? {};
  const { setAttachment } = chat;
  const [requested, setRequested] = useState(false);
  const action = useRef<HTMLButtonElement>(null);
  const panelId = useId();
  const enabled = chat.capability?.enabled;
  const available =
    Boolean(chat.capability?.available) &&
    window.location.protocol === "https:";

  useEffect(() => {
    setAvailable?.(available);
  }, [available, setAvailable]);

  useEffect(() => {
    if (!request || !setRequest) return;
    if (!available) {
      setRequest((current) => (current === request ? undefined : current));
      return;
    }

    // Let the Task drawer unmount and release focus before opening the dock.
    const frame = requestAnimationFrame(() => {
      const shell = action.current?.closest(".console-shell");
      if (!shell) return;
      setDock(shell);
      setAttachment(request);
      setOpen(true);
      setRequest((current) => (current === request ? undefined : current));
    });
    return () => cancelAnimationFrame(frame);
  }, [available, request, setAttachment, setRequest]);

  useEffect(() => {
    if (
      hash !== operatorChatHash ||
      pathname === "/" ||
      pathname === "/platform"
    )
      return;
    setRequested(true);
    navigate(
      { pathname, search },
      { replace: true, state, preventScrollReset: true },
    );
  }, [hash, pathname, search, state, navigate]);

  useEffect(() => {
    if (!requested || enabled === undefined) return;
    setRequested(false);
    const shell = action.current?.closest(".console-shell");
    if (enabled && shell) {
      setDock(shell);
      setOpen(true);
    }
  }, [requested, enabled]);

  if (!chat.capability?.enabled) return null;

  function close() {
    setRequested(false);
    setOpen(false);
    requestAnimationFrame(() => action.current?.focus());
  }

  return (
    <>
      <Button
        ref={action}
        type="button"
        variant="outline"
        size="sm"
        aria-label="AI Chat"
        aria-controls={dock ? panelId : undefined}
        aria-expanded={open}
        onClick={(event) => {
          if (open) {
            close();
          } else {
            const shell = event.currentTarget.closest(".console-shell");
            if (!shell) return;
            setDock(shell);
            setOpen(true);
          }
        }}
      >
        <Sparkles aria-hidden />
        <span className="hidden sm:inline">AI Chat</span>
      </Button>
      {dock &&
        createPortal(
          <ChatPanel id={panelId} chat={chat} open={open} close={close} />,
          dock,
        )}
    </>
  );
}
