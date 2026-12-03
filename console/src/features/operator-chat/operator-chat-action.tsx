import { useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { Sparkles } from "lucide-react";
import { Button } from "@/components/ui/button";
import { ChatPanel } from "./chat-panel";
import { useOperatorChat } from "./use-operator-chat";

export function OperatorChatAction({ page }: { page: string }) {
  const chat = useOperatorChat(page);
  const [dock, setDock] = useState<Element>();
  const [open, setOpen] = useState(false);
  const action = useRef<HTMLButtonElement>(null);
  const panelId = useId();
  if (!chat.capability?.enabled) return null;

  function close() {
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
            chat.refreshConnections();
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
