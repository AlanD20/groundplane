import { useState } from "react";
import { Button } from "@/components/ui/button";
import type { ChatConnection } from "./api";
import type { useOperatorChat } from "./use-operator-chat";

type Chat = ReturnType<typeof useOperatorChat>;

const billingLabels = {
  chatgpt: "ChatGPT plan usage",
  openai: "OpenAI API billing",
  anthropic: "Anthropic API billing",
};

export function ChatConnectionCard({
  connection,
  chat,
}: {
  connection: ChatConnection;
  chat: Chat;
}) {
  const [disconnecting, setDisconnecting] = useState(false);
  const active = chat.session?.connection_id === connection.id;
  const busy = Boolean(chat.operation);
  return (
    <div className="space-y-2 rounded-lg border border-border p-3">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <p className="min-w-0 text-sm font-medium break-words">
          {connection.label}
        </p>
        {active && <span className="text-xs text-success">In this chat</span>}
      </div>
      <p className="text-xs text-muted-foreground">
        {billingLabels[connection.provider]}
        {connection.provider !== "chatgpt" && ` · ${connection.model}`}
      </p>
      <div className="flex flex-wrap items-center gap-2">
        <Button
          type="button"
          size="sm"
          variant={disconnecting ? "destructive" : "outline"}
          disabled={busy}
          onClick={() => {
            if (!disconnecting) setDisconnecting(true);
            else
              void chat.disconnect(connection.id).then((success) => {
                if (success) setDisconnecting(false);
              });
          }}
        >
          {disconnecting ? "Confirm disconnect" : "Disconnect"}
        </Button>
        {disconnecting && (
          <Button
            type="button"
            size="sm"
            variant="ghost"
            disabled={busy}
            onClick={() => setDisconnecting(false)}
          >
            Cancel
          </Button>
        )}
      </div>
    </div>
  );
}
