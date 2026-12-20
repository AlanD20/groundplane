import { MessagesSquare, Trash2, X } from "lucide-react";
import { useEffect, useState } from "react";
import { Button } from "@/components/ui/button";
import { readChatHistory, type ChatHistoryItem } from "./api";
import type { useOperatorChat } from "./use-operator-chat";

const pageSize = 25;
const date = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function ChatHistory({
  chat,
  close,
  open,
}: {
  chat: ReturnType<typeof useOperatorChat>;
  close: () => void;
  open: (id: string) => Promise<void>;
}) {
  const [offset, setOffset] = useState(0);
  const [items, setItems] = useState<ChatHistoryItem[]>();
  const [retry, setRetry] = useState(0);
  const [error, setError] = useState("");
  const [confirm, setConfirm] = useState<string>();
  const busy = Boolean(chat.operation);

  useEffect(() => {
    const request = new AbortController();
    void readChatHistory(pageSize + 1, offset, request.signal).then(
      (items) => {
        if (!request.signal.aborted) {
          setItems(items);
          setError("");
        }
      },
      () => {
        if (!request.signal.aborted)
          setError("Chat history could not be loaded.");
      },
    );
    return () => request.abort();
  }, [offset, retry, chat.session?.id, chat.running]);

  function showPage(next: number) {
    setItems(undefined);
    setConfirm(undefined);
    setOffset(next);
  }

  async function remove(id: string) {
    if (!(await chat.deleteConversation(id))) return;
    setConfirm(undefined);
    if (items?.length === 1 && offset > 0) showPage(offset - pageSize);
    else {
      setItems((current) => current?.filter((item) => item.id !== id));
      setRetry((value) => value + 1);
    }
  }

  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between gap-2">
        <h3 className="text-sm font-semibold">Conversations</h3>
        <Button
          type="button"
          size="icon-sm"
          variant="ghost"
          aria-label="Close chat history"
          onClick={close}
        >
          <X aria-hidden />
        </Button>
      </div>
      {error ? (
        <div className="flex flex-wrap items-center gap-2">
          <p role="alert" className="text-sm text-destructive">
            {error}
          </p>
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={() => {
              setError("");
              setRetry((value) => value + 1);
            }}
          >
            Retry
          </Button>
        </div>
      ) : !items ? (
        <p role="status" className="text-sm text-muted-foreground">
          Loading chats…
        </p>
      ) : items.length === 0 ? (
        <p className="text-sm text-muted-foreground">No saved chats.</p>
      ) : (
        <ul className="space-y-1">
          {items.slice(0, pageSize).map((item) => (
            <li key={item.id} className="min-w-0">
              <div className="flex items-center gap-1">
                <button
                  type="button"
                  className="selection-surface min-w-0 flex-1 rounded-lg px-2 py-2 text-left hover:text-primary"
                  aria-current={
                    item.id === chat.session?.id ? "true" : undefined
                  }
                  disabled={
                    busy || (chat.running && item.id !== chat.session?.id)
                  }
                  onClick={() => void open(item.id)}
                >
                  <span className="flex items-center gap-2 text-xs font-medium">
                    <MessagesSquare className="size-3.5 shrink-0" aria-hidden />
                    <span className="truncate" title={item.title}>
                      {item.title || "Untitled chat"}
                    </span>
                  </span>
                  <span className="block truncate pl-5 text-xs text-muted-foreground">
                    {item.model} ·{" "}
                    <time dateTime={item.updated_at}>
                      {date.format(new Date(item.updated_at))}
                    </time>
                  </span>
                </button>
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  disabled={busy}
                  aria-expanded={confirm === item.id}
                  aria-label={`Delete ${item.title || "untitled chat"}`}
                  onClick={() =>
                    setConfirm((current) =>
                      current === item.id ? undefined : item.id,
                    )
                  }
                >
                  <Trash2 aria-hidden />
                </Button>
              </div>
              {confirm === item.id && (
                <div className="mt-2 flex flex-wrap items-center gap-2">
                  <p className="text-xs">
                    Delete this chat? Accepted Tasks continue.
                  </p>
                  <Button
                    type="button"
                    size="sm"
                    variant="destructive"
                    disabled={busy}
                    onClick={() => void remove(item.id)}
                  >
                    Delete chat
                  </Button>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => setConfirm(undefined)}
                  >
                    Cancel
                  </Button>
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
      {!error && (offset > 0 || (items?.length ?? 0) > pageSize) && (
        <div className="flex justify-between">
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={!items || offset === 0 || busy}
            onClick={() => showPage(offset - pageSize)}
          >
            Previous
          </Button>
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={(items?.length ?? 0) <= pageSize || busy}
            onClick={() => showPage(offset + pageSize)}
          >
            Next
          </Button>
        </div>
      )}
    </div>
  );
}
