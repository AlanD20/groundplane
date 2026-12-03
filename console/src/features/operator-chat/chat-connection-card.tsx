import { useEffect, useId, useState } from "react";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import {
  readConnectionModels,
  type ChatConnection,
  type ChatModel,
} from "./api";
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
  close,
}: {
  connection: ChatConnection;
  chat: Chat;
  close: () => void;
}) {
  const fieldId = useId();
  const [disconnecting, setDisconnecting] = useState(false);
  const active = chat.session?.connection_id === connection.id;
  const preferred = active ? chat.session?.model : connection.model;
  const pickModel = connection.provider === "chatgpt";
  const busy = Boolean(chat.operation);
  const [catalog, setCatalog] = useState<ChatModel[]>();
  const [error, setError] = useState(false);
  const [attempt, setAttempt] = useState(0);
  const [choice, setChoice] = useState<string>();
  const model = [choice, preferred, connection.model].find(
    (candidate) => candidate && catalog?.some(({ slug }) => slug === candidate),
  );

  useEffect(() => {
    if (!pickModel) return;
    const request = new AbortController();
    setCatalog(undefined);
    setError(false);
    void readConnectionModels(connection.id, request.signal)
      .then((models) => {
        if (!request.signal.aborted) setCatalog(models);
      })
      .catch(() => {
        if (!request.signal.aborted) setError(true);
      });
    return () => request.abort();
  }, [pickModel, connection.id, attempt]);

  const loading = pickModel && !catalog && !error;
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
      </p>
      {pickModel ? (
        <div className="space-y-1">
          <Label htmlFor={fieldId}>Model</Label>
          <Select
            id={fieldId}
            value={model}
            options={(catalog ?? []).map(({ slug, display_name }) => ({
              value: slug,
              label: display_name || slug,
            }))}
            placeholder={
              loading ? "Loading available models…" : "Choose a model"
            }
            disabled={busy || loading || error || !catalog?.length}
            searchable
            onValueChange={setChoice}
          />
          {(error || catalog?.length === 0) && (
            <div className="flex flex-wrap items-center gap-2">
              <p
                role={error ? "alert" : "status"}
                className="text-xs text-muted-foreground"
              >
                {error
                  ? "Could not load models for this account."
                  : "No models are available for this account."}
              </p>
              <Button
                type="button"
                size="xs"
                variant="outline"
                disabled={busy}
                onClick={() => setAttempt((value) => value + 1)}
              >
                Retry
              </Button>
            </div>
          )}
        </div>
      ) : (
        <p className="text-sm break-words">
          <span className="text-muted-foreground">Model</span>{" "}
          {connection.model}
        </p>
      )}
      <div className="flex flex-wrap items-center gap-2">
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={busy || chat.running || (pickModel && (!model || error))}
          onClick={() =>
            void chat
              .connect(connection.id, pickModel ? model : undefined)
              .then((success) => {
                if (success) close();
              })
          }
        >
          {chat.session ? "Start new chat" : "Start chat"}
        </Button>
        <Button
          type="button"
          size="sm"
          variant={disconnecting ? "destructive" : "ghost"}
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
