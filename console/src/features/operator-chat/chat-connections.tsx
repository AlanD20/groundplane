import { useEffect, useId, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { newULID } from "@/lib/utils";
import { CopyButton } from "@/components/common/copy-button";
import { issueCLIChatCredential, type ChatProvider } from "./api";
import { ChatGPTConnection } from "./chatgpt-connection";
import type { useOperatorChat } from "./use-operator-chat";

const providers: Record<ChatProvider, { label: string; billing: string }> = {
  chatgpt: { label: "Sign in with ChatGPT", billing: "ChatGPT plan usage" },
  openai: { label: "OpenAI API key", billing: "OpenAI API billing" },
  anthropic: { label: "Anthropic API key", billing: "Anthropic API billing" },
};

export function ChatConnections({
  chat,
  close,
}: {
  chat: ReturnType<typeof useOperatorChat>;
  close: () => void;
}) {
  const [provider, setProvider] = useState<ChatProvider>("chatgpt");
  const [model, setModel] = useState("");
  const [label, setLabel] = useState("");
  const [secret, setSecret] = useState("");
  const [disconnecting, setDisconnecting] = useState<string>();
  const [cliSession, setCLISession] =
    useState<Awaited<ReturnType<typeof issueCLIChatCredential>>>();
  const [cliBusy, setCLIBusy] = useState(false);
  const [cliError, setCLIError] = useState("");
  const key = useRef<string | undefined>(undefined);
  const id = useId();
  const busy = Boolean(chat.operation);
  useEffect(() => {
    if (!cliSession) return;
    const expiresIn = Math.max(
      0,
      Date.parse(cliSession.expires_at) - Date.now(),
    );
    const expiry = setTimeout(() => setCLISession(undefined), expiresIn);
    return () => clearTimeout(expiry);
  }, [cliSession]);

  return (
    <div className="space-y-3">
      <h3 className="text-sm font-semibold">Model connections</h3>
      {chat.capability?.connections?.map((connection) => {
        const selected = connection.id === chat.session?.connection_id;
        const pendingDisconnect = disconnecting === connection.id;
        return (
          <div
            className="space-y-2 rounded-lg border border-border p-2"
            key={connection.id}
          >
            <div className="min-w-0 text-sm font-medium break-words">
              {connection.label}
            </div>
            <p className="text-xs text-muted-foreground">
              {providers[connection.provider]?.billing} · {connection.model}
            </p>
            <div className="flex flex-wrap items-center gap-2">
              {selected ? (
                <span className="text-xs text-success">In this chat</span>
              ) : null}
              <Button
                type="button"
                size="sm"
                variant="outline"
                disabled={busy || chat.running}
                onClick={() =>
                  void chat.connect(connection.id).then((success) => {
                    if (success) close();
                  })
                }
              >
                {chat.session ? "Start new chat" : "Use connection"}
              </Button>
              <Button
                type="button"
                size="sm"
                variant={pendingDisconnect ? "destructive" : "ghost"}
                disabled={busy}
                onClick={() => {
                  if (!pendingDisconnect) setDisconnecting(connection.id);
                  else
                    void chat.disconnect(connection.id).then((success) => {
                      if (success) setDisconnecting(undefined);
                    });
                }}
              >
                {pendingDisconnect ? "Confirm disconnect" : "Disconnect"}
              </Button>
              {pendingDisconnect && (
                <Button
                  type="button"
                  size="sm"
                  variant="ghost"
                  onClick={() => setDisconnecting(undefined)}
                >
                  Cancel
                </Button>
              )}
            </div>
          </div>
        );
      })}
      <div className="space-y-1">
        <Label htmlFor={`${id}-provider`}>Add a connection</Label>
        <Select
          id={`${id}-provider`}
          value={provider}
          options={Object.entries(providers).map(([value, { label }]) => ({
            value,
            label,
          }))}
          disabled={busy}
          onValueChange={(value) => {
            if (
              value !== "chatgpt" &&
              value !== "openai" &&
              value !== "anthropic"
            )
              return;
            setProvider(value);
            setSecret("");
            key.current = undefined;
          }}
        />
      </div>
      {provider === "chatgpt" ? (
        <ChatGPTConnection
          connections={
            chat.capability?.connections?.filter(
              ({ provider }) => provider === "chatgpt",
            ) ?? []
          }
          disabled={busy}
          refresh={chat.refreshConnections}
        />
      ) : (
        <form
          className="grid gap-2"
          onSubmit={(event) => {
            event.preventDefault();
            if (!label.trim() || !model.trim() || !secret.trim() || busy)
              return;
            key.current ??= newULID();
            void chat
              .createConnection(
                {
                  provider,
                  model: model.trim(),
                  label: label.trim(),
                  secret: secret.trim(),
                },
                key.current,
              )
              .then((success) => {
                if (!success) return;
                setSecret("");
                setLabel("");
                key.current = undefined;
              });
          }}
        >
          <div className="grid gap-2 @xs:grid-cols-2">
            <div className="space-y-1">
              <Label htmlFor={`${id}-label`}>Connection name</Label>
              <Input
                id={`${id}-label`}
                value={label}
                required
                maxLength={100}
                disabled={busy}
                onChange={(event) => {
                  setLabel(event.target.value);
                  key.current = undefined;
                }}
              />
            </div>
            <div className="space-y-1">
              <Label htmlFor={`${id}-model`}>Model</Label>
              <Input
                id={`${id}-model`}
                value={model}
                required
                maxLength={100}
                disabled={busy}
                onChange={(event) => {
                  setModel(event.target.value);
                  key.current = undefined;
                }}
              />
            </div>
          </div>
          <div className="space-y-1">
            <Label htmlFor={`${id}-secret`}>API key</Label>
            <Input
              id={`${id}-secret`}
              type="password"
              autoComplete="new-password"
              value={secret}
              required
              disabled={busy}
              onChange={(event) => {
                setSecret(event.target.value);
                key.current = undefined;
              }}
            />
          </div>
          <Button
            type="submit"
            size="sm"
            className="justify-self-start"
            disabled={busy}
          >
            Connect {provider === "openai" ? "OpenAI" : "Anthropic"}
          </Button>
        </form>
      )}
      <p className="text-xs text-muted-foreground">
        The provider connection is used only for model requests. Groundplane
        access is managed separately.
      </p>
      {cliSession && (
        <div className="space-y-2 rounded-lg border border-border p-3">
          <p className="text-xs text-muted-foreground">
            Save the credential to an owner-only file and pass it with
            <code> --session-file</code>. It expires at{" "}
            {new Date(cliSession.expires_at).toLocaleTimeString()}.
          </p>
          <CopyButton
            value={cliSession.credential}
            label="Copy CLI credential"
          />
        </div>
      )}
      {cliError && (
        <p role="alert" className="text-xs text-destructive">
          {cliError}
        </p>
      )}
      <div className="flex flex-wrap gap-2">
        <Button type="button" size="sm" variant="outline" onClick={close}>
          Close
        </Button>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={busy || cliBusy}
          onClick={() => {
            if (cliSession && Date.parse(cliSession.expires_at) > Date.now()) {
              setCLISession(undefined);
              return;
            }
            setCLIBusy(true);
            setCLIError("");
            void issueCLIChatCredential()
              .then(setCLISession)
              .catch(() => setCLIError("Could not issue a CLI credential."))
              .finally(() => setCLIBusy(false));
          }}
        >
          {cliSession ? "Close CLI access" : "CLI access"}
        </Button>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={busy}
          onClick={() => void chat.logout()}
        >
          Sign out of Groundplane
        </Button>
      </div>
    </div>
  );
}
