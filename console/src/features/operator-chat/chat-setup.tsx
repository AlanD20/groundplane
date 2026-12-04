import { useId, useState } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import type { useOperatorChat } from "./use-operator-chat";

export const operatorChatHash = "#ai-chat";

function httpsOrigin(value: string) {
  const address = value.trim();
  if (!/^https:\/\/[^/?#@\\]+\/?$/i.test(address)) return undefined;
  try {
    return new URL(address).origin;
  } catch {
    return undefined;
  }
}

function OpenHTTPSConsole({
  address,
  variant = "default",
}: {
  address?: string;
  variant?: "default" | "outline";
}) {
  const origin = address && httpsOrigin(address);
  if (!origin || origin === window.location.origin) return null;
  return (
    <Button
      variant={variant}
      size="sm"
      nativeButton={false}
      render={
        <a
          href={`${origin}/platform/overview${operatorChatHash}`}
          referrerPolicy="no-referrer"
        />
      }
    >
      Open HTTPS Console
    </Button>
  );
}

function ChatSetup({
  enable,
  pending,
  error,
}: {
  enable: (origin: string) => Promise<boolean>;
  pending: boolean;
  error: string;
}) {
  const id = useId();
  const [address, setAddress] = useState(window.location.origin);
  const [submitted, setSubmitted] = useState<string>();
  const origin = httpsOrigin(address);
  const otherOrigin = origin && origin !== window.location.origin;
  const fieldError = submitted === address && !origin;

  return (
    <form
      aria-labelledby={`${id}-heading`}
      className="space-y-4 rounded-lg border border-border bg-muted/40 p-4"
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        if (pending || otherOrigin) return;
        setSubmitted(address);
        if (origin) void enable(origin);
      }}
    >
      <h3 id={`${id}-heading`} className="font-semibold">
        Set up AI Chat
      </h3>
      <div className="space-y-2">
        <Label htmlFor={id}>Console address</Label>
        <Input
          id={id}
          type="url"
          value={address}
          autoCapitalize="none"
          spellCheck={false}
          disabled={pending}
          onChange={(event) => {
            setAddress(event.target.value);
            setSubmitted(undefined);
          }}
          aria-invalid={fieldError || undefined}
          aria-describedby={
            fieldError ? `${id}-help ${id}-error` : `${id}-help`
          }
        />
        <p id={`${id}-help`} className="text-muted-foreground">
          Use a private HTTPS Console address with a certificate your browser
          trusts. Include the port if needed.
        </p>
        {fieldError && (
          <p id={`${id}-error`} role="alert" className="text-destructive">
            Enter an HTTPS address with just the hostname or IP and optional
            port.
          </p>
        )}
      </div>
      {submitted === address && origin && error && (
        <p role="alert" className="whitespace-pre-line text-destructive">
          {error}
        </p>
      )}
      {otherOrigin ? (
        <OpenHTTPSConsole address={origin} />
      ) : (
        <Button type="submit" size="sm" disabled={pending}>
          {pending ? "Enabling AI Chat…" : "Enable AI Chat"}
        </Button>
      )}
    </form>
  );
}

export function ChatAvailabilityPanel({
  chat,
  available,
}: {
  chat: ReturnType<typeof useOperatorChat>;
  available: boolean;
}) {
  return (
    <div className="mx-auto w-full max-w-3xl space-y-3 overflow-auto p-4 text-sm">
      {chat.capability?.enabled === false ? (
        <ChatSetup
          enable={chat.enable}
          pending={Boolean(chat.operation)}
          error={chat.requestError}
        />
      ) : chat.capability?.enabled && !available ? (
        <>
          <p role="status">
            {chat.capability.origin === window.location.origin
              ? "AI Chat cannot verify the private HTTPS connection. Check that the Console proxy preserves the hostname and forwards HTTPS requests over loopback."
              : "Open the configured private HTTPS Console to use AI Chat."}
          </p>
          <OpenHTTPSConsole
            address={chat.capability.origin}
            variant="outline"
          />
        </>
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
  );
}
