import { useEffect, useState } from "react";
import { CopyButton } from "@/components/common/copy-button";
import { Button } from "@/components/ui/button";
import { formatTimestamp } from "@/lib/format-timestamp";
import { newULID } from "@/lib/utils";
import { startChatGPTHandoff, type ChatGPTHandoff } from "./api";

export function ChatGPTConnection({
  refresh,
  disabled,
}: {
  refresh: () => void;
  disabled: boolean;
}) {
  const [handoff, setHandoff] = useState<ChatGPTHandoff>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    if (!handoff) return;
    const timer = setTimeout(
      () => {
        setHandoff(undefined);
        setError(
          "The one-time code expired. Start sign-in again if you still need to connect.",
        );
      },
      Math.max(0, Date.parse(handoff.expires_at) - Date.now()),
    );
    return () => clearTimeout(timer);
  }, [handoff]);

  async function begin() {
    setPending(true);
    setError("");
    try {
      const offered = await startChatGPTHandoff(newULID());
      const origin = new URL(offered.origin);
      if (
        origin.protocol !== "https:" ||
        origin.origin !== offered.origin ||
        origin.origin !== window.location.origin
      ) {
        throw new Error(
          "The Controller returned an unexpected sign-in address.",
        );
      }
      if (!offered.code || !Number.isFinite(Date.parse(offered.expires_at))) {
        throw new Error("The Controller returned an invalid sign-in code.");
      }
      setHandoff(offered);
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Could not start ChatGPT sign-in.",
      );
    } finally {
      setPending(false);
    }
  }

  return (
    <div className="space-y-2">
      <p className="text-sm text-muted-foreground">
        Link an eligible ChatGPT account using the Groundplane CLI on your
        computer.
      </p>
      {error && (
        <p role="alert" className="text-xs text-destructive">
          {error}
        </p>
      )}
      {handoff && (
        <div className="space-y-2">
          <CopyLine
            label="Run on your computer"
            value={`groundplane --host ${handoff.origin} operator-chat connect-chatgpt`}
          />
          <CopyLine label="Enter at the CLI prompt" value={handoff.code} />
          <p className="text-xs text-muted-foreground">
            One-time code expires{" "}
            {formatTimestamp(handoff.expires_at, "at the displayed deadline")}.
          </p>
        </div>
      )}
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          size="sm"
          disabled={disabled || pending}
          onClick={() => void begin()}
        >
          {pending
            ? "Creating code…"
            : handoff
              ? "Get another code"
              : "Start ChatGPT sign-in"}
        </Button>
        <Button type="button" size="sm" variant="outline" onClick={refresh}>
          Check connections
        </Button>
      </div>
    </div>
  );
}

function CopyLine({ label, value }: { label: string; value: string }) {
  return (
    <div className="space-y-1">
      <span className="text-xs text-muted-foreground">{label}</span>
      <div className="flex items-center justify-between gap-2 rounded-md border border-border bg-background px-2">
        <code className="min-w-0 py-2 text-xs break-all">{value}</code>
        <CopyButton
          value={value}
          label={`Copy ${label.toLowerCase()}`}
          iconOnly
        />
      </div>
    </div>
  );
}
