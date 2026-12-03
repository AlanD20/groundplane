import { useEffect, useRef, useState } from "react";
import { CopyButton } from "@/components/common/copy-button";
import { Button } from "@/components/ui/button";
import { formatTimestamp } from "@/lib/format-timestamp";
import { newULID } from "@/lib/utils";
import {
  startChatGPTHandoff,
  type ChatConnection,
  type ChatGPTHandoff,
} from "./api";

type Handoff =
  | { kind: "pending"; offer: ChatGPTHandoff }
  | { kind: "expired"; connectionId: string }
  | { kind: "linked"; connectionId: string; label: string };

export function ChatGPTConnection({
  connections,
  refresh,
  disabled,
}: {
  connections: ChatConnection[];
  refresh: () => void;
  disabled: boolean;
}) {
  const [handoff, setHandoff] = useState<Handoff>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const latestRefresh = useRef(refresh);
  latestRefresh.current = refresh;
  const checking = handoff?.kind === "pending" || handoff?.kind === "expired";

  useEffect(() => {
    if (handoff?.kind !== "pending") return;
    const timer = setTimeout(
      () =>
        setHandoff((current) =>
          current === handoff
            ? { kind: "expired", connectionId: handoff.offer.connection_id }
            : current,
        ),
      Math.max(0, Date.parse(handoff.offer.expires_at) - Date.now()),
    );
    return () => clearTimeout(timer);
  }, [handoff]);

  useEffect(() => {
    if (!handoff) return;
    const connectionId =
      handoff.kind === "pending"
        ? handoff.offer.connection_id
        : handoff.connectionId;
    const linked = connections.find(({ id }) => id === connectionId);
    if (handoff.kind === "linked") {
      if (!linked) setHandoff(undefined);
    } else if (linked) {
      setHandoff({ kind: "linked", connectionId, label: linked.label });
    }
  }, [handoff, connections]);

  useEffect(() => {
    if (!checking) return;
    let timer: ReturnType<typeof setTimeout>;
    function checkOnReturn() {
      if (document.visibilityState !== "visible") return;
      clearTimeout(timer);
      timer = setTimeout(() => latestRefresh.current(), 100);
    }
    window.addEventListener("focus", checkOnReturn);
    document.addEventListener("visibilitychange", checkOnReturn);
    return () => {
      clearTimeout(timer);
      window.removeEventListener("focus", checkOnReturn);
      document.removeEventListener("visibilitychange", checkOnReturn);
    };
  }, [checking]);

  async function begin() {
    if (pending) return;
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
      if (
        !offered.code ||
        !offered.connection_id ||
        !Number.isFinite(Date.parse(offered.expires_at))
      ) {
        throw new Error("The Controller returned an invalid sign-in code.");
      }
      setHandoff({ kind: "pending", offer: offered });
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
      {handoff?.kind === "linked" && (
        <p role="status" className="text-sm text-success">
          {handoff.label} is connected. Choose it under Model connections to
          start a chat.
        </p>
      )}
      {handoff?.kind === "expired" && (
        <p role="status" className="text-xs text-muted-foreground">
          The one-time code expired. Start sign-in again if you still need to
          connect.
        </p>
      )}
      {handoff?.kind === "pending" && (
        <div className="space-y-2">
          <CopyLine
            label="Run on your computer"
            value={`groundplane --host ${handoff.offer.origin} operator-chat connect-chatgpt`}
          />
          <CopyLine
            label="Enter at the CLI prompt"
            value={handoff.offer.code}
          />
          <p className="text-xs text-muted-foreground">
            One-time code expires{" "}
            {formatTimestamp(
              handoff.offer.expires_at,
              "at the displayed deadline",
            )}
            .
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
            : handoff?.kind === "pending"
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
