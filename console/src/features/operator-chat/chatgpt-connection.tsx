import { useEffect, useRef, useState } from "react";
import { CopyButton } from "@/components/common/copy-button";
import {
  CLIInstallSteps,
  desktopHelperCommand,
} from "@/components/common/cli-install-steps";
import { Button } from "@/components/ui/button";
import { formatTimestamp } from "@/lib/format-timestamp";
import { newULID } from "@/lib/utils";
import {
  startChatGPTHandoff,
  type ChatConnection,
  type ChatGPTHandoff,
} from "./api";

type Handoff =
  | {
      kind: "pending";
      connectionId: string;
      expiresAt: string;
      cli?: ChatGPTHandoff;
    }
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
  const popup = useRef<Window | null>(null);
  const latestRefresh = useRef(refresh);
  latestRefresh.current = refresh;
  const checking = handoff?.kind === "pending" || handoff?.kind === "expired";

  useEffect(
    () => () => {
      popup.current?.close();
      popup.current = null;
    },
    [],
  );

  useEffect(() => {
    if (handoff?.kind !== "pending") return;
    const timer = setTimeout(
      () =>
        setHandoff((current) =>
          current === handoff
            ? { kind: "expired", connectionId: handoff.connectionId }
            : current,
        ),
      Math.max(0, Date.parse(handoff.expiresAt) - Date.now()),
    );
    return () => clearTimeout(timer);
  }, [handoff]);

  useEffect(() => {
    if (!handoff) return;
    const { connectionId } = handoff;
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

  async function begin(method: "desktop" | "cli") {
    if (pending || disabled) return;
    const tab =
      method === "desktop" ? window.open("about:blank", "_blank") : null;
    if (method === "desktop" && !tab) {
      setError(
        "The browser blocked the new tab. Allow pop-ups for this Console and try again, or use the CLI.",
      );
      return;
    }
    if (tab) {
      tab.opener = null;
      popup.current = tab;
    }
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
      const expiry = Date.parse(offered.expires_at);
      if (
        typeof offered.code !== "string" ||
        !/^[A-Za-z0-9_-]{43}$/.test(offered.code) ||
        !offered.connection_id ||
        !Number.isFinite(expiry) ||
        expiry <= Date.now()
      ) {
        throw new Error("The Controller returned an invalid sign-in code.");
      }
      if (tab) {
        if (tab.closed)
          throw new Error("The sign-in tab was closed. Try again to continue.");
        tab.location.replace(`http://127.0.0.1:14557/connect#${offered.code}`);
        popup.current = null;
      }
      setHandoff({
        kind: "pending",
        connectionId: offered.connection_id,
        expiresAt: offered.expires_at,
        cli: method === "cli" ? offered : undefined,
      });
    } catch (cause) {
      tab?.close();
      popup.current = null;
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
        Set up the Desktop Helper on the computer with this browser before
        continuing with ChatGPT.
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
      {handoff?.kind === "pending" && !handoff.cli && (
        <p role="status" className="text-xs text-muted-foreground">
          Finish sign-in in the new tab, then return here.
        </p>
      )}
      {handoff?.kind === "pending" && handoff.cli && (
        <div className="space-y-2">
          <CopyLine
            label="Run on your computer"
            value={`./groundplane --host '${handoff.cli.origin}' operator-chat connect-chatgpt`}
          />
          <CopyLine label="Enter at the CLI prompt" value={handoff.cli.code} />
          <p className="text-xs text-muted-foreground">
            One-time code expires{" "}
            {formatTimestamp(handoff.expiresAt, "at the displayed deadline")}.
          </p>
        </div>
      )}
      <details className="rounded-md border border-border p-2 text-xs">
        <summary className="cursor-pointer rounded-sm font-medium focus-visible:outline-2 focus-visible:outline-ring">
          Set up the Desktop Helper
        </summary>
        <div className="mt-2 space-y-3">
          <CLIInstallSteps />
          <CopyLine
            label="Start the Desktop Helper"
            value={desktopHelperCommand(window.location.origin)}
          />
          <p className="text-muted-foreground">
            Wait for “Ready for ChatGPT sign-in” and leave the terminal open
            while you sign in. Use <code>groundplane</code> in place of{" "}
            <code>./groundplane</code> if your CLI is already on your PATH.
          </p>
        </div>
      </details>
      <div className="flex flex-wrap gap-2">
        <Button
          type="button"
          size="sm"
          disabled={disabled || pending}
          onClick={() => void begin("desktop")}
        >
          {pending ? "Starting sign-in…" : "Continue with ChatGPT"}
        </Button>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={disabled || pending}
          onClick={() => void begin("cli")}
        >
          Use CLI instead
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
