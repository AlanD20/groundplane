import { useId, useRef, useState, type FormEvent } from "react";
import { RefreshCw } from "lucide-react";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import type { components } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";

type SetupRequest = components["schemas"]["RemoteAgentSetupRequest"];
type SetupStatus = components["schemas"]["RemoteAgentSetupStatus"];

const setupPath = "/controller/remote-agent-setup";

function privateConsoleAddress() {
  const host = window.location.hostname;
  if (!/^\d{1,3}(?:\.\d{1,3}){3}$/.test(host)) return "";
  const [first, second] = host.split(".").map(Number);
  const isPrivate =
    first === 10 ||
    (first === 172 && second >= 16 && second <= 31) ||
    (first === 192 && second === 168) ||
    (first === 100 && second >= 64 && second <= 127);
  return isPrivate ? host : "";
}

function message(error: unknown) {
  return error instanceof Error
    ? error.message
    : "The request could not be completed.";
}

export function useRemoteAgentSetup() {
  const [status, setStatus] = useState<SetupStatus>();
  const [readError, setReadError] = useState("");
  const [submitError, setSubmitError] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [uncertain, setUncertain] = useState(false);
  const revision = useRef(0);
  const inFlight = useRef(false);
  const intent = useRef<{ key: string; fingerprint: string } | undefined>(
    undefined,
  );
  const [refreshKey, setRefreshKey] = useState(0);
  const refresh = () => setRefreshKey((value) => value + 1);
  const applying = submitting || uncertain || status?.state === "applying";

  useVisibleRefresh(
    async (signal) => {
      const observedRevision = revision.current;
      try {
        const observed = await controllerRequest<SetupStatus>(setupPath, 200, {
          signal,
        });
        if (
          signal.aborted ||
          revision.current !== observedRevision ||
          inFlight.current
        )
          return;
        setStatus(observed);
        setReadError("");
        setUncertain(false);
        if (observed.state === "failed") intent.current = undefined;
        if (observed.state !== "unconfigured") {
          setSubmitError("");
        } else if (uncertain) {
          setSubmitError("The Controller did not start setup. Try again.");
        }
      } catch (error) {
        if (
          signal.aborted ||
          revision.current !== observedRevision ||
          inFlight.current
        )
          return;
        setReadError(message(error));
      }
    },
    { key: String(refreshKey), interval: applying ? 1500 : 10_000 },
  );

  async function enable(body: SetupRequest) {
    if (applying || inFlight.current) return;
    const fingerprint = JSON.stringify(body);
    if (intent.current?.fingerprint !== fingerprint) {
      intent.current = { key: newULID(), fingerprint };
    }
    inFlight.current = true;
    revision.current++;
    setSubmitting(true);
    setSubmitError("");
    try {
      await controllerRequest<SetupStatus>(setupPath, 202, {
        method: "POST",
        body,
        idempotencyKey: intent.current.key,
      });
      setUncertain(true);
    } catch (error) {
      // The reply can be lost when the Controller restarts. Observe its
      // durable status before allowing the operator to retry the same intent.
      if (!(error instanceof ControllerRequestError) || error.status >= 500) {
        setUncertain(true);
      } else {
        setSubmitError(message(error));
      }
    } finally {
      revision.current++;
      inFlight.current = false;
      setSubmitting(false);
      refresh();
    }
  }

  return { status, readError, submitError, applying, refresh, enable };
}

export function RemoteAgentSetup({
  setup,
  onRegister,
}: {
  setup: ReturnType<typeof useRemoteAgentSetup>;
  onRegister: () => void;
}) {
  const id = useId();
  const [listenAddress, setListenAddress] = useState<string>();
  const [serverName, setServerName] = useState<string>();
  const [agentImage, setAgentImage] = useState<string>();
  const { status, readError, submitError, applying, refresh, enable } = setup;
  const address = listenAddress ?? status?.listen_address ?? privateConsoleAddress();
  const hostname = serverName ?? status?.server_name ?? "";
  const image = agentImage ?? status?.agent_image ?? "";
  const ready = status?.state === "ready";

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!status || ready || applying || !address.trim()) return;
    void enable({
      listen_address: address.trim(),
      server_name: hostname.trim() || undefined,
      agent_image: image.trim() || undefined,
    });
  }

  return (
    <ResourcePanel
      title="Remote setup"
      actions={
        <Button type="button" variant="outline" onClick={refresh}>
          <RefreshCw aria-hidden /> Check setup
        </Button>
      }
    >
      {applying ? (
        <p role="status" className="text-sm font-medium">
          {readError
            ? "Waiting for the Controller to reconnect…"
            : "Enabling remote registration…"}
        </p>
      ) : ready && !readError ? (
        <p role="status" className="text-sm font-medium">
          Remote registration is ready
        </p>
      ) : !status && !readError ? (
        <p role="status" className="text-sm text-muted-foreground">
          Checking the Controller…
        </p>
      ) : null}
      {readError && !applying && (
        <p role="alert" className="text-sm text-destructive">
          {readError}
        </p>
      )}
      {status?.state === "failed" && !applying && (
        <p role="alert" className="text-sm text-destructive">
          {status.detail ||
            "The Controller could not enable remote registration."}
        </p>
      )}
      {submitError && (
        <p role="alert" className="text-sm text-destructive">
          {submitError}
        </p>
      )}
      {ready && !readError && (
        <div className="space-y-4">
          {status.listen_address && (
            <p className="text-sm text-muted-foreground">
              Listening on {status.listen_address}.
            </p>
          )}
          <Button type="button" onClick={onRegister}>
            Register Agent
          </Button>
        </div>
      )}
      {status && !ready && (
        <form className="max-w-2xl space-y-4" onSubmit={submit}>
          <p className="text-sm text-muted-foreground">
            Choose a private or Tailscale address on this Controller that the
            new Agents can reach. Enabling registration creates the TLS
            credentials and briefly restarts the Controller.
          </p>
          <div className="space-y-1.5">
            <Label htmlFor={`${id}-listen`}>Controller address</Label>
            <Input
              id={`${id}-listen`}
              required
              value={address}
              placeholder="192.168.1.10"
              onChange={(event) => setListenAddress(event.target.value)}
              disabled={applying}
              autoComplete="off"
              spellCheck={false}
            />
          </div>
          <details className="space-y-3 rounded-lg border border-border p-3 text-sm">
            <summary className="cursor-pointer font-medium">
              Advanced options
            </summary>
            <div className="space-y-1.5">
              <Label htmlFor={`${id}-name`}>Controller DNS name</Label>
              <Input
                id={`${id}-name`}
                value={hostname}
                onChange={(event) => setServerName(event.target.value)}
                disabled={applying}
                autoComplete="off"
                spellCheck={false}
              />
              <p className="text-xs text-muted-foreground">
                Leave empty to use the Controller address.
              </p>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={`${id}-image`}>Agent image</Label>
              <Input
                id={`${id}-image`}
                value={image}
                onChange={(event) => setAgentImage(event.target.value)}
                disabled={applying}
                autoComplete="off"
                spellCheck={false}
              />
              <p className="text-xs text-muted-foreground">
                {status.agent_image
                  ? "Override the configured Agent image if the destination needs a different registry."
                  : "This Controller has no default image for remote hosts. Enter a digest-pinned Agent image they can pull."}
              </p>
            </div>
          </details>
          <Button
            type="submit"
            disabled={applying || Boolean(readError) || !address.trim()}
          >
            {applying ? "Enabling…" : "Enable remote registration"}
          </Button>
        </form>
      )}
    </ResourcePanel>
  );
}
