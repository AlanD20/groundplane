import { useEffect, useId, useRef, useState, type FormEvent } from "react";
import { RefreshCw, Workflow } from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import {
  SettingRow,
  SettingsGroup,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { StatusBadge } from "@/components/common/status-badge";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import type { components } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import {
  ControllerRequestError,
  ControllerTransportError,
} from "@/lib/controller-request-errors";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";

type SetupRequest = components["schemas"]["RemoteAgentSetupRequest"];
type SetupStatus = components["schemas"]["RemoteAgentSetupStatus"];

type AgentSource = "default" | "release" | "custom";
type ReleaseCatalog = components["schemas"]["SoftwareReleaseCatalog"];

const agentTag = /^agent\/v(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)$/;
const pinnedImage = /@sha256:[a-f0-9]{64}$/;

const setupPath = "/controller/remote-agent-setup";

export function privateConsoleAddress() {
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
    if (applying || inFlight.current)
      return "Remote registration setup is already in progress.";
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
        const detail = message(error);
        setSubmitError(detail);
        return detail;
      }
    } finally {
      revision.current++;
      inFlight.current = false;
      setSubmitting(false);
      refresh();
    }
  }

  async function prepareDefault(address: string) {
    const failure = await enable({ listen_address: address });
    if (failure) throw new Error(failure);
    const deadline = Date.now() + 90_000;
    while (Date.now() < deadline) {
      try {
        const observed = await controllerRequest<SetupStatus>(setupPath, 200, {
          signal: AbortSignal.timeout(5_000),
        });
        if (observed.state === "ready") {
          refresh();
          return;
        }
        if (observed.state === "failed")
          throw new Error(
            observed.detail ||
              "The Controller could not enable remote registration.",
          );
      } catch (error) {
        if (
          !(error instanceof ControllerTransportError) &&
          !(error instanceof ControllerRequestError && error.status >= 500)
        )
          throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 1_000));
    }
    throw new Error(
      "The Controller has not confirmed remote registration setup. Check Remote setup before trying again.",
    );
  }

  return {
    status,
    readError,
    submitError,
    applying,
    refresh,
    enable,
    prepareDefault,
  };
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
  const [agentImage, setAgentImage] = useState("");
  const [agentRelease, setAgentRelease] = useState("");
  const [agentSource, setAgentSource] = useState<AgentSource>();
  const [releases, setReleases] = useState<ReleaseCatalog["items"]>();
  const [manualTag, setManualTag] = useState(false);
  const { status, readError, submitError, applying, refresh, enable } = setup;
  const address =
    listenAddress ?? status?.listen_address ?? privateConsoleAddress();
  const hostname = serverName ?? status?.server_name ?? "";
  const hasStatus = Boolean(status);
  const ready = status?.state === "ready";
  const source = agentSource ?? (status?.agent_image ? "default" : "release");
  const release = agentRelease.trim();
  const customImage = agentImage.trim();
  const canSubmit =
    Boolean(address.trim()) &&
    (source === "default"
      ? Boolean(status?.agent_image)
      : source === "release"
        ? agentTag.test(release)
        : pinnedImage.test(customImage));

  useEffect(() => {
    if (!hasStatus || ready || source !== "release" || releases || manualTag)
      return;
    const abort = new AbortController();
    void controllerRequest<ReleaseCatalog>(
      "/software/releases?selection=agent",
      200,
      {
        signal: abort.signal,
      },
    )
      .then((catalog) => {
        if (abort.signal.aborted) return;
        setReleases(catalog.items ?? []);
        if (!catalog.items?.length) setManualTag(true);
      })
      .catch(() => {
        if (!abort.signal.aborted) setManualTag(true);
      });
    return () => abort.abort();
  }, [hasStatus, ready, source, releases, manualTag]);

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!status || ready || applying || !canSubmit) return;
    void enable({
      listen_address: address.trim(),
      server_name: hostname.trim() || undefined,
      agent_release: source === "release" ? release : undefined,
      agent_image: source === "custom" ? customImage : undefined,
    });
  }

  if (status && ready && !readError && !applying) {
    return (
      <div className={settingsLayoutClassName}>
        <SettingsGroup title="Remote registration" icon={Workflow}>
          <SettingRow
            label="Status"
            value={<StatusBadge status="healthy" label="Ready" />}
            action={
              <Button type="button" size="sm" onClick={onRegister}>
                Register Agent
              </Button>
            }
          />
          {status.listen_address && (
            <SettingRow
              label="Controller address"
              value={status.listen_address}
            />
          )}
          {status.agent_image && (
            <SettingRow
              label="Agent image"
              value={
                <SoftwareIdentity
                  version={status.agent_release || "Configured Agent image"}
                  artifactReference={status.agent_image}
                  artifactLabel="Image reference"
                />
              }
            />
          )}
        </SettingsGroup>
        <Button type="button" variant="outline" size="sm" onClick={refresh}>
          <RefreshCw aria-hidden /> Check setup
        </Button>
      </div>
    );
  }

  return (
    <div className={settingsLayoutClassName}>
      <ResourcePanel
        title="Remote registration"
        actions={
          <Button type="button" size="sm" variant="outline" onClick={refresh}>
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
            <div className="space-y-1.5">
              <Label htmlFor={`${id}-source`}>Agent version</Label>
              <Select
                id={`${id}-source`}
                value={source}
                options={[
                  ...(status.agent_image
                    ? [
                        {
                          value: "default",
                          label: status.agent_release
                            ? `${status.agent_release} (Controller default)`
                            : "Use Controller default",
                        },
                      ]
                    : []),
                  { value: "release", label: "Choose a published release" },
                  { value: "custom", label: "Use a custom pinned image" },
                ]}
                onValueChange={(value) => {
                  if (
                    value === "default" ||
                    value === "release" ||
                    value === "custom"
                  )
                    setAgentSource(value);
                }}
                disabled={applying}
              />
              {source === "default" && status.agent_image && (
                <CompactReference
                  value={status.agent_image}
                  label="Image reference"
                  short=""
                />
              )}
            </div>
            {source === "release" && (
              <div className="space-y-1.5">
                <Label htmlFor={`${id}-release`}>Agent release tag</Label>
                {manualTag ? (
                  <Input
                    id={`${id}-release`}
                    value={agentRelease}
                    placeholder="agent/v0.0.2"
                    onChange={(event) => setAgentRelease(event.target.value)}
                    disabled={applying}
                    spellCheck={false}
                    autoComplete="off"
                  />
                ) : (
                  <>
                    <Select
                      id={`${id}-release`}
                      value={agentRelease || undefined}
                      options={(releases ?? []).map(({ ref }) => ({
                        value: ref,
                        label: ref,
                      }))}
                      onValueChange={setAgentRelease}
                      placeholder={
                        releases
                          ? "Choose an Agent release"
                          : "Loading releases…"
                      }
                      disabled={applying || !releases}
                      searchable
                    />
                    <button
                      type="button"
                      className="text-sm text-primary hover:underline"
                      disabled={applying}
                      onClick={() => setManualTag(true)}
                    >
                      Enter a release tag
                    </button>
                  </>
                )}
              </div>
            )}
            {source === "custom" && (
              <div className="space-y-1.5">
                <Label htmlFor={`${id}-image`}>Pinned image reference</Label>
                <Input
                  id={`${id}-image`}
                  value={agentImage}
                  onChange={(event) => setAgentImage(event.target.value)}
                  disabled={applying}
                  autoComplete="off"
                  spellCheck={false}
                />
                <p className="text-xs text-muted-foreground">
                  Use an immutable image reference that remote Agents can pull.
                </p>
              </div>
            )}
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
            </details>
            <Button
              type="submit"
              disabled={applying || Boolean(readError) || !canSubmit}
            >
              {applying ? "Enabling…" : "Enable remote registration"}
            </Button>
          </form>
        )}
      </ResourcePanel>
    </div>
  );
}
