import { Download, Package } from "lucide-react";
import { useEffect, useState } from "react";
import { PageHeader } from "@/components/common/page-header";
import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
import { ControllerUpdateCard } from "@/features/platform-controller/controller-update-card";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { useStore } from "@/lib/store";
import { SoftwarePreparationPanel } from "./software-preparation-panel";
import { AgentImageUpdate } from "./agent-image-update";

type ConsoleIdentity =
  { version: string } | { sourceBuild: true; sourceCommit: string };

export function SoftwareUpdates({ agentRelease }: { agentRelease?: boolean }) {
  const { host, platform } = useStore();
  const [consoleIdentity, setConsoleIdentity] =
    useState<ConsoleIdentity | null>();

  useEffect(() => {
    const request = new AbortController();
    void fetch("/console-version.json", {
      cache: "no-store",
      signal: request.signal,
      headers: { Accept: "application/json" },
    })
      .then(async (response) => {
        if (!response.ok) throw new Error("Console version unavailable");
        const identity: { release?: unknown } | null = await response.json();
        const release = identity?.release;
        if (typeof release !== "string")
          throw new Error("Invalid Console version");
        const sourceCommit = /^console\/ref\/([a-f0-9]{40})$/.exec(
          release,
        )?.[1];
        if (request.signal.aborted) return;
        if (sourceCommit) {
          setConsoleIdentity({ sourceBuild: true, sourceCommit });
        } else if (/^console\/v\d+\.\d+\.\d+$/.test(release)) {
          setConsoleIdentity({ version: release });
        } else {
          throw new Error("Invalid Console version");
        }
      })
      .catch(() => {
        if (!request.signal.aborted) setConsoleIdentity(null);
      });
    return () => request.abort();
  }, []);
  return (
    <div className="@container flex min-w-0 flex-col gap-5">
      <PageHeader
        eyebrow="Platform settings"
        title="Software updates"
        icon={<Download />}
      />
      <SettingsGroup title="Installed software" icon={Package}>
        <SettingRow
          label="Controller"
          value={
            <SoftwareIdentity
              version={host?.controller.version}
              sourceBuild={host?.controller.source?.kind === "source_ref"}
              sourceCommit={host?.controller.source?.commit}
              digest={host?.controller.update.running_sha256}
              unavailable="Unavailable"
            />
          }
        />
        {platform.agents.map((agent) => (
          <SettingRow
            key={agent.id}
            label="Agent"
            detail={agent.host}
            value={
              <SoftwareIdentity
                artifactReference={agent.installedImage}
                version={agent.version}
                sourceBuild={agent.source?.kind === "source_ref"}
                sourceCommit={agent.source?.commit}
                unavailable="Version not reported"
              />
            }
          />
        ))}
        <SettingRow
          label="Console"
          value={
            <SoftwareIdentity
              {...consoleIdentity}
              unavailable={
                consoleIdentity === undefined
                  ? "Loading…"
                  : "Version unavailable"
              }
            />
          }
        />
      </SettingsGroup>
      <SoftwarePreparationPanel
        key={agentRelease ? "agent-release" : "software"}
        active
        agentRelease={agentRelease}
      />
      <section
        aria-labelledby="component-updates"
        className="min-w-0 space-y-3"
      >
        <h2 id="component-updates" className="text-sm font-semibold">
          Component updates
        </h2>
        <div className="grid items-start gap-4 @[52rem]:grid-cols-[repeat(auto-fit,minmax(23rem,1fr))]">
          <ControllerUpdateCard />
          {platform.agents.map((agent) => (
            <AgentImageUpdate key={agent.id} agent={agent} />
          ))}
        </div>
      </section>
    </div>
  );
}
