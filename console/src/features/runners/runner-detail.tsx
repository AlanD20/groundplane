import { useEffect, useRef, useState } from "react";
import { CompactReference } from "@/components/common/compact-reference";
import { Disclosure } from "@/components/common/disclosure";
import { DetailRow } from "@/components/common/detail-row";
import { ResourcePanel } from "@/components/common/resource-panel";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskLink } from "@/components/common/task-link";
import { Badge } from "@/components/ui/badge";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import { ContainerSoftwareIdentity } from "@/features/image-delivery/software-identity";
import { formatTimestamp } from "@/lib/format-timestamp";
import type { Runner } from "@/lib/types";
import { CLIGrantPanel } from "./cli-grant-panel";
import { RunnerCheckPanel } from "./runner-check-panel";
import { RunnerRetryRegistration } from "./runner-retry-registration";
import { RunnerSettingsPanel } from "./runner-settings-panel";
import { RunnerSoftwarePanel } from "./runner-software-panel";
import { ScopedMigrationPanel } from "./scoped-migration-panel";

export function runnerStatus(runner: Runner) {
  if (runner.lifecycle === "ready") return runner.online ? "Online" : "Offline";
  return runner.lifecycle.replace(/^./, (letter) => letter.toUpperCase());
}

export function RunnerStatus({ runner }: { runner: Runner }) {
  return (
    <StatusBadge
      status={
        runner.lifecycle === "ready"
          ? runner.online
            ? "online"
            : "offline"
          : runner.lifecycle === "failed"
            ? "failed"
            : "pending"
      }
      label={runnerStatus(runner)}
    />
  );
}

const tabs = ["Overview", "Access", "Checks", "Software", "Settings"];

export function RunnerDetail({
  runner,
  owner,
  onAccepted,
  onRemove,
}: {
  runner: Runner;
  owner: { scope: string; name: string };
  onAccepted: (taskId: string) => void;
  onRemove: () => void;
}) {
  const heading = useRef<HTMLHeadingElement>(null);
  const [tab, setTab] = useState("Overview");
  const lastReport = formatTimestamp(runner.observedAt ?? "", "Not reported");
  useEffect(() => {
    heading.current?.focus();
  }, []);

  return (
    <>
      <header className="space-y-2">
        <h2
          ref={heading}
          tabIndex={-1}
          className="break-words text-xl font-semibold tracking-tight"
        >
          {runner.slug}
        </h2>
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2 text-sm text-muted-foreground">
          <RunnerStatus runner={runner} />
          <span>
            {owner.scope} · {owner.name}
          </span>
          <span>Last report · {lastReport}</span>
        </div>
      </header>
      <Tabs value={tab} onValueChange={setTab} className="min-w-0 space-y-4">
        <TabsList aria-label="Runner details">
          {tabs.map((tab) => (
            <TabsTab key={tab} value={tab}>
              {tab}
            </TabsTab>
          ))}
        </TabsList>
        <TabsPanel value="Overview" keepMounted>
          <div className="grid items-start gap-4 xl:grid-cols-2">
            <ResourcePanel title="GitHub registration">
              <DetailRow
                label="Repository or organization"
                value={runner.githubUrl}
              />
              <DetailRow
                label="Runner name"
                value={runner.name || "Not reported"}
              />
              <DetailRow label="Runner group" value={runner.runnerGroup} />
              <div className="space-y-2">
                <span className="text-xs text-muted-foreground">
                  Workflow labels
                </span>
                <div className="flex flex-wrap gap-2">
                  {runner.labels.length ? (
                    runner.labels.map((label) => (
                      <Badge
                        key={label}
                        variant="secondary"
                        className="max-w-full whitespace-normal break-all font-mono"
                      >
                        {label}
                      </Badge>
                    ))
                  ) : (
                    <span className="text-xs text-muted-foreground">None</span>
                  )}
                </div>
              </div>
              <TaskLink taskId={runner.createTaskId}>
                Registration task
              </TaskLink>
              <RunnerRetryRegistration
                runner={runner}
                onAccepted={onAccepted}
              />
            </ResourcePanel>
            <ResourcePanel title="Runtime">
              <DetailRow
                label="CPU budget"
                value={`${runner.cpuMillis / 1000} CPUs`}
              />
              <DetailRow
                label="Memory budget"
                value={`${runner.memoryBytes / 2 ** 30} GiB`}
              />
              <DetailRow
                label="GitHub runner version"
                value={runner.githubVersion || "Not reported"}
              />
              <ContainerSoftwareIdentity
                software={runner.software}
                unavailable="Software identity not reported"
              />
              <Disclosure
                summary="Runner ID and creation date"
                summaryClassName="text-sm text-muted-foreground"
              >
                <div className="space-y-2 pt-2">
                  <CompactReference value={runner.id} label="Runner ID" />
                  <DetailRow
                    label="Created"
                    value={formatTimestamp(runner.createdAt, "Not reported")}
                  />
                </div>
              </Disclosure>
              {runner.removeTaskId && (
                <TaskLink taskId={runner.removeTaskId}>Removal task</TaskLink>
              )}
            </ResourcePanel>
          </div>
        </TabsPanel>
        <TabsPanel value="Access" keepMounted>
          {runner.lifecycle === "ready" ? (
            <div className="grid items-start gap-4 xl:grid-cols-2">
              <ScopedMigrationPanel runner={runner} />
              <CLIGrantPanel runner={runner} />
            </div>
          ) : (
            <ResourcePanel title="Runner access">
              <p className="text-sm text-muted-foreground">
                Access controls are available after registration.
              </p>
            </ResourcePanel>
          )}
        </TabsPanel>
        <TabsPanel value="Checks" keepMounted>
          <RunnerCheckPanel
            runnerId={runner.id}
            open
            disabled={runner.lifecycle !== "ready"}
          />
        </TabsPanel>
        <TabsPanel value="Software" keepMounted>
          <RunnerSoftwarePanel
            runner={runner}
            onSettings={() => setTab("Settings")}
          />
        </TabsPanel>
        <TabsPanel value="Settings" keepMounted>
          <RunnerSettingsPanel runner={runner} onRemove={onRemove} />
        </TabsPanel>
      </Tabs>
    </>
  );
}
