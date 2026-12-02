import { useRef, useState } from "react";
import { Plus, RefreshCw, Workflow } from "lucide-react";
import { useSearchParams } from "react-router-dom";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import { AgentInventory } from "./agent-inventory";
import {
  RemoteHostsPanel,
  type EnrollmentAvailability,
  type RemoteHostsPanelActions,
} from "@/features/remote-host/remote-host-panel";

type AgentsTab = "agents" | "registrations" | "setup";

function isAgentsTab(value: unknown): value is AgentsTab {
  return value === "agents" || value === "registrations" || value === "setup";
}

export default function PlatformAgentsPage() {
  const [search, setSearch] = useSearchParams();
  const requestedTab = search.get("tab");
  const tab = isAgentsTab(requestedTab) ? requestedTab : "agents";
  const hostId = search.get("host") ?? undefined;
  const remoteHosts = useRef<RemoteHostsPanelActions>(null);
  const [availability, setAvailability] =
    useState<EnrollmentAvailability>("loading");

  function navigate(next: AgentsTab) {
    setSearch((current) => {
      const params = new URLSearchParams(current);
      if (next === "agents") params.delete("tab");
      else params.set("tab", next);
      if (next !== "registrations") params.delete("host");
      return params;
    });
  }

  function register() {
    if (availability !== "available") {
      navigate("setup");
      return;
    }
    navigate("registrations");
    remoteHosts.current?.openRegistration();
  }

  return (
    <div className="flex flex-col gap-5">
      <PageHeader
        title="Agents"
        eyebrow="Platform"
        icon={<Workflow />}
        description="Manage the Agents that run your workloads and register Agents on other hosts."
        actions={
          <Button
            type="button"
            disabled={availability === "loading"}
            onClick={register}
          >
            <Plus aria-hidden /> Register Agent
          </Button>
        }
      />
      <Tabs
        value={tab}
        onValueChange={(value) => isAgentsTab(value) && navigate(value)}
      >
        <TabsList
          variant="underline"
          aria-label="Agent workspace"
          className="mb-4"
        >
          <TabsTab value="agents">Agents</TabsTab>
          <TabsTab value="registrations">Registrations</TabsTab>
          <TabsTab value="setup">Remote setup</TabsTab>
        </TabsList>
        <TabsPanel value="agents" className="space-y-4">
          {availability === "unconfigured" && (
            <ResourcePanel
              title="Remote registration needs setup"
              actions={
                <Button
                  type="button"
                  variant="outline"
                  onClick={() => navigate("setup")}
                >
                  Open remote setup
                </Button>
              }
            >
              <p className="text-sm text-muted-foreground">
                Configure the Controller’s private listeners before registering
                an Agent on another host.
              </p>
            </ResourcePanel>
          )}
          <AgentInventory />
        </TabsPanel>
        <TabsPanel value="registrations" keepMounted>
          <RemoteHostsPanel
            key={hostId ?? ""}
            ref={remoteHosts}
            initialSelectedId={hostId}
            onAvailabilityChange={setAvailability}
            onOpenSetup={() => navigate("setup")}
          />
        </TabsPanel>
        <TabsPanel value="setup">
          <ResourcePanel
            title="Remote setup"
            actions={
              <Button
                type="button"
                variant="outline"
                onClick={() => {
                  setAvailability("loading");
                  remoteHosts.current?.refresh();
                }}
              >
                <RefreshCw aria-hidden /> Check setup
              </Button>
            }
          >
            <p className="text-sm font-medium" role="status">
              {
                {
                  loading: "Checking the Controller…",
                  available: "Remote Hosts API is available",
                  unconfigured: "Remote enrollment is unavailable",
                  unavailable: "Could not check the Controller",
                }[availability]
              }
            </p>
            <p className="text-sm text-muted-foreground">
              Choose a private address that the new Agents can reach. Configure
              the two TLS listeners on the Controller host, then restart the
              Controller to load them.
            </p>
            <dl className="grid gap-3 text-sm sm:grid-cols-2">
              <div className="rounded-lg border border-border p-3">
                <dt className="font-medium">Registration listener</dt>
                <dd className="text-muted-foreground">
                  HTTPS endpoint for the one-time registration command.
                </dd>
              </div>
              <div className="rounded-lg border border-border p-3">
                <dt className="font-medium">Agent runtime listener</dt>
                <dd className="text-muted-foreground">
                  Mutual TLS endpoint for ongoing Agent traffic.
                </dd>
              </div>
            </dl>
            <a
              className="w-fit text-sm font-medium text-primary underline-offset-4 hover:underline"
              href="https://github.com/AlanD20/groundplane/blob/main/docs/features/platform.md#add-an-agent"
            >
              Controller setup guide
            </a>
          </ResourcePanel>
        </TabsPanel>
      </Tabs>
    </div>
  );
}
