import { useCallback, useEffect, useRef, useState } from "react";
import { Plus, Workflow } from "lucide-react";
import { useSearchParams } from "react-router-dom";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import { AgentInventory } from "./agent-inventory";
import { RemoteAgentSetup, useRemoteAgentSetup } from "./remote-agent-setup";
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
  const [registerAfterSetup, setRegisterAfterSetup] = useState(false);
  const setup = useRemoteAgentSetup();
  const ready = setup.status?.state === "ready" && !setup.readError;

  const navigate = useCallback(
    (next: AgentsTab) => {
      setSearch((current) => {
        const params = new URLSearchParams(current);
        if (next === "agents") params.delete("tab");
        else params.set("tab", next);
        if (next !== "registrations") params.delete("host");
        return params;
      });
    },
    [setSearch],
  );

  useEffect(() => {
    if (registerAfterSetup && tab === "setup" && ready) {
      remoteHosts.current?.refresh();
    }
  }, [registerAfterSetup, tab, ready]);

  useEffect(() => {
    if (!registerAfterSetup || !ready || availability !== "available") return;
    if (tab === "setup") {
      navigate("registrations");
    } else if (tab === "registrations") {
      setRegisterAfterSetup(false);
      remoteHosts.current?.openRegistration();
    }
  }, [registerAfterSetup, tab, ready, availability, navigate]);

  function register() {
    setRegisterAfterSetup(true);
    navigate(ready && availability === "available" ? "registrations" : "setup");
  }

  return (
    <div className="flex flex-col gap-5">
      <PageHeader
        title="Agents"
        eyebrow="Platform"
        icon={<Workflow />}
        description="Manage the Agents that run your workloads and register Agents on other hosts."
        actions={
          <Button type="button" onClick={register}>
            <Plus aria-hidden /> Register Agent
          </Button>
        }
      />
      <Tabs
        value={tab}
        onValueChange={(value) => {
          if (!isAgentsTab(value)) return;
          setRegisterAfterSetup(false);
          navigate(value);
        }}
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
          {(setup.status?.state === "unconfigured" ||
            setup.status?.state === "failed") && (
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
                Enable remote registration before adding an Agent on another
                host.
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
        <TabsPanel value="setup" keepMounted>
          <RemoteAgentSetup setup={setup} onRegister={register} />
        </TabsPanel>
      </Tabs>
    </div>
  );
}
