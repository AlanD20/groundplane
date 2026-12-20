import { useCallback, useEffect, useRef, useState } from "react";
import { ChevronDown, Plus, Workflow } from "lucide-react";
import { useSearchParams } from "react-router-dom";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { Button, buttonVariants } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/components/ui/tabs";
import { useStore } from "@/lib/store";
import { AgentInventory } from "./agent-inventory";
import {
  privateConsoleAddress,
  RemoteAgentSetup,
  useRemoteAgentSetup,
} from "./remote-agent-setup";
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
  const {
    platform,
    host,
    agentsLoading,
    agentError,
    refreshAgents,
    joinAgent,
  } = useStore();
  const [joinOpen, setJoinOpen] = useState(false);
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
  const setupAddress = setup.status?.listen_address || privateConsoleAddress();
  const canPrepare =
    setup.status?.state === "unconfigured" &&
    !setup.readError &&
    Boolean(setupAddress && setup.status.agent_image);
  const canRegister = ready && availability === "available";
  const localAgentExists = platform.agents.length > 0;
  const canJoin = !agentsLoading && !agentError && !localAgentExists;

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
    if (!registerAfterSetup) return;
    if (tab === "registrations" && (canPrepare || canRegister)) {
      setRegisterAfterSetup(false);
      remoteHosts.current?.openRegistration();
    } else if (tab === "setup" && canRegister) {
      navigate("registrations");
    }
  }, [registerAfterSetup, tab, canPrepare, canRegister, navigate]);

  function register() {
    setRegisterAfterSetup(true);
    navigate(canPrepare || canRegister ? "registrations" : "setup");
  }

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <PageHeader
        title="Agents"
        eyebrow="Platform"
        icon={<Workflow />}
        description="Manage the Agents that run your workloads and register Agents on other hosts."
        actions={
          <DropdownMenu>
            <DropdownMenuTrigger className={buttonVariants()}>
              <Plus aria-hidden /> Add Agent <ChevronDown aria-hidden />
            </DropdownMenuTrigger>
            <DropdownMenuContent align="end">
              <DropdownMenuItem
                disabled={!canJoin}
                onClick={() => setJoinOpen(true)}
              >
                <span className="flex flex-col">
                  Current host
                  <span className="text-xs text-muted-foreground">
                    {agentsLoading
                      ? "Checking for a local Agent…"
                      : localAgentExists
                        ? "A local Agent is already installed"
                        : agentError
                          ? "Agent inventory is unavailable"
                          : "Join an Agent on the Controller host"}
                  </span>
                </span>
              </DropdownMenuItem>
              <DropdownMenuItem onClick={register}>
                <span className="flex flex-col">
                  Register Agent
                  <span className="text-xs text-muted-foreground">
                    Install an Agent on another host
                  </span>
                </span>
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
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
          {((setup.status?.state === "unconfigured" && !canPrepare) ||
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
            onPrepare={
              canPrepare ? () => setup.prepareDefault(setupAddress) : undefined
            }
          />
        </TabsPanel>
        <TabsPanel value="setup" keepMounted>
          <RemoteAgentSetup setup={setup} onRegister={register} />
        </TabsPanel>
      </Tabs>
      <TaskRunnerDialog
        open={joinOpen}
        onOpenChange={(next) => {
          setJoinOpen(next);
          if (!next) void refreshAgents();
        }}
        title="Join local Agent"
        type="create"
        target={host?.hostname ?? "unavailable"}
        workspace="platform"
        startLabel="Join Agent"
        runAfter
        onDispatch={async (after) => (await joinAgent(after)).task_id}
      />
    </div>
  );
}
