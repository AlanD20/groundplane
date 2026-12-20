import { Images, Workflow } from "lucide-react";
import { Link, useNavigate, useParams } from "react-router-dom";
import { CompactReference } from "@/components/common/compact-reference";
import { DetailNavigation } from "@/components/common/detail-navigation";
import {
  SettingRow,
  SettingsGroup,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { StatusBadge } from "@/components/common/status-badge";
import { buttonVariants } from "@/components/ui/button";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { formatAgentLabels, formatLastReportAt } from "@/lib/agent-read-model";
import { useStore } from "@/lib/store";
import type { PlatformAgent } from "@/lib/types";
import { AgentConfigCard } from "./agent-config-card";
import { PlatformAgentActions } from "./platform-agent-actions";

export default function PlatformAgentPage() {
  const { id } = useParams<{ id: string }>();
  const navigate = useNavigate();
  const { platform, agentsLoading, agentError } = useStore();
  const index = platform.agents.findIndex((candidate) => candidate.id === id);
  const agent = platform.agents[index];

  return (
    <div className="min-w-0 space-y-4">
      <DetailNavigation
        backLabel="Back to Agents"
        onBack={() => navigate("/platform/agents")}
        index={platform.agents.length > 1 ? index : -1}
        count={platform.agents.length}
        onSelect={(next) =>
          navigate(`/platform/agents/${platform.agents[next].id}`)
        }
      />
      {agent ? (
        <LocalAgentDetail key={agent.id} agent={agent} page />
      ) : (
        <p
          role={agentError ? "alert" : "status"}
          className={
            agentError
              ? "text-sm text-destructive"
              : "text-sm text-muted-foreground"
          }
        >
          {agentsLoading ? "Loading Agent…" : (agentError ?? "Unknown Agent.")}
        </p>
      )}
    </div>
  );
}

export function LocalAgentDetail({
  agent,
  page = false,
}: {
  agent: PlatformAgent;
  page?: boolean;
}) {
  const Heading = page ? "h1" : "h2";
  return (
    <div className={settingsLayoutClassName}>
      <header className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0 space-y-1">
          <Heading className="break-words text-xl font-semibold">
            {agent.host}
          </Heading>
          <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
            <span>Current host</span>
            <StatusBadge status={agent.status} />
          </div>
        </div>
        <PlatformAgentActions agent={agent} allowRemove />
      </header>
      <SettingsGroup title="Runtime" icon={Workflow}>
        <SettingRow
          label="Installed software"
          value={
            <SoftwareIdentity
              artifactReference={agent.installedImage}
              sourceBuild={agent.source?.kind === "source_ref"}
              sourceCommit={agent.source?.commit}
              artifactLabel="Installed image"
              version={agent.version}
              unavailable="Version not reported"
            />
          }
          action={
            <Link
              to="/platform/host/images"
              className={buttonVariants({ variant: "outline", size: "sm" })}
            >
              <Images aria-hidden /> Manage images
            </Link>
          }
        />
        <SettingRow label="In-flight tasks" value={agent.inFlight} />
        <SettingRow
          label="Reported labels"
          value={formatAgentLabels(agent.labels).join(", ") || "None"}
        />
        <SettingRow
          label="Last report"
          value={formatLastReportAt(agent.lastReportAt)}
        />
        <SettingRow
          label="First ready"
          value={formatLastReportAt(agent.readyAt)}
        />
        <SettingRow
          label="Agent ID"
          value={
            <CompactReference value={agent.id} label="Agent ID" hideLabel />
          }
        />
        {agent.enrollmentTaskId && (
          <SettingRow
            label="Enrollment task"
            value={
              <CompactReference
                value={agent.enrollmentTaskId}
                label="Enrollment task"
                hideLabel
              />
            }
          />
        )}
      </SettingsGroup>
      <AgentConfigCard agentId={agent.id} />
    </div>
  );
}
