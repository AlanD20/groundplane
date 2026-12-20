import { useState } from "react";
import { SettingEditButton } from "@/components/common/settings-layout";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ResourcePanel } from "@/components/common/resource-panel";
import { DetailRow } from "@/components/common/detail-row";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { SoftwareIdentity } from "@/features/image-delivery/software-identity";
import { useStore } from "@/lib/store";
import type { PlatformAgent } from "@/lib/types";

export function AgentImageUpdate({ agent }: { agent: PlatformAgent }) {
  const { agentsLoading, refreshAgents, updateAgent } = useStore();
  const [updating, setUpdating] = useState(false);
  const [image, setImage] = useState("");
  const [dispatching, setDispatching] = useState(false);
  function close() {
    if (dispatching) return;
    setUpdating(false);
    setImage("");
    void refreshAgents();
  }
  return (
    <ResourcePanel
      title={`Advanced Agent image override · ${agent.host}`}
      actions={
        <SettingEditButton
          label={`Edit desired image for ${agent.host}`}
          open={updating}
          disabled={dispatching || (!updating && agentsLoading)}
          onOpen={() => setUpdating(true)}
          onClose={close}
        />
      }
    >
      <DetailRow
        label="Installed Agent"
        value={
          <SoftwareIdentity
            artifactReference={agent.installedImage}
            sourceBuild={agent.source?.kind === "source_ref"}
            sourceCommit={agent.source?.commit}
            artifactLabel="Installed image"
            version={agent.version}
            unavailable="Installed version not reported"
          />
        }
      />
      {updating && (
        <TaskRunnerDialog
          variant="inline"
          open={updating}
          onOpenChange={(open) => {
            if (!open) close();
          }}
          title={`Update Agent · ${agent.host}`}
          description="Select the immutable image from an Agent release. Only the Agent is replaced; failed readiness restores its previous image."
          review={
            <div className="space-y-2">
              {agent.inFlight > 0 && (
                <p className="text-sm text-muted-foreground">
                  Choose prerequisite Tasks to wait for before updating a busy
                  Agent.
                </p>
              )}
              <Label htmlFor={`agent-image-${agent.id}`}>
                Desired Agent image digest
              </Label>
              <Input
                id={`agent-image-${agent.id}`}
                value={image}
                onChange={(event) => setImage(event.target.value)}
                placeholder="ghcr.io/aland20/groundplane-agent@sha256:…"
              />
            </div>
          }
          startDisabled={(after) =>
            !image.trim() ||
            agentsLoading ||
            (after.length === 0 && agent.inFlight > 0)
          }
          type="update"
          target={agent.id}
          workspace="platform"
          startLabel="Update Agent"
          runAfter
          onDispatch={async (after) => {
            setDispatching(true);
            try {
              return (await updateAgent(agent.id, image.trim(), after)).task_id;
            } finally {
              setDispatching(false);
            }
          }}
        />
      )}
    </ResourcePanel>
  );
}
