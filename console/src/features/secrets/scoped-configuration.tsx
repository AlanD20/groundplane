import {
  ConfigurationActions,
  type BulkConfigurationKind,
} from "@/components/common/configuration-actions";
import { ConfigurationPanel } from "@/components/common/configuration-panel";
import { useStore } from "@/lib/store";
import type { Project, ReusableSecret } from "@/lib/types";
import { useState } from "react";
import { BulkSecretEditor } from "./bulk-secret-editor";
import { ConfigurationCreateEditor } from "./configuration-create-editor";
import { ReusableSecretOwnerList } from "./reusable-secret-owner-list";

export function ScopedConfiguration({
  project,
}: {
  project?: Pick<Project, "id" | "name">;
}) {
  const store = useStore();
  const [adding, setAdding] = useState(false);
  const [editing, setEditing] = useState<ReusableSecret | null>(null);
  const [bulkKind, setBulkKind] = useState<BulkConfigurationKind | null>(null);
  const [locked, setLocked] = useState(false);

  const platformValues = store.reusableSecrets.filter(
    (secret) => secret.scope === "platform",
  );
  const owned = project
    ? store.reusableSecrets.filter(
        (secret) =>
          secret.scope === "project" && secret.projectId === project.id,
      )
    : platformValues;

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <h1 className="sr-only">{project?.name ?? "Platform"} configuration</h1>
      <ConfigurationPanel
        description={
          project
            ? `Reusable values for environments in ${project.name}. Project keys take precedence over Platform fallback values.`
            : "Reusable values for all projects."
        }
        actions={
          <ConfigurationActions
            size="sm"
            adding={adding}
            bulk={bulkKind !== null}
            disabled={!!editing || locked}
            onAdd={setAdding}
            onBulk={(open) => setBulkKind(open ? "variables" : null)}
          />
        }
      >
        {bulkKind && (
          <BulkSecretEditor
            onLockChange={setLocked}
            kind={bulkKind}
            onKindChange={setBulkKind}
            open
            onOpenChange={(open) => {
              if (!open) setBulkKind(null);
            }}
            projectId={project?.id}
            ownerName={project?.name}
            secrets={owned}
          />
        )}
        {adding && (
          <ConfigurationCreateEditor
            onLockChange={setLocked}
            projectId={project?.id}
            onClose={() => setAdding(false)}
          />
        )}
        {store.secretError && (
          <p role="alert" className="text-sm text-destructive">
            {store.secretError}
          </p>
        )}
        <ReusableSecretOwnerList
          secrets={owned}
          loading={store.reusableSecretsLoading}
          emptyTitle={
            project ? "No project configuration" : "No platform configuration"
          }
          scopeLabel={project ? "Project" : "Platform"}
          availability={
            project ? project.name + " environments" : "All projects"
          }
          busy={adding || bulkKind !== null}
          editing={editing}
          onEdit={setEditing}
          onRemove={(secret, after) =>
            store.removeReusableSecret(secret.id, after)
          }
          onRefresh={store.refreshReusableSecrets}
          onReveal={(secret) => store.revealReusableSecret(secret.id)}
        />
      </ConfigurationPanel>
      {project && (
        <ConfigurationPanel
          title="Platform fallback values"
          description="Manage these shared values in Platform Configuration. A project key with the same name takes precedence."
        >
          <ReusableSecretOwnerList
            secrets={platformValues}
            loading={store.reusableSecretsLoading}
            emptyTitle="No platform fallback configuration"
            scopeLabel="Platform fallback"
            availability="All projects"
            onReveal={(secret) => store.revealReusableSecret(secret.id)}
          />
        </ConfigurationPanel>
      )}
    </div>
  );
}
