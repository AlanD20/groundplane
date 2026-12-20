import { useEditorSession } from "@/components/common/editor-session";

import { useState } from "react";
import { GitHubConnectionSettings } from "@/features/git-delivery/github-connection-settings";
import { useNavigate } from "react-router-dom";
import { Boxes, Fingerprint, Settings } from "lucide-react";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { MetaPill } from "@/components/common/meta-pill";
import { PageHeader } from "@/components/common/page-header";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import {
  SettingRow,
  SettingsDanger,
  SettingsGroup,
  SettingsScope,
  TextSetting,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { useRequiredParams } from "@/lib/router";
import { formatCount } from "@/lib/format-count";
import { useStore } from "@/lib/store";

function normalizeSlug(value: string): string {
  return value
    .toLowerCase()
    .replace(/[^a-z0-9-]/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-|-$/g, "");
}

export default function ProjectSettingsPage() {
  const editorSession = useEditorSession();
  const params = useRequiredParams("tenant", "project");
  const navigate = useNavigate();
  const store = useStore();
  const tenant = store.getTenant(params.tenant);
  const project = store.getProject(params.tenant, params.project);
  const [deleteOpen, setDeleteOpen] = useState(false);

  if (!tenant || !project) {
    return (
      <ResourceLookupState
        icon={<Boxes />}
        resource="Project"
        loading={store.tenantsLoading || store.projectsLoading}
        error={store.tenantError ?? store.projectError}
        description={`${params.tenant}/${params.project} does not exist.`}
      />
    );
  }

  const environments = project.environments ?? [];
  const environmentIds = new Set(
    environments.map((environment) => environment.id),
  );
  const secretCount = store.reusableSecrets.filter(
    (secret) => secret.scope === "project" && secret.projectId === project.id,
  ).length;
  const connectorCount = store.connectors.filter((connector) =>
    environmentIds.has(connector.scopeRef),
  ).length;
  return (
    <div
      className={`${settingsLayoutClassName} ${project.deletionTaskId ? "pointer-events-none opacity-60" : ""}`}
    >
      <PageHeader
        eyebrow={`Project · ${tenant.slug}/${project.slug}`}
        title="Project settings"
        icon={<Settings />}
        meta={
          <MetaPill icon={<Boxes />}>
            {formatCount(environments.length, "environment")}
          </MetaPill>
        }
      />

      <SettingsScope scope="Project">
        {tenant.name} / {project.name}
      </SettingsScope>
      <SettingsGroup title="Identity" icon={Fingerprint}>
        <TextSetting
          key={`${project.id}/name`}
          label="Name"
          detail="Display label in the Console. Applies when saved."
          value={project.name}
          validate={(value) => (value ? undefined : "Enter a project name.")}
          onSave={async (value) => {
            await store.editProject(project.id, value);
          }}
        />
        <TextSetting
          key={`${project.id}/slug`}
          label="Slug"
          detail="URL label. The new URL applies when renamed."
          value={project.slug}
          normalize={normalizeSlug}
          validate={(value) => {
            if (!value) return "Enter a project slug.";
            if (
              store.tenantProjects.some(
                (candidate) =>
                  candidate.id !== project.id &&
                  candidate.tenantId === tenant.id &&
                  candidate.slug === value,
              )
            )
              return `That slug is already used by another project in ${tenant.name}.`;
          }}
          saveLabel="Rename slug"
          onSave={async (value) => {
            const renamed = await store.renameProject(project.id, value);
            editorSession?.finish();
            navigate(`/t/${tenant.slug}/${renamed.slug}/settings`, {
              replace: true,
            });
          }}
        />
        <SettingRow
          label="Project ID"
          detail="Stable identifier."
          value={<span className="font-mono">{project.id}</span>}
        />
      </SettingsGroup>

      <GitHubConnectionSettings
        scope={{ kind: "project", id: project.id }}
        scopeName={project.name}
        ancestorScopes={[{ kind: "tenant", id: tenant.id }]}
      />

      <SettingsDanger
        label="Delete project"
        detail={`Permanently removes ${environments.length} environment(s), their volumes and attaches, ${secretCount} scoped secret(s), and ${connectorCount} connector(s). Durable activity history is retained.`}
        disabled={project.deletionTaskId !== null}
        onReview={() => setDeleteOpen(true)}
      />

      <TaskRunnerDialog
        open={deleteOpen}
        onOpenChange={setDeleteOpen}
        title={`Delete project ${project.name}`}
        description={`This permanently removes ${project.slug} and everything it owns. Type the project slug to confirm.`}
        type="remove"
        target={project.id}
        workspace={tenant.slug}
        destructive
        confirmText={project.slug}
        startLabel="Delete project"
        runAfter
        onDispatch={(after) => store.deleteProject(project.id, after)}
        onCommit={() => window.location.assign(`/t/${tenant.slug}`)}
      />
    </div>
  );
}
