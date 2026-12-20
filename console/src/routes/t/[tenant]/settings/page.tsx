import { formatCount } from "@/lib/format-count";
import { useEditorSession } from "@/components/common/editor-session";

import { useNavigate } from "react-router-dom";
import { useRequiredParams } from "@/lib/router";
import { useState } from "react";
import { useDraftField } from "@/lib/use-draft-field";
import { Boxes, Building2, Fingerprint, Trash2 } from "lucide-react";
import { PageHeader } from "@/components/common/page-header";
import {
  SettingRow,
  SettingsDanger,
  SettingsGroup,
  SettingsScope,
  TextSetting,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import {
  ResourceForm,
  ResourceFormFooter,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { MetaPill } from "@/components/common/meta-pill";
import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { EmptyState } from "@/components/common/empty-state";
import { GitHubConnectionSettings } from "@/features/git-delivery/github-connection-settings";
import { useStore } from "@/lib/store";

export default function TenantSettingsPage() {
  const editorSession = useEditorSession();
  const params = useRequiredParams("tenant");
  const navigate = useNavigate();
  const store = useStore();
  const tenant = store.getTenant(params.tenant);
  const [name, setName] = useDraftField(tenant?.name ?? "", tenant?.id);
  const [description, setDescription] = useDraftField(
    tenant?.description ?? "",
    tenant?.id,
  );
  const [profileOpen, setProfileOpen] = useState(false);
  const [confirmOpen, setConfirmOpen] = useState(false);
  const [mutationError, setMutationError] = useState<string | null>(null);
  const [mutating, setMutating] = useState(false);

  if (!tenant) {
    if (store.tenantsLoading)
      return <EmptyState icon={<Building2 />} title="Loading tenant" />;
    return (
      <EmptyState
        icon={<Building2 />}
        title="Tenant not found"
        description={store.tenantError ?? undefined}
      />
    );
  }

  const projects = store.tenantProjects.filter((p) => p.tenantId === tenant.id);
  const runners = store.runners.filter((r) => r.tenantId === tenant.id);
  const environments = projects.flatMap((p) => p.environments ?? []);

  return (
    <div
      className={`${settingsLayoutClassName} ${tenant.deletionTaskId ? "pointer-events-none opacity-60" : ""}`}
    >
      <PageHeader
        eyebrow={`Tenant · ${tenant.slug}`}
        title="Tenant settings"
        icon={<Building2 />}
        meta={
          <>
            <MetaPill icon={<Boxes />}>
              {formatCount(projects.length, "project")} ·{" "}
              {formatCount(environments.length, "environment")} ·{" "}
              {formatCount(runners.length, "runner")}
            </MetaPill>
            {tenant.deletionTaskId && (
              <MetaPill icon={<Trash2 />}>
                Deletion task {tenant.deletionTaskId}
              </MetaPill>
            )}
          </>
        }
      />

      <SettingsScope scope="Tenant">{tenant.name}</SettingsScope>
      <SettingsGroup title="Identity" icon={Fingerprint}>
        <SettingRow
          label="Name"
          detail="Display label in the Console. Applies when saved."
          value={tenant.name}
          action={
            <Button
              size="sm"
              variant="outline"
              aria-label="Edit tenant profile"
              aria-expanded={profileOpen}
              disabled={mutating}
              onClick={() => {
                if (profileOpen) return;
                setName(tenant.name);
                setDescription(tenant.description);
                setMutationError(null);
                setProfileOpen(true);
              }}
            >
              Edit
            </Button>
          }
        >
          <ResourceForm
            open={profileOpen}
            onOpenChange={(open) => {
              if (!mutating) setProfileOpen(open);
            }}
          >
            <form
              aria-label="Edit tenant profile"
              className="space-y-3"
              onSubmit={async (event) => {
                event.preventDefault();
                if (
                  mutating ||
                  !name.trim() ||
                  (name.trim() === tenant.name &&
                    description === tenant.description)
                )
                  return;
                setMutating(true);
                setMutationError(null);
                try {
                  await store.updateTenant(tenant.slug, {
                    name: name.trim(),
                    description,
                  });
                  editorSession?.finish();
                  setProfileOpen(false);
                } catch (error) {
                  setMutationError(
                    error instanceof Error
                      ? error.message
                      : "Unable to update tenant",
                  );
                } finally {
                  setMutating(false);
                }
              }}
            >
              <fieldset disabled={mutating} className="space-y-3">
                <div className="space-y-1.5">
                  <Label htmlFor="t-name">Name</Label>
                  <Input
                    id="t-name"
                    value={name}
                    onChange={(event) => setName(event.target.value)}
                  />
                </div>
                <div className="space-y-1.5">
                  <Label htmlFor="t-desc">Description</Label>
                  <Input
                    id="t-desc"
                    value={description}
                    onChange={(event) => setDescription(event.target.value)}
                  />
                </div>
              </fieldset>
              {mutationError && (
                <p role="alert" className="text-xs text-destructive">
                  {mutationError}
                </p>
              )}
              <ResourceFormFooter>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  disabled={mutating}
                  onClick={() => setProfileOpen(false)}
                >
                  Cancel
                </Button>
                <Button
                  type="submit"
                  size="sm"
                  disabled={
                    mutating ||
                    !name.trim() ||
                    (name.trim() === tenant.name &&
                      description === tenant.description)
                  }
                >
                  {mutating ? "Saving…" : "Save profile"}
                </Button>
              </ResourceFormFooter>
            </form>
          </ResourceForm>
        </SettingRow>
        <SettingRow
          label="Description"
          detail="Edit with the tenant profile."
          value={tenant.description || "Not set"}
        />
        <TextSetting
          key={tenant.id}
          label="Slug"
          detail="URL label. The new URL applies when renamed."
          value={tenant.slug}
          normalize={(value) =>
            value
              .toLowerCase()
              .replace(/[^a-z0-9-]/g, "-")
              .replace(/-+/g, "-")
          }
          validate={(value) => (value ? undefined : "Enter a tenant slug.")}
          saveLabel="Rename slug"
          onSave={async (value) => {
            const renamed = await store.renameTenant(tenant.slug, value);
            editorSession?.finish();
            navigate(`/t/${renamed.slug}/settings`, { replace: true });
          }}
        />
        <SettingRow
          label="Tenant ID"
          detail="Stable identifier."
          value={<span className="font-mono">{tenant.id}</span>}
        />
      </SettingsGroup>

      <GitHubConnectionSettings
        scope={{ kind: "tenant", id: tenant.id }}
        scopeName={tenant.name}
      />

      <SettingsDanger
        label="Delete tenant"
        detail={`Permanently removes ${formatCount(projects.length, "project")}, ${formatCount(environments.length, "environment")}, their data and configuration, and ${formatCount(runners.length, "runner")}.`}
        disabled={tenant.deletionTaskId !== null}
        onReview={() => setConfirmOpen(true)}
      />

      <TaskRunnerDialog
        open={confirmOpen}
        onOpenChange={setConfirmOpen}
        title={`Delete tenant ${tenant.name}`}
        description={`This permanently removes the tenant and everything inside it — ${formatCount(projects.length, "project")}, ${formatCount(environments.length, "environment")} with volumes and data, secrets, connectors, and runners. Backing services survive.`}
        type="remove"
        target={tenant.id}
        workspace={tenant.slug}
        destructive
        confirmText={tenant.slug}
        startLabel="Delete tenant"
        runAfter
        onDispatch={(after) => store.removeTenant(tenant.id, after)}
        onCommit={() => navigate("/platform/overview", { replace: true })}
      />
    </div>
  );
}
