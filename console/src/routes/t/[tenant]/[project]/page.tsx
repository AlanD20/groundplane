import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import { CreationButton } from "@/components/common/creation-button";
import { useEditorSession } from "@/components/common/editor-session";
import { EnvironmentsTable } from "@/features/environment/environments-table";
import { ConnectedFirstDeployment } from "@/features/public-ingress/connected-first-deployment";

import { EmptyState } from "@/components/common/empty-state";
import { ResourceLookupState } from "@/components/common/resource-lookup-state";
import { HierarchyDeleteDialog } from "@/components/common/hierarchy-delete-dialog";
import { MetaPill } from "@/components/common/meta-pill";
import { PageHeader } from "@/components/common/page-header";
import { StatusDot } from "@/components/common/status-badge";
import { Button } from "@/components/ui/button";
import {
  ResourceFormFooter as DialogFooter,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
  ResourceForm,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import type { Environment } from "@/lib/types";
import {
  Activity,
  ArrowLeft,
  Box,
  Boxes,
  Building2,
  KeyRound,
  Layers,
  Plus,
} from "lucide-react";
import { useState } from "react";
import RunnerManager from "@/features/runners/runner-manager";
import { Link, useSearchParams } from "react-router-dom";
import { GitHubIntegrationPage } from "@/features/git-delivery/github-connection-settings";
import { ScopedMonitoring } from "@/features/monitoring/scoped-monitoring";
import { ProjectPreviews } from "@/features/git-preview/project-previews";

export default function TenantProjectPage() {
  const params = useRequiredParams("tenant", "project");
  const store = useStore();
  const editorSession = useEditorSession();
  const [search] = useSearchParams();
  const tenant = store.getTenant(params.tenant);
  const project = store.getProject(params.tenant, params.project);
  const [open, setOpen] = useState(false);
  const [deployImage, setDeployImage] = useState(false);
  const [name, setName] = useState("");
  const [networkPool, setNetworkPool] = useState("");
  const [creating, setCreating] = useState(false);
  const [after, setAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);
  const [createError, setCreateError] = useState<string>();
  const [removingEnvironment, setRemovingEnvironment] =
    useState<Environment | null>(null);

  if (!tenant || !project || project.tenantId !== tenant.id) {
    return (
      <ResourceLookupState
        icon={<Boxes />}
        resource="Project"
        loading={store.tenantsLoading || store.projectsLoading}
        error={store.tenantError ?? store.projectError}
        description={`${params.tenant}/${params.project} does not exist.`}
        action={
          <Link to={`/t/${params.tenant}`}>
            <Button variant="outline">
              <ArrowLeft className="size-4" /> Back to tenant
            </Button>
          </Link>
        }
      />
    );
  }

  if (search.get("view") === "integrations")
    return (
      <GitHubIntegrationPage
        deleting={Boolean(project.deletionTaskId)}
        scope={{ kind: "project", id: project.id }}
        scopeName={project.name}
        ancestorScopes={[{ kind: "tenant", id: tenant.id }]}
      />
    );

  if (search.get("view") === "runners")
    return (
      <RunnerManager
        key={project.id}
        scope={{ kind: "Project", id: project.id, name: project.name }}
      />
    );

  if (search.get("view") === "previews")
    return (
      <ProjectPreviews
        key={project.id}
        projectId={project.id}
        projectName={project.name}
        tenantId={tenant.id}
      />
    );

  const envs = project.environments ?? [];
  if (search.get("view") === "monitoring")
    return (
      <div className="space-y-6">
        <PageHeader
          title="Monitoring"
          eyebrow={`Project · ${project.name}`}
          icon={<Activity />}
        />
        <ScopedMonitoring
          scope="project"
          id={project.id}
          name={project.name}
          linkFor={(kind, id) => {
            if (kind !== "environment") return undefined;
            const child = envs.find((environment) => environment.id === id);
            return child
              ? `/t/${tenant.slug}/${project.slug}/${encodeURIComponent(child.name)}?view=monitoring`
              : undefined;
          }}
        />
      </div>
    );

  const svcCount = envs.reduce((n, e) => n + e.services.length, 0);
  const repoRunner = store.runners.find(
    (r) => r.tenantId === tenant.id && r.projectId === project.id,
  );

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <PageHeader
        title={
          <>
            {project.name}
            {repoRunner && (
              <span className="ml-2 inline-flex items-center gap-1.5 rounded-full border border-border bg-surface px-3 py-1 align-middle text-xs text-muted-foreground">
                <StatusDot status={repoRunner.online ? "healthy" : "stopped"} />
                Runner · {repoRunner.labels.join(", ") ||
                  "GitHub Actions"} ·{" "}
                <span className={repoRunner.online ? "text-success" : ""}>
                  {repoRunner.online ? "online" : "offline"}
                </span>
              </span>
            )}
          </>
        }
        eyebrow={`Tenant · ${tenant.name} / Project`}
        description={project.description}
        icon={<Boxes />}
        meta={
          <>
            <MetaPill icon={<Building2 />}>{tenant.name}</MetaPill>
            <MetaPill icon={<Layers />}>
              {envs.length} environment{envs.length === 1 ? "" : "s"}
            </MetaPill>
            <MetaPill icon={<Boxes />}>
              {project.environmentLoadError ||
              envs.some((env) => env.resourceLoadError)
                ? "Services unavailable"
                : `${svcCount} services`}
            </MetaPill>
          </>
        }
        actions={
          <>
            <Link to={`/t/${tenant.slug}/${project.slug}/secrets`}>
              <Button variant="outline">
                <KeyRound className="size-4" /> Configuration
              </Button>
            </Link>
            <CreationButton
              active={deployImage}
              variant="outline"
              onOpenChange={(next) => {
                if (next) setOpen(false);
                setDeployImage(next);
              }}
            >
              <Box className="size-4" /> Deploy an image
            </CreationButton>
            <CreationButton
              active={open}
              onOpenChange={(next) => {
                if (next) setDeployImage(false);
                setOpen(next);
              }}
            >
              <Plus className="size-4" /> New environment
            </CreationButton>
          </>
        }
      />
      {deployImage && (
        <ConnectedFirstDeployment key={project.id} project={project} />
      )}
      <ResourceForm open={open} onOpenChange={setOpen}>
        <DialogHeader>
          <DialogTitle>New environment · {project.name}</DialogTitle>
        </DialogHeader>
        <div className="grid max-w-5xl items-start gap-4 md:grid-cols-2">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="e-name">Name</Label>
            <Input
              id="e-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="production"
              autoFocus
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="e-network-pool">Network pool</Label>
            <Input
              id="e-network-pool"
              value={networkPool}
              onChange={(e) => setNetworkPool(e.target.value)}
              placeholder="10.200.0.0/16"
            />
          </div>
        </div>
        <TaskRunAfterSelector
          value={after}
          onChange={setAfter}
          onBusyChange={setAfterLoading}
        />
        {createError && (
          <p role="alert" className="text-sm text-destructive">
            {createError}
          </p>
        )}
        <DialogFooter>
          <Button variant="outline" onClick={() => setOpen(false)}>
            Cancel
          </Button>
          <Button
            disabled={
              creating || afterLoading || !name.trim() || !networkPool.trim()
            }
            onClick={async () => {
              const slug = name
                .trim()
                .toLowerCase()
                .replace(/[^a-z0-9-]/g, "");
              setCreating(true);
              setCreateError(undefined);
              try {
                await store.addEnvironment(
                  project.id,
                  slug,
                  networkPool.trim(),
                  after,
                );
                editorSession?.finish();
                setOpen(false);
                setName("");
                setNetworkPool("");
                setAfter([]);
              } catch (error) {
                setCreateError(
                  error instanceof Error
                    ? error.message
                    : "Unable to create Environment",
                );
              } finally {
                setCreating(false);
              }
            }}
          >
            {creating ? "Creating…" : "Create environment"}
          </Button>
        </DialogFooter>
      </ResourceForm>

      {/* Environment selector */}
      {project.environmentLoadError ? (
        <EmptyState
          icon={<Boxes />}
          title="Unable to load Environments"
          description={project.environmentLoadError}
          action={
            <Button variant="outline" onClick={() => window.location.reload()}>
              Retry
            </Button>
          }
        />
      ) : envs.length === 0 ? (
        <EmptyState icon={<Boxes />} title="No environments yet" />
      ) : (
        <EnvironmentsTable
          tenant={tenant}
          project={project}
          onRemove={setRemovingEnvironment}
        />
      )}

      {removingEnvironment ? (
        <HierarchyDeleteDialog
          open
          onOpenChange={(open) => !open && setRemovingEnvironment(null)}
          kind="environment"
          name={removingEnvironment.name}
          id={removingEnvironment.id}
          workspace={tenant.slug}
          description="Permanently removes this Environment and every workload, volume, Entry, Attach, backup, recovery point, and Component state it owns."
          onDispatch={(after) =>
            store.deleteEnvironment(removingEnvironment.id, after)
          }
          onCommit={() => setRemovingEnvironment(null)}
        />
      ) : null}
    </div>
  );
}
