import { formatCount } from "@/lib/format-count";
import { CreationButton } from "@/components/common/creation-button";
import { ProjectsTable } from "@/features/project/projects-table";

import { EmptyState } from "@/components/common/empty-state";
import { HierarchyDeleteDialog } from "@/components/common/hierarchy-delete-dialog";
import { MetaPill } from "@/components/common/meta-pill";
import { PageHeader } from "@/components/common/page-header";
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
import { useLinkedSlug } from "@/lib/use-linked-slug";
import { Activity, Boxes, Cpu, Plus, ShieldCheck } from "lucide-react";
import { useState } from "react";
import { useSearchParams } from "react-router-dom";
import { GitHubIntegrationPage } from "@/features/git-delivery/github-connection-settings";
import { ScopedMonitoring } from "@/features/monitoring/scoped-monitoring";

export default function TenantPage() {
  const params = useRequiredParams("tenant");
  const store = useStore();
  const [search] = useSearchParams();
  const tenant = store.getTenant(params.tenant);
  const projects = store.tenantProjects.filter(
    (p) => p.tenantId === tenant?.id,
  );
  const runners = store.runners.filter((r) => r.tenantId === tenant?.id);

  const [open, setOpen] = useState(false);
  const {
    name,
    slug,
    setName,
    setSlug,
    reset: resetProjectIdentity,
  } = useLinkedSlug();
  const [description, setDescription] = useState("");
  const [projectError, setProjectError] = useState<string | null>(null);
  const [creatingProject, setCreatingProject] = useState(false);
  const [removingProject, setRemovingProject] = useState<
    (typeof projects)[number] | null
  >(null);

  if (!tenant) {
    if (store.tenantsLoading)
      return <EmptyState icon={<Boxes />} title="Loading tenant" />;
    return (
      <EmptyState
        icon={<Boxes />}
        title="Tenant not found"
        description={store.tenantError ?? `${params.tenant} does not exist.`}
      />
    );
  }

  if (search.get("view") === "integrations")
    return (
      <GitHubIntegrationPage
        deleting={Boolean(tenant.deletionTaskId)}
        scope={{ kind: "tenant", id: tenant.id }}
        scopeName={tenant.name}
      />
    );

  if (search.get("view") === "monitoring")
    return (
      <div className="space-y-6">
        <PageHeader
          title="Monitoring"
          eyebrow={`Tenant · ${tenant.name}`}
          icon={<Activity />}
        />
        <ScopedMonitoring
          scope="tenant"
          id={tenant.id}
          name={tenant.name}
          linkFor={(kind, id) => {
            if (kind !== "project") return undefined;
            const child = projects.find((project) => project.id === id);
            return child
              ? `/t/${tenant.slug}/${child.slug}?view=monitoring`
              : undefined;
          }}
        />
      </div>
    );

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <PageHeader
        title={tenant.name}
        eyebrow="Tenant"
        description={tenant.description}
        icon={<Boxes />}
        meta={
          <>
            <MetaPill icon={<Boxes />}>
              {formatCount(projects.length, "project")}
            </MetaPill>
            <MetaPill icon={<Cpu />}>
              {formatCount(runners.length, "runner")} ·{" "}
              {runners.filter((r) => r.online).length} online
            </MetaPill>
            <MetaPill tone="success" icon={<ShieldCheck />}>
              isolated
            </MetaPill>
          </>
        }
        actions={
          <CreationButton active={open} onOpenChange={setOpen}>
            <Plus className="size-4" /> New project
          </CreationButton>
        }
      />
      <ResourceForm open={open} onOpenChange={setOpen}>
        <DialogHeader>
          <DialogTitle>New project · {tenant.name}</DialogTitle>
        </DialogHeader>
        <div className="grid max-w-5xl gap-4 md:grid-cols-2">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="p-name">Name</Label>
            <Input
              id="p-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="checkout"
              autoFocus
            />
          </div>
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="p-slug">Slug</Label>
            <Input
              id="p-slug"
              value={slug}
              onChange={(e) => setSlug(e.target.value)}
              placeholder="checkout"
            />
            <p className="text-xs text-muted-foreground">
              Follows Name until edited.
            </p>
          </div>
          <div className="flex flex-col gap-1.5 md:col-span-2">
            <Label htmlFor="p-desc">Description</Label>
            <Input
              id="p-desc"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="What this project is"
            />
          </div>

          {projectError && (
            <p role="alert" className="text-xs text-destructive md:col-span-2">
              {projectError}
            </p>
          )}
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => setOpen(false)}>
            Cancel
          </Button>
          <Button
            disabled={creatingProject || !name.trim() || !slug.trim()}
            onClick={() =>
              void (async () => {
                setCreatingProject(true);
                setProjectError(null);
                try {
                  await store.addProject({
                    tenantId: tenant.id,
                    slug,
                    name: name.trim(),
                    description: description.trim(),
                  });
                  setOpen(false);
                  resetProjectIdentity();
                  setDescription("");
                } catch (error) {
                  setProjectError(
                    error instanceof Error
                      ? error.message
                      : "Unable to create project",
                  );
                } finally {
                  setCreatingProject(false);
                }
              })()
            }
          >
            {creatingProject ? "Creating…" : "Create project"}
          </Button>
        </DialogFooter>
      </ResourceForm>

      {store.projectsLoading ? (
        <EmptyState icon={<Boxes />} title="Loading Projects" />
      ) : projects.length === 0 ? (
        <EmptyState
          icon={<Boxes />}
          title={
            store.projectError ? "Unable to load Projects" : "No projects yet"
          }
          description={store.projectError ?? undefined}
          action={
            store.projectError ? (
              <Button
                variant="outline"
                onClick={() => window.location.reload()}
              >
                Retry
              </Button>
            ) : undefined
          }
        />
      ) : (
        <ProjectsTable
          tenant={tenant}
          projects={projects}
          onRemove={setRemovingProject}
        />
      )}

      {removingProject ? (
        <HierarchyDeleteDialog
          open
          onOpenChange={(open) => !open && setRemovingProject(null)}
          kind="project"
          name={removingProject.slug}
          id={removingProject.id}
          workspace={tenant.slug}
          description="Permanently removes this Project and every Environment, workload, volume, Secret, Connector, and project Runner it owns."
          onDispatch={(after) => store.deleteProject(removingProject.id, after)}
          onCommit={() => setRemovingProject(null)}
        />
      ) : null}
    </div>
  );
}
