import { formatCount } from "@/lib/format-count";
import { useEditorSession } from "@/components/common/editor-session";
("use client");

import { useNavigate } from "react-router-dom";
import { useRequiredParams } from "@/lib/router";
import { useState } from "react";
import { useDraftField } from "@/lib/use-draft-field";
import {
  Boxes,
  Building2,
  Fingerprint,
  Pencil,
  Save,
  Trash2,
} from "lucide-react";
import { PageHeader } from "@/components/common/page-header";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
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
  const [slug, setSlug] = useDraftField(tenant?.slug ?? "", tenant?.id);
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
      className={`flex min-w-0 flex-col gap-4 ${tenant.deletionTaskId ? "pointer-events-none opacity-60" : ""}`}
    >
      <PageHeader
        eyebrow={`Tenant · ${tenant.slug}`}
        title="Tenant settings"
        icon={<Building2 />}
        meta={
          <>
            <MetaPill icon={<Fingerprint />}>{tenant.id}</MetaPill>
            <MetaPill icon={<Boxes />}>
              {formatCount(projects.length, "project")} ·{" "}
              {formatCount(environments.length, "environment")}
            </MetaPill>
            {tenant.deletionTaskId && (
              <MetaPill icon={<Trash2 />}>
                Deletion task {tenant.deletionTaskId}
              </MetaPill>
            )}
          </>
        }
      />

      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <Pencil className="size-4 text-muted-foreground" /> Identity
          </CardTitle>
        </CardHeader>
        <CardContent className="flex flex-col gap-4">
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="t-id">Tenant id</Label>
            <Input
              id="t-id"
              value={tenant.id}
              readOnly
              className="font-mono text-muted-foreground"
            />
          </div>
          <div className="grid grid-cols-2 gap-3">
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="t-slug">Slug (URL label, hyphenated)</Label>
              <Input
                id="t-slug"
                value={slug}
                onChange={(e) =>
                  setSlug(
                    e.target.value
                      .toLowerCase()
                      .replace(/[^a-z0-9-]/g, "-")
                      .replace(/-+/g, "-"),
                  )
                }
                className="font-mono"
                placeholder="my-tenant"
              />
              <div>
                <Button
                  size="sm"
                  variant="outline"
                  disabled={
                    mutating || !slug.trim() || slug.trim() === tenant.slug
                  }
                  onClick={() =>
                    void (async () => {
                      const nextSlug = slug.trim();
                      setMutating(true);
                      setMutationError(null);
                      try {
                        const renamed = await store.renameTenant(
                          tenant.slug,
                          nextSlug,
                        );
                        editorSession?.finish();
                        navigate(`/t/${renamed.slug}/settings`, {
                          replace: true,
                        });
                      } catch (error) {
                        setMutationError(
                          error instanceof Error
                            ? error.message
                            : "Unable to rename tenant",
                        );
                      } finally {
                        setMutating(false);
                      }
                    })()
                  }
                >
                  Rename slug
                </Button>
              </div>
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="t-name">Name</Label>
              <Input
                id="t-name"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="Acme"
              />
            </div>
          </div>
          <div className="flex flex-col gap-1.5">
            <Label htmlFor="t-desc">Description</Label>
            <Input
              id="t-desc"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="What this Tenant's projects are used for"
            />
          </div>
          <div className="flex items-center justify-between">
            <p className="text-xs text-muted-foreground">
              {formatCount(projects.length, "project")} ·{" "}
              {formatCount(environments.length, "environment")} ·{" "}
              {formatCount(runners.length, "runner")} inside this tenant.
            </p>
            <Button
              size="sm"
              disabled={
                mutating ||
                (name.trim() === tenant.name &&
                  description === tenant.description)
              }
              onClick={() =>
                void (async () => {
                  setMutating(true);
                  setMutationError(null);
                  try {
                    const updated = await store.updateTenant(tenant.slug, {
                      name: name.trim(),
                      description,
                    });
                  } catch (error) {
                    setMutationError(
                      error instanceof Error
                        ? error.message
                        : "Unable to update tenant",
                    );
                  } finally {
                    setMutating(false);
                  }
                })()
              }
            >
              <Save className="size-4" /> Save profile
            </Button>
          </div>
          {mutationError && (
            <p role="alert" className="text-xs text-destructive">
              {mutationError}
            </p>
          )}
        </CardContent>
      </Card>

      <GitHubConnectionSettings
        scope={{ kind: "tenant", id: tenant.id }}
        scopeName={tenant.name}
      />

      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-destructive">
            <Trash2 className="size-4" /> Danger zone
          </CardTitle>
        </CardHeader>
        <CardContent className="flex flex-col gap-3">
          <p className="max-w-3xl text-xs text-muted-foreground">
            Deleting the Tenant removes everything it owns:{" "}
            <span className="font-medium text-foreground">
              {formatCount(projects.length, "project")}
            </span>{" "}
            ({formatCount(environments.length, "environment")}), their volumes,
            secrets, connectors, and {formatCount(runners.length, "runner")}.
            Backing services are not tenant-owned and survive. This cannot be
            undone.
          </p>
          <div>
            <Button
              variant="destructive"
              size="sm"
              disabled={tenant.deletionTaskId !== null}
              onClick={() => setConfirmOpen(true)}
            >
              <Trash2 className="size-4" /> Delete tenant
            </Button>
          </div>
        </CardContent>
      </Card>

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
