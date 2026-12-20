import { RunnerRemoveDialog } from "./runner-remove-dialog";
import { CreationButton } from "@/components/common/creation-button";
("use client");

import { useSearchParams } from "react-router-dom";

import { Select } from "@/components/ui/select";
import { TaskLink } from "@/components/common/task-link";

import { useEffect, useMemo, useState } from "react";
import { Cpu, GitBranch, Plus } from "lucide-react";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import { PageHeader } from "@/components/common/page-header";
import { EmptyState } from "@/components/common/empty-state";
import { Button } from "@/components/ui/button";
import {
  ResourceForm as Dialog,
  ResourceFormDescription as DialogDescription,
  ResourceFormFooter as DialogFooter,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Checkbox } from "@/components/ui/checkbox";
import { Label } from "@/components/ui/label";
import type { Runner } from "@/lib/types";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import { RunnerOwnerPicker } from "./runner-owner-picker";
import { RunnerInventory } from "./runner-inventory";
import { RunnerCreationFields } from "./runner-creation-fields";

export default function RunnerManager({
  scope,
  embedded = false,
}: {
  scope?: { kind: "Project" | "Environment"; id: string; name: string };
  embedded?: boolean;
}) {
  const params = useRequiredParams("tenant");
  const store = useStore();
  const [search, setSearch] = useSearchParams();
  const tenant = store.getTenant(params.tenant);
  const tenantId = tenant?.id ?? "";
  const projects = useMemo(
    () =>
      store.tenantProjects.filter((project) => project.tenantId === tenantId),
    [store.tenantProjects, tenantId],
  );
  const environments = useMemo(
    () =>
      projects.flatMap((project) =>
        (project.environments ?? []).map((environment) => ({
          id: environment.id,
          label: `${project.slug} / ${environment.name}`,
        })),
      ),
    [projects],
  );
  const [editing, setEditing] = useState<Runner | null>(null);
  const [slug, setSlug] = useState("");
  const [saving, setSaving] = useState(false);
  const [editError, setEditError] = useState<string | null>(null);
  const [removing, setRemoving] = useState<Runner | null>(null);
  const [creating, setCreating] = useState(false);
  const [createSlug, setCreateSlug] = useState("");
  const [createOwner, setCreateOwner] = useState("tenant");
  const [runnerProvider, setRunnerProvider] = useState("github");
  const [githubUrl, setGithubUrl] = useState("");
  const [runnerGroup, setRunnerGroup] = useState("Default");
  const [autoUpdate, setAutoUpdate] = useState(true);
  const [editAutoUpdate, setEditAutoUpdate] = useState(true);
  const [githubName, setGithubName] = useState("");
  const [cpus, setCpus] = useState("2");
  const [memoryGiB, setMemoryGiB] = useState("4");
  const [labels, setLabels] = useState("");
  const [registrationToken, setRegistrationToken] = useState("");
  const [createError, setCreateError] = useState<string | null>(null);
  const [submittingCreate, setSubmittingCreate] = useState(false);
  const [retrying, setRetrying] = useState<Runner | null>(null);
  const [retryToken, setRetryToken] = useState("");
  const [retryError, setRetryError] = useState<string | null>(null);
  const [submittingRetry, setSubmittingRetry] = useState(false);
  const [acceptedTaskId, setAcceptedTaskId] = useState<string | null>(null);
  const [createAfter, setCreateAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);

  useEffect(() => {
    if (tenantId === "") return;
    void store.refreshRunners(tenantId);
  }, [store.refreshRunners, tenantId]);

  if (!tenant) {
    if (store.tenantsLoading)
      return <EmptyState icon={<Cpu />} title="Loading tenant" />;
    return <EmptyState icon={<Cpu />} title="Tenant not found" />;
  }

  const projectLabels = new Map(
    projects.map((project) => [project.id, project.slug]),
  );
  const environmentLabels = new Map(
    environments.map((environment) => [environment.id, environment.label]),
  );
  const runners = store.runners.filter(
    (runner) => runner.tenantId === tenant.id,
  );
  const owners = [
    { value: "all", label: "All owners in this Tenant" },
    { value: "tenant", label: `Tenant · ${tenant.name}` },
    ...projects.map((project) => ({
      value: project.id,
      label: `Project · ${project.name}`,
    })),
    ...environments.map((environment) => ({
      value: environment.id,
      label: `Environment · ${environment.label}`,
    })),
  ];
  const owner =
    scope?.id ??
    owners.find((item) => item.value === search.get("owner"))?.value ??
    "all";
  const visibleRunners = runners.filter(
    (runner) =>
      owner === "all" ||
      (runner.environmentId ?? runner.projectId ?? "tenant") === owner,
  );
  const normalizedSlug = slug.trim();
  const validSlug =
    /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(normalizedSlug) &&
    !normalizedSlug.includes("--");
  const slugTaken = runners.some(
    (runner) => runner.id !== editing?.id && runner.slug === normalizedSlug,
  );

  const createAction = (
    <CreationButton
      active={creating}
      disabled={store.runnersLoading || runners.length >= 5}
      onOpenChange={(open) => {
        setCreating(open);
        if (!open) return;
        setCreateOwner(owner === "all" ? "tenant" : owner);
        setCreateAfter([]);
        setCreateError(null);
      }}
    >
      <Plus className="size-4" /> Create Runner
    </CreationButton>
  );
  const rowEditor = (
    <>
      <Dialog
        open={retrying !== null}
        onOpenChange={(open) => {
          if (!open && !submittingRetry) {
            setRetrying(null);
            setRetryToken("");
          }
        }}
      >
        <DialogHeader>
          <DialogTitle>Retry Runner creation</DialogTitle>
          <DialogDescription>
            Enter a fresh GitHub registration token.
          </DialogDescription>
        </DialogHeader>
        <form
          className="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            if (!retrying || !retryToken) return;
            void (async () => {
              setSubmittingRetry(true);
              setRetryError(null);
              try {
                const taskId = await store.retryRunner(retrying.id, retryToken);
                setAcceptedTaskId(taskId);
                setRetryToken("");
                setRetrying(null);
                await store.refreshRunners(tenant.id);
              } catch (error) {
                setRetryError(
                  error instanceof Error
                    ? error.message
                    : "Unable to retry Runner",
                );
              } finally {
                setSubmittingRetry(false);
              }
            })();
          }}
        >
          <div className="space-y-2">
            <Label htmlFor="runner-retry-token">Fresh registration token</Label>
            <Input
              id="runner-retry-token"
              type="password"
              autoComplete="off"
              value={retryToken}
              onChange={(event) => setRetryToken(event.target.value)}
              autoFocus
            />
            {retryError && (
              <p className="text-sm text-destructive">{retryError}</p>
            )}
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={submittingRetry}
              onClick={() => {
                setRetrying(null);
                setRetryToken("");
              }}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={submittingRetry || !retryToken}>
              {submittingRetry ? "Dispatching..." : "Retry Runner"}
            </Button>
          </DialogFooter>
        </form>
      </Dialog>

      <Dialog
        open={editing !== null}
        onOpenChange={(open) => {
          if (!open && !saving) setEditing(null);
        }}
      >
        <DialogHeader>
          <DialogTitle>Runner settings</DialogTitle>
          <DialogDescription>
            Configure the GP slug and automatic software updates.
          </DialogDescription>
        </DialogHeader>
        <form
          className="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            if (
              !editing ||
              !validSlug ||
              slugTaken ||
              (normalizedSlug === editing.slug &&
                editAutoUpdate === editing.autoUpdate)
            )
              return;
            void (async () => {
              setSaving(true);
              setEditError(null);
              try {
                await store.editRunner(
                  editing.id,
                  normalizedSlug,
                  editAutoUpdate,
                );
                setEditing(null);
              } catch (error) {
                setEditError(
                  error instanceof Error
                    ? error.message
                    : "Unable to save Runner settings",
                );
              } finally {
                setSaving(false);
              }
            })();
          }}
        >
          <div className="space-y-2">
            <Label htmlFor="runner-slug">Slug</Label>
            <Input
              id="runner-slug"
              value={slug}
              onChange={(event) => setSlug(event.target.value)}
              autoFocus
            />
            {slugTaken && (
              <p className="text-sm text-destructive">
                This Tenant already has a Runner with that slug.
              </p>
            )}
            {editError && (
              <p className="text-sm text-destructive">{editError}</p>
            )}
          </div>
          <div className="flex items-center gap-2">
            <Checkbox
              id="runner-edit-auto-update"
              checked={editAutoUpdate}
              onChange={(event) => setEditAutoUpdate(event.target.checked)}
              disabled={saving}
            />
            <Label htmlFor="runner-edit-auto-update">
              Automatically update GitHub runner software
            </Label>
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={saving}
              onClick={() => setEditing(null)}
            >
              Cancel
            </Button>
            <Button
              type="submit"
              disabled={
                saving ||
                !validSlug ||
                slugTaken ||
                (normalizedSlug === editing?.slug &&
                  editAutoUpdate === editing?.autoUpdate)
              }
            >
              {saving ? "Saving..." : "Save settings"}
            </Button>
          </DialogFooter>
        </form>
      </Dialog>
    </>
  );
  return (
    <div className="flex min-w-0 flex-col gap-4">
      {embedded ? (
        <div className="flex flex-wrap items-center justify-between gap-3">
          <p className="text-xs text-muted-foreground">
            GitHub Actions Runners owned by this {scope?.kind}.
          </p>
          {createAction}
        </div>
      ) : (
        <PageHeader
          eyebrow={
            scope ? `${scope.kind} · ${scope.name}` : `Tenant · ${tenant.name}`
          }
          title="GitHub Runners"
          description={
            scope
              ? `Runners owned by this ${scope.kind}.`
              : "Trusted CI/CD · Tenant, Project or Environment ownership."
          }
          icon={<GitBranch />}
          actions={createAction}
        />
      )}

      {acceptedTaskId && (
        <div className="rounded-lg border border-success/30 bg-success/10 px-4 py-3 text-sm">
          Controller Task accepted:{" "}
          <TaskLink taskId={acceptedTaskId}>{acceptedTaskId}</TaskLink>
        </div>
      )}

      {!scope && (
        <div className="max-w-md space-y-2">
          <Label htmlFor="runner-owner-filter">Owner</Label>
          <Select
            id="runner-owner-filter"
            value={owner}
            options={owners}
            onValueChange={(value) =>
              setSearch(value === "all" ? {} : { owner: value })
            }
          />
        </div>
      )}
      <Dialog
        open={creating}
        onOpenChange={(open) => {
          if (!open && !submittingCreate) {
            setCreating(false);
            setRegistrationToken("");
          }
        }}
      >
        <DialogHeader>
          <DialogTitle>Add Runner</DialogTitle>
          <DialogDescription>
            Use a short-lived GitHub registration token.
          </DialogDescription>
        </DialogHeader>
        <form
          className="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            const normalizedLabels = labels
              .split(",")
              .map((label) => label.trim())
              .filter(Boolean);
            if (
              !createSlug.trim() ||
              !githubUrl.trim() ||
              !runnerGroup.trim() ||
              !registrationToken
            )
              return;
            if (
              !Number.isFinite(Number(cpus)) ||
              Number(cpus) < 0.1 ||
              Number(cpus) > 1024 ||
              !Number.isFinite(Number(memoryGiB)) ||
              Number(memoryGiB) < 0.5 ||
              Number(memoryGiB) > 1024
            ) {
              setCreateError(
                "Enter a CPU budget from 0.1 to 1024 and memory from 0.5 to 1024 GiB.",
              );
              return;
            }
            void (async () => {
              setSubmittingCreate(true);
              setCreateError(null);
              try {
                const taskId = await store.createRunner({
                  slug: createSlug.trim(),
                  tenantId: createOwner === "tenant" ? tenant.id : undefined,
                  projectId: projects.some(
                    (project) => project.id === createOwner,
                  )
                    ? createOwner
                    : undefined,
                  environmentId: environments.some(
                    (environment) => environment.id === createOwner,
                  )
                    ? createOwner
                    : undefined,
                  githubUrl: githubUrl.trim(),
                  runnerGroup: runnerGroup.trim(),
                  githubName: githubName.trim(),
                  autoUpdate,
                  cpuMillis: Math.round(Number(cpus) * 1000),
                  memoryBytes: Math.round(Number(memoryGiB) * 2 ** 30),
                  labels: normalizedLabels,
                  registrationToken,
                  after: createAfter,
                });
                setAcceptedTaskId(taskId);
                setRegistrationToken("");
                setCreating(false);
                await store.refreshRunners(tenant.id);
              } catch (error) {
                setCreateError(
                  error instanceof Error
                    ? error.message
                    : "Unable to create Runner",
                );
              } finally {
                setSubmittingCreate(false);
              }
            })();
          }}
        >
          <fieldset className="grid gap-4 md:grid-cols-2 rounded-lg border border-border p-4">
            <legend className="px-2 text-xs font-medium">Ownership</legend>
            <div className="space-y-2">
              <Label htmlFor="runner-create-provider">Provider</Label>
              <Select
                id="runner-create-provider"
                value={runnerProvider}
                onValueChange={setRunnerProvider}
                options={[{ value: "github", label: "GitHub Actions" }]}
                disabled={submittingCreate}
              />
            </div>
            <div className="space-y-2">
              <Label htmlFor="runner-create-slug">Slug</Label>
              <Input
                id="runner-create-slug"
                value={createSlug}
                onChange={(event) => setCreateSlug(event.target.value)}
                autoFocus
              />
            </div>
            <RunnerOwnerPicker
              scope={scope}
              tenant={tenant.slug}
              projects={projects}
              environments={environments}
              value={createOwner}
              onChange={setCreateOwner}
            />
            <div className="space-y-2">
              <Label htmlFor="runner-create-github">GitHub URL</Label>
              <Input
                id="runner-create-github"
                value={githubUrl}
                onChange={(event) => setGithubUrl(event.target.value)}
                placeholder="https://github.com/example/repository"
              />
            </div>
          </fieldset>
          <RunnerCreationFields
            autoUpdate={autoUpdate}
            setAutoUpdate={setAutoUpdate}
            githubName={githubName}
            runnerGroup={runnerGroup}
            labels={labels}
            registrationToken={registrationToken}
            cpus={cpus}
            memoryGiB={memoryGiB}
            setGithubName={setGithubName}
            setRunnerGroup={setRunnerGroup}
            setLabels={setLabels}
            setRegistrationToken={setRegistrationToken}
            setCpus={setCpus}
            setMemoryGiB={setMemoryGiB}
            submittingCreate={submittingCreate}
            createError={createError}
          />
          <TaskRunAfterSelector
            value={createAfter}
            onChange={setCreateAfter}
            onBusyChange={setAfterLoading}
          />
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={submittingCreate}
              onClick={() => {
                setCreating(false);
                setRegistrationToken("");
              }}
            >
              Cancel
            </Button>
            <Button
              type="submit"
              disabled={
                submittingCreate ||
                afterLoading ||
                !createSlug.trim() ||
                !githubUrl.trim() ||
                !runnerGroup.trim() ||
                !registrationToken
              }
            >
              {submittingCreate ? "Dispatching..." : "Create Runner"}
            </Button>
          </DialogFooter>
        </form>
      </Dialog>

      <RunnerInventory
        expandedId={editing?.id ?? retrying?.id}
        editingId={editing?.id}
        saving={saving}
        editor={rowEditor}
        runners={visibleRunners}
        tenantCount={runners.length}
        loading={store.runnersLoading}
        error={store.runnerError}
        owner={(runner) =>
          runner.environmentId
            ? {
                scope: "Environment",
                name:
                  environmentLabels.get(runner.environmentId) ??
                  runner.environmentId,
              }
            : runner.projectId
              ? {
                  scope: "Project",
                  name: projectLabels.get(runner.projectId) ?? runner.projectId,
                }
              : { scope: "Tenant", name: tenant.slug }
        }
        onEdit={(runner) => {
          if (editing?.id === runner.id) {
            setEditing(null);
            return;
          }
          setEditing(runner);
          setSlug(runner.slug);
          setEditAutoUpdate(runner.autoUpdate);
          setEditError(null);
        }}
        onRetry={(runner) => {
          setRetrying(runner);
          setRetryToken("");
          setRetryError(null);
        }}
        onRemove={setRemoving}
      />

      <RunnerRemoveDialog
        runner={removing}
        tenantId={tenant.id}
        workspace={params.tenant}
        onClose={() => setRemoving(null)}
      />
    </div>
  );
}
