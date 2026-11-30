import { useId } from "react";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, type SelectOption } from "@/components/ui/select";
import type { Environment } from "@/lib/types";
import { FirstDeploymentAttachments } from "./first-deployment-attachments";
import type { FirstDeploymentBackingOption } from "./first-deployment-attachment-model";
import type { FirstDeploymentDraft } from "./first-deployment-model";
import { FirstDeploymentServiceConfiguration } from "./first-deployment-service-configuration";
import { FirstDeploymentStorageMigrations } from "./first-deployment-storage-migrations";

type WizardEnvironment = Pick<
  Environment,
  | "id"
  | "name"
  | "networkPool"
  | "provisioningState"
  | "deletionTaskId"
  | "createTaskId"
> & {
  zones: Pick<Environment["zones"][number], "id" | "name" | "subnet">[];
  services: Pick<Environment["services"][number], "id" | "name" | "image">[];
  volumes?: Environment["volumes"];
};

export type FirstDeploymentProject = {
  id: string;
  label: string;
  environments?: WizardEnvironment[];
  secretOptions?: SelectOption[];
  backingOptions?: FirstDeploymentBackingOption[];
};

export const createChoice = "__create__";

export type FirstDeploymentAction =
  "environment" | "fetch" | "review" | "stage" | "apply";

type FirstDeploymentFieldsProps = {
  projects: FirstDeploymentProject[];
  project?: FirstDeploymentProject;
  projectId: string;
  environmentId: string;
  environmentLocked: boolean;
  selectedEnvironment?: WizardEnvironment;
  environmentCreated: boolean;
  createdTaskId?: string;
  environmentPath?: string;
  ready: boolean;
  draft: FirstDeploymentDraft;
  newName: string;
  newPool: string;
  working?: FirstDeploymentAction;
  locked: boolean;
  fetchTaskId?: string;
  selectProject: (id: string) => void;
  selectEnvironment: (id: string) => void;
  setNewName: (name: string) => void;
  setNewPool: (pool: string) => void;
  updateDraft: (update: Partial<FirstDeploymentDraft>) => void;
  createEnvironment: () => void;
  fetchImage: () => void;
};

export function FirstDeploymentFields({
  projects,
  project,
  projectId,
  environmentId,
  environmentLocked,
  selectedEnvironment,
  environmentCreated,
  createdTaskId,
  environmentPath,
  ready,
  draft,
  newName,
  newPool,
  working,
  locked,
  fetchTaskId,
  selectProject,
  selectEnvironment,
  setNewName,
  setNewPool,
  updateDraft,
  createEnvironment,
  fetchImage,
}: FirstDeploymentFieldsProps) {
  const prefix = useId();
  const environments = project?.environments ?? [];
  const projectOptions = projects.map((candidate) => ({
    value: candidate.id,
    label: candidate.label,
  }));
  const environmentOptions = [
    ...environments
      .filter((candidate) => !candidate.deletionTaskId)
      .map((candidate) => ({ value: candidate.id, label: candidate.name })),
    { value: createChoice, label: "Create an Environment…" },
  ];

  return (
    <fieldset disabled={!!working || locked} className="space-y-5">
      {(!environmentLocked || projectOptions.length > 1) && (
        <div className="grid gap-3 sm:grid-cols-2">
          {projectOptions.length > 1 && (
            <div className="space-y-2">
              <Label htmlFor={`${prefix}-project`}>Project</Label>
              <Select
                id={`${prefix}-project`}
                searchable
                value={projectId || null}
                options={projectOptions}
                onValueChange={selectProject}
              />
            </div>
          )}
          {!environmentLocked && (
            <div className="space-y-2">
              <Label htmlFor={`${prefix}-environment`}>Environment</Label>
              <Select
                id={`${prefix}-environment`}
                searchable
                value={selectedEnvironment?.id ?? (environmentId || null)}
                options={environmentOptions}
                disabled={!project}
                onValueChange={selectEnvironment}
              />
            </div>
          )}
        </div>
      )}
      {project && !project.environments && (
        <p className="text-sm text-muted-foreground">
          Waiting for the Project’s Environment list.
        </p>
      )}
      {project && environmentId === createChoice && !environmentCreated && (
        <div className="space-y-3 rounded-lg border border-border p-3">
          <div className="grid gap-3 sm:grid-cols-2">
            <label className="space-y-2 text-sm font-medium">
              Environment name
              <Input
                value={newName}
                onChange={(event) => setNewName(event.target.value)}
              />
            </label>
            <label className="space-y-2 text-sm font-medium">
              Environment network pool
              <Input
                value={newPool}
                placeholder="10.42.0.0/24"
                onChange={(event) => setNewPool(event.target.value)}
              />
            </label>
          </div>
          <Button
            type="button"
            variant="outline"
            disabled={!newName.trim() || !newPool.trim() || !!createdTaskId}
            onClick={createEnvironment}
          >
            {working === "environment" ? "Submitting…" : "Create Environment"}
          </Button>
        </div>
      )}
      {createdTaskId && (
        <p className="text-sm">
          <TaskLink taskId={createdTaskId}>
            Open Environment creation Task
          </TaskLink>
        </p>
      )}
      {selectedEnvironment && !ready && (
        <p role="status" className="text-sm text-muted-foreground">
          Wait until the selected Environment is ready.
        </p>
      )}
      {ready && selectedEnvironment && (
        <>
          <div className="grid gap-3 sm:grid-cols-2">
            <div className="space-y-2">
              <Label htmlFor={`${prefix}-service`}>Service</Label>
              <Select
                id={`${prefix}-service`}
                searchable
                value={draft.newService ? createChoice : draft.service}
                options={[
                  { value: createChoice, label: "Create a Service…" },
                  ...selectedEnvironment.services.map((service) => ({
                    value: service.name,
                    label: service.name,
                  })),
                ]}
                onValueChange={(value) => {
                  const existing = selectedEnvironment.services.find(
                    (service) => service.name === value,
                  );
                  updateDraft({
                    newService: value === createChoice,
                    service: existing?.name ?? "",
                    image: existing?.image ?? "",
                    entries: [],
                    volumes: [],
                    migration: undefined,
                    attachments: [],
                  });
                }}
              />
            </div>
            {draft.newService && (
              <label className="space-y-2 text-sm font-medium">
                Service name
                <Input
                  value={draft.service}
                  onChange={(event) =>
                    updateDraft({ service: event.target.value })
                  }
                  required
                />
              </label>
            )}
          </div>
          <div className="space-y-2">
            <Label htmlFor={`${prefix}-image`}>OCI image</Label>
            <div className="flex flex-wrap gap-2">
              <Input
                id={`${prefix}-image`}
                className="min-w-48 flex-1"
                value={draft.image}
                placeholder="registry.example.com/team/web:1.0.0"
                onChange={(event) => updateDraft({ image: event.target.value })}
                required
              />
              <Button
                type="button"
                variant="outline"
                disabled={!draft.image.trim() || !!fetchTaskId}
                onClick={fetchImage}
              >
                {working === "fetch" ? "Submitting…" : "Fetch image"}
              </Button>
            </div>
            <p className="text-xs text-muted-foreground">
              Fetch the image first if it is not already present on the Host.
            </p>
            {fetchTaskId && (
              <TaskLink taskId={fetchTaskId}>Open image Fetch Task</TaskLink>
            )}
          </div>
          <FirstDeploymentServiceConfiguration
            draft={draft}
            environment={selectedEnvironment}
            secretOptions={project?.secretOptions}
            onChange={updateDraft}
          />
          <FirstDeploymentStorageMigrations
            draft={draft}
            volumes={selectedEnvironment.volumes ?? []}
            environmentPath={environmentPath}
            disabled={Boolean(working)}
            onChange={updateDraft}
          />
          {draft.newService && (
            <FirstDeploymentAttachments
              attachments={draft.attachments ?? []}
              options={project?.backingOptions ?? []}
              onChange={(attachments) => updateDraft({ attachments })}
            />
          )}
        </>
      )}
    </fieldset>
  );
}
