import {
  useEffect,
  useRef,
  useState,
  type FormEvent,
  type ReactNode,
} from "react";
import { Box } from "lucide-react";
import { useParams } from "react-router-dom";
import { ResourcePanel } from "@/components/common/resource-panel";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import type {
  BlueprintActions,
  BlueprintValidationResponse,
} from "@/features/blueprint/api";
import { BlueprintReview } from "@/features/blueprint/blueprint-review";
import {
  createBlueprintTextApplyRequest,
  type BlueprintApplyRequest,
} from "@/lib/blueprint-bundle";
import { newULID } from "@/lib/utils";
import {
  firstDeploymentBlueprint,
  firstDeploymentHasOtherServices,
  type FirstDeploymentDraft,
} from "./first-deployment-model";
import {
  firstDeploymentConfigurationReady,
  newFirstDeploymentStaging,
  stageFirstDeploymentConfiguration,
  type FirstDeploymentStaging,
  type FirstDeploymentStagingActions,
} from "./first-deployment-secret-staging";
import {
  createChoice,
  FirstDeploymentFields,
  type FirstDeploymentAction,
  type FirstDeploymentProject,
} from "./first-deployment-fields";

type TaskAccepted = { task_id: string };

export type FirstDeploymentWizardProps = {
  projects: FirstDeploymentProject[];
  initialProjectId?: string;
  initialEnvironmentId?: string;
  environmentLocked?: boolean;
  blueprint: BlueprintActions;
  stagingActions: FirstDeploymentStagingActions;
  renderRecoveryReview?: (
    environmentId: string,
    draft: FirstDeploymentDraft,
    environmentPath?: string,
  ) => ReactNode;
  onCreateEnvironment: (
    projectId: string,
    name: string,
    networkPool: string,
  ) => Promise<TaskAccepted>;
  onFetchImage: (
    image: string,
    idempotencyKey: string,
  ) => Promise<TaskAccepted>;
};

type Prepared = {
  environmentId: string;
  document: string;
  revision: string;
  request: BlueprintApplyRequest;
  validation: BlueprintValidationResponse;
  key: string;
  staging?: FirstDeploymentStaging;
};

const errorClass =
  "rounded-lg border border-destructive/30 bg-destructive/5 p-3 text-sm text-destructive";

const initialDraft: FirstDeploymentDraft = {
  service: "",
  image: "",
  port: "8080",
  healthPath: "/health",
  zone: "application",
  subnet: "",
  newService: true,
  newZone: true,
  entries: [],
  volumes: [],
};

export function FirstDeploymentWizard({
  projects,
  initialProjectId,
  initialEnvironmentId,
  environmentLocked = false,
  blueprint,
  stagingActions,
  renderRecoveryReview,
  onCreateEnvironment,
  onFetchImage,
}: FirstDeploymentWizardProps) {
  const params = useParams<"tenant" | "project">();
  const [projectId, setProjectId] = useState(initialProjectId ?? "");
  const [environmentId, setEnvironmentId] = useState(
    initialEnvironmentId ?? "",
  );
  const [newName, setNewName] = useState("");
  const [newPool, setNewPool] = useState("");
  const [created, setCreated] = useState<{
    projectId: string;
    name: string;
    pool: string;
    taskId: string;
  }>();
  const [draft, setDraft] = useState(initialDraft);
  const [fetched, setFetched] = useState<{ image: string; taskId: string }>();
  const [prepared, setPrepared] = useState<Prepared>();
  const [taskId, setTaskId] = useState<string>();
  const [working, setWorking] = useState<FirstDeploymentAction>();
  const [staging, setStaging] = useState<FirstDeploymentStaging>();
  const [stageSubmitted, setStageSubmitted] = useState(false);
  const lifetime = useRef<AbortController>(undefined);
  useEffect(() => {
    const controller = new AbortController();
    lifetime.current = controller;
    return () => controller.abort();
  }, []);
  const [error, setError] = useState("");
  const busy = useRef(false);
  const fetchIntent = useRef<{ image: string; key: string }>(undefined);
  const project = projects.find((candidate) => candidate.id === projectId);
  const environments = project?.environments ?? [];
  const createdEnvironment =
    created?.projectId === projectId
      ? environments.find(
          (candidate) =>
            candidate.name === created.name &&
            candidate.networkPool === created.pool &&
            (candidate.createTaskId === created.taskId ||
              candidate.provisioningState === "ready"),
        )
      : undefined;
  const selectedEnvironment =
    environmentId === createChoice
      ? createdEnvironment
      : environments.find((candidate) => candidate.id === environmentId);
  const environmentPath =
    params.tenant &&
    params.project &&
    projectId === initialProjectId &&
    selectedEnvironment
      ? `/t/${encodeURIComponent(params.tenant)}/${encodeURIComponent(params.project)}/${encodeURIComponent(selectedEnvironment.name)}`
      : undefined;
  const ready =
    selectedEnvironment?.provisioningState === "ready" &&
    !selectedEnvironment.deletionTaskId;
  const applicableFetch =
    fetched?.image === draft.image.trim() ? fetched : undefined;

  function updateDraft(update: Partial<FirstDeploymentDraft>) {
    setDraft((current) => ({ ...current, ...update }));
    setPrepared(undefined);
    setTaskId(undefined);
    setError("");
  }

  function selectEnvironment(value: string) {
    setEnvironmentId(value);
    setCreated(undefined);
    updateDraft({
      service: "",
      newService: true,
      zone: "application",
      newZone: true,
      subnet: "",
      entries: [],
      volumes: [],
      migration: undefined,
      attachments: [],
    });
  }

  async function perform(
    action: NonNullable<typeof working>,
    operation: () => Promise<void>,
  ) {
    if (busy.current) return;
    busy.current = true;
    setWorking(action);
    setError("");
    try {
      await operation();
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "The request could not be completed.",
      );
    } finally {
      busy.current = false;
      setWorking(undefined);
    }
  }

  function createEnvironment() {
    const name = newName.trim();
    const pool = newPool.trim();
    if (!project || !name || !pool) return;
    void perform("environment", async () => {
      if (environments.some((candidate) => candidate.name === name))
        throw new Error(
          "This Project already has an Environment with that name. Select it to continue.",
        );
      const result = await onCreateEnvironment(project.id, name, pool);
      setCreated({ projectId: project.id, name, pool, taskId: result.task_id });
    });
  }

  function fetchImage() {
    const image = draft.image.trim();
    if (!image || applicableFetch) return;
    if (fetchIntent.current?.image !== image)
      fetchIntent.current = { image, key: newULID() };
    const { key } = fetchIntent.current;
    void perform("fetch", async () => {
      const result = await onFetchImage(image, key);
      setFetched({ image, taskId: result.task_id });
      setPrepared(undefined);
    });
  }

  function review(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!selectedEnvironment || !ready) return;
    const id = selectedEnvironment.id;
    void perform("review", async () => {
      setPrepared(undefined);
      const current = await blueprint.getBlueprint(id);
      const signal = lifetime.current!.signal;
      if (staging) {
        if (
          !stageSubmitted ||
          staging.environmentId !== id ||
          !(await firstDeploymentConfigurationReady(
            stagingActions,
            staging,
            signal,
          ))
        )
          throw new Error(
            "Wait for the secret save Tasks to finish, then review the deployment again.",
          );
        if ((await blueprint.getBlueprint(id)).revision !== current.revision)
          throw new Error(
            "Environment configuration changed during review. Review again.",
          );
      }
      const needsStaging =
        !staging && draft.entries.some(({ source }) => source === "new_secret");
      const stageReview = needsStaging
        ? newFirstDeploymentStaging(
            draft,
            id,
            selectedEnvironment.services.find(
              ({ name }) => name === draft.service.trim(),
            )?.id,
            newULID,
          )
        : undefined;
      const document = firstDeploymentBlueprint(
        current.document,
        draft,
        project?.backingOptions,
        !!staging,
      );
      const request = await createBlueprintTextApplyRequest(document);
      if (
        !staging &&
        !stageReview &&
        current.revision !== "0" &&
        !(draft.newService && draft.newZone) &&
        !draft.entries.length &&
        !draft.attachments?.length &&
        !draft.volumes.some((volume) => !volume.existing) &&
        !draft.migration
      )
        request.manifest.service = draft.service.trim();
      if (
        (staging || stageReview) &&
        firstDeploymentHasOtherServices(document, draft.service.trim())
      ) {
        if (
          (draft.newService && draft.newZone) ||
          draft.attachments?.length ||
          draft.volumes.some((volume) => !volume.existing) ||
          draft.migration
        )
          throw new Error(
            "Choose an existing zone and keep shared configuration unchanged to deploy only this Service. Review shared changes in the Environment Blueprint.",
          );
        if (staging) request.manifest.service = draft.service.trim();
      }
      if (applicableFetch) request.manifest.after = [applicableFetch.taskId];
      const validation = await blueprint.validateBlueprint(
        id,
        request,
        current.revision,
      );
      const changes = validation.changes ?? [];
      if (
        changes.some(
          (change) =>
            change.action === "remove" ||
            (change.resource === "service" &&
              change.action === "create" &&
              change.key !== draft.service.trim()),
        )
      )
        throw new Error(
          "The proposed Blueprint adds other Services or removes resources. Use the Environment Blueprint editor to review those changes.",
        );
      setPrepared({
        environmentId: id,
        document,
        revision: current.revision,
        request,
        validation,
        key: newULID(),
        staging: stageReview,
      });
    });
  }

  function saveConfiguration() {
    const plan = staging ?? prepared?.staging;
    if (!plan || selectedEnvironment?.id !== plan.environmentId || !ready)
      return;
    void perform("stage", async () => {
      if (!staging) {
        if (
          (await blueprint.getBlueprint(plan.environmentId)).revision !==
          prepared?.revision
        ) {
          setPrepared(undefined);
          throw new Error(
            "Environment configuration changed. Review before saving.",
          );
        }
        setStaging(plan);
      }
      setPrepared(undefined);
      await stageFirstDeploymentConfiguration(
        stagingActions,
        plan,
        draft,
        (entryId) => {
          setDraft((current) => ({
            ...current,
            entries: current.entries.map((entry) =>
              entry.id === entryId ? { ...entry, value: "" } : entry,
            ),
          }));
        },
        lifetime.current!.signal,
      );
      setStageSubmitted(true);
    });
  }

  function apply() {
    if (
      !prepared ||
      !!prepared.staging ||
      selectedEnvironment?.id !== prepared.environmentId ||
      !ready
    )
      return;
    void perform("apply", async () => {
      const result = await blueprint.applyBlueprint(
        prepared.environmentId,
        prepared.request,
        prepared.revision,
        prepared.key,
      );
      setTaskId(result.task_id);
      setPrepared(undefined);
    });
  }

  return (
    <ResourcePanel
      title={
        <span className="flex items-center gap-2">
          <Box aria-hidden className="size-4" /> Deploy an image
        </span>
      }
    >
      <form onSubmit={review} className="space-y-5">
        <FirstDeploymentFields
          projects={projects}
          project={project}
          projectId={projectId}
          environmentId={environmentId}
          environmentLocked={environmentLocked}
          selectedEnvironment={selectedEnvironment}
          environmentCreated={Boolean(createdEnvironment)}
          createdTaskId={created?.taskId}
          environmentPath={environmentPath}
          ready={ready}
          draft={draft}
          newName={newName}
          newPool={newPool}
          fetchTaskId={applicableFetch?.taskId}
          working={working}
          locked={Boolean(staging)}
          selectProject={(value) => {
            setProjectId(value);
            selectEnvironment("");
          }}
          selectEnvironment={selectEnvironment}
          setNewName={setNewName}
          setNewPool={setNewPool}
          updateDraft={updateDraft}
          createEnvironment={createEnvironment}
          fetchImage={fetchImage}
        />
        {error && (
          <p role="alert" className={errorClass}>
            {error}
          </p>
        )}
        {prepared && (
          <div className="space-y-3 rounded-lg border border-border p-4">
            <h3 className="text-sm font-medium">
              {prepared.staging
                ? "Review configuration to save"
                : "Review Blueprint and exposure"}
            </h3>
            {prepared.staging && (
              <p className="text-sm text-muted-foreground">
                Save the encrypted Environment secrets for{" "}
                {prepared.staging.serviceName}. This step saves desired
                configuration without deploying the Service. Review the updated
                Blueprint afterward.
              </p>
            )}
            <p className="text-sm text-muted-foreground">
              Existing public Routes stay as configured. This deployment adds no
              public listener or Route.
            </p>
            {applicableFetch && (
              <TaskLink taskId={applicableFetch.taskId}>
                Required image Fetch Task
              </TaskLink>
            )}
            <BlueprintReview validation={prepared.validation} />
            {renderRecoveryReview?.(
              prepared.environmentId,
              draft,
              environmentPath,
            )}
            <details>
              <summary className="cursor-pointer text-sm font-medium">
                Proposed Blueprint
              </summary>
              <pre className="mt-2 max-h-96 overflow-auto rounded-md bg-muted p-3 text-xs">
                {prepared.document}
              </pre>
            </details>
          </div>
        )}
        {!!staging?.secrets.some(({ taskId }) => taskId) && (
          <ul className="space-y-1 text-sm">
            {staging.secrets.flatMap(({ name, taskId }) =>
              taskId
                ? [
                    <li key={taskId}>
                      <TaskLink taskId={taskId}>Save {name}</TaskLink>
                    </li>,
                  ]
                : [],
            )}
          </ul>
        )}
        {taskId && (
          <p role="status" className="text-sm">
            Deployment accepted.{" "}
            <TaskLink taskId={taskId}>Open deployment Task</TaskLink>
          </p>
        )}
        <div className="flex flex-wrap justify-end gap-2">
          <Button
            type="submit"
            variant="outline"
            disabled={
              !ready ||
              !draft.service.trim() ||
              !draft.image.trim() ||
              !!working ||
              !!taskId ||
              (!!staging && !stageSubmitted)
            }
          >
            {working === "review"
              ? "Validating…"
              : staging
                ? "Review deployment"
                : draft.entries.some(({ source }) => source === "new_secret")
                  ? "Review configuration"
                  : "Review deployment"}
          </Button>
          {(prepared?.staging || (staging && !stageSubmitted)) && (
            <Button
              type="button"
              disabled={!!working || !ready}
              onClick={saveConfiguration}
            >
              {working === "stage"
                ? "Saving…"
                : staging
                  ? "Continue saving"
                  : "Save configuration"}
            </Button>
          )}
          {prepared && !prepared.staging && (
            <Button
              type="button"
              disabled={!!working || !ready}
              onClick={apply}
            >
              {working === "apply" ? "Submitting…" : "Apply deployment"}
            </Button>
          )}
        </div>
      </form>
    </ResourcePanel>
  );
}
