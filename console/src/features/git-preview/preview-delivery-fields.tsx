import { useEffect, useState } from "react";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import {
  readWorkflows,
  type Connection,
} from "@/features/git-delivery/api-runtime";
import { ChoiceError, Field } from "@/features/git-delivery/binding-fields";
import { gitHubUrl } from "@/features/git-delivery/github-url";
import type {
  GitHubRepository,
  GitHubWorkflow,
} from "@/features/git-delivery/types";
import type { PreviewPolicy } from "./api";

export function previewDeliveryInputs(policy?: PreviewPolicy) {
  return {
    workflowId: String(policy?.workflow_id ?? ""),
    workflowRef: policy?.workflow_ref ?? "",
    workflowCommit: policy?.workflow_commit ?? "",
    dockerfile: policy?.dockerfile ?? "Dockerfile",
    buildContext: policy?.build_context ?? ".",
    runnerLabel: policy?.runner_label ?? "",
    grouped: Boolean(policy?.runner_group),
    runnerGroup: policy?.runner_group ?? "",
    runnerGroupId: String(policy?.runner_group_id ?? ""),
  };
}

type DeliveryInputs = ReturnType<typeof previewDeliveryInputs>;

export function PreviewDeliveryFields({
  id,
  connection,
  repository,
  value,
  disabled,
  onChange,
}: {
  id: string;
  connection?: Connection;
  repository?: GitHubRepository;
  value: DeliveryInputs;
  disabled: boolean;
  onChange: (value: Partial<DeliveryInputs>) => void;
}) {
  const [workflows, setWorkflows] = useState<{
    repositoryKey: string;
    items?: GitHubWorkflow[];
    error?: string;
  }>();
  const [retry, setRetry] = useState(0);
  const repositoryId = repository?.id;
  const repositoryKey =
    connection && repositoryId ? `${connection.id}:${repositoryId}` : "";
  const result =
    workflows?.repositoryKey === repositoryKey ? workflows : undefined;
  const loading = Boolean(repositoryKey && !result);
  const selected = result?.items?.find((item) => item.id === value.workflowId);
  const commit = value.workflowCommit.trim();
  const reviewURL =
    selected && repository && /^[a-fA-F0-9]{40}$/.test(commit)
      ? gitHubUrl(
          `https://github.com/${repository.name.split("/").map(encodeURIComponent).join("/")}/blob/${commit}/${selected.path.split("/").map(encodeURIComponent).join("/")}`,
        )
      : undefined;

  useEffect(() => {
    if (!connection || !repositoryId) return;
    const controller = new AbortController();
    const { signal } = controller;
    void readWorkflows(connection, repositoryId, signal).then(
      (items) => {
        if (!signal.aborted) setWorkflows({ repositoryKey, items });
      },
      () => {
        if (!signal.aborted)
          setWorkflows({
            repositoryKey,
            error: "Could not load GitHub workflows.",
          });
      },
    );
    return () => controller.abort();
  }, [connection, repositoryId, repositoryKey, retry]);

  const pathFields = [
    { key: "dockerfile", label: "Dockerfile path" },
    { key: "buildContext", label: "Build context path" },
    { key: "runnerLabel", label: "Scoped Runner label" },
  ] as const;
  return (
    <fieldset
      disabled={disabled}
      className="space-y-4 border-t border-border pt-4"
    >
      <legend className="pr-3 text-sm font-semibold">Build and deploy</legend>
      <div className="grid items-start gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <Field
          id={`${id}-workflow`}
          label={
            result?.items?.length || loading
              ? "GitHub workflow"
              : "GitHub workflow ID"
          }
        >
          {result?.items?.length || loading ? (
            <Select
              id={`${id}-workflow`}
              value={value.workflowId}
              disabled={disabled || loading}
              placeholder={loading ? "Loading workflows…" : "Choose a workflow"}
              options={(result?.items ?? []).map((item) => ({
                value: item.id,
                label: item.name,
              }))}
              onValueChange={(workflowId) =>
                onChange({ workflowId, workflowCommit: "" })
              }
            />
          ) : (
            <Input
              id={`${id}-workflow`}
              type="number"
              min={1}
              step={1}
              required
              value={value.workflowId}
              onChange={(event) =>
                onChange({ workflowId: event.target.value, workflowCommit: "" })
              }
            />
          )}
          <ChoiceError
            error={result?.error}
            onRetry={() => {
              setWorkflows(undefined);
              setRetry((previous) => previous + 1);
            }}
          />
          {reviewURL ? (
            <a
              href={reviewURL}
              target="_blank"
              rel="noreferrer"
              className="text-xs text-primary underline underline-offset-4"
            >
              Open workflow at this commit
            </a>
          ) : null}
        </Field>
        <Field
          id={`${id}-ref`}
          label="Trusted workflow ref"
          description="Use a protected GitHub ref."
        >
          <Input
            id={`${id}-ref`}
            aria-describedby={`${id}-ref-help`}
            required
            maxLength={200}
            value={value.workflowRef}
            onChange={(event) =>
              onChange({ workflowRef: event.target.value, workflowCommit: "" })
            }
          />
        </Field>
        <Field
          id={`${id}-commit`}
          label="Reviewed workflow commit"
          description="The 40-character commit SHA for the trusted workflow."
        >
          <Input
            id={`${id}-commit`}
            aria-describedby={`${id}-commit-help`}
            spellCheck={false}
            pattern="[a-fA-F0-9]{40}"
            value={value.workflowCommit}
            required
            onChange={(event) =>
              onChange({ workflowCommit: event.target.value })
            }
          />
        </Field>
        {pathFields.map(({ key, label }) => (
          <Field key={key} id={`${id}-${key}`} label={label}>
            <Input
              id={`${id}-${key}`}
              required
              maxLength={key === "runnerLabel" ? 100 : 250}
              value={value[key]}
              onChange={(event) => onChange({ [key]: event.target.value })}
            />
          </Field>
        ))}
      </div>
      <label className="flex items-center gap-2 text-sm">
        <Checkbox
          checked={value.grouped}
          disabled={disabled}
          onChange={(event) => onChange({ grouped: event.target.checked })}
        />
        Require a Runner group
      </label>
      {value.grouped ? (
        <div className="grid items-start gap-4 sm:grid-cols-2 lg:grid-cols-3">
          <Field id={`${id}-group`} label="Runner group name">
            <Input
              id={`${id}-group`}
              value={value.runnerGroup}
              required
              maxLength={100}
              onChange={(event) =>
                onChange({ runnerGroup: event.target.value })
              }
            />
          </Field>
          <Field id={`${id}-group-id`} label="Runner group ID">
            <Input
              id={`${id}-group-id`}
              value={value.runnerGroupId}
              min={1}
              step={1}
              required
              type="number"
              onChange={(event) =>
                onChange({ runnerGroupId: event.target.value })
              }
            />
          </Field>
        </div>
      ) : null}
    </fieldset>
  );
}
