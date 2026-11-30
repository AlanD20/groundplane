import { useEffect, useId, useState } from "react";
import { Link, useLocation } from "react-router-dom";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import {
  readConnections,
  readRepositories,
  type Connection,
} from "@/features/git-delivery/api-runtime";
import { ChoiceError, Field } from "@/features/git-delivery/binding-fields";
import type { GitHubRepository } from "@/features/git-delivery/types";
import type { PreviewDraft, PreviewPolicy } from "./api";
import {
  PreviewDeliveryFields,
  previewDeliveryInputs,
} from "./preview-delivery-fields";
import {
  PreviewPresetFields,
  type PresetInputs,
} from "./preview-preset-fields";

export function PreviewPolicyFields({
  projectId,
  tenantId,
  baseline,
  disabled,
  onDraftChange,
  onReview,
}: {
  projectId: string;
  tenantId: string;
  baseline?: PreviewPolicy;
  disabled: boolean;
  onDraftChange: () => void;
  onReview: (draft: PreviewDraft) => void;
}) {
  const id = useId();
  const { pathname } = useLocation();
  const [connectionId, setConnection] = useState(baseline?.connection_id ?? "");
  const [repositoryId, setRepository] = useState(
    baseline ? String(baseline.repository_id) : "",
  );
  const [base, setBase] = useState(baseline?.base_ref ?? "");
  const [host, setHost] = useState(baseline?.hostname_suffix ?? "");
  const [pool, setPool] = useState(baseline?.cidr_pool ?? "");
  const [quota, setQuota] = useState(baseline ? String(baseline.quota) : "");
  const [secretNames, setSecretNames] = useState(
    baseline?.runtime_secret_names ?? "",
  );
  const [delivery, setDelivery] = useState(() =>
    previewDeliveryInputs(baseline),
  );
  const [preset, setPreset] = useState<PresetInputs>(() => ({
    mode: baseline ? "existing" : "new",
    id: baseline?.preset_id ?? "",
    image: baseline?.preset?.image ?? "",
    port: String(baseline?.preset?.port ?? ""),
    healthPath: baseline?.preset?.health_path ?? "/",
    cpu: String(baseline?.preset?.cpu_millicore ?? ""),
    memory: String(baseline?.preset?.memory_mib ?? ""),
  }));
  const [connections, setConnections] = useState<Connection[]>();
  const [connectionError, setConnectionError] = useState<string>();
  const [connectionRetry, setConnectionRetry] = useState(0);
  const [repositories, setRepositories] = useState<{
    connectionId: string;
    values?: GitHubRepository[];
    error?: string;
  }>();
  const [repositoryRetry, setRepositoryRetry] = useState(0);
  const connection = connections?.find((item) => item.id === connectionId);
  const repositoryResult =
    repositories?.connectionId === connectionId ? repositories : undefined;
  const repository = repositoryResult?.values?.find(
    (item) => item.id === repositoryId,
  );

  useEffect(() => {
    const controller = new AbortController();
    const { signal } = controller;
    void Promise.all([
      readConnections({ kind: "project", id: projectId }, signal),
      readConnections({ kind: "tenant", id: tenantId }, signal),
    ]).then(
      (groups) => {
        if (!signal.aborted)
          setConnections(groups.flat().filter((item) => !item.revoked_at));
      },
      () => {
        if (!signal.aborted)
          setConnectionError("Could not load scoped GitHub connections.");
      },
    );
    return () => controller.abort();
  }, [projectId, tenantId, connectionRetry]);

  useEffect(() => {
    if (!connection) return;
    const controller = new AbortController();
    const { signal } = controller;
    void readRepositories(connection, signal).then(
      (values) => {
        if (!signal.aborted)
          setRepositories({ connectionId: connection.id, values });
      },
      () => {
        if (!signal.aborted)
          setRepositories({
            connectionId: connection.id,
            error: "Could not load repositories for this connection.",
          });
      },
    );
    return () => controller.abort();
  }, [connection, repositoryRetry]);

  const scope = connection?.scope.kind;
  const repositoryNumber = Number(repositoryId);
  const workflowId = Number(delivery.workflowId);
  const runnerGroupId = Number(delivery.runnerGroupId);
  const names = secretNames.trim()
    ? secretNames
        .trim()
        .split(/\r?\n/)
        .map((name) => name.trim())
    : [];
  const namesInvalid =
    names.length > 4 ||
    new Set(names).size !== names.length ||
    names.some((name) => !/^[A-Za-z_][A-Za-z0-9_]{0,127}$/.test(name));
  const canReview = Boolean(
    repository &&
    !namesInvalid &&
    (scope === "tenant" || scope === "project") &&
    Number.isSafeInteger(repositoryNumber) &&
    repositoryNumber >= 1 &&
    Number.isSafeInteger(workflowId) &&
    workflowId >= 1 &&
    (!delivery.grouped ||
      (Number.isSafeInteger(runnerGroupId) && runnerGroupId >= 1)),
  );
  return (
    <form
      className="space-y-4"
      onSubmit={(event) => {
        event.preventDefault();
        if (
          !canReview ||
          !repository ||
          (scope !== "tenant" && scope !== "project")
        )
          return;
        onReview({
          connection_scope_kind: scope,
          connection_id: connectionId,
          repository_id: repositoryNumber,
          base_ref: base.trim(),
          hostname_suffix: host.trim(),
          cidr_pool: pool.trim(),
          quota: Number(quota),
          workflow_id: workflowId,
          workflow_ref: delivery.workflowRef.trim(),
          workflow_commit: delivery.workflowCommit.trim().toLowerCase(),
          dockerfile: delivery.dockerfile.trim(),
          build_context: delivery.buildContext.trim(),
          runner_label: delivery.runnerLabel.trim(),
          ...(names.length ? { runtime_secret_names: names.join("\n") } : {}),
          ...(delivery.grouped
            ? {
                runner_group: delivery.runnerGroup.trim(),
                runner_group_id: runnerGroupId,
              }
            : {}),
          ...(preset.mode === "existing"
            ? { preset_id: preset.id.trim() }
            : {
                preset: {
                  image: preset.image.trim(),
                  port: Number(preset.port),
                  health_path: preset.healthPath.trim(),
                  cpu_millicore: Number(preset.cpu),
                  memory_mib: Number(preset.memory),
                },
              }),
        });
      }}
    >
      <fieldset
        disabled={disabled}
        className="grid items-start gap-4 sm:grid-cols-2 lg:grid-cols-3"
      >
        <Field id={`${id}-connection`} label="GitHub connection">
          <Select
            id={`${id}-connection`}
            options={(connections ?? []).map((item) => ({
              value: item.id,
              label: `${item.name} · ${item.scope.kind === "tenant" ? "Tenant" : "Project"}`,
            }))}
            placeholder={
              connections || connectionError
                ? "Choose a connection"
                : "Loading connections…"
            }
            value={connectionId}
            disabled={disabled || !connections?.length}
            onValueChange={(next) => {
              if (next === connectionId) return;
              onDraftChange();
              setConnection(next);
              setRepository("");
              setBase("");
              setDelivery((current) => ({
                ...current,
                workflowId: "",
                workflowRef: "",
                workflowCommit: "",
              }));
              setRepositories(undefined);
            }}
          />
          <ChoiceError
            error={connectionError}
            onRetry={() => {
              setConnectionError(undefined);
              setConnectionRetry((previous) => previous + 1);
            }}
          />
          {connections?.length === 0 ? (
            <p className="text-xs text-muted-foreground">
              Connect a GitHub App in{" "}
              <Link
                to={`${pathname}/settings`}
                className="text-primary underline underline-offset-2"
              >
                Project settings
              </Link>{" "}
              or Tenant settings.
            </p>
          ) : null}
        </Field>
        <Field id={`${id}-repository`} label="Repository">
          <Select
            id={`${id}-repository`}
            options={(repositoryResult?.values ?? []).map((item) => ({
              value: item.id,
              label: item.name,
            }))}
            placeholder={
              connection && !repositoryResult
                ? "Loading repositories…"
                : "Choose a repository"
            }
            value={repositoryId}
            disabled={disabled || !repositoryResult?.values?.length}
            onValueChange={(next) => {
              if (next === repositoryId) return;
              const branch =
                repositoryResult?.values?.find((item) => item.id === next)
                  ?.defaultBranch ?? "";
              onDraftChange();
              setRepository(next);
              setBase(branch);
              setDelivery((current) => ({
                ...current,
                workflowId: "",
                workflowRef: branch,
                workflowCommit: "",
              }));
            }}
          />
          <ChoiceError
            error={repositoryResult?.error}
            onRetry={() => {
              setRepositories(undefined);
              setRepositoryRetry((previous) => previous + 1);
            }}
          />
          {repositoryResult?.values?.length === 0 ? (
            <p className="text-xs text-muted-foreground">
              This GitHub installation has no available repositories.
            </p>
          ) : null}
        </Field>
        <Field id={`${id}-base`} label="Base branch">
          <Input
            id={`${id}-base`}
            value={base}
            maxLength={255}
            required
            onChange={(event) => {
              onDraftChange();
              setBase(event.target.value);
            }}
          />
        </Field>
        <Field
          id={`${id}-host`}
          label="Hostname suffix"
          description="For example, preview.example.com"
        >
          <Input
            id={`${id}-host`}
            aria-describedby={`${id}-host-help`}
            value={host}
            maxLength={189}
            required
            onChange={(event) => {
              onDraftChange();
              setHost(event.target.value);
            }}
          />
        </Field>
        <Field
          id={`${id}-pool`}
          label="Preview network pool"
          description="Dedicated IPv4 CIDR for preview environments."
        >
          <Input
            id={`${id}-pool`}
            aria-describedby={`${id}-pool-help`}
            value={pool}
            maxLength={18}
            required
            onChange={(event) => {
              onDraftChange();
              setPool(event.target.value);
            }}
          />
        </Field>
        <Field
          id={`${id}-quota`}
          label="Preview limit"
          description="Maximum active preview environments."
        >
          <Input
            id={`${id}-quota`}
            aria-describedby={`${id}-quota-help`}
            type="number"
            min={1}
            max={256}
            step={1}
            value={quota}
            required
            onChange={(event) => {
              onDraftChange();
              setQuota(event.target.value);
            }}
          />
        </Field>
      </fieldset>
      <PreviewDeliveryFields
        id={`${id}-delivery`}
        connection={connection}
        repository={repository}
        value={delivery}
        disabled={disabled}
        onChange={(next) => {
          onDraftChange();
          setDelivery((current) => ({ ...current, ...next }));
        }}
      />
      <PreviewPresetFields
        id={`${id}-preset`}
        value={preset}
        disabled={disabled}
        onChange={(next) => {
          onDraftChange();
          setPreset(next);
        }}
      />
      <fieldset disabled={disabled} className="border-t border-border pt-4">
        <Field
          id={`${id}-secret-names`}
          label="Allowed runtime secret names (optional)"
          description="Set the values as Secrets in each Preview Environment’s Configuration."
        >
          <Textarea
            id={`${id}-secret-names`}
            aria-describedby={`${id}-secret-names-help ${id}-secret-names-format`}
            aria-invalid={namesInvalid || undefined}
            autoCapitalize="off"
            autoComplete="off"
            className="max-w-lg font-mono"
            rows={3}
            spellCheck={false}
            value={secretNames}
            onChange={(event) => {
              onDraftChange();
              setSecretNames(event.target.value);
            }}
          />
          <p
            id={`${id}-secret-names-format`}
            aria-live="polite"
            className={`text-xs ${namesInvalid ? "text-destructive" : "text-muted-foreground"}`}
          >
            Enter up to four distinct environment variable names, one per line.
          </p>
        </Field>
      </fieldset>
      <Button
        type="submit"
        size="sm"
        variant="outline"
        disabled={disabled || !canReview}
      >
        Review policy
      </Button>
    </form>
  );
}
