import { useEffect, useId, useRef, useState } from "react";
import { ArrowUpRight } from "lucide-react";
import { CompactReference } from "@/components/common/compact-reference";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import { Field } from "@/features/git-delivery/binding-fields";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import {
  readPreviewStatus,
  type PreviewPolicy,
  type PreviewSource,
  type PreviewStatus,
} from "./api";
import { PreviewCleanupRetry } from "./preview-cleanup-retry";

export function PreviewInspector({
  projectId,
  policy,
  lastPolicy,
}: {
  projectId: string;
  policy?: PreviewPolicy;
  lastPolicy?: PreviewPolicy;
}) {
  const id = useId();
  const [number, setNumber] = useState("");
  const [sourceChoice, setSourceChoice] = useState("current");
  const [kind, setKind] =
    useState<PreviewSource["connection_scope_kind"]>("project");
  const [connectionId, setConnectionId] = useState("");
  const [installation, setInstallation] = useState("");
  const [repository, setRepository] = useState("");
  const [result, setResult] = useState<{
    status: PreviewStatus;
    source: PreviewSource;
  }>();
  const [error, setError] = useState<string>();
  const [notice, setNotice] = useState("");
  const [loading, setLoading] = useState(false);
  const request = useRef<AbortController>(null);
  useEffect(() => () => request.current?.abort(), []);
  const knownSource = policy ?? lastPolicy;
  const useCurrent = knownSource && sourceChoice === "current";

  async function inspect() {
    setNotice("");
    const pullRequest = Number(number);
    const source: PreviewSource = useCurrent
      ? knownSource
      : {
          connection_scope_kind: kind,
          connection_id: connectionId.trim(),
          installation_id: Number(installation),
          repository_id: Number(repository),
        };
    if (
      [pullRequest, source.installation_id, source.repository_id].some(
        (value) => !Number.isSafeInteger(value) || value < 1,
      )
    ) {
      setError(
        "Enter positive whole numbers for the pull request, installation, and repository.",
      );
      return;
    }
    await inspectSource(pullRequest, source);
  }

  async function inspectSource(pullRequest: number, source: PreviewSource) {
    if (loading) return;
    setLoading(true);
    setError(undefined);
    const controller = new AbortController();
    request.current = controller;
    try {
      const status = await readPreviewStatus(
        projectId,
        pullRequest,
        source,
        controller.signal,
      );
      if (!controller.signal.aborted) setResult({ status, source });
    } catch (cause) {
      if (controller.signal.aborted) return;
      setError(
        cause instanceof ControllerRequestError && cause.status === 404
          ? "No preview was found for this pull request and GitHub source."
          : cause instanceof Error
            ? cause.message
            : "Could not inspect the pull request.",
      );
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle>Inspect a pull request</CardTitle>
      </CardHeader>
      <CardContent className="space-y-5">
        <form
          onSubmit={(event) => {
            event.preventDefault();
            void inspect();
          }}
          className="space-y-4"
        >
          <div className="flex flex-wrap items-end gap-3">
            <Field id={`${id}-number`} label="Pull request number">
              <Input
                id={`${id}-number`}
                type="number"
                value={number}
                min={1}
                step={1}
                required
                disabled={loading}
                onChange={(event) => setNumber(event.target.value)}
              />
            </Field>
            {knownSource ? (
              <Field id={`${id}-source`} label="GitHub source">
                <Select
                  id={`${id}-source`}
                  value={sourceChoice}
                  disabled={loading}
                  options={[
                    {
                      value: "current",
                      label: `${policy ? "Current repository" : "Last configured repository"} · #${knownSource.repository_id}`,
                    },
                    { value: "specific", label: "Enter source IDs" },
                  ]}
                  onValueChange={setSourceChoice}
                />
              </Field>
            ) : null}
          </div>
          {useCurrent ? null : (
            <fieldset
              disabled={loading}
              className="grid items-start gap-3 sm:grid-cols-2 lg:grid-cols-4"
            >
              <Field id={`${id}-scope`} label="Connection scope">
                <Select
                  id={`${id}-scope`}
                  value={kind}
                  disabled={loading}
                  options={[
                    { value: "project", label: "Project" },
                    { value: "tenant", label: "Tenant" },
                  ]}
                  onValueChange={(value) =>
                    setKind(value === "tenant" ? "tenant" : "project")
                  }
                />
              </Field>
              <Field id={`${id}-connection`} label="Connection ID">
                <Input
                  id={`${id}-connection`}
                  pattern="ghc_[0-9A-HJKMNP-TV-Z]{26}"
                  required
                  value={connectionId}
                  onChange={(event) => setConnectionId(event.target.value)}
                />
              </Field>
              <Field id={`${id}-installation`} label="Installation ID">
                <Input
                  id={`${id}-installation`}
                  type="number"
                  min={1}
                  step={1}
                  required
                  value={installation}
                  onChange={(event) => setInstallation(event.target.value)}
                />
              </Field>
              <Field id={`${id}-repository`} label="Repository ID">
                <Input
                  id={`${id}-repository`}
                  type="number"
                  min={1}
                  step={1}
                  required
                  value={repository}
                  onChange={(event) => setRepository(event.target.value)}
                />
              </Field>
            </fieldset>
          )}
          <Button type="submit" size="sm" variant="outline" disabled={loading}>
            {loading ? "Checking status…" : "Check status"}
          </Button>
          {error ? (
            <p
              role="alert"
              className="whitespace-pre-line text-sm text-destructive"
            >
              {error}
            </p>
          ) : null}
        </form>
        {notice ? (
          <p role="status" className="text-sm text-success">
            {notice}
          </p>
        ) : null}
        {result ? <PreviewStatusDetails status={result.status} /> : null}
        {result?.status.cleanup_retry && !notice ? (
          <PreviewCleanupRetry
            key={`${result.source.connection_id}:${result.status.pull_request_number}:${result.status.cleanup_retry.revision}`}
            projectId={projectId}
            pullRequest={result.status.pull_request_number}
            source={result.source}
            availability={result.status.cleanup_retry}
            onRetried={(attempt) => {
              setNotice(`Cleanup attempt ${attempt} requested.`);
              void inspectSource(
                result.status.pull_request_number,
                result.source,
              );
            }}
          />
        ) : null}
      </CardContent>
    </Card>
  );
}

const phaseLabels = {
  open: { label: "Open", status: "online" },
  closing: { label: "Closing", status: "pending" },
  cleanup_failed: { label: "Cleanup failed", status: "failed" },
  retired: { label: "Retired", status: "stopped" },
} satisfies Record<PreviewStatus["phase"], { label: string; status: string }>;

const stages: Record<string, string> = {
  idle: "Awaiting activity",
  environment: "Create preview environment",
  zone: "Create network zone",
  service: "Create preview service",
  release: "Deploy preview",
  route: "Create preview route",
  "publish-hostname": "Publish preview hostname",
  ready: "Preview ready",
  "withdraw-hostname": "Withdraw preview hostname",
  "retire-delivery": "Retire preview deployment",
  "delete-environment": "Delete preview environment",
  "cleanup-failed": "Clean up preview",
  retired: "Retire preview",
};

function PreviewStatusDetails({ status }: { status: PreviewStatus }) {
  const phase = phaseLabels[status.phase] ?? {
    label: "Unknown",
    status: "unknown",
  };
  let approvedURL: string | undefined;
  if (status.url) {
    const url = URL.parse(status.url);
    if (url?.protocol === "https:" && !url.username && !url.password)
      approvedURL = url.href;
  }
  return (
    <section
      aria-live="polite"
      className="space-y-3 border-t border-border pt-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex min-w-0 flex-wrap items-center gap-3">
          <h3 className="font-semibold">
            Pull request #{status.pull_request_number}
          </h3>
          <StatusBadge {...phase} />
        </div>
        {approvedURL ? (
          <a
            className="inline-flex items-center gap-1 text-sm text-primary underline underline-offset-4"
            href={approvedURL}
            target="_blank"
            rel="noreferrer"
          >
            Open preview <ArrowUpRight className="size-3.5" />
          </a>
        ) : null}
      </div>
      <dl className="grid gap-3 text-sm sm:grid-cols-2 lg:grid-cols-4">
        <div>
          <dt className="text-xs text-muted-foreground">Repository ID</dt>
          <dd>{status.repository_id}</dd>
        </div>
        <div>
          <dt className="text-xs text-muted-foreground">Generation</dt>
          <dd>{status.generation}</dd>
        </div>
        <div>
          <dt className="text-xs text-muted-foreground">Head commit</dt>
          <dd>
            <CompactReference
              value={status.head_sha}
              short={status.head_sha.slice(0, 12)}
              label="head commit"
              hideLabel
            />
          </dd>
        </div>
        {status.stage ? (
          <div>
            <dt className="text-xs text-muted-foreground">Current step</dt>
            <dd className="flex flex-wrap items-center gap-2">
              {stages[status.stage] ?? "Unknown step"}
              {status.stage_status ? (
                <StatusBadge status={status.stage_status} />
              ) : null}
            </dd>
          </div>
        ) : null}
      </dl>
      {(status.tasks ?? []).length ? (
        <div className="space-y-2">
          <h4 className="text-sm font-medium">Related Tasks</h4>
          <ul className="flex flex-wrap gap-x-5 gap-y-2">
            {(status.tasks ?? []).map((task) => (
              <li key={`${task.stage}:${task.id}`}>
                <TaskLink taskId={task.id}>
                  {stages[task.stage] ?? "Open task"}
                </TaskLink>
              </li>
            ))}
          </ul>
        </div>
      ) : null}
    </section>
  );
}
