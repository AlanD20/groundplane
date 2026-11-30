import { useEffect, useRef, useState, type ReactNode } from "react";
import { Check, Pencil, PowerOff } from "lucide-react";
import { CreationButton } from "@/components/common/creation-button";
import { CompactReference } from "@/components/common/compact-reference";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { FormActions } from "@/components/common/form-actions";
import { editorFooterClassName } from "@/components/common/workspace-section";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { useGitDeliveryReplay } from "@/features/git-delivery/replay-runtime";
import {
  applyPreviewPolicy,
  disablePreviewPolicy,
  reviewPreviewPolicy,
  type PreviewDraft,
  type PreviewPolicy,
  type PreviewPolicyState,
  type PreviewReview,
} from "./api";
import { PreviewPolicyFields } from "./preview-policy-fields";

export function PreviewPolicyCard({
  projectId,
  tenantId,
  state,
  loading,
  reload,
  onChange,
}: {
  projectId: string;
  tenantId: string;
  state: PreviewPolicyState;
  loading: boolean;
  reload: () => void;
  onChange: (state: PreviewPolicyState) => void;
}) {
  const [form, setForm] = useState<"edit" | "disable">();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string>();
  const [notice, setNotice] = useState("");
  const [review, setReview] = useState<PreviewReview>();
  const [dirty, setDirty] = useState(false);
  const replay = useGitDeliveryReplay();
  const pending = replay.pending("policy");
  const reviewRequest = useRef<AbortController>(null);
  useEffect(() => () => reviewRequest.current?.abort(), []);

  const activeReview = review?.revision === state.revision ? review : undefined;
  const close = () => setForm(undefined);
  function open(next: typeof form) {
    setError(undefined);
    setNotice("");
    setReview(undefined);
    setDirty(false);
    setForm(next);
  }

  async function reviewPolicy(draft: PreviewDraft) {
    if (busy || loading || pending) return;
    setBusy(true);
    setError(undefined);
    setReview(undefined);
    const controller = new AbortController();
    reviewRequest.current = controller;
    try {
      const accepted = await reviewPreviewPolicy(
        projectId,
        state.revision,
        draft,
        controller.signal,
      );
      if (!controller.signal.aborted) setReview(accepted);
    } catch (cause) {
      if (!controller.signal.aborted)
        setError(
          cause instanceof Error
            ? cause.message
            : "Could not review the preview policy.",
        );
    } finally {
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  async function write(action: "apply" | "disable") {
    if (busy || loading || (action === "apply" && !activeReview)) return;
    setBusy(true);
    setError(undefined);
    try {
      const saved =
        action === "apply" && activeReview
          ? await replay.write(
              "policy",
              JSON.stringify(["apply", activeReview]),
              (key) => applyPreviewPolicy(projectId, activeReview, key),
            )
          : await replay.write(
              "policy",
              JSON.stringify(["disable", state.revision]),
              (key) => disablePreviewPolicy(projectId, state.revision, key),
            );
      onChange(saved);
      setNotice(
        action === "apply" ? "Preview policy applied." : "Previews disabled.",
      );
      close();
    } catch (cause) {
      setError(
        cause instanceof Error
          ? cause.message
          : "Could not update the preview policy.",
      );
    } finally {
      setBusy(false);
    }
  }

  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-3">
        <CardTitle>Preview policy</CardTitle>
        <div className="flex flex-wrap gap-2">
          <CreationButton
            active={form === "edit"}
            onOpenChange={(openForm) => open(openForm ? "edit" : undefined)}
            size="sm"
            variant="outline"
            disabled={busy || pending || loading}
          >
            <Pencil className="size-3.5" />
            {state.policy ? "Edit policy" : "Configure previews"}
          </CreationButton>
          {state.policy ? (
            <CreationButton
              active={form === "disable"}
              onOpenChange={(openForm) =>
                open(openForm ? "disable" : undefined)
              }
              variant="ghost"
              size="sm"
              disabled={busy || pending || loading}
            >
              <PowerOff className="size-3.5" /> Disable previews
            </CreationButton>
          ) : null}
        </div>
      </CardHeader>
      <CardContent className="space-y-4">
        {state.policy ? (
          <PolicySummary policy={state.policy} />
        ) : (
          <p className="text-sm text-muted-foreground">
            PR previews are disabled for this Project.
          </p>
        )}
        {notice ? (
          <p role="status" className="text-sm text-success">
            {notice}
          </p>
        ) : null}
        <ResourceForm open={Boolean(form)} onOpenChange={close}>
          {form === "edit" ? (
            <>
              <ResourceFormHeader>
                <ResourceFormTitle>Configure previews</ResourceFormTitle>
              </ResourceFormHeader>
              <PreviewPolicyFields
                projectId={projectId}
                tenantId={tenantId}
                baseline={state.policy}
                disabled={busy || loading || pending}
                onDraftChange={() => {
                  setDirty(true);
                  setReview(undefined);
                  setError(undefined);
                }}
                onReview={(draft) => void reviewPolicy(draft)}
              />
              {activeReview ? (
                <section
                  className="space-y-3 rounded-lg border border-border bg-surface p-4"
                  aria-label="Review result"
                >
                  <h4
                    role="status"
                    className="flex items-center gap-2 text-sm font-semibold"
                  >
                    <Check className="size-4 text-success" /> Reviewed policy
                  </h4>
                  <PolicySummary policy={activeReview.policy} />
                </section>
              ) : null}
            </>
          ) : form === "disable" ? (
            <>
              <ResourceFormHeader>
                <ResourceFormTitle>Disable previews</ResourceFormTitle>
              </ResourceFormHeader>
              <p className="text-sm text-muted-foreground">
                Stops new preview activity for this Project. Previously tracked
                pull requests can still be inspected.
              </p>
            </>
          ) : null}
          {error ? (
            <p
              role="alert"
              className="whitespace-pre-line text-sm text-destructive"
            >
              {error}
            </p>
          ) : null}
          <FormActions
            className={`${editorFooterClassName} flex flex-wrap items-center justify-end gap-2`}
            dirty={busy || pending || dirty}
          >
            {error && !pending ? (
              <Button
                type="button"
                variant="outline"
                disabled={loading || busy}
                onClick={reload}
              >
                Reload policy
              </Button>
            ) : null}
            <Button
              type="button"
              variant="outline"
              disabled={busy || pending}
              onClick={close}
            >
              Cancel
            </Button>
            {form === "disable" ? (
              <Button
                type="button"
                variant="destructive"
                disabled={busy || loading || !state.policy}
                onClick={() => void write("disable")}
              >
                {busy
                  ? "Disabling…"
                  : pending
                    ? "Retry disable"
                    : "Disable previews"}
              </Button>
            ) : (
              <Button
                type="button"
                disabled={busy || loading || !activeReview}
                onClick={() => void write("apply")}
              >
                {busy && activeReview
                  ? "Applying…"
                  : pending
                    ? "Retry apply"
                    : "Apply reviewed policy"}
              </Button>
            )}
          </FormActions>
        </ResourceForm>
      </CardContent>
    </Card>
  );
}

function PolicySummary({ policy }: { policy: PreviewPolicy }) {
  const fields: [string, ReactNode][] = [
    ["Repository ID", policy.repository_id],
    [
      "Connection ID",
      <CompactReference
        value={policy.connection_id}
        label="connection ID"
        hideLabel
      />,
    ],
    ["Installation ID", policy.installation_id],
    ["Base branch", policy.base_ref],
    ["Workflow ID", policy.workflow_id],
    ["Workflow ref", policy.workflow_ref],
    [
      "Reviewed workflow commit",
      <CompactReference
        value={policy.workflow_commit}
        label="workflow commit"
        hideLabel
      />,
    ],
    ["Dockerfile path", policy.dockerfile],
    ["Build context path", policy.build_context],
    ["Scoped Runner label", policy.runner_label],
    ["Hostname suffix", policy.hostname_suffix],
    ["Network pool", policy.cidr_pool],
    ["Preview limit", policy.quota],
    [
      "Preset ID",
      <CompactReference value={policy.preset_id} label="preset ID" hideLabel />,
    ],
  ];
  if (policy.runner_group)
    fields.push([
      "Runner group",
      `${policy.runner_group} (#${policy.runner_group_id})`,
    ]);
  if (policy.runtime_secret_names)
    fields.push([
      "Allowed runtime secret names",
      <span className="font-mono">
        {policy.runtime_secret_names.split("\n").join(", ")}
      </span>,
    ]);
  if (policy.preset)
    fields.push(
      [
        "Image",
        <CompactReference
          value={policy.preset.image}
          label="image reference"
          short={policy.preset.image.split("@")[0]}
          hideLabel
        />,
      ],
      ["HTTP port", policy.preset.port],
      ["Health check path", policy.preset.health_path],
      ["CPU limit", `${policy.preset.cpu_millicore} millicores`],
      ["Memory limit", `${policy.preset.memory_mib} MiB`],
    );
  return (
    <dl className="grid gap-x-6 gap-y-3 text-sm sm:grid-cols-2 lg:grid-cols-3">
      {fields.map(([label, value]) => (
        <div key={label} className="min-w-0">
          <dt className="text-xs text-muted-foreground">{label}</dt>
          <dd className="[overflow-wrap:anywhere]">{value}</dd>
        </div>
      ))}
    </dl>
  );
}
