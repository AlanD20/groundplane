import { GitPullRequest, RefreshCw } from "lucide-react";
import { useEffect, useState } from "react";
import { PageHeader } from "@/components/common/page-header";
import { Button } from "@/components/ui/button";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import {
  readPreviewPolicy,
  type PreviewPolicy,
  type PreviewPolicyState,
} from "./api";
import { PreviewInspector } from "./preview-inspector";
import { PreviewPolicyCard } from "./preview-policy-card";

export function ProjectPreviews({
  projectId,
  projectName,
  tenantId,
}: {
  projectId: string;
  projectName: string;
  tenantId: string;
}) {
  const [state, setState] = useState<PreviewPolicyState>();
  const [lastPolicy, setLastPolicy] = useState<PreviewPolicy>();
  const [loadError, setLoadError] = useState<string>();
  const [loading, setLoading] = useState(true);
  const [request, setRequest] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    void readPreviewPolicy(projectId, controller.signal).then(
      (policy) => {
        if (controller.signal.aborted) return;
        setState(policy);
        if (policy.policy) setLastPolicy(policy.policy);
        setLoadError(undefined);
        setLoading(false);
      },
      (cause: unknown) => {
        if (controller.signal.aborted) return;
        setLoadError(
          cause instanceof ControllerRequestError && cause.status === 503
            ? "PR previews are unavailable on this Controller."
            : previewMessage(cause, "Could not load the preview policy."),
        );
        setLoading(false);
      },
    );
    return () => controller.abort();
  }, [projectId, request]);

  function reload() {
    setLoading(true);
    setLoadError(undefined);
    setRequest((previous) => previous + 1);
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="PR previews"
        eyebrow={`Project · ${projectName}`}
        icon={<GitPullRequest />}
      />
      {loadError ? (
        <div role="alert" className="flex flex-wrap items-center gap-3 text-sm">
          <p className="whitespace-pre-line text-destructive">{loadError}</p>
          <Button type="button" variant="outline" size="sm" onClick={reload}>
            <RefreshCw className="size-3.5" /> Reload policy
          </Button>
        </div>
      ) : null}
      {state ? (
        <>
          <PreviewPolicyCard
            projectId={projectId}
            tenantId={tenantId}
            state={state}
            loading={loading}
            reload={reload}
            onChange={(saved) => {
              setState(saved);
              if (saved.policy) setLastPolicy(saved.policy);
            }}
          />
          <PreviewInspector
            projectId={projectId}
            policy={state.policy}
            lastPolicy={lastPolicy}
          />
        </>
      ) : loading ? (
        <p role="status" className="text-sm text-muted-foreground">
          Loading preview policy…
        </p>
      ) : null}
    </div>
  );
}

function previewMessage(cause: unknown, fallback: string) {
  return cause instanceof Error ? cause.message : fallback;
}
