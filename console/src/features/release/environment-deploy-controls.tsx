"use client";

import { TaskRunnerDialog } from "@/components/common/task-runner-dialog";
import { ImageReference } from "@/components/common/image-reference";
import { Button } from "@/components/ui/button";
import {
  ResourceForm,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { ImagePicker } from "@/features/image-delivery/image-picker";
import { deploymentReadinessError } from "@/features/service/deployment-readiness";
import { imageReferenceLabel } from "@/lib/image-reference";
import { useRequiredParams } from "@/lib/router";
import { useStore } from "@/lib/store";
import type { Environment, Service } from "@/lib/types";
import { useDraftField } from "@/lib/use-draft-field";
import { ArrowUpCircle, History } from "lucide-react";
import { useState } from "react";
import { DeployReleaseGroupDialog } from "@/features/release-group/release-group-operation-dialogs";
import { localDeploymentHost, useDeploymentHosts } from "./deployment-hosts";
import { PromotionSourceFields, usePromotionSource } from "./promotion-source";

const remoteImagePattern = /^[^\s@]+@sha256:[a-f0-9]{64}$/;

export function DeployControls({
  env,
  disabled,
  onDeploy,
  onRollback,
}: {
  env: Environment;
  disabled?: boolean;
  onDeploy: () => void;
  onRollback: () => void;
}) {
  return (
    <>
      <Button
        variant="outline"
        disabled={disabled || env.services.length === 0}
        onClick={onRollback}
      >
        <History className="size-4" /> Rollback
      </Button>
      <Button
        disabled={disabled || env.services.length === 0}
        onClick={onDeploy}
      >
        <ArrowUpCircle className="size-4" /> Deploy
      </Button>
    </>
  );
}

function MissingServiceDialog({
  open,
  onOpenChange,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  return (
    <ResourceForm open={open} onOpenChange={onOpenChange} editing={false}>
      <ResourceFormHeader>
        <ResourceFormTitle>Service no longer available</ResourceFormTitle>
      </ResourceFormHeader>
      <p role="alert">
        The selected Service was removed. Close and reopen this action to select
        a current Service.
      </p>
      <Button onClick={() => onOpenChange(false)}>Close</Button>
    </ResourceForm>
  );
}

// ---- Deploy: per-service, tag + strategy chosen at deploy time ----

export function DeployDialog({
  env,
  open,
  onOpenChange,
  serviceId,
}: {
  env: Environment;
  open: boolean;
  onOpenChange: (v: boolean) => void;
  serviceId?: string;
}) {
  const store = useStore();
  const params = useRequiredParams("tenant");
  const defaultSvc = serviceId
    ? env.services.find((s) => s.id === serviceId)
    : (env.services.find((s) => s.strategy === "blue-green") ??
      env.services[0]);
  const [target, setTarget] = useState(`service:${defaultSvc?.id ?? ""}`);
  const service = target.startsWith("service:") ? target.slice(8) : "";
  const group = env.releaseGroups?.find(
    (group) => target === `group:${group.id}`,
  );
  const svc = env.services.find((s) => s.id === service);
  const [image, setImage] = useDraftField(svc?.image ?? "", service);
  const [strategy, setStrategy] = useDraftField<Service["strategy"]>(
    svc?.strategy ?? "recreate",
    service,
  );
  const promotionTarget = `${env.id}:${service}:${open}`;
  const [sourceKind, setSourceKind] = useDraftField<"image" | "promotion">(
    "image",
    promotionTarget,
  );
  const project = store.getProjectById(env.projectId);
  const promoting = !!project && sourceKind === "promotion";
  const promotion = usePromotionSource(open && promoting, env, promotionTarget);
  const [hostId, setHostId] = useDraftField<string>(
    localDeploymentHost,
    promotionTarget,
  );
  const [remoteImage, setRemoteImage] = useDraftField<string>(
    "",
    `${promotionTarget}:${hostId}`,
  );
  const deploymentHosts = useDeploymentHosts(
    open && !!svc && !group && !promoting,
    promotionTarget,
  );
  const remote = !promoting && hostId !== localDeploymentHost;
  const selectedHost = deploymentHosts.hosts.find((host) => host.id === hostId);
  const remoteReference = remoteImage.trim();
  const pinnedImage = remoteImagePattern.test(remoteReference);
  const sourceServiceName = project?.environments
    ?.find(
      (candidate) => candidate.id === promotion.source?.release.environment_id,
    )
    ?.services.find(
      (candidate) => candidate.id === promotion.source?.release.service_id,
    )?.name;

  const targetSelector = (
    <div className="flex flex-col gap-1.5">
      <Label htmlFor="dep-target">Deploy</Label>
      <Select
        id="dep-target"
        searchable
        value={target}
        onValueChange={setTarget}
        options={[
          ...env.services.map((service) => ({
            value: `service:${service.id}`,
            label: `Service · ${service.name}`,
          })),
          ...(env.releaseGroups ?? []).map((group) => ({
            value: `group:${group.id}`,
            label: `Deployment group · ${group.name}`,
          })),
        ]}
      />
    </div>
  );
  if (group)
    return (
      <DeployReleaseGroupDialog
        env={env}
        group={group}
        open={open}
        onOpenChange={onOpenChange}
        targetSelector={targetSelector}
      />
    );
  if (!svc)
    return <MissingServiceDialog open={open} onOpenChange={onOpenChange} />;
  const rolloutStrategy = promoting
    ? svc.strategy
    : remote
      ? "recreate"
      : strategy;
  const readinessError =
    remote && svc.replicas !== 1
      ? "Remote Deploy requires exactly one replica. Change the Service replica count before deploying."
      : deploymentReadinessError(svc, rolloutStrategy);
  const hostUnavailable =
    remote &&
    !selectedHost &&
    !deploymentHosts.loading &&
    !deploymentHosts.error;
  const imageError = Boolean(remoteReference) && !pinnedImage;

  return (
    <TaskRunnerDialog
      runAfter
      open={open}
      onOpenChange={onOpenChange}
      variant="inline"
      title={`Deploy ${svc.name} · ${env.name}`}
      description={
        promoting ? undefined : "Use an image already on the destination Host."
      }
      type="deploy"
      target={env.id}
      workspace={params.tenant}
      startLabel={promoting ? "Promote image" : "Deploy"}
      review={
        <div className="flex flex-col gap-2">
          {targetSelector}
          {project && (
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="dep-image-source">Image source</Label>
              <Select
                id="dep-image-source"
                value={sourceKind}
                onValueChange={(value) => {
                  setSourceKind(value === "promotion" ? "promotion" : "image");
                  promotion.resetReview();
                }}
                options={[
                  { value: "image", label: "Select an image" },
                  { value: "promotion", label: "Promote a Release" },
                ]}
              />
            </div>
          )}
          {promoting ? (
            <PromotionSourceFields
              selection={promotion}
              serviceName={svc.name}
              environmentName={env.name}
              strategy={rolloutStrategy}
              sourceServiceName={sourceServiceName}
            />
          ) : (
            <>
              {(remote ||
                deploymentHosts.options.length > 0 ||
                deploymentHosts.error) && (
                <div className="flex flex-col gap-1.5">
                  {(remote || deploymentHosts.options.length > 0) && (
                    <>
                      <Label htmlFor="dep-host">Destination Host</Label>
                      <Select
                        id="dep-host"
                        value={hostId}
                        onValueChange={setHostId}
                        options={[
                          { value: localDeploymentHost, label: "Local Host" },
                          ...deploymentHosts.options,
                          ...(remote && !selectedHost
                            ? [
                                {
                                  value: hostId,
                                  label: "Previously selected Host",
                                },
                              ]
                            : []),
                        ]}
                      />
                    </>
                  )}
                  {remote && deploymentHosts.loading && (
                    <p role="status" className="text-xs text-muted-foreground">
                      Loading remote Hosts…
                    </p>
                  )}
                  {deploymentHosts.error && (
                    <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                      <p role="status">{deploymentHosts.error}</p>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        onClick={deploymentHosts.retry}
                      >
                        Retry
                      </Button>
                    </div>
                  )}
                  {hostUnavailable && (
                    <p role="alert" className="text-sm text-destructive">
                      The selected Host is no longer enrolled. Choose a
                      different destination.
                    </p>
                  )}
                </div>
              )}
              {remote ? (
                <div className="flex flex-col gap-1.5">
                  <Label htmlFor="dep-remote-image">
                    Image for this Release
                  </Label>
                  <Input
                    id="dep-remote-image"
                    value={remoteImage}
                    onChange={(event) => setRemoteImage(event.target.value)}
                    maxLength={512}
                    spellCheck={false}
                    aria-invalid={imageError}
                    aria-describedby={
                      imageError
                        ? "dep-remote-image-help dep-remote-image-error"
                        : "dep-remote-image-help"
                    }
                  />
                  <p
                    id="dep-remote-image-help"
                    className="text-xs text-muted-foreground"
                  >
                    Paste the digest-pinned reference from a successful image
                    Fetch on this Host. Remote Deploy uses recreate. Publish
                    public routes separately from the edge Host’s Public ingress
                    page.
                  </p>
                  {imageError && (
                    <p
                      id="dep-remote-image-error"
                      className="text-xs text-destructive"
                    >
                      Use a repository reference ending in an exact SHA-256
                      digest.
                    </p>
                  )}
                </div>
              ) : (
                <>
                  <div className="grid gap-3">
                    <div className="flex flex-col gap-1">
                      <Label htmlFor="dep-strategy">Strategy</Label>
                      <Select
                        id="dep-strategy"
                        value={strategy}
                        onValueChange={(v) =>
                          setStrategy(v as Service["strategy"])
                        }
                        options={[
                          { value: "blue-green", label: "blue-green" },
                          { value: "recreate", label: "recreate" },
                          { value: "rolling", label: "rolling" },
                        ]}
                      />
                    </div>
                  </div>
                  <div className="flex flex-col gap-1.5">
                    <Label htmlFor="dep-image">Image for this Release</Label>
                    <ImagePicker
                      id="dep-image"
                      value={image}
                      onChange={setImage}
                    />
                  </div>
                  <div className="flex items-center justify-between rounded-lg border border-border bg-surface px-3 py-2 font-mono text-xs">
                    <span className="w-24 text-muted-foreground">Image</span>
                    <span className="flex-1 truncate text-right text-muted-foreground">
                      <ImageReference value={svc.image} />
                    </span>
                    <span className="mx-2 text-muted-foreground">→</span>
                    <span className="flex-1 truncate text-foreground">
                      <ImageReference value={image} />
                    </span>
                  </div>
                  <div className="flex items-center justify-between rounded-lg border border-border bg-surface px-3 py-2 font-mono text-xs">
                    <span className="w-24 text-muted-foreground">Strategy</span>
                    <span className="flex-1 text-right text-muted-foreground">
                      declared: {svc.strategy}
                    </span>
                    <span className="mx-2 text-muted-foreground">→</span>
                    <span className="flex-1 text-foreground">{strategy}</span>
                  </div>
                </>
              )}
            </>
          )}
          {readinessError && (
            <p role="alert" className="text-sm text-destructive">
              {readinessError}
            </p>
          )}
          {rolloutStrategy === "rolling" && !readinessError && (
            <p className="text-xs text-muted-foreground">
              {svc.replicas} replicas, replaced one at a time. Each replacement
              has {svc.rollingReplicaTimeoutSeconds || 300} seconds. Old and new
              versions must support shared data.
            </p>
          )}
        </div>
      }
      startDisabled={
        !!readinessError ||
        (promoting
          ? !promotion.source
          : remote
            ? !selectedHost || !pinnedImage
            : !image.trim())
      }
      onDispatch={(after) => {
        if (promoting) {
          if (!promotion.source)
            return Promise.reject(
              new Error("Review the source Release before promoting it."),
            );
          return store.commitDeploy(
            env.id,
            svc.id,
            { sourceReleaseId: promotion.source.release.id },
            after,
          );
        }
        return store.commitDeploy(
          env.id,
          svc.id,
          remote
            ? {
                image: remoteReference,
                strategy: "recreate",
                onFailure: "switch_back",
                hostId,
              }
            : { image: image.trim(), strategy, onFailure: "switch_back" },
          after,
        );
      }}
      onSettled={async () => {
        await Promise.all([
          store.refreshEnvironmentReleases(env.id),
          store.refreshEnvironmentServices(env.id),
        ]);
      }}
    />
  );
}

// ---- Rollback: per-service, previous tag tracked and pre-selected ----

export function RollbackDialog({
  env,
  open,
  onOpenChange,
  serviceId,
}: {
  env: Environment;
  open: boolean;
  onOpenChange: (v: boolean) => void;
  serviceId?: string;
}) {
  const store = useStore();
  const params = useRequiredParams("tenant");
  const lastService = serviceId
    ? env.services.find((s) => s.id === serviceId)
    : (env.services.find((s) => s.name === env.deploys[0]?.service) ??
      env.services[0]);
  const [service, setService] = useState(lastService?.id ?? "");
  const svc = env.services.find((s) => s.id === service);
  const history = env.deploys.filter((d) => d.service === svc?.name);
  // Rollback target = the most recent SUCCESSFUL deploy whose tag differs
  // from the current one (failed/timed-out records are never selectable,
  // and redeploying the current tag never advances the rollback point).
  const currentTag = history.find((d) => d.status === "active")?.tag;
  const previousTag =
    history.find((d) => d.status === "superseded" && d.tag !== currentTag)
      ?.tag ?? "";
  const [tag, setTag] = useDraftField(previousTag, service);

  if (!svc)
    return <MissingServiceDialog open={open} onOpenChange={onOpenChange} />;

  return (
    <TaskRunnerDialog
      runAfter
      open={open}
      onOpenChange={onOpenChange}
      variant="inline"
      title={`Roll back ${svc.name} · ${env.name}`}
      description="Deploy a previous image using the current configuration, replicas and release strategy. Database migrations are not reversed."
      type="rollback"
      target={env.id}
      workspace={params.tenant}
      destructive
      startLabel="Roll back"
      review={
        <div className="flex flex-col gap-2">
          <div className="grid gap-3">
            <div className="flex flex-col gap-1">
              <Label>Service</Label>
              <Select
                searchable
                value={service}
                onValueChange={setService}
                options={env.services.map((s) => ({
                  value: s.id,
                  label: s.name,
                }))}
              />
            </div>
            <div className="flex flex-col gap-1">
              <Label htmlFor="rb-tag">Previously deployed image tag</Label>
              <Input
                id="rb-tag"
                value={tag}
                onChange={(e) => setTag(e.target.value)}
                placeholder="v1.2.2"
              />
            </div>
          </div>
          <div className="flex flex-col gap-1 rounded-lg border border-border bg-surface px-3 py-2 text-xs text-muted-foreground">
            <span>
              history for{" "}
              <span className="font-mono text-foreground">{svc.name}</span>:{" "}
              {history.length === 0 ? (
                <span className="text-muted-foreground">
                  no prior deploys — nothing to roll back to
                </span>
              ) : (
                history.map((d) => (
                  <span key={d.id} className="mr-2 font-mono" title={d.image}>
                    {imageReferenceLabel(d.image, true)} ({d.when}){" "}
                    {d.status === "active" ? "· active" : ""}
                  </span>
                ))
              )}
            </span>
            {!previousTag && history.length > 0 && (
              <span className="text-warning">
                no rollback target — no successful deploy with a tag different
                from the current one
              </span>
            )}
          </div>
          <p className="text-xs text-muted-foreground">
            Rollback changes the application image only; it does not reverse
            database migrations.
          </p>
        </div>
      }
      onDispatch={(after) => store.commitRollback(env.id, svc.name, tag, after)}
      onSettled={async () => {
        await Promise.all([
          store.refreshEnvironmentReleases(env.id),
          store.refreshEnvironmentServices(env.id),
        ]);
      }}
    />
  );
}

// The last ':' splits an image name and tag unless the remainder looks like a
// registry path. Untagged images use "latest".
export function imageName(image: string): string {
  const i = image.lastIndexOf(":");
  return i > -1 && !image.slice(i + 1).includes("/")
    ? image.slice(0, i)
    : image;
}

export function imageTag(image: string): string {
  const i = image.lastIndexOf(":");
  return i > -1 && !image.slice(i + 1).includes("/")
    ? image.slice(i + 1)
    : "latest";
}
