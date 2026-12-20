import { formatTimestamp } from "@/lib/format-timestamp";
import type { ReactNode } from "react";
import { CopyButton } from "@/components/common/copy-button";
import { PageHeader } from "@/components/common/page-header";
import { CompactReference } from "@/components/common/compact-reference";
import { ResourcePanel } from "@/components/common/resource-panel";
import { useSearchParams } from "react-router-dom";
import { Disclosure } from "@/components/common/disclosure";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import { ArrowLeft, Package, Trash2 } from "lucide-react";
import { imageSize, type HostImage } from "./api";
import {
  compactDigest,
  imageCurrentTags,
  imageName,
  imageRepositories,
  isDigestReference,
  previousFetchReference,
  selectedImageTags,
} from "./image-presentation";
import { ImageUsage } from "./image-usage";

export function ImageDetails({
  image,
  unavailable,
  observedAt,
  onClose,
  onRemove,
  actionForm,
  platformImages,
  onInspect,
}: {
  actionForm?: ReactNode;
  image: HostImage;
  unavailable: boolean;
  observedAt?: string;
  onClose: () => void;
  onRemove: () => void;
  platformImages: HostImage[];
  onInspect: (id: string) => void;
}) {
  const [search, setSearch] = useSearchParams();
  function section(key: string) {
    return {
      open: search.get("imageTab") === key,
      onOpenChange: (open: boolean) =>
        setSearch(
          (current) => {
            const next = new URLSearchParams(current);
            if (open) next.set("imageTab", key);
            else next.delete("imageTab");
            return next;
          },
          { replace: true },
        ),
      className: "rounded-xl border bg-card p-4 text-sm",
      summaryClassName: "font-medium",
    };
  }
  const currentTags = imageCurrentTags(image);
  const previousFetch = previousFetchReference(image);
  return (
    <div className="flex min-w-0 flex-col gap-5">
      <Button
        variant="ghost"
        size="content"
        className="w-fit"
        onClick={onClose}
      >
        <ArrowLeft className="size-4" /> All images
      </Button>
      <PageHeader
        title={imageName(image)}
        eyebrow="Host image"
        description={
          currentTags.length === 0 ? "No current Docker tag" : undefined
        }
        icon={<Package />}
        actions={
          <Button
            variant="destructive"
            disabled={unavailable || !!image.removal_blocked}
            onClick={onRemove}
          >
            <Trash2 className="size-4" /> Remove image
          </Button>
        }
      />
      {actionForm}
      <div className="flex flex-wrap items-center gap-x-6 gap-y-2 rounded-lg border border-border bg-card p-4 text-xs text-muted-foreground">
        <span>{imageSize(image.size_bytes)}</span>
        <span>
          {currentTags.length} current{" "}
          {currentTags.length === 1 ? "tag" : "tags"}
        </span>
        <span>
          {imageRepositories(image).length}{" "}
          {imageRepositories(image).length === 1
            ? "repository"
            : "repositories"}
        </span>
        <span>
          Created{" "}
          {formatTimestamp(image.created_at, "Not recorded", { seconds: true })}
        </span>
        {observedAt && (
          <span>
            Observed{" "}
            {formatTimestamp(observedAt, "Not recorded", { seconds: true })}
          </span>
        )}
      </div>
      {unavailable && (
        <p role="status" className="text-xs text-warning">
          Usage may be out of date because inventory could not be refreshed.
        </p>
      )}
      <ResourcePanel title={`Used by (${image.containers})`}>
        <ImageUsage image={image} />
        {!image.containers && (
          <p className="text-sm">
            {image.removal_blocked ||
              "This image can be removed from the host."}
          </p>
        )}
      </ResourcePanel>
      {selectedImageTags(image).length > 0 && (
        <ResourcePanel title="Pinned Service image references">
          <p className="text-sm text-muted-foreground">
            These names were saved with this exact content in Service
            configuration. They do not indicate current Docker tags or prove
            that a Service is running.
          </p>
          {selectedImageTags(image).map((reference) => (
            <Reference key={reference} value={reference} />
          ))}
        </ResourcePanel>
      )}
      {platformImages.length > 0 && (
        <ResourcePanel title="Platform images">
          <p className="text-sm text-muted-foreground">
            The index and its platform content share one table entry. Each exact
            image retains its own usage and protected removal action.
          </p>
          {platformImages.map((platform) => (
            <Button
              key={platform.id}
              variant="outline"
              onClick={() => onInspect(platform.id)}
            >
              {imageName(platform)} · {compactDigest(platform.id)}
            </Button>
          ))}
        </ResourcePanel>
      )}
      <Disclosure {...section("tags")} summary="Tags, image ID and digests">
        <div className="mt-4 space-y-4">
          <section className="space-y-2">
            <h3 className="text-sm font-medium">Local tags</h3>
            {currentTags.length ? (
              currentTags.map((tag) => <Reference key={tag} value={tag} />)
            ) : (
              <p className="text-xs text-muted-foreground">
                No current Docker tags. Available by exact digest only.{" "}
                {previousFetch && <>Previously fetched as {previousFetch}.</>}
              </p>
            )}
          </section>
          <section className="space-y-2">
            <h3 className="text-sm font-medium">Exact image references</h3>
            <Reference value={image.id} />
            {image.digests.map((digest) => (
              <Reference key={digest} value={digest} />
            ))}
          </section>
        </div>
      </Disclosure>
      <Disclosure
        {...section("history")}
        summary={`Fetch history (${image.fetches.length})`}
      >
        <div className="mt-4 space-y-3">
          {image.fetches.length === 0 && (
            <p className="text-xs text-muted-foreground">
              No Fetch history for this image.
            </p>
          )}
          {image.fetches.map((fetch) => {
            const historicalTag =
              fetch.status === "completed" &&
              !isDigestReference(fetch.requested) &&
              !currentTags.includes(fetch.requested);
            return (
              <div
                key={fetch.task_id}
                className="space-y-2 rounded-lg border border-border p-3 text-xs"
              >
                <p className="break-all font-medium">
                  {isDigestReference(fetch.requested)
                    ? "Fetch by digest"
                    : historicalTag
                      ? `Previously fetched as ${fetch.requested}`
                      : `Fetch requested ${fetch.requested}`}
                </p>
                <div className="flex flex-wrap items-center gap-2">
                  <StatusBadge
                    status={fetch.status}
                    label={fetch.status.replaceAll("_", " ")}
                  />
                  <span className="text-muted-foreground">
                    {formatTimestamp(fetch.requested_at, "Not recorded", {
                      seconds: true,
                    })}
                  </span>
                </div>
                {isDigestReference(fetch.requested) &&
                  fetch.requested !== fetch.image && (
                    <CompactReference
                      value={fetch.requested}
                      label="Requested digest"
                      short={compactDigest(fetch.requested)}
                    />
                  )}
                {fetch.image && (
                  <CompactReference
                    value={fetch.image}
                    label="Selected digest"
                    short={compactDigest(fetch.image)}
                  />
                )}
                <TaskLink taskId={fetch.task_id} />
              </div>
            );
          })}
          {image.fetches.length > 0 && (
            <p className="text-xs text-muted-foreground">
              Fetch requests are retained history, not current Docker tags. Only
              completed Tasks confirm a successful Fetch.
            </p>
          )}
        </div>
      </Disclosure>
    </div>
  );
}

function Reference({ value }: { value: string }) {
  return (
    <div className="flex min-w-0 items-start gap-2 rounded-lg border border-border bg-background/30 p-4">
      <code className="min-w-0 flex-1 break-all text-xs">{value}</code>
      <CopyButton value={value} label="Copy reference" />
    </div>
  );
}
