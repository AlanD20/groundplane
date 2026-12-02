import { Popover } from "@base-ui/react/popover";
import { Info, X } from "lucide-react";
import { CopyButton } from "@/components/common/copy-button";
import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";
import { softwareIdentityPresentation } from "./image-presentation";
import type { components } from "@/lib/api.generated";

export function ContainerSoftwareIdentity({
  software,
  className,
  showReferences = true,
  unavailable,
}: {
  software?: components["schemas"]["ContainerIdentity"] | null;
  className?: string;
  showReferences?: boolean;
  unavailable?: string;
}) {
  return (
    <SoftwareIdentity
      artifactReference={software?.image}
      digest={software?.config_digest}
      version={software?.version}
      selectedTag={software?.selected_tag}
      sourceBuild={software?.source?.kind === "source_ref"}
      sourceCommit={software?.source?.commit}
      className={className}
      showReferences={showReferences}
      unavailable={unavailable}
    />
  );
}

export function SoftwareIdentity({
  artifactReference,
  artifactLabel,
  className,
  digest,
  selectedTag,
  showReferences = true,
  sourceBuild = false,
  sourceCommit,
  unavailable,
  version,
}: {
  artifactReference?: string | null;
  artifactLabel?: string;
  className?: string;
  digest?: string | null;
  selectedTag?: string | null;
  showReferences?: boolean;
  sourceBuild?: boolean;
  sourceCommit?: string | null;
  unavailable?: string;
  version?: string | null;
}) {
  const identity = softwareIdentityPresentation({
    artifactReference,
    artifactLabel,
    digest,
    selectedTag,
    sourceBuild,
    sourceCommit,
    unavailable,
    version,
  });

  return (
    <span
      className={cn(
        "inline-flex min-w-0 max-w-full items-start gap-1.5",
        className,
      )}
    >
      <span
        className={cn(
          "min-w-0 max-w-full break-words",
          identity.available ? "font-medium" : "text-muted-foreground",
        )}
      >
        {identity.title}
        {identity.qualifier ? (
          <span className="ml-1 font-normal text-muted-foreground">
            · {identity.qualifier}
          </span>
        ) : null}
      </span>
      {showReferences && identity.references.length > 0 && (
        <Popover.Root>
          <Popover.Trigger
            type="button"
            aria-label={`Software details for ${identity.title}`}
            title="Software details"
            className="-my-1 grid size-6 shrink-0 place-items-center rounded text-muted-foreground hover:bg-muted hover:text-foreground focus-visible:outline-2 focus-visible:outline-ring"
          >
            <Info aria-hidden className="size-3.5" />
          </Popover.Trigger>
          <Popover.Portal>
            <Popover.Positioner align="end" sideOffset={6} className="z-[60]">
              <Popover.Popup className="w-96 max-w-[calc(100vw-2rem)] space-y-3 rounded-lg border border-border bg-popover p-3 text-left text-popover-foreground shadow-xl">
                <div className="flex items-center justify-between gap-2">
                  <Popover.Title className="text-sm font-medium">
                    Software details
                  </Popover.Title>
                  <Popover.Close
                    render={
                      <Button
                        variant="ghost"
                        size="icon-xs"
                        aria-label="Close software details"
                      />
                    }
                  >
                    <X aria-hidden className="size-3.5" />
                  </Popover.Close>
                </div>
                <dl className="space-y-2">
                  {identity.references.map(({ label, value }) => (
                    <div key={`${label}:${value}`} className="space-y-1">
                      <div className="flex items-center justify-between gap-2">
                        <dt className="text-xs text-muted-foreground">
                          {label}
                        </dt>
                        <CopyButton
                          value={value}
                          label={`Copy ${label}`}
                          iconOnly
                        />
                      </div>
                      <dd className="select-all rounded-md bg-muted px-2 py-1.5 font-mono text-xs break-all">
                        {value}
                      </dd>
                    </div>
                  ))}
                </dl>
              </Popover.Popup>
            </Popover.Positioner>
          </Popover.Portal>
        </Popover.Root>
      )}
    </span>
  );
}
