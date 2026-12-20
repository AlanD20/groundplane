import {
  BulkConfigurationMenu,
  type BulkConfigurationKind,
} from "@/components/common/bulk-configuration-menu";
import { CreationButton } from "@/components/common/creation-button";
import { IconTile } from "@/components/common/icon-tile";
import { PageHeader } from "@/components/common/page-header";
import { HelpHint, ResourcePanel } from "@/components/common/resource-panel";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { Button } from "@/components/ui/button";
import type { Project } from "@/lib/types";
import { useStore } from "@/lib/store";
import { Globe2, KeyRound, Plus } from "lucide-react";
import { useState } from "react";
import { BulkSecretEditor } from "./bulk-secret-editor";
import {
  ConfigurationFields,
  newConfigurationDraft,
} from "./configuration-fields";
import { ReusableSecretOwnerList } from "./reusable-secret-owner-list";

export function ScopedConfiguration({
  project,
}: {
  project?: Pick<Project, "id" | "name">;
}) {
  const store = useStore();
  const [open, setOpen] = useState(false);
  const [bulkKind, setBulkKind] = useState<BulkConfigurationKind | null>(null);
  const [draft, setDraft] = useState(newConfigurationDraft);
  const { kind, key, value, path, sensitive, encryption } = draft;
  const [creating, setCreating] = useState(false);
  const [mutationError, setMutationError] = useState<string | null>(null);

  function clearDraft() {
    setDraft(newConfigurationDraft());
  }

  const platformValues = store.reusableSecrets.filter(
    (secret) => secret.scope === "platform",
  );
  const owned = project
    ? store.reusableSecrets.filter(
        (secret) => secret.scope === "project" && secret.projectId === project.id,
      )
    : platformValues;
  const error = mutationError ?? store.secretError;

  async function create() {
    setCreating(true);
    setMutationError(null);
    try {
      await store.createReusableSecret({
        ...(project ? { projectId: project.id } : { platform: true }),
        key: key.trim(),
        kind,
        path: kind === "file" ? path.trim() : undefined,
        value,
        sensitive,
        encryption,
      });
      setOpen(false);
      clearDraft();
    } catch (cause) {
      setDraft((current) => ({ ...current, value: "" }));
      setMutationError(
        cause instanceof Error ? cause.message : "Unable to create Secret",
      );
    } finally {
      setCreating(false);
    }
  }

  return (
    <div
      className={project ? "flex flex-col gap-6" : "flex min-w-0 flex-col gap-4"}
    >
      <PageHeader
        title="Configuration"
        eyebrow={project ? `Project · ${project.name}` : "Platform"}
        icon={<KeyRound />}
        actions={
          <div className="flex flex-wrap gap-2">
            <BulkConfigurationMenu
              disabled={open || bulkKind !== null}
              onSelect={setBulkKind}
            />
            <CreationButton
              active={open}
              disabled={bulkKind !== null}
              onOpenChange={setOpen}
            >
              <Plus className="size-4" /> Add configuration
            </CreationButton>
          </div>
        }
      />
      {bulkKind && (
        <BulkSecretEditor
          key={bulkKind}
          kind={bulkKind}
          open
          onOpenChange={(next) => {
            if (!next) setBulkKind(null);
          }}
          projectId={project?.id}
          secrets={owned}
        />
      )}
      <ResourceForm
        open={open}
        onOpenChange={(next) => {
          setOpen(next);
          if (!next) clearDraft();
        }}
      >
        <ResourceFormHeader>
          <ResourceFormTitle>
            {project
              ? `Add configuration · ${project.name}`
              : "New platform variable or file"}
          </ResourceFormTitle>
        </ResourceFormHeader>
        <ConfigurationFields draft={draft} onChange={setDraft} />
        <ResourceFormFooter>
          <Button
            variant="outline"
            onClick={() => {
              setOpen(false);
              clearDraft();
            }}
            disabled={creating}
          >
            Cancel
          </Button>
          <Button
            disabled={
              creating || !key.trim() || (kind === "file" && !path.trim())
            }
            onClick={() => void create()}
          >
            {creating ? "Saving…" : "Save configuration"}
          </Button>
        </ResourceFormFooter>
      </ResourceForm>

      {error && <p className="text-sm text-destructive">{error}</p>}

      <ResourcePanel
        title={
          project ? (
            <span className="flex items-center gap-2.5">
              <IconTile>
                <KeyRound aria-hidden />
              </IconTile>
              Project values
            </span>
          ) : (
            "Configuration values"
          )
        }
        actions={
          !project && (
            <HelpHint>
              Platform-owned metadata. Plaintext is returned only by the explicit
              reveal action and is never listed with these references.
            </HelpHint>
          )
        }
      >
        {project && (
          <p className="text-sm text-muted-foreground">
            Owned by {project.name}. A matching Project key takes precedence over
            the Platform fallback.
          </p>
        )}
        <ReusableSecretOwnerList
          secrets={owned}
          loading={store.reusableSecretsLoading}
          emptyTitle={
            project
              ? "No project configuration"
              : "No platform configuration yet"
          }
          emptyDescription={
            project
              ? "Resolution falls back to matching Platform values."
              : undefined
          }
          scopeLabel={project ? "Project" : "Platform"}
          editable
          onRemove={(secret, after) =>
            store.removeReusableSecret(secret.id, after)
          }
          onRefresh={() => store.refreshReusableSecrets()}
          onReveal={(secret) => store.revealReusableSecret(secret.id)}
        />
      </ResourcePanel>

      {project && (
        <ResourcePanel
          title={
            <span className="flex items-center gap-2.5">
              <IconTile>
                <Globe2 aria-hidden />
              </IconTile>
              Platform fallback values
            </span>
          }
        >
          <p className="text-sm text-muted-foreground">
            Owned by the Platform and used only when this Project has no matching
            key. Manage these shared resources in Platform Configuration.
          </p>
          <ReusableSecretOwnerList
            secrets={platformValues}
            loading={store.reusableSecretsLoading}
            emptyTitle="No platform fallback configuration"
            scopeLabel="Platform fallback"
            onReveal={(secret) => store.revealReusableSecret(secret.id)}
          />
        </ResourcePanel>
      )}
    </div>
  );
}
