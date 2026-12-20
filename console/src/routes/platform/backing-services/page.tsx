import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";
import { BackingCreationRuntimeFields } from "@/features/backing-service/creation-runtime-fields";
import { CreationButton } from "@/components/common/creation-button";
import { BackingServicesTable } from "@/features/backing-service/backing-services-table";

import { NetworkRange } from "@/components/common/network-range";
import { FormSection } from "@/components/ui/form-section";
import type {
  BackingConnectionMode,
  BackingHooks,
} from "@/features/backing-service/api";
import { BackingHookFields } from "@/features/backing-service/hook-fields";
import { useAdapterCatalog } from "@/features/backing-service/use-adapter-catalog";

import { Select } from "@/components/ui/select";
import { ImagePicker } from "@/features/image-delivery/image-picker";
import { listImages } from "@/features/image-delivery/api";
import {
  managedImageReferences,
  managedUpdateReference,
} from "@/features/backing-service/managed-images";

import { EmptyState } from "@/components/common/empty-state";
import { PageHeader } from "@/components/common/page-header";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import {
  ResourceFormFooter as DialogFooter,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
  ResourceForm,
} from "@/components/common/resource-form";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { useVisibleServiceObservations } from "@/features/service/use-service-observation-refresh";
import { useStore } from "@/lib/store";
import { useLinkedSlug } from "@/lib/use-linked-slug";
import {
  backingAuthenticationCreateFields,
  type ValkeyAuthenticationSelection,
} from "@/lib/valkey-authentication";
import { Database, Plus } from "lucide-react";
import { useState } from "react";

export default function PlatformBackingServicesPage() {
  const store = useStore();
  const visibleEnvironments = store.backingProjects.flatMap(
    (project) => project.environments?.slice(0, 1) ?? [],
  );
  const observationRefresh = useVisibleServiceObservations({
    environmentIds: visibleEnvironments.map((environment) => environment.id),
    observations: visibleEnvironments.flatMap((environment) =>
      environment.services.map((service) => service.observation),
    ),
    refreshEnvironment: store.refreshEnvironmentServices,
  });
  const [createOpen, setCreateOpen] = useState(false);
  const {
    name,
    slug,
    setName,
    setSlug,
    reset: resetBackingIdentity,
  } = useLinkedSlug();
  const [description, setDescription] = useState("");
  const [adapter, setAdapter] = useState<
    "postgres" | "valkey" | "mysql" | "custom"
  >("postgres");
  const [version, setVersion] = useState("");
  const adapterCatalog = useAdapterCatalog(createOpen);
  const catalogAdapter = adapterCatalog.catalog?.items?.find(
    (item) => item.key === adapter,
  );
  const versions = catalogAdapter?.versions ?? [];
  const selectedVersion =
    version || (versions.length === 1 ? versions[0].version : "");
  const supportsManagedConnection =
    adapter === "postgres" && selectedVersion === "16";
  const [connectionMode, setConnectionMode] =
    useState<BackingConnectionMode>("direct");
  const versionSpec = versions.find((item) => item.version === selectedVersion);
  const imagePattern = versionSpec
    ? new RegExp(versionSpec.image_pattern)
    : null;
  const [image, setImage] = useState("");
  const [hooks, setHooks] = useState<BackingHooks>({});
  const [hookError, setHookError] = useState<string | null>(null);
  const [authentication, setAuthentication] =
    useState<ValkeyAuthenticationSelection>("");
  const [networkPool, setNetworkPool] = useState("10.200.0.0/16");
  const [zoneName, setZoneName] = useState("data");
  const [zoneSubnet, setZoneSubnet] = useState("10.200.20.0/24");
  const [zoneInternal, setZoneInternal] = useState(true);
  const [createError, setCreateError] = useState<string | null>(null);
  const [after, setAfter] = useState<string[]>([]);
  const [afterLoading, setAfterLoading] = useState(false);
  const [creating, setCreating] = useState(false);
  const [memory, setMemory] = useState("");
  const [cpus, setCpus] = useState("");
  const [volumeSlug, setVolumeSlug] = useState("");
  const [mountPath, setMountPath] = useState("");

  const openCreate = () => setCreateOpen(true);
  const authenticationFields =
    adapter === "custom"
      ? undefined
      : backingAuthenticationCreateFields(adapter, authentication);
  const createFields =
    adapter === "custom"
      ? image.trim()
        ? { adapter: "custom" as const, image: image.trim(), hooks }
        : undefined
      : authenticationFields &&
          selectedVersion &&
          versions.some((item) => item.version === selectedVersion)
        ? {
            ...authenticationFields,
            adapter_version: selectedVersion,
            image: image.trim() || versionSpec?.default_image,
          }
        : undefined;

  const createBackingService = async () => {
    if (!catalogAdapter) {
      setCreateError(
        "Load the supported adapter catalog before creating a backing service.",
      );
      return;
    }
    if (adapter === "custom" && hookError) return;
    if (!createFields) {
      setCreateError(
        adapter === "custom"
          ? "Enter the container image for this custom backing service."
          : !selectedVersion
            ? "Select a supported database version."
            : "Select an authentication mode for this Valkey backing service.",
      );
      return;
    }

    setCreating(true);
    setCreateError(null);
    try {
      if (!createFields.image) throw new Error("Select a container image.");
      const selectedImage =
        after.length === 0 &&
        adapter !== "custom" &&
        imagePattern &&
        createFields.image
          ? managedUpdateReference(
              createFields.image,
              (await listImages()).images,
              imagePattern,
            )
          : createFields.image;
      await store.addBackingProject({
        after,
        slug: slug.trim(),
        name: name.trim(),
        description: description.trim() || undefined,
        ...createFields,
        connection_mode: supportsManagedConnection ? connectionMode : undefined,
        resources:
          memory.trim() || cpus
            ? {
                mem: memory.trim() || undefined,
                cpus: cpus ? Number(cpus) : undefined,
              }
            : undefined,
        custom_volume:
          adapter === "custom" && (volumeSlug.trim() || mountPath.trim())
            ? { slug: volumeSlug.trim(), mount_path: mountPath.trim() }
            : undefined,
        image: selectedImage,
        network_pool: networkPool.trim(),
        zone: {
          name: zoneName.trim(),
          subnet: zoneSubnet.trim(),
          internal: zoneInternal,
        },
      });
      setCreateOpen(false);
      setAfter([]);
      resetBackingIdentity();
      setDescription("");
      setImage("");
      setHooks({});
      setHookError(null);
      setAuthentication("");
      setConnectionMode("direct");
      setMemory("");
      setCpus("");
      setVolumeSlug("");
      setMountPath("");
    } catch (error) {
      setCreateError(
        error instanceof Error
          ? error.message
          : "Unable to create backing service",
      );
    } finally {
      setCreating(false);
    }
  };

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <PageHeader
        title="Backing services"
        icon={<Database />}
        actions={
          <CreationButton
            active={createOpen}
            onOpenChange={(open) =>
              open ? openCreate() : setCreateOpen(false)
            }
          >
            <Plus className="size-4" /> New backing service
          </CreationButton>
        }
      />
      <ResourceForm open={createOpen} onOpenChange={setCreateOpen}>
        <DialogHeader>
          <DialogTitle>New backing service</DialogTitle>
        </DialogHeader>
        <div className="flex flex-col gap-5">
          <FormSection title="Identity">
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="backing-name">Name</Label>
              <Input
                id="backing-name"
                value={name}
                onChange={(event) => setName(event.target.value)}
                placeholder="Primary database"
                autoFocus
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="backing-slug">Slug</Label>
              <Input
                id="backing-slug"
                value={slug}
                onChange={(event) => setSlug(event.target.value)}
                placeholder="primary-database"
              />
              <p className="text-xs text-muted-foreground">
                Follows Name until edited.
              </p>
            </div>
            <div className="flex flex-col gap-1.5 sm:col-span-2">
              <Label htmlFor="backing-description">
                Description (optional)
              </Label>
              <Input
                id="backing-description"
                value={description}
                onChange={(event) => setDescription(event.target.value)}
                placeholder="Shared application datastore"
              />
            </div>
          </FormSection>
          <FormSection
            title="Service type"
            description="Select a managed engine or run a custom container on its dedicated network."
          >
            {adapterCatalog.error && (
              <div
                role="alert"
                className="text-sm text-destructive sm:col-span-2"
              >
                {adapterCatalog.error}{" "}
                <Button
                  variant="outline"
                  size="sm"
                  onClick={adapterCatalog.retry}
                >
                  Retry
                </Button>
              </div>
            )}
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="backing-adapter">Adapter</Label>
              <Select
                id="backing-adapter"
                value={adapter}
                onValueChange={(value) => {
                  if (
                    value !== "postgres" &&
                    value !== "valkey" &&
                    value !== "mysql" &&
                    value !== "custom"
                  )
                    return;
                  setAdapter(value);
                  setVersion("");
                  setConnectionMode("direct");
                  setImage("");
                  setHooks({});
                  setHookError(null);
                  setAuthentication("");
                }}
                options={(adapterCatalog.catalog?.items ?? []).map((item) => ({
                  value: item.key,
                  label: item.label,
                }))}
              />
            </div>
            {adapter !== "custom" && (
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="backing-version">Server version</Label>
                <Select
                  id="backing-version"
                  value={selectedVersion}
                  onValueChange={(value) => {
                    setVersion(value);
                    setConnectionMode("direct");
                    setImage("");
                  }}
                  placeholder={
                    adapterCatalog.catalog
                      ? "Select version"
                      : "Loading versions"
                  }
                  options={versions.map((item) => ({
                    value: item.version,
                    label: item.version,
                  }))}
                />
              </div>
            )}
            {supportsManagedConnection && (
              <div className="flex flex-col gap-1.5 sm:col-span-2">
                <Label htmlFor="backing-connection-mode">Connection mode</Label>
                <Select
                  id="backing-connection-mode"
                  value={connectionMode}
                  onValueChange={(value) => {
                    if (value === "direct" || value === "managed")
                      setConnectionMode(value);
                  }}
                  options={[
                    { value: "direct", label: "Direct" },
                    { value: "managed", label: "Managed switchover" },
                  ]}
                />
                <p className="text-xs text-muted-foreground">
                  Managed switchover adds a private proxy so applications keep
                  the same endpoint when the primary changes.
                </p>
              </div>
            )}
            {adapter === "valkey" && (
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="backing-authentication">Authentication</Label>
                <Select
                  id="backing-authentication"
                  value={authentication}
                  placeholder="Select authentication"
                  onValueChange={(value) => {
                    if (
                      value === "username_password" ||
                      value === "password" ||
                      value === "none"
                    )
                      setAuthentication(value);
                  }}
                  options={[
                    {
                      value: "username_password",
                      label: "Username + password",
                    },
                    { value: "password", label: "Password only" },
                    { value: "none", label: "None · no authentication" },
                  ]}
                />
                <p className="text-xs text-muted-foreground">
                  Immutable for this backing instance. Every Attach inherits
                  this mode.
                </p>
              </div>
            )}
            {adapter === "custom" && (
              <div className="flex flex-col gap-1.5 sm:col-span-2">
                <Label htmlFor="backing-image">Container image</Label>
                <Input
                  id="backing-image"
                  value={image}
                  onChange={(event) => setImage(event.target.value)}
                  placeholder="registry.example/internal/search:1.4"
                />
                <p className="text-xs text-muted-foreground">
                  Groundplane runs your image and connects consumers to its
                  network. Optional hooks can provision credentials and facts.
                  No volumes, health checks, grants or backups are added
                  automatically.
                </p>
              </div>
            )}
            {adapter !== "custom" && (
              <div className="flex flex-col gap-1.5 sm:col-span-2">
                <Label htmlFor="backing-managed-image">Upstream image</Label>
                <ImagePicker
                  id="backing-managed-image"
                  value={image || versionSpec?.default_image || ""}
                  onChange={setImage}
                  referencesForImage={(item) =>
                    imagePattern
                      ? managedImageReferences(item, imagePattern)
                      : []
                  }
                />
                <p className="text-xs text-muted-foreground">
                  Select an image already fetched on Host → Images. The selected
                  tag is pinned at creation; it is independent of the
                  provisioning adapter and backup tools.
                </p>
              </div>
            )}
          </FormSection>
          <BackingCreationRuntimeFields
            custom={adapter === "custom"}
            memory={memory}
            cpus={cpus}
            volumeSlug={volumeSlug}
            mountPath={mountPath}
            onMemoryChange={setMemory}
            onCpusChange={setCpus}
            onVolumeSlugChange={setVolumeSlug}
            onMountPathChange={setMountPath}
          />
          <FormSection
            title="Network"
            description="Reserve a pool for this backing Environment, then choose its zone subnet within that pool."
          >
            <div className="flex flex-col gap-1.5 sm:col-span-2">
              <Label htmlFor="backing-pool">Environment pool (CIDR)</Label>
              <Input
                id="backing-pool"
                value={networkPool}
                onChange={(event) => setNetworkPool(event.target.value)}
                placeholder="10.200.0.0/16"
              />
            </div>
            <NetworkRange cidr={networkPool} label="Environment pool" />
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="backing-zone-name">Zone name</Label>
              <Input
                id="backing-zone-name"
                value={zoneName}
                onChange={(event) => setZoneName(event.target.value)}
                placeholder="data"
              />
            </div>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="backing-subnet">Zone subnet (CIDR)</Label>
              <Input
                id="backing-subnet"
                value={zoneSubnet}
                onChange={(event) => setZoneSubnet(event.target.value)}
                placeholder="10.200.20.0/24"
              />
            </div>
            <label className="flex items-center gap-2 text-sm sm:col-span-2">
              <Checkbox
                checked={zoneInternal}
                onChange={(event) => setZoneInternal(event.target.checked)}
              />
              Internal network (no external access through this zone)
            </label>
            <p className="text-xs text-muted-foreground sm:col-span-2">
              Services on this zone can communicate with each other. External
              access requires another, non-internal zone. This does not change
              the host&apos;s internet access.
            </p>
          </FormSection>
          {adapter === "custom" && (
            <BackingHookFields
              value={hooks}
              onChange={setHooks}
              onError={setHookError}
            />
          )}
          {adapter === "custom" && hookError && (
            <p role="alert" className="text-xs text-destructive">
              {hookError}
            </p>
          )}
          {adapter === "valkey" && authentication === "none" && (
            <p
              role="status"
              className="rounded-lg border border-warning/30 bg-warning/10 px-3 py-2 text-xs text-warning sm:col-span-2"
            >
              Any client that can reach this backing service can access it
              without authentication.
            </p>
          )}
          {createError && (
            <p role="alert" className="text-xs text-destructive sm:col-span-2">
              {createError}
            </p>
          )}
        </div>
        <TaskRunAfterSelector
          value={after}
          onChange={setAfter}
          onBusyChange={setAfterLoading}
        />
        <DialogFooter>
          <Button variant="outline" onClick={() => setCreateOpen(false)}>
            Cancel
          </Button>
          <Button
            disabled={
              creating ||
              afterLoading ||
              !catalogAdapter ||
              (adapter === "custom" && !!hookError) ||
              !createFields ||
              !slug.trim() ||
              !name.trim() ||
              !networkPool.trim() ||
              !zoneName.trim() ||
              !zoneSubnet.trim()
            }
            onClick={() => void createBackingService()}
          >
            {creating ? "Creating..." : "Create backing service"}
          </Button>
        </DialogFooter>
      </ResourceForm>

      {observationRefresh.refreshError && (
        <p role="alert" className="text-sm text-destructive">
          Runtime refresh failed; evidence will expire locally.{" "}
          {observationRefresh.refreshError}
        </p>
      )}

      {store.backingProjectsLoading ? (
        <EmptyState
          icon={<Database />}
          title="Loading backing services"
          description="Loading shared instances and their runtime reports."
        />
      ) : store.backingProjectError ? (
        <EmptyState
          icon={<Database />}
          title="Backing services unavailable"
          description={store.backingProjectError}
        />
      ) : store.backingProjects.length === 0 ? (
        <EmptyState
          icon={<Database />}
          title="No backing services"
          description="Create a shared instance, then attach consumer Services to it."
        />
      ) : (
        <ResourcePanel title="Shared instances">
          <BackingServicesTable now={observationRefresh.now} />
        </ResourcePanel>
      )}
    </div>
  );
}
