import { formatTimestamp } from "@/lib/format-timestamp";
import { Fragment } from "react";
import { TableExpansion } from "@/components/common/table-expansion";
import { Download } from "lucide-react";
import { PageHeader } from "@/components/common/page-header";
import { SummaryStrip, SummaryItem } from "@/components/common/resource-panel";
import { HelpHint } from "@/components/common/resource-panel";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import {
  CollectionToolbar,
  TablePagination,
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Select } from "@/components/ui/select";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { ArrowLeft, Boxes, RefreshCw, Trash2 } from "lucide-react";
import { useMemo, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { imageReferences, imageSize, type HostImage } from "./api";
import { ImageDetails } from "./image-details";
import { ImageFetchAction } from "./image-fetch-action";
import {
  imageCurrentTags,
  imageName,
  selectedImageTags,
  shortImageId,
} from "./image-presentation";
import { RemoveImageDialog } from "./remove-image-dialog";
import { ImageBulkActions } from "./image-bulk-actions";
import { RemoveImagesDialog } from "./remove-images-dialog";
import { useImageInventory } from "./use-image-inventory";

export default function ImagesPage() {
  const { inventory, loading, error, refresh } = useImageInventory();
  const [params, setParams] = useSearchParams();
  const inventoryRows = (inventory?.images ?? []).filter(
    (image) => !image.parent_id,
  );
  const [fetchOpen, setFetchOpen] = useState(false);
  const search = params.get("q") ?? "";
  const usage = params.get("usage") ?? "all";
  const selected = params.get("image");
  function setFilter(key: string, value: string) {
    setParams(
      (current) => {
        const next = new URLSearchParams(current);
        if (value) next.set(key, value);
        else next.delete(key);
        return next;
      },
      { replace: true },
    );
  }
  const setSearch = (value: string) => setFilter("q", value);
  const setUsage = (value: string) => setFilter("usage", value);
  function setSelected(id: string | null) {
    setRemoving(null);
    setParams((current) => {
      const next = new URLSearchParams(current);
      next.delete("imageTab");
      if (id) {
        next.set("image", id);
      } else next.delete("image");
      return next;
    });
  }
  const [removing, setRemoving] = useState<HostImage | null>(null);
  const [checked, setChecked] = useState<Set<string>>(new Set());
  const [bulk, setBulk] = useState<{
    images: HostImage[];
    unused: boolean;
  } | null>(null);
  const checkedImages = inventoryRows.filter((image) => checked.has(image.id));
  function toggleChecked(ids: string[], value: boolean) {
    setChecked((current) => {
      const next = new Set(current);
      ids.forEach((id) => (value ? next.add(id) : next.delete(id)));
      return next;
    });
  }
  const images = useMemo(
    () =>
      (inventory?.images ?? [])
        .filter(
          (image) =>
            !image.parent_id &&
            (usage === "all" ||
              (usage === "containers"
                ? image.containers > 0
                : usage === "removable"
                  ? !image.removal_blocked
                  : !!image.removal_blocked)) &&
            [
              image.id,
              imageName(image),
              ...imageReferences(image),
              ...selectedImageTags(image),
              ...image.fetches.map((fetch) => fetch.requested),
              ...image.container_uses.flatMap(({ name, owner }) => [
                name,
                [
                  owner?.tenant_slug,
                  owner?.project_slug,
                  owner?.environment_name,
                  owner?.service_name,
                ]
                  .filter(Boolean)
                  .join("/"),
              ]),
            ].some((value) =>
              value.toLowerCase().includes(search.toLowerCase()),
            ),
        )
        .sort(
          (a, b) =>
            imageName(a).localeCompare(imageName(b)) ||
            b.created_at.localeCompare(a.created_at),
        ),
    [inventory, search, usage],
  );
  const detail = inventory?.images.find((image) => image.id === selected);
  const table = useTableView(
    images,
    {
      name: imageName,
      created: (image) => Date.parse(image.created_at),
      size: (image) => image.size_bytes,
    },
    "name",
    "asc",
    `${search}/${usage}`,
  );
  const selectableRows = table.rows.filter(
    (image) => !image.removal_blocked && image.containers === 0,
  );
  const allPageChecked =
    selectableRows.length > 0 &&
    selectableRows.every((image) => checked.has(image.id));
  const somePageChecked = selectableRows.some((image) => checked.has(image.id));

  return (
    <div className="flex min-w-0 flex-col gap-5">
      {!selected && (
        <>
          <Link
            to="/platform/host"
            className="flex w-fit items-center gap-1.5 text-xs text-muted-foreground hover:text-foreground"
          >
            <ArrowLeft className="size-3.5" /> Host
          </Link>
          <PageHeader
            title="Images"
            icon={<Boxes />}
            actions={
              <>
                <Button
                  variant="outline"
                  size="icon"
                  aria-label="Refresh images"
                  onClick={() => void refresh()}
                  disabled={loading}
                >
                  <RefreshCw className="size-4" />
                </Button>
                <Button
                  aria-expanded={fetchOpen}
                  onClick={() => setFetchOpen(!fetchOpen)}
                >
                  <Download /> Fetch image
                </Button>
              </>
            }
          />
          <ImageFetchAction open={fetchOpen} onOpenChange={setFetchOpen} />
          {inventory && (
            <SummaryStrip>
              <SummaryItem label="Local images">
                {inventoryRows.length}
              </SummaryItem>
              <SummaryItem label="Images with containers">
                {inventoryRows.filter((i) => i.containers > 0).length}
              </SummaryItem>
              <SummaryItem label="No containers">
                {inventoryRows.filter((i) => i.containers === 0).length}
              </SummaryItem>
              <SummaryItem label="Reported image sizes">
                {imageSize(
                  inventory.images.reduce(
                    (total, image) => total + image.size_bytes,
                    0,
                  ),
                )}
                <HelpHint label="About image sizes">
                  Sum of Docker-reported image sizes. Images can share layers,
                  so this is not disk usage or space freed by removal.
                </HelpHint>
              </SummaryItem>
            </SummaryStrip>
          )}
          <Card>
            <CardHeader>
              <CardTitle>
                <h2>Image inventory</h2>
              </CardTitle>
            </CardHeader>
            <CardContent className="@container/images flex flex-col gap-4 p-4 sm:p-5">
              <CollectionToolbar
                query={search}
                onQueryChange={setSearch}
                label="images"
                filters={[
                  {
                    label: "Image usage",
                    value: usage,
                    onValueChange: setUsage,
                    options: [
                      { value: "all", label: "All images" },
                      { value: "containers", label: "Used by containers" },
                      { value: "removable", label: "Removable" },
                      { value: "protected", label: "Protected" },
                    ],
                  },
                ]}
              >
                <div className="flex w-full items-center gap-2 @[44rem]/images:hidden">
                  <Select
                    aria-label="Sort images by"
                    value={table.field}
                    onValueChange={table.sortBy}
                    className="flex-1"
                    options={[
                      { value: "name", label: "Image name" },
                      { value: "created", label: "Creation date" },
                      { value: "size", label: "Size" },
                    ]}
                  />
                  <Button
                    variant="outline"
                    onClick={() => table.sortBy(table.field)}
                    aria-label="Reverse image sort"
                  >
                    {table.direction === "asc" ? "Ascending ↑" : "Descending ↓"}
                  </Button>
                </div>
              </CollectionToolbar>
              <ImageBulkActions
                images={inventoryRows}
                selected={checkedImages}
                disabled={loading || !!error || !!removing}
                onClear={() => setChecked(new Set())}
                onReview={(images, unused) => setBulk({ images, unused })}
              />
              {error && (
                <p role="alert" className="text-sm text-destructive">
                  {error} {inventory ? "The list may be stale." : ""}
                </p>
              )}
              {!inventory && loading && (
                <p role="status" className="text-sm text-muted-foreground">
                  Loading host images…
                </p>
              )}
              {inventory && (
                <>
                  <div className="flex flex-wrap justify-between gap-2 text-xs text-muted-foreground">
                    <span>
                      {images.length} of{" "}
                      {
                        inventory.images.filter((image) => !image.parent_id)
                          .length
                      }{" "}
                      images
                    </span>
                    <span>
                      Updated{" "}
                      {new Date(inventory.observed_at).toLocaleTimeString()}
                    </span>
                  </div>
                  <ResourceTable>
                    <Table className="@[44rem]/images:table-fixed">
                      <TableHeader>
                        <TableRow>
                          <TableHead className="w-10">
                            <Checkbox
                              aria-label="Select removable images on this page"
                              checked={allPageChecked}
                              ref={(node) => {
                                if (node)
                                  node.indeterminate =
                                    somePageChecked && !allPageChecked;
                              }}
                              disabled={
                                loading ||
                                !!error ||
                                !selectableRows.length ||
                                !!removing
                              }
                              onChange={(event) =>
                                toggleChecked(
                                  selectableRows.map((image) => image.id),
                                  event.target.checked,
                                )
                              }
                            />
                          </TableHead>
                          <TableSortHead sort={table} field="name">
                            Image
                          </TableSortHead>
                          <TableSortHead
                            sort={table}
                            field="created"
                            className="hidden w-32 @[44rem]/images:table-cell"
                          >
                            Created
                          </TableSortHead>
                          <TableSortHead
                            sort={table}
                            field="size"
                            className="hidden w-24 @[36rem]/images:table-cell"
                          >
                            Size
                          </TableSortHead>
                          <TableHead className="hidden w-36 @[28rem]/images:table-cell">
                            Usage
                          </TableHead>
                          <TableHead className="hidden w-12 @[22rem]/images:table-cell">
                            <span className="sr-only">Actions</span>
                          </TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {[
                          ...(removing &&
                          !table.rows.some((row) => row.id === removing.id)
                            ? [removing]
                            : []),
                          ...table.rows,
                        ].map((image) => {
                          const tags = imageCurrentTags(image);
                          return (
                            <Fragment key={image.id}>
                              <ResourceRow
                                key={image.id}
                                onOpen={() => setSelected(image.id)}
                              >
                                <TableCell className="px-3">
                                  <Checkbox
                                    aria-label={`Select ${imageName(image)}, image ${shortImageId(image.id)}`}
                                    checked={checked.has(image.id)}
                                    disabled={
                                      loading ||
                                      !!error ||
                                      !!removing ||
                                      !!image.removal_blocked ||
                                      image.containers > 0
                                    }
                                    title={image.removal_blocked || undefined}
                                    onChange={(event) =>
                                      toggleChecked(
                                        [image.id],
                                        event.target.checked,
                                      )
                                    }
                                  />
                                </TableCell>
                                <TableCell>
                                  <Button
                                    variant="ghost"
                                    size="content"
                                    className="flex w-full min-w-0 flex-col items-start gap-1 text-left"
                                    onClick={() => setSelected(image.id)}
                                    aria-label={`Inspect ${imageName(image)}, image ${shortImageId(image.id)}`}
                                  >
                                    <span className="w-full whitespace-normal [overflow-wrap:anywhere] text-sm font-medium @[28rem]/images:truncate">
                                      {imageName(image)}
                                    </span>
                                    {tags.length !== 1 && (
                                      <span className="w-full truncate text-xs font-normal text-muted-foreground">
                                        {tags.length
                                          ? `+${tags.length - 1} more`
                                          : `Untagged · ${shortImageId(image.id)}`}
                                      </span>
                                    )}
                                    <span className="@[28rem]/images:hidden">
                                      <ImageUsageBadge image={image} />
                                    </span>
                                  </Button>
                                </TableCell>
                                <TableCell
                                  className="hidden text-xs text-muted-foreground @[44rem]/images:table-cell"
                                  title={formatTimestamp(
                                    image.created_at,
                                    "Not recorded",
                                    { seconds: true },
                                  )}
                                >
                                  {new Date(
                                    image.created_at,
                                  ).toLocaleDateString()}
                                </TableCell>
                                <TableCell className="hidden whitespace-nowrap text-xs @[36rem]/images:table-cell">
                                  {imageSize(image.size_bytes)}
                                </TableCell>
                                <TableCell className="hidden @[28rem]/images:table-cell">
                                  <Button
                                    variant="ghost"
                                    size="content"
                                    className="whitespace-nowrap"
                                    aria-label={`Show usage of ${imageName(image)}`}
                                    onClick={(event) => {
                                      event.stopPropagation();
                                      setSelected(image.id);
                                    }}
                                  >
                                    <ImageUsageBadge image={image} />
                                  </Button>
                                </TableCell>
                                <TableCell className="hidden px-1 @[22rem]/images:table-cell">
                                  <Button
                                    variant="ghost"
                                    size="icon"
                                    aria-label={`Remove ${imageName(image)}, image ${shortImageId(image.id)}`}
                                    title={
                                      image.removal_blocked ||
                                      "Remove image and its tags"
                                    }
                                    disabled={
                                      !!image.removal_blocked ||
                                      !!removing ||
                                      !!error ||
                                      loading
                                    }
                                    onClick={(event) => {
                                      event.stopPropagation();
                                      setRemoving(image);
                                    }}
                                  >
                                    <Trash2 className="size-4" />
                                  </Button>
                                </TableCell>
                              </ResourceRow>
                              <TableExpansion columns={6}>
                                {removing?.id === image.id && (
                                  <RemoveImageDialog
                                    image={removing}
                                    onClose={() => setRemoving(null)}
                                    onSettled={refresh}
                                  />
                                )}
                              </TableExpansion>
                            </Fragment>
                          );
                        })}
                      </TableBody>
                    </Table>
                  </ResourceTable>
                  <TablePagination table={table} label="Images" />
                  {images.length === 0 && (
                    <p className="py-6 text-center text-sm text-muted-foreground">
                      {inventory.images.length === 0
                        ? "No images yet. Fetch an image to get started."
                        : "No images match these filters."}
                    </p>
                  )}
                  <div className="flex items-center gap-2 text-xs text-muted-foreground">
                    <HelpHint label="About image usage">
                      One row per image. Open an image to see all its tags.
                      Container counts include stopped containers. Open a row
                      for usage, tag history and removal protection.
                    </HelpHint>
                    Image usage
                  </div>
                </>
              )}
            </CardContent>
          </Card>
          {bulk && (
            <RemoveImagesDialog
              images={bulk.images}
              unused={bulk.unused}
              onRefresh={refresh}
              onClose={() => {
                setBulk(null);
                setChecked(new Set());
              }}
            />
          )}
        </>
      )}
      {selected && !detail && (
        <div className="space-y-4">
          <Button variant="outline" onClick={() => setSelected(null)}>
            <ArrowLeft className="size-4" /> All images
          </Button>
          <p role="status" className="text-sm text-muted-foreground">
            {loading
              ? "Loading image…"
              : error || "This image is no longer in the host inventory."}
          </p>
        </div>
      )}
      {detail && (
        <ImageDetails
          actionForm={
            removing?.id === detail.id && (
              <RemoveImageDialog
                image={removing}
                onClose={() => setRemoving(null)}
                onSettled={refresh}
              />
            )
          }
          image={detail}
          platformImages={(inventory?.images ?? []).filter(
            (image) => image.parent_id === detail.id,
          )}
          onInspect={setSelected}
          observedAt={inventory?.observed_at}
          unavailable={!!error || loading}
          onClose={() => setSelected(null)}
          onRemove={() => {
            setRemoving(detail);
          }}
        />
      )}
    </div>
  );
}

function ImageUsageBadge({ image }: { image: HostImage }) {
  return (
    <Badge
      variant={
        image.containers > 0
          ? "primary"
          : image.removal_blocked
            ? "muted"
            : "success"
      }
      title={
        image.removal_blocked ||
        "No container or retained runtime requires this image"
      }
    >
      {image.containers > 0
        ? `${image.containers} container${image.containers === 1 ? "" : "s"}`
        : image.removal_blocked
          ? "Protected"
          : "No containers"}
    </Badge>
  );
}
