import { ImageReference } from "@/components/common/image-reference";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import {
  TableSortHead,
  useTableView,
} from "@/components/common/table-controls";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { LogViewer } from "@/features/logs/log-viewer";
import { useStore } from "@/lib/store";
import type { Environment, Service } from "@/lib/types";
import { cn } from "@/lib/utils";
import { Plug } from "lucide-react";
import { Link, useSearchParams } from "react-router-dom";
import { serviceCells, type ServiceCollectionProps } from "./service-cards";
import { ServiceStateBadges } from "@/features/service/service-runtime-actions";
import type { ZoneSelection } from "./zone-map";

export function ServicesList({
  table,
  ...presentation
}: Omit<ServiceCollectionProps, "rows"> & {
  table: ReturnType<
    typeof useTableView<ServiceCollectionProps["rows"][number]>
  >;
}) {
  return (
    <ResourceTable>
      <Table className="min-w-[875px]" aria-label="Environment Services">
        <TableHeader>
          <TableRow>
            <TableSortHead sort={table} field="name">
              Service
            </TableSortHead>
            <TableSortHead sort={table} field="state">
              Runtime
            </TableSortHead>
            <TableSortHead sort={table} field="image">
              Configured image
            </TableSortHead>
            <TableSortHead sort={table} field="replicas">
              Configuration
            </TableSortHead>
            <TableHead>Delivery</TableHead>
            <TableHead>Actions</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {table.rows.map((row) => {
            const cells = serviceCells(row, presentation);
            return (
              <ResourceRow
                key={row.service.id}
                onOpen={() => presentation.inspect(row.service.id)}
              >
                <TableCell>{cells.identity}</TableCell>
                <TableCell>{cells.runtime}</TableCell>
                <TableCell className="max-w-56">{cells.image}</TableCell>
                <TableCell>{cells.configuration}</TableCell>
                <TableCell className="max-w-44">{cells.delivery}</TableCell>
                <TableCell>{cells.actions}</TableCell>
              </ResourceRow>
            );
          })}
        </TableBody>
      </Table>
    </ResourceTable>
  );
}

export function ServiceCard({
  service,
  env,
  selection,
}: {
  service: Service;
  env: Environment;
  selection: ZoneSelection;
}) {
  const store = useStore();
  const attached = env.attaches.filter(
    (attach) => attach.service === service.name,
  );
  const [, setSearch] = useSearchParams();
  const selected = selection.selectedId === service.id;
  return (
    <>
      <article
        className={cn(
          "overflow-hidden rounded-xl border bg-background transition-[opacity,border-color] duration-150",
          selected ? "border-primary" : "border-border",
          selection.selectedId && !selected && "opacity-50",
        )}
      >
        <Button
          variant="ghost"
          aria-pressed={selected}
          onClick={() => selection.onSelect(service.id)}
          className="h-auto w-full flex-col items-stretch gap-3 whitespace-normal rounded-none p-4 text-left"
        >
          <span className="flex items-center justify-between gap-2">
            <strong className="text-sm">{service.name}</strong>
            {service.zones.length > 1 && (
              <Badge variant="outline">{service.zones.length} zones</Badge>
            )}
          </span>
          <ServiceStateBadges service={service} compact />
          <ImageReference value={service.image} />
          {service.role && (
            <span className="text-xs text-muted-foreground">
              {service.role}
            </span>
          )}
          <span className="text-xs text-muted-foreground">
            {service.resources.mem}, {service.resources.cpus} CPU
          </span>
        </Button>
        {attached.length > 0 && (
          <div className="flex flex-wrap gap-1 border-t border-dashed border-border px-3 py-2">
            {attached.map((attach) => {
              const backing = store.getBackingProject(attach.projectId);
              return (
                <Link
                  key={attach.id}
                  to={`/platform/backing-services/${attach.projectId}`}
                  className="inline-flex items-center gap-1 rounded-md bg-accent px-2 py-1 text-xs text-primary"
                >
                  <Plug className="size-3" />
                  {attach.name}, {backing?.name ?? attach.projectId}
                </Link>
              );
            })}
          </div>
        )}
        <div className="flex justify-end gap-1 border-t border-border p-2">
          <LogViewer target={{ kind: "service", id: service.id }} />
          <Button
            size="xs"
            variant="ghost"
            onClick={() =>
              setSearch((current) => {
                const next = new URLSearchParams(current);
                next.set("service", service.id);
                return next;
              })
            }
          >
            Details
          </Button>
        </div>
      </article>
    </>
  );
}
