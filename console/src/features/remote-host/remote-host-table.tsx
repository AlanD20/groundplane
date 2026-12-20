import { ChevronRight } from "lucide-react";
import { ResourceRow, ResourceTable } from "@/components/common/resource-table";
import { StatusBadge } from "@/components/common/status-badge";
import {
  TablePagination,
  TableSortHead,
  type useTableView,
} from "@/components/common/table-controls";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import type { RemoteHost } from "./remote-host-api";

const enrollmentStates = {
  connected: { label: "Connected", status: "online" },
  offline: { label: "Enrolled · offline", status: "offline" },
  enrolling: { label: "Waiting for Agent", status: "waiting" },
  issued: { label: "Registration issued", status: "pending" },
  unenrolled: { label: "Unenrolled", status: "absent" },
};

export const enrollmentLabels = Object.values(enrollmentStates).map(
  ({ label }) => label,
);

function enrollmentState(host: RemoteHost) {
  if (host.state === "enrolled") {
    return host.connected
      ? enrollmentStates.connected
      : enrollmentStates.offline;
  }
  if (host.state === "enrolling") return enrollmentStates.enrolling;
  return host.registration
    ? enrollmentStates.issued
    : enrollmentStates.unenrolled;
}

export function enrollmentStatus(host: RemoteHost) {
  return enrollmentState(host).label;
}

export function RemoteEnrollmentBadge({ host }: { host: RemoteHost }) {
  return <StatusBadge {...enrollmentState(host)} />;
}

export function RemoteHostTable({
  table,
  selectedId,
  select,
}: {
  table: ReturnType<typeof useTableView<RemoteHost>>;
  selectedId?: string | null;
  select: (id: string) => void;
}) {
  if (!table.total) return null;
  return (
    <>
      <ResourceTable>
        <Table aria-label="Remote Host registrations" className="min-w-[420px]">
          <TableHeader>
            <TableRow>
              <TableSortHead sort={table} field="name">
                Host
              </TableSortHead>
              <TableSortHead sort={table} field="enrollment">
                Enrollment
              </TableSortHead>
              <TableSortHead sort={table} field="generation">
                Generation
              </TableSortHead>
              <TableHead>
                <span className="sr-only">Details</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {table.rows.map((row) => (
              <ResourceRow
                key={row.id}
                onOpen={() => select(row.id)}
                data-selected={selectedId === row.id}
                className="selection-surface"
              >
                <TableCell>
                  <Button
                    id={`registration-row-${row.id}`}
                    type="button"
                    variant="link"
                    size="content"
                    onClick={() => select(row.id)}
                  >
                    {row.name}
                  </Button>
                </TableCell>
                <TableCell>
                  <RemoteEnrollmentBadge host={row} />
                </TableCell>
                <TableCell className="tabular-nums">{row.generation}</TableCell>
                <TableCell>
                  <ChevronRight
                    className="ml-auto size-4 text-muted-foreground"
                    aria-hidden
                  />
                </TableCell>
              </ResourceRow>
            ))}
          </TableBody>
        </Table>
      </ResourceTable>
      {table.pages > 1 && (
        <TablePagination table={table} label="Registrations" />
      )}
    </>
  );
}
