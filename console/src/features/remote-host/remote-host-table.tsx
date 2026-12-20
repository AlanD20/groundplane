import { ChevronLeft, ChevronRight } from "lucide-react";
import { ResourceTable } from "@/components/common/resource-table";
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

export function enrollmentStatus(host: RemoteHost) {
  if (host.state === "enrolled") {
    return host.connected ? "Connected" : "Enrolled · offline";
  }
  if (host.state === "enrolling") return "Waiting for Agent";
  if (host.registration) return "Registration issued";
  return "Unenrolled";
}

export function RemoteHostTable({
  rows,
  selectedId,
  working,
  pageNumber,
  nextCursor,
  select,
  previous,
  next,
}: {
  rows: RemoteHost[];
  selectedId?: string;
  working: boolean;
  pageNumber: number;
  nextCursor?: string;
  select: (id?: string) => void;
  previous: () => void;
  next: () => void;
}) {
  return (
    <>
      {Boolean(rows.length) && (
        <ResourceTable>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Host</TableHead>
                <TableHead>Enrollment</TableHead>
                <TableHead>Generation</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((row) => (
                <TableRow
                  key={row.id}
                  data-selected={selectedId === row.id}
                  className="selection-surface"
                >
                  <TableCell>
                    <Button
                      type="button"
                      variant="link"
                      className="h-auto p-0"
                      aria-expanded={selectedId === row.id}
                      disabled={working}
                      onClick={() =>
                        select(selectedId === row.id ? undefined : row.id)
                      }
                    >
                      {row.name}
                    </Button>
                  </TableCell>
                  <TableCell>{enrollmentStatus(row)}</TableCell>
                  <TableCell className="tabular-nums">
                    {row.generation}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </ResourceTable>
      )}
      {(pageNumber > 1 || nextCursor) && (
        <nav
          aria-label="Remote Host pages"
          className="flex items-center gap-2 text-sm text-muted-foreground"
        >
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Previous page"
            disabled={working || pageNumber < 2}
            onClick={previous}
          >
            <ChevronLeft aria-hidden />
          </Button>
          <span>Page {pageNumber}</span>
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Next page"
            disabled={working || !nextCursor}
            onClick={next}
          >
            <ChevronRight aria-hidden />
          </Button>
        </nav>
      )}
    </>
  );
}
