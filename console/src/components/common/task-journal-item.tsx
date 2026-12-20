"use client";

import { Button } from "@/components/ui/button";
import { TableCell } from "@/components/ui/table";
import { ResourceRow } from "@/components/common/resource-table";

import { ActivityIcon } from "@/components/common/activity-icon";
import { StatusBadge } from "@/components/common/status-badge";
import { TaskDetailDrawer } from "@/components/common/task-detail-drawer";
import { taskPresentation } from "@/features/task/task-overview";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import type {
  ActivityEntry,
  TaskJournalScope,
  TaskJournalSurface,
} from "@/lib/types";
import { ArrowUpRight } from "lucide-react";
import { useState } from "react";
import { Link } from "react-router-dom";

// The row always inspects the Task. Resource navigation is a separate link,
// including an explicitly labelled journal fallback when the target is gone.
export function TaskJournalItem({
  entry,
  scope,
  surface,
  tableRow = false,
}: {
  entry: ActivityEntry;
  scope: TaskJournalScope;
  surface: TaskJournalSurface;
  tableRow?: boolean;
}) {
  const store = useStore();
  const [open, setOpen] = useState(false);
  const view = taskPresentation(entry, store);
  const destination = view.destination;
  const inspectLabel = `Inspect ${view.title}, ${entry.status}, Task ${entry.id}`;

  const body = (
    <>
      <ActivityIcon type={entry.type} status={entry.status} />
      <div className="flex min-w-0 flex-1 flex-col gap-1">
        <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
          <span className="break-words text-xs font-medium">{view.title}</span>
        </div>
        {entry.note && (
          <p className="line-clamp-2 break-all text-xs text-muted-foreground">
            {entry.note}
          </p>
        )}
        <p className="truncate text-xs text-muted-foreground">
          {view.scope} ·{" "}
          {formatTimestamp(entry.createdAt ?? entry.ts, "Time unavailable")}
        </p>
      </div>
      <div className="flex shrink-0 items-center gap-3">
        <StatusBadge status={entry.status} />
      </div>
    </>
  );

  return (
    <>
      {tableRow ? (
        <ResourceRow onOpen={() => setOpen(true)}>
          <TableCell className="py-1.5">
            <div className="flex items-center gap-2">
              <ActivityIcon type={entry.type} status={entry.status} />
              <span className="min-w-0">
                <strong className="block break-words font-semibold">
                  {view.title}
                </strong>
                {entry.note && (
                  <span className="line-clamp-1 block max-w-80 [overflow-wrap:anywhere] text-xs font-normal text-muted-foreground">
                    {entry.note}
                  </span>
                )}
              </span>
            </div>
          </TableCell>
          <TableCell className="py-1.5">
            <StatusBadge status={entry.status} />
          </TableCell>
          <TableCell className="max-w-64 [overflow-wrap:anywhere] py-1.5">
            {destination ? (
              <Link
                to={destination.href}
                className="font-medium text-primary hover:underline"
              >
                {view.resource}
              </Link>
            ) : (
              view.resource
            )}
          </TableCell>
          <TableCell className="py-1.5 text-muted-foreground [overflow-wrap:anywhere]">
            {view.scope}
          </TableCell>
          <TableCell className="whitespace-nowrap py-1.5 tabular-nums text-muted-foreground">
            {formatTimestamp(entry.createdAt ?? entry.ts, "Time unavailable")}
          </TableCell>
          <TableCell className="py-1.5 text-right">
            <Button
              variant="ghost"
              size="sm"
              aria-label={inspectLabel}
              aria-haspopup="dialog"
              onClick={() => setOpen(true)}
            >
              Inspect
            </Button>
          </TableCell>
        </ResourceRow>
      ) : (
        <div className="flex w-full items-stretch rounded-md transition-colors hover:bg-primary/5 focus-within:bg-primary/5">
          <Button
            variant="ghost"
            size="content"
            type="button"
            onClick={() => setOpen(true)}
            className="min-w-0 flex-1 items-start justify-start gap-3 rounded-l-lg rounded-r-none p-3.5 text-left hover:bg-surface/40"
            aria-label={inspectLabel}
            aria-haspopup="dialog"
          >
            {body}
          </Button>
          {destination && (
            <Button
              variant="outline"
              size="sm"
              render={<Link to={destination.href} />}
              nativeButton={false}
              className="m-2 ml-0 self-center"
              aria-label={`${destination.label} for Task ${entry.id}`}
              title={destination.label}
            >
              <ArrowUpRight className="size-3.5" />
            </Button>
          )}
        </div>
      )}
      {open && (
        <TaskDetailDrawer
          entry={entry}
          scope={scope}
          surface={surface}
          onOpenChange={setOpen}
        />
      )}
    </>
  );
}
