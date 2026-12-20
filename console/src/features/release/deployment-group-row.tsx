import { useState } from "react";
import { ChevronRight } from "lucide-react";
import { Link, useNavigate } from "react-router-dom";
import { StatusBadge } from "@/components/common/status-badge";
import { ImageReference } from "@/components/common/image-reference";
import { ResourceRow } from "@/components/common/resource-table";
import { TableCell } from "@/components/ui/table";
import { requestTask } from "@/features/task/api";
import { taskFromAPI } from "@/features/task/journal-model";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import type { ActivityEntry } from "@/lib/types";
import type { DeploymentGroup } from "./deployment-groups";

export function DeploymentGroupRow({
  group,
  to,
  historyPath,
  showImage,
}: {
  group: DeploymentGroup;
  to: string;
  historyPath: string;
  showImage?: boolean;
}) {
  const navigate = useNavigate();
  const state = { deploymentHistory: historyPath };
  const [task, setTask] = useState<ActivityEntry | null>(null);
  const [unavailable, setUnavailable] = useState(false);
  useVisibleRefresh(
    async (signal) => {
      try {
        const response = await requestTask(group.taskId, signal, { limit: 1 });
        if (!signal.aborted) {
          setTask(taskFromAPI(response.task));
          setUnavailable(false);
        }
      } catch {
        if (!signal.aborted) setUnavailable(true);
      }
    },
    { key: group.taskId, enabled: !task?.finishedAt },
  );
  const services = [
    ...new Set(group.releases.map((release) => release.service)),
  ];
  const strategies = [
    ...new Set(group.releases.map((release) => release.strategy)),
  ];
  const serving = group.releases.filter(
    (release) => release.status === "active",
  ).length;
  const fallback = group.releases.every(
    (release) => release.operationKind === "rollback",
  )
    ? "Rollback"
    : "Deployment";
  return (
    <ResourceRow onOpen={() => navigate(to, { state })}>
      <TableCell className="min-w-44">
        <Link
          to={to}
          state={state}
          className="inline-flex items-center gap-1.5 rounded-sm font-medium text-primary hover:underline focus-visible:outline-2 focus-visible:outline-ring"
        >
          {task?.title ?? fallback}
          <ChevronRight aria-hidden className="size-3.5 shrink-0" />
        </Link>
        {showImage && group.releases.length === 1 && (
          <div className="pt-1 text-xs text-muted-foreground">
            <ImageReference value={group.releases[0].image} tagOnly />
          </div>
        )}
      </TableCell>
      <TableCell className="min-w-32">
        <span title={services.join(", ")}>
          {services.slice(0, 2).join(", ")}
          {services.length > 2 ? ` +${services.length - 2}` : ""}
        </span>
        <span className="block text-xs text-muted-foreground">
          {serving} serving
        </span>
      </TableCell>
      <TableCell className="whitespace-nowrap">
        {task ? (
          <StatusBadge status={task.status} />
        ) : (
          <span className="text-xs text-muted-foreground">
            {unavailable ? "Status unavailable" : "Loading status…"}
          </span>
        )}
      </TableCell>
      <TableCell className="whitespace-nowrap">
        {strategies.join(", ")}
      </TableCell>
      <TableCell className="whitespace-nowrap text-muted-foreground">
        {formatTimestamp(task?.createdAt ?? group.when, "Time unavailable")}
      </TableCell>
    </ResourceRow>
  );
}
