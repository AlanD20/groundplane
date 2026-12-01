import {
  ArrowUpCircle,
  ArrowRightLeft,
  DatabaseBackup,
  Download,
  History,
  KeyRound,
  Link2,
  Package,
  Play,
  Plus,
  Power,
  PowerOff,
  RotateCw,
  ScrollText,
  Settings2,
  PlugZap,
  Trash2,
} from "lucide-react";
import { cn } from "@/lib/utils";
import type { TaskStatus, TaskType } from "@/lib/types";

const ICONS: Record<TaskType, React.ReactNode> = {
  deploy: <ArrowUpCircle />,
  move: <ArrowRightLeft />,
  rollback: <History />,
  backup: <DatabaseBackup />,
  backup_prune: <Trash2 />,
  restore: <RotateCw />,
  attach: <Link2 />,
  detach: <Link2 />,
  run: <Play />,
  script: <ScrollText />,
  provision: <Settings2 />,
  create: <Plus />,
  start: <Power />,
  stop: <PowerOff />,
  destroy: <Trash2 />,
  remove: <Trash2 />,
  update: <Settings2 />,
  rotate: <KeyRound />,
  fetch: <Download />,
  build: <Package />,
  prepare: <Download />,
  apply: <ArrowUpCircle />,
  activate: <ArrowUpCircle />,
  check: <PlugZap />,
};

export function ActivityIcon({
  type,
  status,
}: {
  type: TaskType;
  status: TaskStatus;
}) {
  const tone =
    status === "failed" || status === "attention_required"
      ? "bg-destructive/12 text-destructive"
      : status === "running" ||
          status === "queued" ||
          status === "preparing" ||
          status === "finishing"
        ? "bg-info/12 text-info"
        : "bg-secondary text-muted-foreground";
  return (
    <span
      className={cn(
        "flex size-7 shrink-0 items-center justify-center rounded-md [&_svg]:size-3.5",
        tone,
      )}
    >
      {ICONS[type] ?? <ScrollText />}
    </span>
  );
}
