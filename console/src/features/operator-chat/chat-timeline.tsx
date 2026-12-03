import { useLayoutEffect, useRef, useState } from "react";
import {
  ArrowDown,
  ChevronDown,
  ShieldAlert,
  SquareTerminal,
} from "lucide-react";
import { TaskLink } from "@/components/common/task-link";
import { Button } from "@/components/ui/button";
import type { ChatEvent } from "./api";
import { ChatMarkdown } from "./chat-markdown";
import { groupToolActivity } from "./tool-activity";
import type { useOperatorChat } from "./use-operator-chat";

type Chat = ReturnType<typeof useOperatorChat>;

export default function ChatTimeline({
  chat,
  open,
  revealTask,
}: {
  chat: Chat;
  open: boolean;
  revealTask: () => void;
}) {
  const viewport = useRef<HTMLDivElement>(null);
  const attached = useRef(true);
  const [following, setFollowing] = useState(true);
  const items = groupToolActivity(chat.entries);

  function scrollToLatest() {
    const node = viewport.current;
    if (!node) return;
    attached.current = true;
    setFollowing(true);
    node.scrollTop = node.scrollHeight;
  }

  useLayoutEffect(() => {
    const node = viewport.current;
    if (open && node && attached.current) node.scrollTop = node.scrollHeight;
  }, [chat.entries, open]);

  useLayoutEffect(() => {
    scrollToLatest();
  }, [chat.session?.id]);

  return (
    <div className="relative min-h-0 flex-1">
      <div
        ref={viewport}
        className="h-full overflow-y-auto overscroll-contain px-4 py-4 sm:px-5"
        role="log"
        aria-label="Conversation"
        aria-live="off"
        tabIndex={0}
        onScroll={(event) => {
          const node = event.currentTarget;
          attached.current =
            node.scrollHeight - node.clientHeight - node.scrollTop < 50;
          setFollowing(attached.current);
        }}
      >
        <div className="mx-auto max-w-3xl space-y-3">
          {!chat.entries.length && (
            <div className="space-y-2 py-4">
              <p className="text-sm font-medium">
                Ask about your Groundplane installation
              </p>
              <p className="text-sm text-muted-foreground">
                Use health reports, deployments, and Tasks to investigate an
                issue. Select a host for host diagnostics.
              </p>
            </div>
          )}
          {items.map((item, index) =>
            item.kind === "activity" ? (
              <ToolActivity
                key={item.sequence}
                activity={item}
                running={chat.running && index === items.length - 1}
                revealTask={revealTask}
              />
            ) : (
              <TimelineEntry
                key={item.sequence}
                entry={item.entry}
                chat={chat}
                stale={item.sequence <= chat.proposalFloor}
                revealTask={revealTask}
              />
            ),
          )}
          {chat.running && (
            <p className="text-xs text-muted-foreground">
              Waiting for the response…
            </p>
          )}
        </div>
      </div>
      {!following && (
        <Button
          type="button"
          size="sm"
          variant="outline"
          className="absolute right-4 bottom-3 shadow-sm"
          onClick={scrollToLatest}
        >
          <ArrowDown aria-hidden /> Latest
        </Button>
      )}
    </div>
  );
}

function TimelineEntry({
  entry,
  chat,
  stale,
  revealTask,
}: {
  entry: ChatEvent;
  chat: Chat;
  stale: boolean;
  revealTask: () => void;
}) {
  switch (entry.kind) {
    case "user":
      return (
        <article
          className="ml-auto w-fit max-w-[90%] rounded-xl rounded-br-sm border border-border bg-muted px-3 py-2 text-sm whitespace-pre-wrap [overflow-wrap:anywhere]"
          aria-label="You"
        >
          {entry.text}
          {entry.task_id && (
            <div className="mt-1">
              <TaskLink
                taskId={entry.task_id}
                label={`Open attached Task ${entry.task_id}`}
                onClick={revealTask}
              >
                Attached Task
              </TaskLink>
            </div>
          )}
        </article>
      );
    case "text":
      return (
        <article className="space-y-1">
          <h3 className="text-xs font-medium text-muted-foreground">
            Groundplane AI
          </h3>
          <ChatMarkdown text={entry.text ?? ""} />
        </article>
      );
    case "approval": {
      const approvalId = entry.approval_id;
      const decision = approvalId && chat.decisions[approvalId];
      const discloseSecret = entry.tool === "share_secret_for_format_check";
      const checkSecret = entry.tool === "check_secret_format";
      const allow = Boolean(
        approvalId &&
        !stale &&
        !decision &&
        !chat.operation &&
        chat.stream === "connected" &&
        chat.session?.mode === "read_write",
      );
      return (
        <article className="space-y-2 rounded-lg border border-warning/40 bg-warning/10 p-3">
          <h3 className="flex items-center gap-2 text-sm font-semibold">
            <ShieldAlert className="size-4 shrink-0 text-warning" aria-hidden />
            {discloseSecret
              ? "Share a Secret with the model provider"
              : checkSecret
                ? "Check Secret format on the Controller"
                : (entry.tool ?? "Action proposal")}
          </h3>
          {entry.target && (
            <p className="text-xs text-muted-foreground break-words">
              Target · {entry.target}
            </p>
          )}
          {entry.text && (
            <p className="text-sm whitespace-pre-wrap [overflow-wrap:anywhere]">
              {entry.text}
            </p>
          )}
          {entry.command && <ToolOutput text={entry.command} />}
          {entry.task_id && (
            <TaskLink taskId={entry.task_id} onClick={revealTask} />
          )}
          {decision || stale ? (
            <p className="text-xs font-medium text-muted-foreground">
              {decision === "approved"
                ? "Approved"
                : decision === "declined"
                  ? "Declined"
                  : "Proposal no longer active"}
            </p>
          ) : (
            approvalId && (
              <div className="flex flex-wrap gap-2">
                <Button
                  type="button"
                  size="sm"
                  disabled={!allow || chat.running}
                  onClick={() => void chat.decide(approvalId, true)}
                >
                  {discloseSecret
                    ? "Approve one-time disclosure"
                    : checkSecret
                      ? "Approve one-time check"
                      : "Approve action"}
                </Button>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  disabled={!allow}
                  onClick={() => void chat.decide(approvalId, false)}
                >
                  Decline
                </Button>
              </div>
            )
          )}
        </article>
      );
    }
    case "error":
      return (
        <p className="text-sm whitespace-pre-wrap text-destructive [overflow-wrap:anywhere]">
          {entry.text || "The response failed."}
        </p>
      );
    case "scope":
    case "stopped":
      return (
        <p className="text-xs text-muted-foreground whitespace-pre-wrap [overflow-wrap:anywhere]">
          {entry.text ||
            (entry.kind === "scope"
              ? "Session access updated."
              : "Response stopped.")}
        </p>
      );
    case "done":
      return entry.task_id ? (
        <TaskLink taskId={entry.task_id} onClick={revealTask} />
      ) : null;
  }
}

type Activity = Extract<
  ReturnType<typeof groupToolActivity>[number],
  { kind: "activity" }
>;

function ToolActivity({
  activity,
  running,
  revealTask,
}: {
  activity: Activity;
  running: boolean;
  revealTask: () => void;
}) {
  const { calls, approval } = activity;
  const rows = calls.map(({ start, result }, index) => {
    const tool = result?.tool ?? start?.tool ?? "Groundplane tool";
    const label = tool
      .replaceAll("_", " ")
      .replace(/^./, (letter) => letter.toUpperCase());
    const task = result?.task_id;
    const active = running && index === calls.length - 1 && !result;
    const status = task
      ? "Task created"
      : result
        ? toolStatus(result.status)
        : active
          ? "Running"
          : "Interrupted";
    const target = result?.target ?? start?.target;
    return (
      <div key={start?.sequence ?? result?.sequence} className="min-w-0">
        <details className="group/call">
          <summary className="flex cursor-pointer items-start gap-2 rounded-md px-3 py-2 text-xs focus-visible:outline-2 focus-visible:outline-ring [&::-webkit-details-marker]:hidden">
            <span className="min-w-0 flex-1 font-medium [overflow-wrap:anywhere]">
              {label}
            </span>
            <span className="shrink-0 text-muted-foreground">{status}</span>
            <ChevronDown
              className="size-3.5 shrink-0 text-muted-foreground group-open/call:rotate-180"
              aria-hidden
            />
          </summary>
          <div className="space-y-2 px-3 pb-3">
            {start?.status === "automatic" && (
              <p className="text-xs text-muted-foreground">
                Allowed by this chat’s command review policy.
              </p>
            )}
            {target && (
              <p className="text-xs text-muted-foreground [overflow-wrap:anywhere]">
                {target}
              </p>
            )}
            {result?.text && (
              <ToolOutput text={formatToolResult(result.text)} />
            )}
            {!target && !result?.text && !task && (
              <p className="text-xs text-muted-foreground">
                {active
                  ? "Waiting for a result…"
                  : result
                    ? "No output was returned."
                    : "No result was recorded."}
              </p>
            )}
          </div>
        </details>
        {task && (
          <div className="px-3 pb-2">
            <TaskLink taskId={task} onClick={revealTask} />
          </div>
        )}
      </div>
    );
  });

  if (approval)
    return <div className="rounded-lg border border-border">{rows}</div>;
  return (
    <details className="group/activity rounded-lg border border-border bg-card">
      <summary className="flex cursor-pointer items-center gap-2 rounded-lg px-3 py-2 text-xs focus-visible:outline-2 focus-visible:outline-ring [&::-webkit-details-marker]:hidden">
        <SquareTerminal
          className="size-3.5 shrink-0 text-muted-foreground"
          aria-hidden
        />
        <span className="min-w-0 flex-1 font-medium">Tool activity</span>
        <span className="text-muted-foreground">
          {calls.length === 1 ? "1 call" : `${calls.length} calls`}
        </span>
        <ChevronDown
          className="size-3.5 shrink-0 text-muted-foreground group-open/activity:rotate-180"
          aria-hidden
        />
      </summary>
      <div className="divide-y divide-border border-t border-border">
        {rows}
      </div>
    </details>
  );
}

function toolStatus(status?: string) {
  switch (status) {
    case "rejected":
      return "Declined";
    case "denied":
      return "Denied";
    case "failed":
      return "Failed";
    case "completed":
      return "Completed";
    default:
      return "Result";
  }
}

function ToolOutput({ text }: { text: string }) {
  return (
    <pre className="max-h-60 overflow-auto rounded-md border border-border bg-muted p-2 text-xs leading-relaxed whitespace-pre-wrap [overflow-wrap:anywhere]">
      {text}
    </pre>
  );
}

function formatToolResult(text: string) {
  if (!/^[\s]*[\[{]/.test(text)) return text;
  try {
    const value = JSON.parse(text);
    return JSON.stringify(value) === text
      ? JSON.stringify(value, null, 2)
      : text;
  } catch {
    return text;
  }
}
