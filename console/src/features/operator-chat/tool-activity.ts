import type { ChatEvent } from "./api";

type ToolCall = { start?: ChatEvent; result?: ChatEvent };

type TimelineItem =
  | { kind: "entry"; sequence: number; entry: ChatEvent }
  | {
      kind: "activity";
      sequence: number;
      approval: boolean;
      calls: ToolCall[];
    };

export function groupToolActivity(entries: ChatEvent[]): TimelineItem[] {
  const items: TimelineItem[] = [];
  for (const entry of entries) {
    if (entry.kind !== "tool_started" && entry.kind !== "tool_result") {
      items.push({ kind: "entry", sequence: entry.sequence, entry });
      continue;
    }

    const approval = Boolean(entry.approval_id);
    const group = items.at(-1);
    const last = group?.kind === "activity" ? group.calls.at(-1) : undefined;
    const start = last?.start;
    // The Controller executes tools serially and emits their results in order.
    if (
      entry.kind === "tool_result" &&
      last &&
      start &&
      !last.result &&
      start.tool === entry.tool &&
      start.approval_id === entry.approval_id &&
      (!entry.target || start.target === entry.target)
    ) {
      last.result = entry;
      continue;
    }

    const call =
      entry.kind === "tool_started" ? { start: entry } : { result: entry };
    if (group?.kind === "activity" && !group.approval && !approval) {
      group.calls.push(call);
    } else {
      items.push({
        kind: "activity",
        sequence: entry.sequence,
        approval,
        calls: [call],
      });
    }
  }
  return items;
}
