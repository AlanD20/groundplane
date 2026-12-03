import { Button } from "@/components/ui/button";

export function ChatMessageRetry({
  pendingTaskID,
  draftTaskID,
  retry,
}: {
  pendingTaskID?: string;
  draftTaskID?: string;
  retry: () => void;
}) {
  return (
    <div className="flex flex-wrap items-center gap-2">
      <Button type="button" size="xs" variant="outline" onClick={retry}>
        Retry previous message
      </Button>
      {pendingTaskID !== draftTaskID && (
        <span className="min-w-0 text-xs text-muted-foreground">
          {pendingTaskID ? (
            <>
              Retry includes Task{" "}
              <code className="break-all">{pendingTaskID}</code>
            </>
          ) : (
            "The attached Task stays with the next message."
          )}
        </span>
      )}
    </div>
  );
}
