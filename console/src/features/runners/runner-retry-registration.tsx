import { useState } from "react";
import { RotateCcw } from "lucide-react";
import { useStore } from "@/lib/store";
import type { Runner } from "@/lib/types";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  ResourceForm as Dialog,
  ResourceFormDescription as DialogDescription,
  ResourceFormFooter as DialogFooter,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
} from "@/components/common/resource-form";

export function RunnerRetryRegistration({
  runner,
  onAccepted,
}: {
  runner: Runner;
  onAccepted: (taskId: string) => void;
}) {
  const store = useStore();
  const [retrying, setRetrying] = useState(false);
  const [retryToken, setRetryToken] = useState("");
  const [retryError, setRetryError] = useState<string | null>(null);
  const [submittingRetry, setSubmittingRetry] = useState(false);
  if (!retrying && runner.lifecycle !== "failed") return null;

  return (
    <>
      <Button
        type="button"
        variant="outline"
        size="sm"
        disabled={retrying}
        aria-expanded={retrying}
        onClick={() => {
          setRetryToken("");
          setRetryError(null);
          setRetrying(true);
        }}
      >
        <RotateCcw /> Retry registration
      </Button>
      <Dialog
        open={retrying}
        onOpenChange={(open) => {
          if (!open && !submittingRetry) {
            setRetrying(false);
            setRetryToken("");
          }
        }}
      >
        <DialogHeader>
          <DialogTitle>Retry Runner creation</DialogTitle>
          <DialogDescription>
            Enter a fresh GitHub registration token.
          </DialogDescription>
        </DialogHeader>
        <form
          className="space-y-4"
          onSubmit={(event) => {
            event.preventDefault();
            if (!retrying || !retryToken || submittingRetry) return;
            void (async () => {
              setSubmittingRetry(true);
              setRetryError(null);
              try {
                const taskId = await store.retryRunner(runner.id, retryToken);
                onAccepted(taskId);
                setRetryToken("");
                setRetrying(false);
                await store.refreshRunners(runner.tenantId);
              } catch (error) {
                setRetryError(
                  error instanceof Error
                    ? error.message
                    : "Unable to retry Runner",
                );
              } finally {
                setSubmittingRetry(false);
              }
            })();
          }}
        >
          <div className="space-y-2">
            <Label htmlFor="runner-retry-token">Fresh registration token</Label>
            <Input
              id="runner-retry-token"
              type="password"
              autoComplete="off"
              value={retryToken}
              onChange={(event) => setRetryToken(event.target.value)}
              autoFocus
            />
            {retryError && (
              <p className="text-sm text-destructive">{retryError}</p>
            )}
          </div>
          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              disabled={submittingRetry}
              onClick={() => {
                setRetrying(false);
                setRetryToken("");
              }}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={submittingRetry || !retryToken}>
              {submittingRetry ? "Dispatching..." : "Retry Runner"}
            </Button>
          </DialogFooter>
        </form>
      </Dialog>
    </>
  );
}
