import { formatTimestamp } from "@/lib/format-timestamp";
import { useState } from "react";
import { Bell, Send } from "lucide-react";
import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
import {
  ResourceForm,
  ResourceFormFooter,
} from "@/components/common/resource-form";
import { TaskLink } from "@/components/common/task-link";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Switch } from "@/components/ui/switch";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";
import {
  getTaskAlerts,
  setTaskAlerts,
  testTaskAlerts,
  type AlertSettings,
} from "./api";

type Draft = {
  revision: string;
  enabled: boolean;
  consoleURL: string;
  webhook: string;
  clear: boolean;
};

export function TaskAlertSettings({ scope }: { scope: string }) {
  return <ScopedSettings key={scope} scope={scope} />;
}

function ScopedSettings({ scope }: { scope: string }) {
  const [saved, setSaved] = useState<AlertSettings | null>(null);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [editing, setEditing] = useState(false);
  const [removeOpen, setRemoveOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [readError, setReadError] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [testQueued, setTestQueued] = useState<string | null>(null);
  useVisibleRefresh(
    async (signal) => {
      try {
        const value = await getTaskAlerts(scope, signal);
        if (!signal.aborted) {
          setSaved(value);
          setReadError(null);
        }
      } catch (cause) {
        if (!signal.aborted) setReadError(message(cause));
      }
    },
    { key: scope },
  );

  const current =
    draft ??
    (saved
      ? {
          revision: saved.revision,
          enabled: saved.enabled,
          consoleURL: saved.console_url,
          webhook: "",
          clear: false,
        }
      : null);
  const edit = (patch: Partial<Draft>) => {
    if (current) setDraft({ ...current, ...patch });
    setError(null);
    setTestQueued(null);
  };
  async function save() {
    if (!draft || busy) return;
    setBusy(true);
    setError(null);
    try {
      const value = await setTaskAlerts(
        scope,
        {
          expected_revision: draft.revision,
          enabled: draft.enabled,
          console_url: draft.consoleURL.trim(),
          ...(draft.clear
            ? { webhook_url: "" }
            : draft.webhook.trim()
              ? { webhook_url: draft.webhook.trim() }
              : {}),
        },
        newULID(),
      );
      setSaved(value);
      setDraft(null);
      setEditing(false);
      setRemoveOpen(false);
      setTestQueued(null);
    } catch (cause) {
      setError(message(cause));
    } finally {
      setBusy(false);
    }
  }
  async function test() {
    if (!saved || busy || draft) return;
    setBusy(true);
    setError(null);
    try {
      const accepted = await testTaskAlerts(scope, saved.revision, newULID());
      setTestQueued(accepted.notification_id);
    } catch (cause) {
      setError(message(cause));
    } finally {
      setBusy(false);
    }
  }
  const awaitingTest =
    testQueued !== null && testQueued !== saved?.last_notification_id;
  function closeEditor() {
    setEditing(false);
    setDraft(null);
    setError(null);
  }

  return (
    <>
      <SettingsGroup title="Task alerts" icon={Bell}>
        <SettingRow
          label="Alert delivery"
          detail={
            scope === "platform"
              ? "Failure and needs-attention alerts for Tasks without an Environment scope."
              : "Failure and needs-attention alerts for Tasks in this Environment."
          }
          value={
            saved
              ? saved.enabled
                ? "Enabled"
                : "Disabled"
              : readError
                ? "Unavailable"
                : "Loading…"
          }
          action={
            <Button
              size="sm"
              variant="outline"
              aria-label="Edit task alerts"
              aria-expanded={editing}
              disabled={!saved || busy}
              onClick={() => {
                if (editing) return;
                setError(null);
                setEditing(true);
              }}
            >
              Edit
            </Button>
          }
        >
          <ResourceForm
            open={editing}
            onOpenChange={(open) => {
              if (!open && !busy) closeEditor();
            }}
          >
            {current && (
              <form
                aria-label="Edit task alerts"
                className="space-y-4"
                onSubmit={(event) => {
                  event.preventDefault();
                  void save();
                }}
              >
                <fieldset disabled={busy} className="space-y-4">
                  <div className="flex items-center justify-between gap-4">
                    <Label htmlFor={`alerts-enabled-${scope}`}>
                      Discord notifications
                    </Label>
                    <Switch
                      id={`alerts-enabled-${scope}`}
                      checked={current.enabled}
                      onCheckedChange={(enabled) => edit({ enabled })}
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label htmlFor={`alerts-webhook-${scope}`}>
                      Webhook URL
                    </Label>
                    <Input
                      id={`alerts-webhook-${scope}`}
                      type="password"
                      autoComplete="new-password"
                      value={current.webhook}
                      placeholder={
                        saved?.webhook_configured && !current.clear
                          ? "Webhook saved · enter a URL to replace it"
                          : "https://discord.com/api/webhooks/…"
                      }
                      onChange={(event) =>
                        edit({ webhook: event.target.value, clear: false })
                      }
                    />
                    <p className="text-xs text-muted-foreground">
                      Saved encrypted. The existing URL is never returned to the
                      Console.
                    </p>
                  </div>
                  <div className="space-y-1.5">
                    <Label htmlFor={`alerts-console-${scope}`}>
                      Console address for Task links{" "}
                      <span className="text-muted-foreground">(optional)</span>
                    </Label>
                    <Input
                      id={`alerts-console-${scope}`}
                      aria-describedby={`alerts-console-help-${scope}`}
                      value={current.consoleURL}
                      placeholder="https://gp.example.com"
                      onChange={(event) =>
                        edit({ consoleURL: event.target.value })
                      }
                    />
                    <p
                      id={`alerts-console-help-${scope}`}
                      className="text-xs text-muted-foreground"
                    >
                      Use the Groundplane address that recipients can open.
                      Leave this blank to send Discord alerts without a Task
                      link.
                    </p>
                  </div>
                </fieldset>
                {error && (
                  <p role="alert" className="text-sm text-destructive">
                    {error}
                  </p>
                )}
                <ResourceFormFooter>
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={busy}
                    onClick={closeEditor}
                  >
                    Cancel
                  </Button>
                  <Button type="submit" size="sm" disabled={busy || !draft}>
                    {busy ? "Saving…" : "Save alerts"}
                  </Button>
                </ResourceFormFooter>
              </form>
            )}
          </ResourceForm>
        </SettingRow>
        <SettingRow
          label="Webhook URL"
          detail="Encrypted destination for Discord notifications."
          value={
            saved
              ? saved.webhook_configured
                ? "Webhook configured"
                : "Not configured"
              : "—"
          }
          action={
            saved?.webhook_configured && (
              <Button
                size="sm"
                variant="outline"
                aria-label="Review webhook removal"
                disabled={editing || busy}
                onClick={() => {
                  edit({ clear: true, webhook: "", enabled: false });
                  setRemoveOpen(true);
                }}
              >
                Review removal
              </Button>
            )
          }
        />
        <SettingRow
          label="Console URL"
          detail="Base address for links in Task notifications."
          value={saved ? saved.console_url || "Not set" : "—"}
        />
        <SettingRow
          label="Test notification"
          detail="Check the configured webhook delivery."
          value={
            <div role="status">
              {awaitingTest
                ? "Test queued · waiting for Discord"
                : saved?.delivery_state === "never"
                  ? "No delivery yet"
                  : saved
                    ? `Last delivery: ${saved.delivery_state}`
                    : ""}
              {saved?.last_attempt_at && (
                <span className="ml-2">
                  {formatTimestamp(saved.last_attempt_at, "Not recorded", {
                    seconds: true,
                  })}
                </span>
              )}
              {saved?.last_task_id && (
                <span className="ml-2">
                  <TaskLink taskId={saved.last_task_id}>Open Task</TaskLink>
                </span>
              )}
            </div>
          }
          action={
            <Button
              variant="outline"
              size="sm"
              disabled={
                busy || editing || removeOpen || !saved?.enabled || awaitingTest
              }
              onClick={() => void test()}
            >
              <Send className="size-3.5" /> Send test
            </Button>
          }
        />
        {readError && (
          <p role="alert" className="px-4 py-3 text-sm text-destructive">
            {readError}
          </p>
        )}
        {saved?.last_error && (
          <p className="px-4 py-3 text-sm text-destructive">
            {saved.last_error}
          </p>
        )}
        {error && !editing && !removeOpen && (
          <p role="alert" className="px-4 py-3 text-sm text-destructive">
            {error}
          </p>
        )}
      </SettingsGroup>
      <Dialog
        open={removeOpen}
        onOpenChange={(open) => {
          if (busy) return;
          if (!open) closeEditor();
          setRemoveOpen(open);
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Remove Discord webhook</DialogTitle>
            <DialogDescription>
              Removing the saved webhook disables Discord notifications for this
              scope.
            </DialogDescription>
          </DialogHeader>
          {error && (
            <p role="alert" className="text-sm text-destructive">
              {error}
            </p>
          )}
          <DialogFooter>
            <Button
              size="sm"
              variant="outline"
              disabled={busy}
              onClick={() => {
                closeEditor();
                setRemoveOpen(false);
              }}
            >
              Cancel
            </Button>
            <Button
              size="sm"
              variant="destructive"
              disabled={busy || !draft}
              onClick={() => void save()}
            >
              {busy ? "Removing…" : "Remove webhook"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </>
  );
}

function message(cause: unknown) {
  return cause instanceof Error
    ? cause.message
    : "Unable to update Task alerts.";
}
