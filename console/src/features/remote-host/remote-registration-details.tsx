import { useId, useState } from "react";
import { CopyButton } from "@/components/common/copy-button";
import { Button } from "@/components/ui/button";
import type { RemoteHostRegistration } from "./remote-host-api";

const expiryFormat = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});

export function RemoteRegistrationDetails({
  registration,
  onDismiss,
}: {
  registration: RemoteHostRegistration;
  onDismiss: () => void;
}) {
  const titleId = useId();
  const [revealed, setRevealed] = useState(false);
  return (
    <section
      aria-labelledby={titleId}
      className="space-y-3 rounded-lg border border-border p-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 id={titleId} className="font-medium">
          Install the Agent on {registration.host.name}
        </h3>
        <Button type="button" variant="ghost" size="sm" onClick={onDismiss}>
          Dismiss details
        </Button>
      </div>
      <p className="text-sm text-muted-foreground">
        Run the command on the remote Host. Enter the one-time secret when the
        installer prompts for it.
      </p>
      <div className="space-y-1.5">
        <div className="flex flex-wrap items-center justify-between">
          <span className="text-sm font-medium">Install command</span>
          <CopyButton
            value={registration.install_command}
            label="Copy install command"
          />
        </div>
        <code className="block break-all rounded-md bg-muted p-2 text-sm">
          {registration.install_command}
        </code>
      </div>
      <div className="space-y-1.5">
        <div className="flex flex-wrap items-center gap-2">
          <span className="mr-auto text-sm font-medium">
            Registration secret
          </span>
          <Button
            type="button"
            size="sm"
            variant="ghost"
            onClick={() => setRevealed(!revealed)}
          >
            {revealed ? "Hide secret" : "Show secret"}
          </Button>
          <CopyButton value={registration.secret} label="Copy secret" />
        </div>
        {revealed && (
          <code className="block break-all rounded-md bg-muted p-2 text-sm">
            {registration.secret}
          </code>
        )}
        <p className="text-sm text-muted-foreground">
          Secret expires{" "}
          <time dateTime={registration.expires_at}>
            {expiryFormat.format(new Date(registration.expires_at))}
          </time>
          .
        </p>
      </div>
    </section>
  );
}
