import type { FormEvent, Ref } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import type { RemoteHost } from "./remote-host-api";

export type RegistrationEdit =
  | { kind: "register" }
  | { kind: "issue" | "remove" | "revoke"; host: RemoteHost }
  | { kind: "cancel"; host: RemoteHost; registrationId: string };

const submitLabels = {
  register: "Get install command",
  issue: "Issue registration",
  cancel: "Cancel registration",
  remove: "Remove registration",
  revoke: "Revoke enrollment",
};

export function RegistrationForm({
  edit,
  inputId,
  registerInput,
  input,
  working,
  preparing,
  disabled,
  onInput,
  onClose,
  onSubmit,
}: {
  edit: RegistrationEdit;
  inputId: string;
  registerInput: Ref<HTMLInputElement>;
  input: string;
  working: boolean;
  preparing: boolean;
  disabled: boolean;
  onInput: (value: string) => void;
  onClose: () => void;
  onSubmit: (event: FormEvent<HTMLFormElement>) => void;
}) {
  return (
    <form
      aria-label={submitLabels[edit.kind]}
      className="space-y-3 rounded-lg border border-border p-4"
      onSubmit={onSubmit}
    >
      {edit.kind === "register" && (
        <div className="max-w-lg space-y-1.5">
          <h2 className="mb-2 text-sm font-semibold">Register Agent</h2>
          {preparing && (
            <p className="text-sm text-muted-foreground">
              The Controller will enable remote registration before issuing the
              command.
            </p>
          )}
          <Label htmlFor={inputId}>Host name</Label>
          <Input
            ref={registerInput}
            id={inputId}
            value={input}
            disabled={working}
            onChange={(event) => onInput(event.target.value)}
            maxLength={253}
            required
          />
        </div>
      )}
      {edit.kind === "issue" && (
        <p className="text-sm">
          Create a one-time registration secret and install command for{" "}
          {edit.host.name}.
        </p>
      )}
      {edit.kind === "cancel" && (
        <p className="text-sm">
          Cancel the pending registration for {edit.host.name}. Its secret will
          stop working.
        </p>
      )}
      {edit.kind === "remove" && (
        <p className="text-sm">
          Remove {edit.host.name} from Registrations. Any pending enrollment
          command for this host will stop working.
        </p>
      )}
      {edit.kind === "revoke" && (
        <p className="text-sm">
          Revoke generation {edit.host.generation} for {edit.host.name}. This
          Agent will lose access to its Controller enrollment.
        </p>
      )}
      <div className="flex flex-wrap justify-end gap-2">
        <Button
          type="button"
          variant="outline"
          disabled={working}
          onClick={onClose}
        >
          Close
        </Button>
        <Button
          type="submit"
          variant={
            edit.kind === "revoke" ||
            edit.kind === "cancel" ||
            edit.kind === "remove"
              ? "destructive"
              : "default"
          }
          disabled={working || disabled}
        >
          {working && edit.kind === "register"
            ? "Preparing registration…"
            : working
              ? "Submitting…"
              : submitLabels[edit.kind]}
        </Button>
      </div>
    </form>
  );
}
