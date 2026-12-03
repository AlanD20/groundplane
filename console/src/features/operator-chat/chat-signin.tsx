import { useId, useState } from "react";
import { KeyRound } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { finishPasskey, startPasskey } from "./api";

export function ChatSignIn({ refresh }: { refresh: () => void }) {
  const [enrolling, setEnrolling] = useState(false);
  const [invitation, setInvitation] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const invitationId = useId();
  const supported =
    window.isSecureContext &&
    typeof PublicKeyCredential !== "undefined" &&
    typeof PublicKeyCredential.parseCreationOptionsFromJSON === "function" &&
    typeof PublicKeyCredential.parseRequestOptionsFromJSON === "function" &&
    typeof PublicKeyCredential.prototype.toJSON === "function";

  async function submit() {
    if (!supported || pending || (enrolling && !invitation.trim())) return;
    const kind = enrolling ? "register" : "login";
    setPending(true);
    setError("");
    try {
      const challenge = await startPasskey(
        kind,
        enrolling ? invitation.trim() : undefined,
      );
      const options: unknown = JSON.parse(challenge.options);
      const credential = enrolling
        ? await navigator.credentials.create({
            publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(
              options as PublicKeyCredentialCreationOptionsJSON,
            ),
          })
        : await navigator.credentials.get({
            publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(
              options as PublicKeyCredentialRequestOptionsJSON,
            ),
          });
      if (!(credential instanceof PublicKeyCredential))
        throw new Error("No passkey was selected.");
      await finishPasskey(kind, challenge.id, credential.toJSON());
      setInvitation("");
    } catch (cause) {
      setError(
        cause instanceof DOMException && cause.name === "NotAllowedError"
          ? "The passkey request was cancelled or timed out."
          : cause instanceof Error
            ? cause.message
            : "Passkey sign-in failed.",
      );
    } finally {
      setPending(false);
      refresh();
    }
  }

  return (
    <div className="mx-auto w-full max-w-3xl space-y-3 p-4 text-sm sm:px-5">
      <h3 className="font-semibold">
        {enrolling ? "Enroll a Groundplane passkey" : "Sign in to Groundplane"}
      </h3>
      {supported ? (
        <form
          className="space-y-3"
          onSubmit={(event) => {
            event.preventDefault();
            void submit();
          }}
        >
          {enrolling ? (
            <div className="space-y-1">
              <Label htmlFor={invitationId}>Enrollment invitation</Label>
              <Input
                id={invitationId}
                value={invitation}
                type="password"
                required
                autoComplete="one-time-code"
                disabled={pending}
                onChange={(event) => setInvitation(event.target.value)}
              />
              <p className="text-xs text-muted-foreground">
                Use the single-use invitation from your Controller
                administrator.
              </p>
            </div>
          ) : (
            <p className="text-muted-foreground">
              Use your enrolled passkey to start an operator session.
            </p>
          )}
          {error && (
            <p
              role="alert"
              className="text-xs text-destructive whitespace-pre-wrap"
            >
              {error}
            </p>
          )}
          <div className="flex flex-wrap gap-2">
            <Button type="submit" size="sm" disabled={pending}>
              <KeyRound aria-hidden />
              {pending
                ? "Waiting for passkey…"
                : enrolling
                  ? "Enroll passkey"
                  : "Sign in with passkey"}
            </Button>
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={pending}
              onClick={() => {
                setEnrolling((value) => !value);
                setInvitation("");
                setError("");
              }}
            >
              {enrolling ? "Back to sign-in" : "Use an invitation"}
            </Button>
          </div>
        </form>
      ) : (
        <p className="text-muted-foreground">
          Passkey sign-in is unavailable in this browser. Use a current browser
          on the private HTTPS Console.
        </p>
      )}
    </div>
  );
}
