import { useEffect, useId, useRef, useState } from "react";
import { KeyRound } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { finishPasskey, signInWithPIN, startPasskey } from "./api";

const pinPattern = "[0-9]{8,12}";
const validPIN = /^[0-9]{8,12}$/;

function supportsPasskeys() {
  return (
    window.isSecureContext &&
    typeof PublicKeyCredential !== "undefined" &&
    typeof PublicKeyCredential.parseCreationOptionsFromJSON === "function" &&
    typeof PublicKeyCredential.parseRequestOptionsFromJSON === "function" &&
    typeof PublicKeyCredential.prototype.toJSON === "function"
  );
}

async function signInWithPasskey(invitation?: string) {
  const kind = invitation === undefined ? "login" : "register";
  const challenge = await startPasskey(kind, invitation);
  const options = JSON.parse(challenge.options);
  const credential =
    kind === "register"
      ? await navigator.credentials.create({
          publicKey: PublicKeyCredential.parseCreationOptionsFromJSON(options),
        })
      : await navigator.credentials.get({
          publicKey: PublicKeyCredential.parseRequestOptionsFromJSON(options),
        });
  if (!(credential instanceof PublicKeyCredential))
    throw new Error("No passkey was selected.");
  await finishPasskey(kind, challenge.id, credential.toJSON());
}

export function ChatSignIn({
  refresh,
  offeredInvitation,
  clearOfferedInvitation,
}: {
  refresh: () => void;
  offeredInvitation?: string;
  clearOfferedInvitation: () => void;
}) {
  const id = useId();
  const [method, setMethod] = useState<"pin" | "passkey">("pin");
  const [enrolling, setEnrolling] = useState(Boolean(offeredInvitation));
  const [invitation, setInvitation] = useState(offeredInvitation ?? "");
  const [pin, setPIN] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const inviteField = useRef<HTMLInputElement>(null);
  const pinField = useRef<HTMLInputElement>(null);
  const submitButton = useRef<HTMLButtonElement>(null);
  const methodButton = useRef<HTMLButtonElement>(null);
  const usePIN = method === "pin";
  const available = usePIN || supportsPasskeys();
  const methodLabels = usePIN
    ? {
        login: "Sign in with PIN",
        enroll: "Create PIN and sign in",
        pending: "Signing in…",
      }
    : {
        login: "Sign in with passkey",
        enroll: "Enroll passkey",
        pending: "Waiting for passkey…",
      };

  useEffect(() => {
    if (!offeredInvitation) return;
    setMethod("pin");
    setEnrolling(true);
    setInvitation(offeredInvitation);
    setPIN("");
    setError("");
  }, [offeredInvitation]);

  useEffect(() => {
    const first =
      enrolling && (!offeredInvitation || !usePIN)
        ? inviteField.current
        : pinField.current;
    (first ?? submitButton.current ?? methodButton.current)?.focus();
  }, [usePIN, enrolling, offeredInvitation]);

  function changeMethod() {
    setMethod(usePIN ? "passkey" : "pin");
    setPIN("");
    setError("");
  }

  function changeEnrollment() {
    setEnrolling(!enrolling);
    setInvitation("");
    if (offeredInvitation) clearOfferedInvitation();
    setPIN("");
    setError("");
  }

  async function submit() {
    const invite = enrolling ? invitation.trim() : undefined;
    if (pending || !available || (enrolling && !invite)) return;
    if (usePIN && !validPIN.test(pin)) {
      setError("Enter 8–12 digits.");
      return;
    }

    setPending(true);
    setError("");
    try {
      if (usePIN) await signInWithPIN(pin, invite);
      else await signInWithPasskey(invite);
      setInvitation("");
      clearOfferedInvitation();
    } catch (cause) {
      setError(
        cause instanceof DOMException && cause.name === "NotAllowedError"
          ? "The passkey request was cancelled or timed out."
          : cause instanceof Error
            ? cause.message
            : "Sign-in failed.",
      );
    } finally {
      setPIN("");
      setPending(false);
      refresh();
    }
  }

  return (
    <div className="min-h-0 overflow-y-auto">
      <div className="mx-auto w-full max-w-3xl space-y-3 p-4 text-sm sm:px-5">
        <h3 className="font-semibold">
          {enrolling ? "Set up AI Chat on this browser" : "Sign in to AI Chat"}
        </h3>
        {available ? (
          <form
            className="max-w-sm space-y-3"
            onSubmit={(event) => {
              event.preventDefault();
              void submit();
            }}
          >
            {enrolling && (
              <div className="space-y-1">
                <Label htmlFor={`${id}-invitation`}>
                  Enrollment invitation
                </Label>
                <Input
                  id={`${id}-invitation`}
                  ref={inviteField}
                  value={invitation}
                  type="password"
                  required
                  autoComplete="off"
                  disabled={pending}
                  aria-describedby={`${id}-invitation-help`}
                  onChange={(event) => {
                    if (offeredInvitation) clearOfferedInvitation();
                    setInvitation(event.target.value);
                  }}
                />
                <p
                  id={`${id}-invitation-help`}
                  className="text-xs text-muted-foreground"
                >
                  {offeredInvitation
                    ? "The invitation was filled in from your link."
                    : "Get a single-use invitation from your Controller administrator."}
                </p>
              </div>
            )}
            {usePIN ? (
              <div className="space-y-1">
                <Label htmlFor={`${id}-pin`}>
                  {enrolling ? "Create a PIN" : "PIN"}
                </Label>
                <Input
                  id={`${id}-pin`}
                  ref={pinField}
                  value={pin}
                  type="password"
                  inputMode="numeric"
                  autoComplete={enrolling ? "new-password" : "current-password"}
                  pattern={pinPattern}
                  maxLength={12}
                  required
                  disabled={pending}
                  aria-describedby={`${id}-pin-help`}
                  onChange={(event) => setPIN(event.target.value)}
                />
                <p
                  id={`${id}-pin-help`}
                  className="text-xs text-muted-foreground"
                >
                  {enrolling
                    ? "Use 8–12 digits to sign in on this browser."
                    : "Enter the 8–12 digit PIN you set up on this browser."}
                </p>
              </div>
            ) : !enrolling ? (
              <p className="text-muted-foreground">
                Use your enrolled passkey to sign in.
              </p>
            ) : null}
            {error && (
              <p
                role="alert"
                className="text-xs text-destructive whitespace-pre-wrap"
              >
                {error}
              </p>
            )}
            <Button
              ref={submitButton}
              type="submit"
              size="sm"
              disabled={pending}
            >
              <KeyRound aria-hidden />
              {
                methodLabels[
                  pending ? "pending" : enrolling ? "enroll" : "login"
                ]
              }
            </Button>
          </form>
        ) : (
          <p className="text-muted-foreground">
            Passkeys are unavailable in this browser.
          </p>
        )}
        <div className="flex flex-wrap gap-2">
          {available && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={pending}
              onClick={changeEnrollment}
            >
              {enrolling ? "Back to sign-in" : "Use an invitation"}
            </Button>
          )}
          <Button
            ref={methodButton}
            type="button"
            size="sm"
            variant="ghost"
            disabled={pending}
            onClick={changeMethod}
          >
            {usePIN ? "Use a passkey" : "Use a PIN"}
          </Button>
        </div>
      </div>
    </div>
  );
}
