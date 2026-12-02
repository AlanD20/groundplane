import {
  useEffect,
  useId,
  useImperativeHandle,
  useRef,
  useState,
  type FormEvent,
  type Ref,
} from "react";
import { CreationButton } from "@/components/common/creation-button";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";
import { RemoteImageFetch } from "./remote-image-fetch";
import { RemoteHostFacts } from "./remote-host-facts";
import { RemoteHostTable } from "./remote-host-table";
import { RemoteRegistrationDetails } from "./remote-registration-details";
import {
  cancelRemoteRegistration,
  createRemoteHost,
  issueRemoteRegistration,
  isRemoteEnrollmentUnavailable,
  listRemoteHosts,
  readRemoteHost,
  removeRemoteHost,
  revealRemoteRegistration,
  revokeRemoteEnrollment,
  type RemoteHost,
  type RemoteHostPage,
  type RemoteHostRegistration,
} from "./remote-host-api";

const failureClass =
  "rounded-lg border border-destructive/30 bg-destructive/5 p-3 text-sm text-destructive";
type Edit =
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

function explainError(cause: unknown) {
  if (cause instanceof ControllerRequestError && cause.status === 404)
    return "The resource was not found. Check whether this Controller supports Remote Host enrollment.";
  return cause instanceof Error
    ? cause.message
    : "The request could not be completed.";
}

export type EnrollmentAvailability =
  "loading" | "available" | "unconfigured" | "unavailable";
export type RemoteHostsPanelActions = {
  openRegistration: () => void;
  refresh: () => void;
};

export function RemoteHostsPanel({
  ref,
  onAvailabilityChange,
  onOpenSetup,
  onPrepare,
  initialSelectedId,
}: {
  ref?: Ref<RemoteHostsPanelActions>;
  onAvailabilityChange: (availability: EnrollmentAvailability) => void;
  onOpenSetup: () => void;
  onPrepare?: () => Promise<void>;
  initialSelectedId?: string;
}) {
  const inputId = useId();
  const registerInput = useRef<HTMLInputElement>(null);
  const [cursors, setCursors] = useState([""]);
  const cursor = cursors[cursors.length - 1];
  const [page, setPage] = useState<{
    cursor: string;
    result: RemoteHostPage;
  }>();
  const [selectedId, setSelectedId] = useState(initialSelectedId);
  const [selected, setSelected] = useState<RemoteHost>();
  const [status, setStatus] = useState("");
  const [listError, setListError] = useState("");
  const [unconfigured, setUnconfigured] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [mutationError, setMutationError] = useState("");
  const [retry, setRetry] = useState(0);
  const [edit, setEdit] = useState<Edit>();
  const [input, setInput] = useState("");
  const [registration, setRegistration] = useState<RemoteHostRegistration>();
  const [working, setWorking] = useState(false);
  const [revealing, setRevealing] = useState(false);
  const busy = useRef(false);
  const mutationRevision = useRef(0);
  const intent = useRef<{ fingerprint: string; key: string }>(undefined);
  const currentPage = page?.cursor === cursor ? page.result : undefined;
  const host = selected?.id === selectedId ? selected : undefined;
  const nextCursor = currentPage?.next_cursor;
  const registering = edit?.kind === "register";
  const preparingFirstRegistration =
    registering && (Boolean(onPrepare) || working);

  useImperativeHandle(ref, () => ({
    refresh: () => setRetry((value) => value + 1),
    openRegistration() {
      if (busy.current || (unconfigured && !onPrepare)) return;
      if (registering) registerInput.current?.focus();
      else startEdit({ kind: "register" });
    },
  }));

  useEffect(() => {
    if (registering) registerInput.current?.focus();
  }, [registering]);

  useEffect(() => {
    if (!registration) return;
    const expiry = Date.parse(registration.expires_at);
    const timer = setTimeout(
      () =>
        setRegistration((current) =>
          current === registration ? undefined : current,
        ),
      Number.isFinite(expiry) ? Math.max(0, expiry - Date.now()) : 0,
    );
    return () => clearTimeout(timer);
  }, [registration]);

  useVisibleRefresh(
    async (signal) => {
      const revision = mutationRevision.current;
      try {
        const result = await listRemoteHosts(cursor, signal);
        if (signal.aborted || revision !== mutationRevision.current) return;
        setPage({ cursor, result });
        setListError("");
        setUnconfigured(false);
        onAvailabilityChange("available");
      } catch (cause) {
        if (signal.aborted || revision !== mutationRevision.current) return;
        const missingConfig = isRemoteEnrollmentUnavailable(cause);
        setUnconfigured(missingConfig);
        onAvailabilityChange(missingConfig ? "unconfigured" : "unavailable");
        setListError(missingConfig ? "" : explainError(cause));
      }
    },
    { key: `${cursor}:${retry}` },
  );

  useVisibleRefresh(
    async (signal) => {
      if (!selectedId || busy.current) return;
      const revision = mutationRevision.current;
      try {
        const result = await readRemoteHost(selectedId, signal);
        if (signal.aborted || revision !== mutationRevision.current) return;
        setSelected(result);
        setRegistration((current) =>
          current?.host.id === result.id &&
          (result.state !== "unenrolled" ||
            result.registration?.id !== current.registration_id)
            ? undefined
            : current,
        );
        setDetailError("");
      } catch (cause) {
        if (!signal.aborted && revision === mutationRevision.current)
          setDetailError(explainError(cause));
      }
    },
    {
      enabled: Boolean(selectedId) && !working,
      key: `${selectedId ?? ""}:${retry}`,
    },
  );

  function startEdit(next?: Edit) {
    setEdit(next);
    setInput("");
    setMutationError("");
    setStatus("");
  }

  function select(id?: string) {
    startEdit();
    setDetailError("");
    setSelectedId(id);
  }

  function mutationKey(action: Edit, value = "") {
    const fingerprint = JSON.stringify([
      action.kind,
      "host" in action ? action.host.id : "",
      "host" in action ? action.host.generation : 0,
      action.kind === "cancel" ? action.registrationId : "",
      value,
    ]);
    if (intent.current?.fingerprint !== fingerprint) {
      intent.current = { fingerprint, key: newULID() };
    }
    return intent.current.key;
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!edit || busy.current) return;
    if ("host" in edit && !Number.isSafeInteger(edit.host.generation)) {
      setMutationError(
        "The enrollment generation is outside the Console's supported range.",
      );
      return;
    }
    const value = input.trim();
    if (edit.kind === "register" && !value) return;
    busy.current = true;
    mutationRevision.current += 1;
    setWorking(true);
    setMutationError("");
    try {
      let action = edit;
      if (edit.kind === "register") {
        if (onPrepare) {
          await onPrepare();
          setUnconfigured(false);
          setListError("");
          setRetry((value) => value + 1);
        }
        const registered = await createRemoteHost(
          value,
          mutationKey(edit, value),
        );
        setSelectedId(registered.id);
        setSelected(registered);
        setRegistration(undefined);
        setStatus(`${registered.name} registered.`);
        action = { kind: "issue", host: registered };
        setEdit(action);
        setInput("");
      }
      const key = mutationKey(action);
      if (action.kind === "issue") {
        const issued = await issueRemoteRegistration(action.host, key);
        setSelected(issued.host);
        setRegistration(issued);
        setStatus("");
      } else if (action.kind === "cancel") {
        await cancelRemoteRegistration(
          action.host.id,
          action.registrationId,
          key,
        );
        setRegistration(undefined);
        setSelected(undefined);
        setStatus("Registration cancelled.");
      } else if (action.kind === "remove") {
        await removeRemoteHost(action.host.id, key);
        mutationRevision.current += 1;
        setPage(
          (current) =>
            current && {
              ...current,
              result: {
                ...current.result,
              items: (current.result.items ?? []).filter(
                  (item) => item.id !== action.host.id,
                ),
              },
            },
        );
        setSelectedId(undefined);
        setSelected(undefined);
        setRegistration(undefined);
        setStatus("Registration removed.");
      } else if (action.kind === "revoke") {
        await revokeRemoteEnrollment(action.host, key);
        setSelected(undefined);
        setRegistration(undefined);
        setStatus(
          `Agent enrollment generation ${action.host.generation} revoked.`,
        );
      }
      intent.current = undefined;
      setEdit(undefined);
      setInput("");
      setRetry((value) => value + 1);
    } catch (cause) {
      setMutationError(explainError(cause));
    } finally {
      busy.current = false;
      setWorking(false);
    }
  }

  async function reveal(hostId: string, registrationId: string) {
    if (busy.current) return;
    busy.current = true;
    mutationRevision.current += 1;
    setWorking(true);
    setRevealing(true);
    setMutationError("");
    try {
      const details = await revealRemoteRegistration(hostId, registrationId);
      setSelected(details.host);
      setRegistration(details);
    } catch (cause) {
      setMutationError(explainError(cause));
    } finally {
      busy.current = false;
      setRevealing(false);
      setWorking(false);
    }
  }

  const currentRegistration =
    registration?.host.id === host?.id &&
    registration?.registration_id === host?.registration?.id &&
    host?.state === "unenrolled"
      ? registration
      : undefined;
  const canIssue = host?.state === "unenrolled" && !host.registration;
  const canRemove = host?.state === "unenrolled" && host.generation === 0;
  const pending = host?.state !== "enrolled" ? host?.registration : undefined;
  if (unconfigured && !edit && !currentRegistration) {
    return (
      <ResourcePanel
        title="Registrations"
        actions={
          <Button type="button" variant="outline" onClick={onOpenSetup}>
            Open remote setup
          </Button>
        }
      >
        <p className="text-sm font-medium">
          Remote enrollment is not configured
        </p>
        <p className="text-sm text-muted-foreground">
          Configure the Controller’s private Agent runtime and registration
          listeners to enroll Agents on other hosts.
        </p>
      </ResourcePanel>
    );
  }
  return (
    <ResourcePanel title="Registrations">
      {currentRegistration && (
        <RemoteRegistrationDetails
          key={currentRegistration.registration_id}
          registration={currentRegistration}
          onDismiss={() => setRegistration(undefined)}
        />
      )}
      {listError && !preparingFirstRegistration && (
        <div role="alert" className={failureClass}>
          <p>{listError}</p>
          <Button
            type="button"
            variant="link"
            onClick={() => setRetry((value) => value + 1)}
          >
            Retry
          </Button>
        </div>
      )}
      {!currentPage && !listError && !preparingFirstRegistration && (
        <p role="status" className="text-sm text-muted-foreground">
          Loading Remote Hosts…
        </p>
      )}
      {currentPage && !(currentPage.items?.length ?? 0) && (
        <p className="text-sm text-muted-foreground">
          No Remote Hosts registered.
        </p>
      )}
      <RemoteHostTable
        rows={currentPage?.items ?? []}
        selectedId={selectedId}
        working={working}
        pageNumber={cursors.length}
        nextCursor={nextCursor}
        select={select}
        previous={() => setCursors((value) => value.slice(0, -1))}
        next={() => {
          if (nextCursor) setCursors((value) => [...value, nextCursor]);
        }}
      />
      {selectedId && !host && !detailError && (
        <p role="status" className="text-sm text-muted-foreground">
          Loading Host enrollment…
        </p>
      )}
      {detailError && (
        <p role="alert" className={failureClass}>
          {detailError}
        </p>
      )}
      {host && (
        <section
          aria-label={`${host.name} enrollment`}
          className="space-y-3 rounded-lg border border-border p-4"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <h3 className="font-medium">{host.name}</h3>
            <div className="flex flex-wrap gap-2">
              {pending &&
                host.state === "unenrolled" &&
                !currentRegistration && (
                  <Button
                    type="button"
                    variant="outline"
                    size="sm"
                    disabled={working || Boolean(detailError)}
                    onClick={() => void reveal(host.id, pending.id)}
                  >
                    {revealing
                      ? "Loading install details…"
                      : "Show install details"}
                  </Button>
                )}
              {canIssue && (
                <CreationButton
                  variant="outline"
                  size="sm"
                  active={edit?.kind === "issue"}
                  disabled={working || Boolean(detailError)}
                  onOpenChange={(open) =>
                    startEdit(open ? { kind: "issue", host } : undefined)
                  }
                >
                  Issue registration
                </CreationButton>
              )}
              {canRemove && (
                <CreationButton
                  variant="outline"
                  size="sm"
                  active={edit?.kind === "remove"}
                  disabled={working || Boolean(detailError)}
                  onOpenChange={(open) =>
                    startEdit(open ? { kind: "remove", host } : undefined)
                  }
                >
                  Remove registration
                </CreationButton>
              )}
              {pending && !canRemove && (
                <CreationButton
                  variant="outline"
                  size="sm"
                  active={edit?.kind === "cancel"}
                  disabled={working || Boolean(detailError)}
                  onOpenChange={(open) =>
                    startEdit(
                      open
                        ? { kind: "cancel", host, registrationId: pending.id }
                        : undefined,
                    )
                  }
                >
                  Cancel registration
                </CreationButton>
              )}
              {host.state !== "unenrolled" && (
                <CreationButton
                  variant="outline"
                  size="sm"
                  active={edit?.kind === "revoke"}
                  disabled={working || Boolean(detailError)}
                  onOpenChange={(open) =>
                    startEdit(open ? { kind: "revoke", host } : undefined)
                  }
                >
                  Revoke enrollment
                </CreationButton>
              )}
            </div>
          </div>
          {pending && host.state === "unenrolled" && !currentRegistration && (
            <p className="text-sm text-muted-foreground">
              Copy and run the enrollment command on {host.name} before the
              registration expires.
            </p>
          )}
          <RemoteHostFacts host={host} />
          {host.state === "enrolled" && (
            <RemoteImageFetch
              key={host.id}
              hostId={host.id}
              disabled={working || Boolean(detailError)}
            />
          )}
        </section>
      )}
      {edit && (
        <form
          aria-label={submitLabels[edit.kind]}
          className="space-y-3 rounded-lg border border-border p-4"
          onSubmit={submit}
        >
          {edit.kind === "register" && (
            <div className="max-w-lg space-y-1.5">
              {onPrepare && (
                <p className="text-sm text-muted-foreground">
                  The Controller will enable remote registration before issuing
                  the command.
                </p>
              )}
              <Label htmlFor={inputId}>Host name</Label>
              <Input
                ref={registerInput}
                id={inputId}
                value={input}
                disabled={working}
                onChange={(event) => setInput(event.target.value)}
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
              Cancel the pending registration for {edit.host.name}. Its secret
              will stop working.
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
              Revoke generation {edit.host.generation} for {edit.host.name}.
              This Agent will lose access to its Controller enrollment.
            </p>
          )}
          <div className="flex flex-wrap justify-end gap-2">
            <Button
              type="button"
              variant="outline"
              disabled={working}
              onClick={() => startEdit()}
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
              disabled={
                working ||
                (edit.kind === "register" &&
                  (!input.trim() ||
                    (!onPrepare && (!currentPage || Boolean(listError)))))
              }
            >
              {working && registering
                ? "Preparing registration…"
                : working
                  ? "Submitting…"
                  : submitLabels[edit.kind]}
            </Button>
          </div>
        </form>
      )}
      {mutationError && (
        <p role="alert" className={failureClass}>
          {mutationError}
        </p>
      )}
      {status && (
        <p role="status" className="text-sm">
          {status}
        </p>
      )}
    </ResourcePanel>
  );
}
