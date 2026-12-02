import {
  useEffect,
  useId,
  useImperativeHandle,
  useRef,
  useState,
  type FormEvent,
  type Ref,
} from "react";
import { ChevronLeft, ChevronRight } from "lucide-react";
import { CreationButton } from "@/components/common/creation-button";
import { ResourcePanel } from "@/components/common/resource-panel";
import { ResourceTable } from "@/components/common/resource-table";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";
import { RemoteImageFetch } from "./remote-image-fetch";
import { RemoteRegistrationDetails } from "./remote-registration-details";
import {
  cancelRemoteRegistration,
  createRemoteHost,
  issueRemoteRegistration,
  listRemoteHosts,
  readRemoteHost,
  revokeRemoteEnrollment,
  type RemoteHost,
  type RemoteHostPage,
  type RemoteHostRegistration,
} from "./remote-host-api";

const failureClass =
  "rounded-lg border border-destructive/30 bg-destructive/5 p-3 text-sm text-destructive";
const formatDate = new Intl.DateTimeFormat(undefined, {
  dateStyle: "medium",
  timeStyle: "short",
});
type Edit =
  | { kind: "register" }
  | { kind: "issue" | "revoke"; host: RemoteHost }
  | { kind: "cancel"; host: RemoteHost; registrationId: string };

const submitLabels = {
  register: "Get install command",
  issue: "Issue registration",
  cancel: "Cancel registration",
  revoke: "Revoke enrollment",
};

function enrollmentStatus(host: RemoteHost) {
  if (host.state === "enrolled") {
    return host.connected ? "Connected" : "Enrolled · offline";
  }
  if (host.state === "enrolling") return "Waiting for Agent";
  if (host.registration) return "Registration issued";
  return "Unenrolled";
}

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
  initialSelectedId,
}: {
  ref?: Ref<RemoteHostsPanelActions>;
  onAvailabilityChange: (availability: EnrollmentAvailability) => void;
  onOpenSetup: () => void;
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
  const busy = useRef(false);
  const intent = useRef<{ fingerprint: string; key: string }>(undefined);
  const currentPage = page?.cursor === cursor ? page.result : undefined;
  const host = selected?.id === selectedId ? selected : undefined;
  const nextCursor = currentPage?.next_cursor;
  const registering = edit?.kind === "register";

  useImperativeHandle(ref, () => ({
    refresh() {
      setRetry((value) => value + 1);
    },
    openRegistration() {
      if (busy.current || unconfigured) return;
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
      try {
        const result = await listRemoteHosts(cursor, signal);
        if (signal.aborted) return;
        setPage({ cursor, result });
        setListError("");
        setUnconfigured(false);
        onAvailabilityChange("available");
      } catch (cause) {
        if (signal.aborted) return;
        const missingConfig =
          cause instanceof ControllerRequestError &&
          cause.status === 503 &&
          cause.detail === "Remote Host enrollment is unavailable";
        setUnconfigured(missingConfig);
        onAvailabilityChange(missingConfig ? "unconfigured" : "unavailable");
        setListError(missingConfig ? "" : explainError(cause));
      }
    },
    { key: `${cursor}:${retry}` },
  );

  useVisibleRefresh(
    async (signal) => {
      if (!selectedId) return;
      try {
        const result = await readRemoteHost(selectedId, signal);
        if (signal.aborted) return;
        setSelected(result);
        setRegistration((current) =>
          current?.host.id === result.id &&
          (result.state === "enrolled" ||
            result.registration?.id !== current.registration_id)
            ? undefined
            : current,
        );
        setDetailError("");
      } catch (cause) {
        if (!signal.aborted) setDetailError(explainError(cause));
      }
    },
    { enabled: Boolean(selectedId), key: `${selectedId ?? ""}:${retry}` },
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
    setRegistration(undefined);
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
    setWorking(true);
    setMutationError("");
    try {
      let action = edit;
      if (edit.kind === "register") {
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
        setStatus("Registration issued.");
      } else if (action.kind === "cancel") {
        await cancelRemoteRegistration(
          action.host.id,
          action.registrationId,
          key,
        );
        setRegistration(undefined);
        setSelected(undefined);
        setStatus("Registration cancelled.");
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

  const currentRegistration =
    registration?.host.id === host?.id &&
    registration?.registration_id === host?.registration?.id &&
    host?.state !== "enrolled"
      ? registration
      : undefined;
  const canIssue = host?.state === "unenrolled" && !host.registration;
  const pending = host?.state !== "enrolled" ? host?.registration : undefined;
  if (unconfigured) {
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
      {listError && (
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
      {!currentPage && !listError && (
        <p role="status" className="text-sm text-muted-foreground">
          Loading Remote Hosts…
        </p>
      )}
      {currentPage && !(currentPage.items?.length ?? 0) && (
        <p className="text-sm text-muted-foreground">
          No Remote Hosts registered.
        </p>
      )}
      {Boolean(currentPage?.items?.length) && (
        <ResourceTable>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Host</TableHead>
                <TableHead>Enrollment</TableHead>
                <TableHead>Generation</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {currentPage?.items?.map((row) => (
                <TableRow
                  key={row.id}
                  className={selectedId === row.id ? "bg-muted" : undefined}
                >
                  <TableCell>
                    <Button
                      type="button"
                      variant="link"
                      className="h-auto p-0"
                      aria-expanded={selectedId === row.id}
                      disabled={working}
                      onClick={() =>
                        select(selectedId === row.id ? undefined : row.id)
                      }
                    >
                      {row.name}
                    </Button>
                  </TableCell>
                  <TableCell>{enrollmentStatus(row)}</TableCell>
                  <TableCell className="tabular-nums">
                    {row.generation}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </ResourceTable>
      )}
      {(cursors.length > 1 || nextCursor) && (
        <nav
          aria-label="Remote Host pages"
          className="flex items-center gap-2 text-sm text-muted-foreground"
        >
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Previous page"
            disabled={working || cursors.length < 2}
            onClick={() => setCursors((value) => value.slice(0, -1))}
          >
            <ChevronLeft aria-hidden />
          </Button>
          <span>Page {cursors.length}</span>
          <Button
            type="button"
            variant="outline"
            size="icon"
            aria-label="Next page"
            disabled={working || !nextCursor}
            onClick={() => {
              if (nextCursor) setCursors((value) => [...value, nextCursor]);
            }}
          >
            <ChevronRight aria-hidden />
          </Button>
        </nav>
      )}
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
              {pending && (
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
          <dl className="grid gap-3 text-sm sm:grid-cols-2">
            <div>
              <dt className="text-muted-foreground">Host ID</dt>
              <dd className="break-all font-mono">{host.id}</dd>
            </div>
            <div>
              <dt className="text-muted-foreground">Enrollment</dt>
              <dd>
                {enrollmentStatus(host)} · Generation {host.generation}
              </dd>
            </div>
            {host.agent_id && (
              <div>
                <dt className="text-muted-foreground">Agent ID</dt>
                <dd className="break-all font-mono">{host.agent_id}</dd>
              </div>
            )}
            {host.credential_expiry && (
              <div>
                <dt className="text-muted-foreground">
                  {host.state === "enrolling"
                    ? "Confirm by"
                    : "Certificate expires"}
                </dt>
                <dd>{formatDate.format(new Date(host.credential_expiry))}</dd>
              </div>
            )}
            {pending && (
              <div>
                <dt className="text-muted-foreground">Registration expires</dt>
                <dd>
                  <time dateTime={pending.expires_at}>
                    {formatDate.format(new Date(pending.expires_at))}
                  </time>
                </dd>
              </div>
            )}
          </dl>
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
          {edit.kind === "revoke" && (
            <p className="text-sm">
              Revoke generation {edit.host.generation} for {edit.host.name}.
              This Agent will lose access to its Controller enrollment.
            </p>
          )}
          {mutationError && (
            <p role="alert" className={failureClass}>
              {mutationError}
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
                edit.kind === "revoke" || edit.kind === "cancel"
                  ? "destructive"
                  : "default"
              }
              disabled={
                working ||
                (edit.kind === "register" &&
                  (!input.trim() || !currentPage || Boolean(listError)))
              }
            >
              {working ? "Submitting…" : submitLabels[edit.kind]}
            </Button>
          </div>
        </form>
      )}
      {status && (
        <p role="status" className="text-sm">
          {status}
        </p>
      )}
      {currentRegistration && (
        <RemoteRegistrationDetails
          key={currentRegistration.registration_id}
          registration={currentRegistration}
          onDismiss={() => setRegistration(undefined)}
        />
      )}
    </ResourcePanel>
  );
}
