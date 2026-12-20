import {
  useEffect,
  useId,
  useImperativeHandle,
  useRef,
  useState,
  type FormEvent,
  type Ref,
} from "react";
import { DetailNavigation } from "@/components/common/detail-navigation";
import { EmptyState } from "@/components/common/empty-state";
import {
  CollectionToolbar,
  useTableView,
} from "@/components/common/table-controls";
import { CreationButton } from "@/components/common/creation-button";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Button } from "@/components/ui/button";
import { RegistrationForm, type RegistrationEdit } from "./registration-form";
import { ControllerRequestError } from "@/lib/controller-request-errors";
import { useVisibleRefresh } from "@/lib/use-visible-refresh";
import { newULID } from "@/lib/utils";
import { RemoteImageFetch } from "./remote-image-fetch";
import { RemoteHostFacts } from "./remote-host-facts";
import {
  enrollmentLabels,
  enrollmentStatus,
  RemoteHostTable,
} from "./remote-host-table";
import { RemoteRegistrationDetails } from "./remote-registration-details";
import {
  cancelRemoteRegistration,
  createRemoteHost,
  issueRemoteRegistration,
  isRemoteEnrollmentUnavailable,
  listAllRemoteHosts,
  readRemoteHost,
  removeRemoteHost,
  revealRemoteRegistration,
  revokeRemoteEnrollment,
  type RemoteHost,
  type RemoteHostRegistration,
} from "./remote-host-api";

const failureClass =
  "rounded-lg border border-destructive/30 bg-destructive/5 p-3 text-sm text-destructive";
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
  const [hosts, setHosts] = useState<RemoteHost[]>();
  const [query, setQuery] = useState("");
  const [enrollment, setEnrollment] = useState("");
  const lastSelected = useRef<string>(null);
  const [selectedId, setSelectedId] = useState(initialSelectedId);
  const [selected, setSelected] = useState<RemoteHost>();
  const [status, setStatus] = useState("");
  const [listError, setListError] = useState("");
  const [unconfigured, setUnconfigured] = useState(false);
  const [detailError, setDetailError] = useState("");
  const [mutationError, setMutationError] = useState("");
  const [retry, setRetry] = useState(0);
  const [edit, setEdit] = useState<RegistrationEdit>();
  const [input, setInput] = useState("");
  const [registration, setRegistration] = useState<RemoteHostRegistration>();
  const [working, setWorking] = useState(false);
  const [revealing, setRevealing] = useState(false);
  const busy = useRef(false);
  const mutationRevision = useRef(0);
  const intent = useRef<{ fingerprint: string; key: string }>(undefined);
  const host = selected?.id === selectedId ? selected : undefined;
  const search = query.trim().toLowerCase();
  const table = useTableView(
    (hosts ?? []).filter(
      (entry) =>
        (!enrollment || enrollmentStatus(entry) === enrollment) &&
        [entry.name, entry.id, entry.agent_id ?? ""].some((value) =>
          value.toLowerCase().includes(search),
        ),
    ),
    {
      name: (entry) => entry.name,
      enrollment: enrollmentStatus,
      generation: (entry) => entry.generation,
    },
    "name",
    "asc",
    JSON.stringify([search, enrollment]),
  );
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
    if (selectedId) lastSelected.current = selectedId;
    else if (lastSelected.current) {
      document
        .getElementById(`registration-row-${lastSelected.current}`)
        ?.focus();
    }
  }, [selectedId]);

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
        const result = await listAllRemoteHosts(signal);
        if (signal.aborted || revision !== mutationRevision.current) return;
        setHosts(result);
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
    { key: String(retry) },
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

  function startEdit(next?: RegistrationEdit) {
    setEdit(next);
    setInput("");
    setMutationError("");
    setStatus("");
  }

  function select(id?: string) {
    if (working) return;
    startEdit();
    setRegistration(undefined);
    setDetailError("");
    setSelectedId(id);
  }

  function mutationKey(action: RegistrationEdit, value = "") {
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
        setHosts((current) =>
          current?.filter((item) => item.id !== action.host.id),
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
    <section aria-label="Registrations" className="min-w-0 space-y-3">
      {selectedId && !registering && (
        <DetailNavigation
          backLabel="Back to Registrations"
          onBack={() => select()}
          index={
            working
              ? -1
              : table.sortedRows.findIndex((entry) => entry.id === selectedId)
          }
          count={table.total}
          onSelect={(index) => select(table.sortedRows[index].id)}
        />
      )}
      {!selectedId && !registering && (
        <>
          <CollectionToolbar
            label="Registrations"
            query={query}
            onQueryChange={setQuery}
            filters={[
              {
                label: "Enrollment",
                value: enrollment,
                onValueChange: setEnrollment,
                options: [
                  { value: "", label: "All enrollment states" },
                  ...enrollmentLabels.map((label) => ({ value: label, label })),
                ],
              },
            ]}
          />
          {hosts === undefined && !listError ? (
            <EmptyState loading title="Loading registrations…" />
          ) : !table.total && !listError ? (
            <EmptyState
              title={
                search || enrollment
                  ? "No registrations match your filters."
                  : "No Remote Hosts registered."
              }
            />
          ) : null}
          <RemoteHostTable
            table={table}
            select={select}
            selectedId={lastSelected.current}
          />
        </>
      )}
      {listError &&
        !preparingFirstRegistration &&
        (!selectedId || registering) && (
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
      {host && !registering && (
        <ResourcePanel
          title={host.name}
          actions={
            <>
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
            </>
          }
        >
          {currentRegistration && (
            <RemoteRegistrationDetails
              key={currentRegistration.registration_id}
              registration={currentRegistration}
              onDismiss={() => setRegistration(undefined)}
            />
          )}
          <RemoteHostFacts host={host} />
          {host.state === "enrolled" && (
            <RemoteImageFetch
              key={host.id}
              hostId={host.id}
              disabled={working || Boolean(detailError)}
            />
          )}
        </ResourcePanel>
      )}
      {edit && (
        <RegistrationForm
          edit={edit}
          inputId={inputId}
          registerInput={registerInput}
          input={input}
          working={working}
          preparing={Boolean(onPrepare)}
          disabled={
            edit.kind === "register" &&
            (!input.trim() || (!onPrepare && (!hosts || Boolean(listError))))
          }
          onInput={setInput}
          onClose={() => startEdit()}
          onSubmit={submit}
        />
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
    </section>
  );
}
