import { useEffect, useId, useRef, useState } from "react";
import { Pencil, Plus } from "lucide-react";
import {
  ResourceForm,
  ResourceFormFooter,
  ResourceFormHeader,
  ResourceFormTitle,
} from "@/components/common/resource-form";
import { ResourcePanel } from "@/components/common/resource-panel";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { SearchableSelect } from "@/components/ui/searchable-select";
import { Switch } from "@/components/ui/switch";
import {
  backupScheduleError,
  DEFAULT_BACKUP_FREQUENCY,
} from "@/features/backup/backup-schedule";
import { BackupScheduleEditor } from "@/features/backup/backup-schedule-editor";
import { listEnvironmentConnectors } from "@/features/connectors/api";
import { ConnectorEditorDrawer } from "@/features/connectors/connector-editor-drawer";
import type { operations } from "@/lib/api.generated";
import {
  assertOptionalBackupPolicyKeep,
  isValidBackupPolicyKeep,
  MAXIMUM_BACKUP_POLICY_KEEP,
} from "@/lib/backup-policy-contract";
import { controllerRequest } from "@/lib/controller-json-request";
import { formatTimestamp } from "@/lib/format-timestamp";
import { useStore } from "@/lib/store";
import type { Connector, Environment } from "@/lib/types";
import { newULID } from "@/lib/utils";
import { BackingBackupRun, BackingBackupRunButton } from "./backing-backup-run";

type Policy =
  operations["backing-service.backup.policy.show"]["responses"][200]["content"]["application/json"];
type Replacement =
  operations["backing-service.backup.policy.set"]["requestBody"]["content"]["application/json"];
type Draft = {
  enabled: boolean;
  frequency: string;
  keep: string;
  connectorId: string;
};

function fromPolicy(policy: Policy): Draft {
  return {
    enabled: policy.enabled || !policy.source_id,
    frequency: policy.frequency ?? DEFAULT_BACKUP_FREQUENCY,
    keep: String(policy.keep ?? 7),
    connectorId: policy.connector_id ?? "",
  };
}

export function BackingBackupPolicyPanel({
  projectId,
  env,
  workspace,
  unavailable,
  onBackupSettled,
}: {
  projectId: string;
  env: Environment;
  workspace: string;
  unavailable: string | null;
  onBackupSettled: () => Promise<void>;
}) {
  const [policy, setPolicy] = useState<Policy | null>(null);
  const [policyError, setPolicyError] = useState<string | null>(null);
  const [connectorState, setConnectorState] = useState<
    | { state: "loading" }
    | { state: "loaded"; connectors: Connector[] }
    | { state: "error"; message: string }
  >({ state: "loading" });
  const { addConnector, reusableSecrets } = useStore();
  const environmentId = env.id;
  const [policyRevision, setPolicyRevision] = useState(0);
  const [connectorRevision, setConnectorRevision] = useState(0);
  const [draft, setDraft] = useState<Draft | null>(null);
  const [connectorOpen, setConnectorOpen] = useState(false);
  const [clearOpen, setClearOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [status, setStatus] = useState<string | null>(null);
  const [backupOpen, setBackupOpen] = useState(false);
  const inFlight = useRef(false);
  const replay = useRef<{ body: string; key: string } | null>(null);
  const formId = useId();
  const path = `/backing-services/${encodeURIComponent(projectId)}/backup-policy`;

  useEffect(() => {
    if (unavailable) return;
    const request = new AbortController();
    const { signal } = request;
    void controllerRequest<Policy>(path, 200, { signal })
      .then((response) => {
        if (signal.aborted) return;
        assertOptionalBackupPolicyKeep(
          response.keep,
          "Backup policy retention",
        );
        setPolicy(response);
      })
      .catch((error: unknown) => {
        if (!signal.aborted) {
          setPolicyError(
            error instanceof Error
              ? error.message
              : "Unable to load the instance backup policy.",
          );
        }
      });
    return () => request.abort();
  }, [path, policyRevision, unavailable]);

  useEffect(() => {
    if (unavailable) return;
    const request = new AbortController();
    const { signal } = request;
    void listEnvironmentConnectors(environmentId, signal)
      .then((connectors) => {
        if (signal.aborted) return;
        if (connectors.some((item) => item.scopeRef !== environmentId)) {
          throw new Error(
            "Controller returned a Connector owned by another resource.",
          );
        }
        setConnectorState({ state: "loaded", connectors });
      })
      .catch((error: unknown) => {
        if (!signal.aborted) {
          setConnectorState({
            state: "error",
            message:
              error instanceof Error
                ? error.message
                : "Unable to load Connectors.",
          });
        }
      });
    return () => request.abort();
  }, [environmentId, connectorRevision, unavailable]);

  function reloadPolicy() {
    setPolicyError(null);
    setPolicy(null);
    setPolicyRevision((value) => value + 1);
  }

  function reloadConnectors() {
    setConnectorState({ state: "loading" });
    setConnectorRevision((value) => value + 1);
  }

  async function save(input: Replacement) {
    if (inFlight.current || unavailable) return;
    inFlight.current = true;
    const body = JSON.stringify(input);
    if (replay.current?.body !== body) {
      replay.current = { body, key: newULID() };
    }
    setSaving(true);
    setSaveError(null);
    setStatus(null);
    try {
      const response = await controllerRequest<Policy>(path, 200, {
        method: "PUT",
        body: input,
        idempotencyKey: replay.current.key,
      });
      assertOptionalBackupPolicyKeep(response.keep, "Backup policy retention");
      replay.current = null;
      setPolicy(response);
      setDraft(null);
      setClearOpen(false);
      setStatus(
        response.source_id ? "Backup policy saved." : "Backup policy cleared.",
      );
    } catch (error) {
      setSaveError(
        error instanceof Error
          ? error.message
          : "Unable to save the backup policy.",
      );
    } finally {
      setSaving(false);
      inFlight.current = false;
    }
  }

  const connectors =
    connectorState.state === "loaded" ? connectorState.connectors : [];
  const connector = connectors.find((item) => item.id === policy?.connector_id);
  const selectedConnector = connectors.find(
    (item) => item.id === draft?.connectorId,
  );
  const configured = Boolean(policy?.source_id);
  const canRunBackup = Boolean(
    configured &&
    policy?.enabled &&
    policy.connector_id &&
    !unavailable &&
    !policyError,
  );
  const keep = draft && /^\d+$/.test(draft.keep) ? Number(draft.keep) : NaN;
  const scheduleError = draft ? backupScheduleError(draft.frequency) : null;
  const canSave = Boolean(
    draft &&
    policy &&
    !unavailable &&
    !saving &&
    selectedConnector &&
    !scheduleError &&
    isValidBackupPolicyKeep(keep),
  );

  return (
    <ResourcePanel
      title="Instance backup policy"
      actions={
        <>
          {policy && !unavailable && (
            <Badge variant={policy.enabled ? "success" : "outline"}>
              {policy.enabled
                ? "Enabled"
                : configured
                  ? "Disabled"
                  : "Unconfigured"}
            </Badge>
          )}
          {policy && !unavailable && !draft && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={saving || backupOpen}
              onClick={() => {
                setSaveError(null);
                setStatus(null);
                setDraft(fromPolicy(policy));
              }}
            >
              <Pencil aria-hidden />{" "}
              {configured ? "Edit policy" : "Configure policy"}
            </Button>
          )}
          {canRunBackup && (
            <BackingBackupRunButton
              open={backupOpen}
              disabled={saving || Boolean(draft)}
              onToggle={() => setBackupOpen((open) => !open)}
            />
          )}
        </>
      }
    >
      {unavailable && (
        <p className="text-sm text-muted-foreground">{unavailable}</p>
      )}
      {!unavailable && (
        <>
          <p className="text-sm text-muted-foreground">
            This policy covers all databases, roles and grants in the Backing
            Service. Instance backups use age encryption.
          </p>
          <BackingBackupRun
            open={backupOpen}
            onOpenChange={setBackupOpen}
            projectId={projectId}
            environmentId={env.id}
            workspace={workspace}
            disabled={!canRunBackup || saving}
            onSettled={onBackupSettled}
          />
          {policyError && (
            <div className="space-y-2">
              <p
                role="alert"
                className="whitespace-pre-line text-sm text-destructive"
              >
                {policyError}
              </p>
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={reloadPolicy}
              >
                Retry
              </Button>
            </div>
          )}
          {!policy && !policyError && (
            <p role="status" className="text-sm text-muted-foreground">
              Loading backup policy…
            </p>
          )}
          {status && (
            <p role="status" className="text-sm">
              {status}
            </p>
          )}
          {policy && !draft && (
            <>
              {configured ? (
                <>
                  <dl className="grid grid-cols-2 gap-3 text-sm sm:grid-cols-4">
                    <div className="min-w-0">
                      <dt className="text-muted-foreground">Connector</dt>
                      <dd className="break-all">
                        {connector?.name ?? policy.connector_id ?? "—"}
                      </dd>
                    </div>
                    <div>
                      <dt className="text-muted-foreground">Schedule (UTC)</dt>
                      <dd className="break-words font-mono">
                        {policy.frequency}
                      </dd>
                    </div>
                    <div>
                      <dt className="text-muted-foreground">
                        Recovery points kept
                      </dt>
                      <dd>{policy.keep}</dd>
                    </div>
                    <div>
                      <dt className="text-muted-foreground">Next run</dt>
                      <dd>{formatTimestamp(policy.next_run_at, "—")}</dd>
                    </div>
                  </dl>
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    disabled={saving || backupOpen}
                    onClick={() => {
                      setSaveError(null);
                      setClearOpen(true);
                    }}
                  >
                    Clear policy
                  </Button>
                </>
              ) : (
                <p className="text-sm text-muted-foreground">
                  No instance backup policy is configured.
                </p>
              )}
            </>
          )}
          {draft && connectorOpen && (
            <ConnectorEditorDrawer
              mode="create"
              open
              onOpenChange={setConnectorOpen}
              env={env}
              existingNames={connectors.map((item) => item.name)}
              secretOptions={reusableSecrets.filter(
                (secret) =>
                  secret.kind === "env" &&
                  (secret.scope === "platform" ||
                    (secret.scope === "project" &&
                      secret.projectId === projectId)),
              )}
              onSave={async (input, intent) => {
                const created = await addConnector(input, intent);
                if (created.scopeRef !== environmentId) {
                  throw new Error(
                    "Controller returned a Connector owned by another resource.",
                  );
                }
                setConnectorState({
                  state: "loaded",
                  connectors: [...connectors, created],
                });
                setDraft(
                  (current) =>
                    current && { ...current, connectorId: created.id },
                );
              }}
            />
          )}
          {draft && !connectorOpen && (
            <ResourceForm
              open
              onOpenChange={(open) => {
                if (!open && !saving) setDraft(null);
              }}
            >
              <form
                className="space-y-4"
                onSubmit={(event) => {
                  event.preventDefault();
                  if (!canSave || !selectedConnector) return;
                  void save({
                    enabled: draft.enabled,
                    frequency: draft.frequency,
                    keep,
                    encryption: "age",
                    connector_id: selectedConnector.id,
                  });
                }}
              >
                <ResourceFormHeader>
                  <ResourceFormTitle>
                    Instance backup settings
                  </ResourceFormTitle>
                </ResourceFormHeader>
                <fieldset disabled={saving} className="space-y-4">
                  <label
                    className="flex items-center justify-between gap-3 text-sm font-medium"
                    htmlFor={`${formId}-enabled`}
                  >
                    Scheduled backups
                    <Switch
                      id={`${formId}-enabled`}
                      checked={draft.enabled}
                      disabled={saving}
                      onCheckedChange={(enabled) =>
                        setDraft({ ...draft, enabled })
                      }
                    />
                  </label>
                  <div className="space-y-1.5">
                    <Label htmlFor={`${formId}-connector`}>S3 Connector</Label>
                    <SearchableSelect
                      id={`${formId}-connector`}
                      aria-label="S3 Connector"
                      value={draft.connectorId}
                      onValueChange={(connectorId) =>
                        setDraft({ ...draft, connectorId })
                      }
                      options={connectors.map((item) => ({
                        value: item.id,
                        label: `${item.name} · ${item.bucket}`,
                      }))}
                      disabled={saving || connectors.length === 0}
                      placeholder={
                        connectorState.state === "loading"
                          ? "Loading Connectors…"
                          : "Select a Connector"
                      }
                    />
                    {connectorState.state === "loaded" &&
                      connectors.length === 0 && (
                        <p className="text-sm text-muted-foreground">
                          No S3 Connectors belong to this Backing Service.
                        </p>
                      )}
                    {connectorState.state === "loaded" &&
                      connectors.length > 0 &&
                      draft.connectorId &&
                      !selectedConnector && (
                        <p className="text-sm text-muted-foreground">
                          The configured Connector is unavailable. Select a
                          Connector for this Backing Service.
                        </p>
                      )}
                    {connectorState.state === "error" && (
                      <p
                        role="alert"
                        className="whitespace-pre-line text-sm text-destructive"
                      >
                        {connectorState.message}
                      </p>
                    )}
                    <div className="flex flex-wrap gap-2">
                      {connectorState.state === "loaded" && (
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          onClick={() => setConnectorOpen(true)}
                        >
                          <Plus aria-hidden /> Add destination
                        </Button>
                      )}
                      {connectorState.state !== "loading" &&
                        !selectedConnector && (
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            onClick={reloadConnectors}
                          >
                            Refresh Connectors
                          </Button>
                        )}
                    </div>
                  </div>
                  <BackupScheduleEditor
                    value={draft.frequency}
                    disabled={saving}
                    onChange={(frequency) => setDraft({ ...draft, frequency })}
                  />
                  <div className="space-y-1.5">
                    <Label htmlFor={`${formId}-keep`}>
                      Recovery points kept
                    </Label>
                    <Input
                      id={`${formId}-keep`}
                      type="number"
                      min={1}
                      max={MAXIMUM_BACKUP_POLICY_KEEP}
                      step={1}
                      value={draft.keep}
                      onChange={(event) =>
                        setDraft({ ...draft, keep: event.target.value })
                      }
                    />
                    {!isValidBackupPolicyKeep(keep) && (
                      <p className="text-sm text-destructive">
                        Enter a whole number between 1 and{" "}
                        {MAXIMUM_BACKUP_POLICY_KEEP}.
                      </p>
                    )}
                  </div>
                </fieldset>
                {saveError && (
                  <p
                    role="alert"
                    className="whitespace-pre-line text-sm text-destructive"
                  >
                    {saveError}
                  </p>
                )}
                <ResourceFormFooter>
                  <Button
                    type="button"
                    variant="outline"
                    disabled={saving}
                    onClick={() => setDraft(null)}
                  >
                    Cancel
                  </Button>
                  <Button type="submit" disabled={!canSave}>
                    {saving ? "Saving…" : "Save policy"}
                  </Button>
                </ResourceFormFooter>
              </form>
            </ResourceForm>
          )}
          <Dialog
            open={clearOpen}
            onOpenChange={(open) => {
              if (!saving) setClearOpen(open);
            }}
          >
            <DialogContent>
              <DialogHeader>
                <DialogTitle>Clear instance backup policy?</DialogTitle>
                <DialogDescription>
                  Scheduled instance backups will stop. Existing recovery points
                  are kept.
                </DialogDescription>
              </DialogHeader>
              {saveError && (
                <p
                  role="alert"
                  className="whitespace-pre-line text-sm text-destructive"
                >
                  {saveError}
                </p>
              )}
              <DialogFooter>
                <Button
                  type="button"
                  variant="outline"
                  disabled={saving}
                  onClick={() => setClearOpen(false)}
                >
                  Cancel
                </Button>
                <Button
                  type="button"
                  variant="destructive"
                  disabled={saving}
                  onClick={() => void save({ enabled: false })}
                >
                  {saving ? "Clearing…" : "Clear policy"}
                </Button>
              </DialogFooter>
            </DialogContent>
          </Dialog>
        </>
      )}
    </ResourcePanel>
  );
}
