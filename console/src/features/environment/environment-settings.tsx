import { HierarchyDeleteDialog } from "@/components/common/hierarchy-delete-dialog";
import { useEditorSession } from "@/components/common/editor-session";
import { NetworkRange, networkBounds } from "@/components/common/network-range";
import {
  ResourceForm,
  ResourceFormHeader as DialogHeader,
  ResourceFormTitle as DialogTitle,
  ResourceFormFooter as DialogFooter,
  ResourceFormDescription as DialogDescription,
} from "@/components/common/resource-form";
import { CompactReference } from "@/components/common/compact-reference";
import {
  SettingRow,
  SettingsDanger,
  SettingsGroup,
  SettingsScope,
  settingsLayoutClassName,
} from "@/components/common/settings-layout";
import { useEffect, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { useRequiredParams } from "@/lib/router";
import { Fingerprint, Globe, ShieldCheck } from "lucide-react";
import { useStore } from "@/lib/store";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Input } from "@/components/ui/input";
import { Dialog, DialogContent } from "@/components/ui/dialog";
import type { Environment } from "@/lib/types";
import { TaskLink } from "@/components/common/task-link";
import { useBackupRefresh } from "@/features/backup/use-backup-refresh";
import { TaskAlertSettings } from "@/features/task-alerts/task-alert-settings";
import { TaskRunAfterSelector } from "@/features/task/task-run-after-selector";

export function SettingsCard({ env }: { env: Environment }) {
  const editorSession = useEditorSession();
  const store = useStore();
  const params = useRequiredParams("tenant", "project");
  const navigate = useNavigate();
  const [renameOpen, setRenameOpen] = useState(false);
  const [networkPoolOpen, setNetworkPoolOpen] = useState(false);
  const [deleteOpen, setDeleteOpen] = useState(false);
  const [newName, setNewName] = useState(env.name);
  const [networkPool, setNetworkPool] = useState(env.networkPool);
  const [networkPoolSaving, setNetworkPoolSaving] = useState(false);
  const [networkPoolError, setNetworkPoolError] = useState<string | null>(null);
  const [renameSaving, setRenameSaving] = useState(false);
  const [renameError, setRenameError] = useState<string | null>(null);
  const [keyAction, setKeyAction] = useState<"rotate" | "export" | null>(null);
  const [exportOpen, setExportOpen] = useState(false);
  const [rotateOpen, setRotateOpen] = useState(false);
  const [rotateAfter, setRotateAfter] = useState<string[]>([]);
  const [rotateAfterLoading, setRotateAfterLoading] = useState(false);
  const [keyError, setKeyError] = useState<string | null>(null);
  const [keyTaskId, setKeyTaskId] = useState<string | null>(null);
  const backupState = store.getBackupPolicyState(env.id);
  const backup = backupState.policy;
  useBackupRefresh(env.id, false);
  const keyExportController = useRef<AbortController | null>(null);
  const deletionFailure = store.getEnvironmentDeletionFailure(env.id);
  const range = networkBounds(env.networkPool);

  useEffect(
    () => () => {
      keyExportController.current?.abort();
      keyExportController.current = null;
    },
    [],
  );

  return (
    <div className={settingsLayoutClassName}>
      <SettingsScope scope="Environment">
        {params.tenant} / {params.project} / {env.name}
      </SettingsScope>
      <SettingsGroup title="Identity" icon={Fingerprint}>
        <SettingRow
          label="Name"
          detail="Environment label. The new URL applies when renamed."
          value={env.name}
          action={
            <Button
              size="sm"
              variant="outline"
              aria-label="Edit environment name"
              aria-expanded={renameOpen}
              disabled={networkPoolOpen || renameSaving}
              onClick={() => {
                if (renameOpen) return;
                setNewName(env.name);
                setRenameError(null);
                setRenameOpen(true);
              }}
            >
              Edit
            </Button>
          }
        >
          <ResourceForm
            open={renameOpen}
            onOpenChange={(open) => {
              if (renameSaving) return;
              setRenameOpen(open);
              if (!open) setRenameError(null);
            }}
          >
            <DialogHeader>
              <DialogTitle>Rename environment · {env.name}</DialogTitle>
            </DialogHeader>
            <div className="flex flex-col gap-4">
              <div className="flex flex-col gap-1.5">
                <Label htmlFor="ren-name">Name (label only)</Label>
                <Input
                  id="ren-name"
                  value={newName}
                  onChange={(e) => setNewName(e.target.value)}
                  placeholder="production"
                />
                <p className="text-xs text-muted-foreground">
                  References keep using the stable Environment ID. The URL and
                  activity labels follow the new name.
                </p>
                {renameError && (
                  <p className="text-xs text-destructive" role="alert">
                    {renameError}
                  </p>
                )}
              </div>
            </div>
            <DialogFooter>
              <Button
                variant="outline"
                disabled={renameSaving}
                onClick={() => setRenameOpen(false)}
              >
                Cancel
              </Button>
              <Button
                disabled={
                  renameSaving || !newName.trim() || newName.trim() === env.name
                }
                onClick={async () => {
                  setRenameSaving(true);
                  setRenameError(null);
                  try {
                    const renamed = await store.renameEnvironment(
                      env.id,
                      newName.trim(),
                    );
                    editorSession?.finish();
                    setRenameOpen(false);
                    navigate(
                      `/t/${params.tenant}/${params.project}/${encodeURIComponent(renamed.name)}`,
                    );
                  } catch (error) {
                    setRenameError(
                      error instanceof Error
                        ? error.message
                        : "Unable to rename Environment",
                    );
                  } finally {
                    setRenameSaving(false);
                  }
                }}
              >
                {renameSaving ? "Renaming…" : "Rename"}
              </Button>
            </DialogFooter>
          </ResourceForm>
        </SettingRow>
        <SettingRow
          label="Environment ID"
          detail="Stable identifier."
          value={
            <CompactReference value={env.id} label="Environment ID" hideLabel />
          }
        />
        <SettingRow
          label="Volume folder"
          detail="Host path for Environment data."
          value={
            <CompactReference
              value={env.volumeDir}
              label="Volume folder"
              hideLabel
            />
          }
        />
        <SettingRow
          label="Environment file"
          detail="Path to the Environment configuration file."
          value={
            <CompactReference
              value={`secrets/.env.${env.id}`}
              label="Environment file"
              hideLabel
            />
          }
        />
      </SettingsGroup>
      <SettingsGroup title="Network allocation" icon={Globe}>
        <SettingRow
          label="Network pool"
          detail="CIDR used for Environment networks. Applies when saved."
          value={<span className="font-mono">{env.networkPool}</span>}
          action={
            <Button
              size="sm"
              variant="outline"
              aria-label="Edit network pool"
              aria-expanded={networkPoolOpen}
              disabled={renameOpen || networkPoolSaving}
              onClick={() => {
                if (networkPoolOpen) return;
                setNetworkPool(env.networkPool);
                setNetworkPoolError(null);
                setNetworkPoolOpen(true);
              }}
            >
              Edit
            </Button>
          }
        >
          <ResourceForm
            open={networkPoolOpen}
            onOpenChange={(open) => {
              if (networkPoolSaving) return;
              setNetworkPoolOpen(open);
              if (!open) setNetworkPoolError(null);
            }}
          >
            <DialogHeader>
              <DialogTitle>Edit network pool · {env.name}</DialogTitle>
              <DialogDescription>
                The replacement must be a canonical IPv4 CIDR, contain every
                existing Zone subnet, and overlap no other Environment
                allocation.
              </DialogDescription>
            </DialogHeader>
            <div className="flex flex-col gap-1.5">
              <Label htmlFor="environment-network-pool">Network pool</Label>
              <Input
                id="environment-network-pool"
                value={networkPool}
                onChange={(event) => setNetworkPool(event.target.value)}
                placeholder="10.40.0.0/16"
              />
              <NetworkRange cidr={networkPool} />
              {networkPoolError && (
                <p className="text-xs text-destructive">{networkPoolError}</p>
              )}
            </div>
            <DialogFooter>
              <Button
                variant="outline"
                disabled={networkPoolSaving}
                onClick={() => setNetworkPoolOpen(false)}
              >
                Cancel
              </Button>
              <Button
                disabled={
                  networkPoolSaving ||
                  !networkPool.trim() ||
                  networkPool.trim() === env.networkPool
                }
                onClick={async () => {
                  setNetworkPoolSaving(true);
                  setNetworkPoolError(null);
                  try {
                    await store.editEnvironment(env.id, networkPool.trim());
                    setNetworkPoolOpen(false);
                  } catch (error) {
                    setNetworkPoolError(
                      error instanceof Error
                        ? error.message
                        : "Unable to edit Environment network pool",
                    );
                  } finally {
                    setNetworkPoolSaving(false);
                  }
                }}
              >
                {networkPoolSaving ? "Saving…" : "Save pool"}
              </Button>
            </DialogFooter>
          </ResourceForm>
        </SettingRow>
        {range && (
          <SettingRow
            label="Address range"
            detail="Includes reserved and allocated addresses."
            value={<code>{range.start} – {range.end}</code>}
          />
        )}
        <SettingRow
          label="Zone allocation"
          value={
            <>
              {env.networkCapacity.allocatedAddresses.toLocaleString()} of{" "}
              {env.networkCapacity.totalAddresses.toLocaleString()} allocated ·{" "}
              {env.networkCapacity.availableAddresses.toLocaleString()}{" "}
              available · {env.networkCapacity.zoneCount}{" "}
              {env.networkCapacity.zoneCount === 1 ? "zone" : "zones"}
            </>
          }
        />
      </SettingsGroup>
      <TaskAlertSettings scope={env.id} />

      <Dialog
        open={rotateOpen}
        onOpenChange={(open) => {
          if (!keyAction) setRotateOpen(open);
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Rotate encryption key · {env.name}</DialogTitle>
            <DialogDescription>
              New backups will use the new key. Previous recovery points still
              require their previously exported identity. Export and retain the
              current identity before rotating.
            </DialogDescription>
          </DialogHeader>
          {keyError && (
            <p role="alert" className="text-sm text-destructive">
              {keyError}
            </p>
          )}
          <fieldset disabled={!!keyAction}>
            <TaskRunAfterSelector
              value={rotateAfter}
              onChange={setRotateAfter}
              onBusyChange={setRotateAfterLoading}
            />
          </fieldset>
          <DialogFooter>
            <Button
              variant="outline"
              disabled={!!keyAction}
              onClick={() => setRotateOpen(false)}
            >
              Cancel
            </Button>
            <Button
              disabled={
                !!keyAction ||
                rotateAfterLoading ||
                !backupState.loaded ||
                !!backupState.loadError ||
                !backup.ageRecipient
              }
              onClick={async () => {
                if (
                  !backupState.loaded ||
                  backupState.loadError ||
                  !backup.ageRecipient ||
                  keyAction
                )
                  return;
                setKeyAction("rotate");
                setKeyError(null);
                try {
                  const taskID = await store.rotateBackupKey(
                    env.id,
                    rotateAfter,
                  );
                  setKeyTaskId(taskID);
                  setRotateOpen(false);
                } catch (error) {
                  setKeyError(
                    error instanceof Error
                      ? error.message
                      : "Unable to rotate the backup age key",
                  );
                } finally {
                  setKeyAction(null);
                }
              }}
            >
              {" "}
              {keyAction === "rotate" ? "Rotating…" : "Rotate key"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <SettingsGroup title="Encryption key" icon={ShieldCheck}>
        <SettingRow
          label="Public recipient"
          detail="Used to encrypt Environment backups."
          value={
            backup.ageRecipient ? (
              <CompactReference
                value={backup.ageRecipient}
                label="Public recipient"
                hideLabel
              />
            ) : backupState.loadError ? (
              "Unavailable"
            ) : backupState.loaded ? (
              "No encryption key yet"
            ) : (
              "Loading…"
            )
          }
        />
        {backup.ageRecipient && (
          <>
            <SettingRow
              label="Rotate encryption key"
              detail="Review the key rotation and choose when to run it."
              value={
                backup.keyEra
                  ? `Era ${backup.keyEra} · generated ${backup.keyCreatedAt}${backup.keyRotatedAt ? ` · last rotated ${backup.keyRotatedAt}` : ""}`
                  : "Key available"
              }
              action={
                <Button
                  variant="outline"
                  size="sm"
                  disabled={
                    !backupState.loaded ||
                    Boolean(backupState.loadError) ||
                    keyAction !== null
                  }
                  onClick={() => {
                    setKeyError(null);
                    setRotateAfter([]);
                    setRotateOpen(true);
                  }}
                >
                  Review
                </Button>
              }
            />
            <SettingRow
              label="Export encryption key"
              detail="Download the private identity used to decrypt backups."
              value="Private recovery key"
              action={
                <Button
                  variant="outline"
                  size="sm"
                  disabled={keyAction !== null}
                  onClick={() => {
                    setKeyError(null);
                    setExportOpen(true);
                  }}
                >
                  Review
                </Button>
              }
            />
          </>
        )}
        {(backupState.loadError ||
          keyError ||
          keyTaskId ||
          (backupState.loaded && !backup.ageRecipient)) && (
          <div className="space-y-2 px-4 py-3 text-xs">
            {backupState.loadError && (
              <p role="alert" className="text-destructive">
                {backupState.loadError}
              </p>
            )}
            {keyError && !exportOpen && !rotateOpen && (
              <p role="alert" className="text-destructive">
                {keyError}
              </p>
            )}
            {keyTaskId && (
              <p className="text-muted-foreground">
                Key rotation <TaskLink taskId={keyTaskId}>Open Task</TaskLink>
              </p>
            )}
            {backupState.loaded && !backup.ageRecipient && (
              <p className="text-muted-foreground">
                Enable age-encrypted backups on the Backups tab to generate a
                key.
              </p>
            )}
          </div>
        )}
      </SettingsGroup>

      <SettingsDanger
        label="Delete environment"
        detail="Permanently removes this Environment, its workloads, Configuration, backups, recovery points and persistent Volume data."
        onReview={() => setDeleteOpen(true)}
      />

      <Dialog
        open={exportOpen}
        onOpenChange={(open) => {
          if (!keyAction) setExportOpen(open);
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Export encryption key · {env.name}</DialogTitle>
            <DialogDescription>
              Keep the exported private identity off-host. Older backups still
              need their original key.
            </DialogDescription>
          </DialogHeader>
          {keyError && (
            <p role="alert" className="text-sm text-destructive">
              {keyError}
            </p>
          )}
          <DialogFooter>
            <Button
              variant="outline"
              disabled={keyAction !== null}
              onClick={() => setExportOpen(false)}
            >
              Cancel
            </Button>
            <Button
              disabled={!backup.ageRecipient || keyAction !== null}
              onClick={async () => {
                keyExportController.current?.abort();
                const controller = new AbortController();
                keyExportController.current = controller;
                setKeyAction("export");
                setKeyError(null);
                try {
                  await store.exportBackupKey(env.id, controller.signal);
                  if (!controller.signal.aborted) setExportOpen(false);
                } catch (error) {
                  if (!controller.signal.aborted)
                    setKeyError(
                      error instanceof Error
                        ? error.message
                        : "Unable to export the backup age identity",
                    );
                } finally {
                  if (keyExportController.current === controller) {
                    keyExportController.current = null;
                    setKeyAction(null);
                  }
                }
              }}
            >
              {keyAction === "export" ? "Exporting…" : "Export identity"}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <HierarchyDeleteDialog
        open={deleteOpen}
        onOpenChange={setDeleteOpen}
        kind="environment"
        name={env.name}
        id={env.id}
        workspace={params.tenant}
        description={`Permanently removes this Environment, its workloads, Configuration, backups, recovery points and persistent Volume data. ${deletionFailure?.message ?? ""}`}
        onDispatch={(after) => store.deleteEnvironment(env.id, after)}
        onCommit={() => navigate(`/t/${params.tenant}/${params.project}`)}
      />
    </div>
  );
}
