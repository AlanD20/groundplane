import { useCallback, useEffect, useRef, useState } from "react";
import { EmptyState } from "@/components/common/empty-state";
import { SettingRow, SettingsGroup } from "@/components/common/settings-layout";
import { GitBranch } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { readConnections, type Connection, type Scope } from "./api-runtime";
import { GitHubAppRegistration } from "./github-app-registration";
import type { GitHubAppRegistrationEntry } from "./github-app-registration-gateway";
import { useGitDeliveryReplay } from "./replay-runtime";
import { RepositoryDefaultsRuntime } from "./repository-defaults-runtime";
import { ConnectionEditor, type Action } from "./github-connection-editor";

type Props = {
  scope: Scope;
  scopeName: string;
  ancestorScopes?: readonly Scope[];
  registration?: GitHubAppRegistrationEntry;
};

const noScopes: readonly Scope[] = [];

export function GitHubConnectionsRuntime(props: Props) {
  return (
    <ScopedGitHubConnections
      key={`${props.scope.kind}/${props.scope.id}`}
      {...props}
    />
  );
}

function ScopedGitHubConnections({
  scope,
  scopeName,
  ancestorScopes = noScopes,
  registration,
}: Props) {
  const { kind, id } = scope;
  const [items, setItems] = useState<Connection[]>();
  const [readError, setReadError] = useState("");
  const [refreshing, setRefreshing] = useState(false);
  const [action, setAction] = useState<Action>();
  const [busy, setBusy] = useState(false);
  const [registrationBusy, setRegistrationBusy] = useState(false);
  const [registrationOpen, setRegistrationOpen] = useState<boolean>();
  const [notice, setNotice] = useState("");
  const request = useRef<AbortController | null>(null);
  const replay = useGitDeliveryReplay();
  const showRegistration = Boolean(
    registration && (registrationOpen ?? registration.continuationId),
  );
  const refresh = useCallback(async () => {
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    const { signal } = controller;
    setRefreshing(true);
    try {
      const records = await readConnections({ kind, id }, signal);
      if (signal.aborted) return;
      setItems(
        records.sort(
          (a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id),
        ),
      );
      setReadError("");
    } catch (error) {
      if (!signal.aborted)
        setReadError(
          error instanceof Error
            ? error.message
            : "Could not load GitHub connections.",
        );
    } finally {
      if (!signal.aborted) setRefreshing(false);
    }
  }, [kind, id]);

  useEffect(() => {
    void refresh();
    return () => request.current?.abort();
  }, [refresh]);

  function finished(message: string) {
    setNotice(message);
    setAction(undefined);
    void refresh();
  }

  function toggle(next: Action) {
    setNotice("");
    setAction((previous) =>
      previous?.kind === next.kind &&
      (next.kind === "create" ||
        ("connection" in previous &&
          previous.connection.id === next.connection.id))
        ? undefined
        : next,
    );
  }

  function closeRegistration() {
    setRegistrationOpen(false);
    registration?.onContinuationConsumed?.();
  }

  return (
    <>
      <SettingsGroup title="GitHub connections" icon={GitBranch}>
        <SettingRow
          label="Connect GitHub App"
          detail={`Link an existing GitHub App installation for Services within ${scopeName}.`}
          action={
            <Button
              type="button"
              size="sm"
              variant={
                action?.kind === "create"
                  ? "secondary"
                  : registration
                    ? "outline"
                    : "default"
              }
              aria-label="Connect GitHub App"
              aria-expanded={action?.kind === "create"}
              disabled={
                busy ||
                Boolean(showRegistration) ||
                Boolean(action && action.kind !== "create") ||
                replay.pending("create")
              }
              onClick={() => toggle({ kind: "create" })}
            >
              Connect
            </Button>
          }
        >
          {action?.kind === "create" && (
            <ConnectionEditor
              action={action}
              scope={{ kind, id }}
              replay={replay}
              onBusy={setBusy}
              onCancel={() => setAction(undefined)}
              onDone={finished}
            />
          )}
        </SettingRow>
        {registration && (
          <SettingRow
            label="Create GitHub App"
            detail="Start GitHub App registration for this scope."
            action={
              <Button
                type="button"
                size="sm"
                variant={showRegistration ? "secondary" : "default"}
                aria-label="Create GitHub App"
                aria-expanded={Boolean(showRegistration)}
                disabled={Boolean(action) || busy || registrationBusy}
                onClick={() => {
                  setNotice("");
                  setRegistrationOpen(!showRegistration);
                }}
              >
                Create
              </Button>
            }
          >
            {registration && showRegistration && (
              <GitHubAppRegistration
                key={registration.continuationId ?? "new"}
                {...registration}
                scope={scope}
                scopeName={scopeName}
                onBusyChange={setRegistrationBusy}
                onClose={closeRegistration}
                onConnected={() => {
                  closeRegistration();
                  finished("GitHub App connected.");
                }}
              />
            )}
          </SettingRow>
        )}
        <SettingRow
          label="Installations"
          detail="Connected GitHub Apps and their credentials."
          value={
            items
              ? `${items.filter((item) => !item.revoked_at).length} connected`
              : readError
                ? "Unavailable"
                : "Loading…"
          }
          action={
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={refreshing}
              onClick={() => void refresh()}
            >
              {refreshing ? "Refreshing…" : "Refresh"}
            </Button>
          }
        />
        {notice && (
          <p role="status" className="px-4 py-3 text-sm text-success">
            {notice}
          </p>
        )}
        {readError && (
          <p role="alert" className="px-4 py-3 text-sm text-destructive">
            {readError}
          </p>
        )}
        {!items && !readError && (
          <EmptyState embedded loading title="Loading GitHub connections…" />
        )}
        {items?.length === 0 && !action && !showRegistration && (
          <EmptyState embedded title="No GitHub App connections" />
        )}
        {items && items.length > 0 && (
          <ul className="divide-y divide-border">
            {items.map((item) => {
              const isOpen =
                action &&
                action.kind !== "create" &&
                action.connection.id === item.id;
              return (
                <li key={item.id} className="space-y-3 p-4">
                  <div className="flex flex-wrap items-center justify-between gap-3">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="break-words text-sm font-medium">
                          {item.name}
                        </p>
                        <Badge variant={item.revoked_at ? "muted" : "success"}>
                          {item.revoked_at ? "Revoked" : "Registered"}
                        </Badge>
                      </div>
                      <p className="mt-1 text-xs text-muted-foreground">
                        App {item.app_id} · Installation {item.installation_id}
                      </p>
                    </div>
                    {!item.revoked_at && (
                      <div className="flex flex-wrap gap-2">
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          aria-expanded={Boolean(
                            isOpen && action.kind === "rotate",
                          )}
                          disabled={
                            busy ||
                            Boolean(showRegistration) ||
                            Boolean(
                              action && (!isOpen || action.kind !== "rotate"),
                            ) ||
                            replay.pending(`rotate:${item.id}`)
                          }
                          onClick={() =>
                            toggle({ kind: "rotate", connection: item })
                          }
                        >
                          Replace credentials
                        </Button>
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          aria-expanded={Boolean(
                            isOpen && action.kind === "revoke",
                          )}
                          disabled={
                            busy ||
                            Boolean(showRegistration) ||
                            Boolean(
                              action && (!isOpen || action.kind !== "revoke"),
                            ) ||
                            replay.pending(`revoke:${item.id}`)
                          }
                          onClick={() =>
                            toggle({ kind: "revoke", connection: item })
                          }
                        >
                          Review revoke
                        </Button>
                      </div>
                    )}
                  </div>
                  {isOpen && (
                    <ConnectionEditor
                      action={action}
                      scope={{ kind, id }}
                      replay={replay}
                      onBusy={setBusy}
                      onCancel={() => setAction(undefined)}
                      onDone={finished}
                    />
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </SettingsGroup>
      <RepositoryDefaultsRuntime
        scope={scope}
        scopeName={scopeName}
        connections={items}
        connectionsLoading={refreshing && !items}
        ancestorScopes={ancestorScopes}
      />
    </>
  );
}
