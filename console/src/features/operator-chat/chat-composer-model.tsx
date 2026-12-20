import { useEffect, useId, useState } from "react";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import {
  readConnectionModels,
  type ChatConnection,
  type ChatModel,
} from "./api";

type Catalog = { id: string; models?: ChatModel[]; failed?: boolean };

export function useComposerModels(
  visible: boolean,
  account?: ChatConnection,
  activeModel?: string,
) {
  const [catalog, setCatalog] = useState<Catalog>();
  const [attempt, setAttempt] = useState(0);
  const accountId = account?.id;
  const usesCatalog = account?.provider === "chatgpt";

  useEffect(() => {
    if (!visible || !accountId || !usesCatalog) return;
    const request = new AbortController();
    void readConnectionModels(accountId, request.signal)
      .then((models) => {
        if (!request.signal.aborted) setCatalog({ id: accountId, models });
      })
      .catch(() => {
        if (!request.signal.aborted)
          setCatalog({ id: accountId, failed: true });
      });
    return () => request.abort();
  }, [visible, accountId, usesCatalog, attempt]);

  const observed = catalog?.id === accountId ? catalog : undefined;
  const models = usesCatalog
    ? observed?.models
    : account
      ? [{ slug: account.model, display_name: account.model }]
      : undefined;
  const loading = usesCatalog && !observed;
  const options = (models ?? [])
    .map(({ slug, display_name }) => ({
      value: slug,
      label: display_name || slug,
    }))
    .sort(
      (left, right) =>
        Number(right.value === account?.model) -
        Number(left.value === account?.model),
    );
  const modelAvailable = options.some(({ value }) => value === activeModel);

  function retry() {
    setCatalog(undefined);
    setAttempt((value) => value + 1);
  }
  return { options, modelAvailable, usesCatalog, observed, loading, retry };
}

export function ChatComposerModel({
  catalog,
  busy,
  connections,
  account,
  activeModel,
  selectAccount,
  selectModel,
}: {
  catalog: ReturnType<typeof useComposerModels>;
  busy: boolean;
  connections: ChatConnection[];
  account?: ChatConnection;
  activeModel?: string;
  selectAccount: (id: string) => void;
  selectModel: (id: string) => void;
}) {
  const id = useId();

  if (!connections.length) return null;
  const multiple = connections.length > 1;
  const accountId = account?.id;
  const { options, modelAvailable, usesCatalog, observed, loading, retry } =
    catalog;
  return (
    <div className="@container">
      <div className="flex items-end gap-2">
        <div
          className={
            multiple
              ? "grid min-w-0 flex-1 gap-2 @xs:grid-cols-2"
              : "min-w-0 flex-1"
          }
        >
          {multiple && (
            <div className="min-w-0 space-y-1">
              <Label htmlFor={`${id}-account`} className="text-xs">
                Account
              </Label>
              <Select
                id={`${id}-account`}
                className="h-8"
                options={connections.map(({ id, label }) => ({
                  value: id,
                  label,
                }))}
                value={accountId}
                placeholder="Choose an account"
                disabled={busy}
                onValueChange={selectAccount}
              />
            </div>
          )}
          {account && (
            <div className="min-w-0 space-y-1">
              <div className="flex min-w-0 items-center gap-1.5">
                <Label htmlFor={`${id}-model`} className="text-xs">
                  Model
                </Label>
                {!multiple && (
                  <span className="truncate text-xs text-muted-foreground">
                    {account.label}
                  </span>
                )}
              </div>
              <Select
                id={`${id}-model`}
                className="h-8"
                options={options}
                value={modelAvailable ? activeModel : undefined}
                placeholder={
                  activeModel ||
                  (loading ? "Loading available models…" : "Choose a model")
                }
                disabled={busy || loading || options.length === 0}
                searchable={usesCatalog}
                onValueChange={selectModel}
              />
            </div>
          )}
        </div>
      </div>
      {usesCatalog &&
        observed &&
        (!observed.models?.length || observed.failed) && (
          <div className="mt-2 flex flex-wrap items-center gap-2">
            <p
              role={observed.failed ? "alert" : "status"}
              className="text-xs text-muted-foreground"
            >
              {observed.failed
                ? "Could not load models for this account."
                : "No models are available for this account."}
            </p>
            <Button
              type="button"
              size="xs"
              variant="outline"
              disabled={busy}
              onClick={retry}
            >
              Retry
            </Button>
          </div>
        )}
    </div>
  );
}
