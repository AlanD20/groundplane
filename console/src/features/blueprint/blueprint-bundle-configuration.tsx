import { useId, useState } from "react";
import { ArrowDown, ArrowUp, Plus, Trash2 } from "lucide-react";
import { AdvancedDetails } from "@/components/common/resource-panel";
import {
  ReorderItem,
  ReorderList,
  reorderItems,
} from "@/components/common/reorder-list";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import {
  formatBlueprintBytes,
  type BlueprintInterpolation,
} from "@/lib/blueprint-bundle";
import { newULID } from "@/lib/utils";
import type { BlueprintFileDocument } from "./blueprint-files";

export type BlueprintDraft = BlueprintFileDocument & {
  id: string;
  composeSources: string[];
  interpolation: (BlueprintInterpolation & { id: string })[];
};

export function BlueprintBundleConfiguration({
  draft,
  onChange,
  disabled,
}: {
  draft: BlueprintDraft;
  onChange: (draft: BlueprintDraft) => void;
  disabled: boolean;
}) {
  const [candidate, setCandidate] = useState("");
  const sourceId = useId();
  const { rootPath, companions = [], composeSources, interpolation } = draft;
  const availableSources = companions.filter(
    (file) => !composeSources.includes(file.path),
  );
  const selectedSource = availableSources.find(
    (file) => file.path === candidate,
  );

  function changeSources(sources: string[]) {
    onChange({ ...draft, composeSources: sources });
  }

  function changeVariable(id: string, value: Partial<BlueprintInterpolation>) {
    onChange({
      ...draft,
      interpolation: interpolation.map((entry) =>
        entry.id === id ? { ...entry, ...value } : entry,
      ),
    });
  }

  return (
    <div className="space-y-3">
      {companions.length > 0 && (
        <section className="space-y-3 rounded-lg border p-3">
          <div>
            <h3 className="text-sm font-medium">Bundle files</h3>
            <p className="text-xs text-muted-foreground">
              Add any Compose layers in precedence order. Other files are
              available to the Blueprint as references.
            </p>
          </div>
          <div className="flex min-w-0 items-center gap-2 rounded-md border bg-background px-3 py-2 text-xs">
            <code className="min-w-0 flex-1 break-all">{rootPath}</code>
            <span className="shrink-0 text-muted-foreground">Root</span>
          </div>
          {composeSources.length > 0 && (
            <ReorderList
              disabled={disabled}
              className="space-y-2"
              onMove={(from, to) =>
                changeSources(reorderItems(composeSources, from, to))
              }
            >
              {composeSources.map((source, index) => (
                <ReorderItem
                  index={index}
                  label={source}
                  key={source}
                  className="flex items-center gap-1 rounded-md border bg-background px-2 py-1 text-xs"
                >
                  <code className="min-w-0 flex-1 break-all">{source}</code>
                  <Button
                    aria-label={`Move ${source} up`}
                    variant="ghost"
                    size="icon-xs"
                    disabled={disabled || index === 0}
                    onClick={() =>
                      changeSources(
                        reorderItems(composeSources, index, index - 1),
                      )
                    }
                  >
                    <ArrowUp />
                  </Button>
                  <Button
                    aria-label={`Move ${source} down`}
                    variant="ghost"
                    size="icon-xs"
                    disabled={disabled || index === composeSources.length - 1}
                    onClick={() =>
                      changeSources(
                        reorderItems(composeSources, index, index + 1),
                      )
                    }
                  >
                    <ArrowDown />
                  </Button>
                  <Button
                    aria-label={`Remove ${source} from Compose sources`}
                    variant="ghost"
                    size="icon-xs"
                    disabled={disabled}
                    onClick={() =>
                      changeSources(
                        composeSources.filter((path) => path !== source),
                      )
                    }
                  >
                    <Trash2 />
                  </Button>
                </ReorderItem>
              ))}
            </ReorderList>
          )}
          {availableSources.length > 0 && (
            <div className="flex flex-wrap gap-2">
              <Select
                id={sourceId}
                aria-label="Additional Compose source"
                className="w-auto min-w-48 flex-1"
                disabled={disabled}
                value={selectedSource?.path ?? null}
                onValueChange={setCandidate}
                options={availableSources.map(({ path }) => ({
                  value: path,
                  label: path,
                }))}
                placeholder="Choose a Compose layer…"
              />
              <Button
                variant="outline"
                disabled={disabled || !selectedSource}
                onClick={() => {
                  if (!selectedSource) return;
                  changeSources([...composeSources, selectedSource.path]);
                  setCandidate("");
                }}
              >
                <Plus /> Add layer
              </Button>
            </div>
          )}
          {availableSources.length > 0 && (
            <details className="text-xs text-muted-foreground">
              <summary className="cursor-pointer">
                Companion files ({availableSources.length})
              </summary>
              <ul className="mt-2 space-y-1">
                {availableSources.map(({ path, content }) => (
                  <li key={path} className="flex justify-between gap-2">
                    <code className="min-w-0 break-all text-foreground">
                      {path}
                    </code>
                    <span className="shrink-0">
                      {formatBlueprintBytes(content.size)}
                    </span>
                  </li>
                ))}
              </ul>
            </details>
          )}
        </section>
      )}
      <AdvancedDetails title="Compose interpolation">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <p className="text-muted-foreground">
            Supply non-secret values for variables used by Compose.
          </p>
          <Button
            variant="outline"
            size="sm"
            disabled={disabled}
            onClick={() =>
              onChange({
                ...draft,
                interpolation: [
                  ...interpolation,
                  { id: newULID(), key: "", value: "" },
                ],
              })
            }
          >
            <Plus /> Add variable
          </Button>
        </div>
        {interpolation.map(({ id, key, value }) => (
          <div
            key={id}
            className="grid gap-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,1.5fr)_auto]"
          >
            <Input
              aria-label="Interpolation key"
              placeholder="KEY"
              disabled={disabled}
              value={key}
              onChange={(event) =>
                changeVariable(id, { key: event.target.value })
              }
            />
            <Input
              aria-label={`Value for ${key || "interpolation key"}`}
              placeholder="value"
              disabled={disabled}
              value={value}
              onChange={(event) =>
                changeVariable(id, { value: event.target.value })
              }
            />
            <Button
              className="justify-self-end"
              aria-label={`Remove ${key || "interpolation variable"}`}
              variant="ghost"
              size="icon"
              disabled={disabled}
              onClick={() =>
                onChange({
                  ...draft,
                  interpolation: interpolation.filter(
                    (entry) => entry.id !== id,
                  ),
                })
              }
            >
              <Trash2 />
            </Button>
          </div>
        ))}
      </AdvancedDetails>
    </div>
  );
}
