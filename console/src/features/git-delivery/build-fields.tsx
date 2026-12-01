import { Disclosure } from "@/components/common/disclosure";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { Field } from "./binding-fields";
import type { GitDeliveryBinding } from "./types";

export type BuildArgumentDraft = { id: number; name: string; value: string };

export function readBuildArguments(
  drafts: readonly BuildArgumentDraft[],
):
  | { values: Record<string, string>; error?: undefined }
  | { error: string; values?: undefined } {
  if (drafts.length > 32) return { error: "Enter up to 32 build arguments." };
  const entries = new Map<string, string>();
  const utf8 = new TextEncoder();
  let total = 0;
  for (const [index, draft] of drafts.entries()) {
    const name = draft.name.trim();
    if (!/^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(name))
      return { error: `Enter a valid name for build argument ${index + 1}.` };
    if (entries.has(name)) return { error: `Enter ${name} only once.` };

    const value = draft.value;
    const size = utf8.encode(value).length;
    if (name.toUpperCase().startsWith("BUILDKIT_"))
      return {
        error: "Names beginning with BUILDKIT_ are reserved for the builder.",
      };
    if (size > 2048 || /[\0\r\n]/.test(value))
      return { error: `Enter a single-line value of up to 2 KiB for ${name}.` };
    total += name.length + size;
    if (total > 16 * 1024)
      return {
        error: "Build argument names and values must fit within 16 KiB.",
      };
    entries.set(name, value);
  }
  return { values: Object.fromEntries(entries) };
}

export function BuildFields({
  id,
  draft,
  buildArguments,
  argumentError,
  targetError,
  onArgumentAdd,
  onArgumentChange,
  onArgumentRemove,
  change,
}: {
  id: string;
  draft: GitDeliveryBinding;
  buildArguments: readonly BuildArgumentDraft[];
  argumentError?: string;
  targetError?: string;
  onArgumentAdd: () => void;
  onArgumentChange: (
    id: number,
    change: Partial<Pick<BuildArgumentDraft, "name" | "value">>,
  ) => void;
  onArgumentRemove: (id: number) => void;
  change: (changes: Partial<GitDeliveryBinding>) => void;
}) {
  return (
    <>
      <div className="sm:col-span-2">
        <Field id={`${id}-build-mode`} label="Build method">
          <Select
            id={`${id}-build-mode`}
            value={draft.buildMode}
            options={[
              { value: "managed", label: "Groundplane managed build" },
              { value: "workflow", label: "GitHub Actions workflow" },
            ]}
            onValueChange={(buildMode) => {
              if (buildMode === "managed" || buildMode === "workflow")
                change({ buildMode });
            }}
          />
        </Field>
      </div>
      <Field id={`${id}-dockerfile`} label="Dockerfile">
        <Input
          id={`${id}-dockerfile`}
          required
          value={draft.dockerfile}
          onChange={(event) => change({ dockerfile: event.target.value })}
        />
      </Field>
      <Field
        id={`${id}-context`}
        label="Build context"
        description="Directory relative to the repository root."
      >
        <Input
          id={`${id}-context`}
          aria-describedby={`${id}-context-help`}
          required
          value={draft.buildContext}
          onChange={(event) => change({ buildContext: event.target.value })}
        />
      </Field>
      {draft.buildMode === "managed" && (
        <Disclosure
          className="sm:col-span-2"
          summaryClassName="py-1 text-sm font-medium"
          summary="Advanced build settings"
        >
          <div className="space-y-4 pt-3">
            <Field
              id={`${id}-target`}
              label="Dockerfile stage"
              description="Leave blank to build the final stage."
            >
              <Input
                id={`${id}-target`}
                aria-describedby={
                  targetError
                    ? `${id}-target-error ${id}-target-help`
                    : `${id}-target-help`
                }
                aria-invalid={Boolean(targetError)}
                value={draft.buildTarget ?? ""}
                onChange={(event) =>
                  change({ buildTarget: event.target.value })
                }
              />
              {targetError && (
                <p
                  id={`${id}-target-error`}
                  className="text-xs text-destructive"
                >
                  {targetError}
                </p>
              )}
            </Field>
            <fieldset
              className="space-y-3"
              aria-describedby={
                argumentError ? `${id}-arguments-error` : undefined
              }
            >
              <legend className="text-sm font-medium">
                Non-secret build arguments
              </legend>
              {buildArguments.map((argument, index) => {
                const row = `${id}-argument-${argument.id}`;
                return (
                  <div
                    key={argument.id}
                    className="grid items-start gap-2 sm:grid-cols-[minmax(0,1fr)_minmax(0,2fr)_auto]"
                  >
                    <div className="space-y-1">
                      <Label htmlFor={`${row}-name`}>
                        Name{" "}
                        <span className="sr-only">
                          for argument {index + 1}
                        </span>
                      </Label>
                      <Input
                        id={`${row}-name`}
                        className="font-mono"
                        spellCheck={false}
                        value={argument.name}
                        onChange={(event) =>
                          onArgumentChange(argument.id, {
                            name: event.target.value,
                          })
                        }
                      />
                    </div>
                    <div className="space-y-1">
                      <Label htmlFor={`${row}-value`}>
                        Value{" "}
                        <span className="sr-only">
                          for argument {index + 1}
                        </span>
                      </Label>
                      <Textarea
                        id={`${row}-value`}
                        rows={1}
                        className="min-h-10 font-mono"
                        spellCheck={false}
                        value={argument.value}
                        onChange={(event) =>
                          onArgumentChange(argument.id, {
                            value: event.target.value,
                          })
                        }
                      />
                    </div>
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      className="justify-self-start sm:mt-6"
                      aria-label={`Remove build argument ${index + 1}`}
                      onClick={() => onArgumentRemove(argument.id)}
                    >
                      Remove
                    </Button>
                  </div>
                );
              })}
              {argumentError && (
                <p
                  id={`${id}-arguments-error`}
                  className="text-xs text-destructive"
                >
                  {argumentError}
                </p>
              )}
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={onArgumentAdd}
                disabled={buildArguments.length >= 32}
              >
                Add argument
              </Button>
            </fieldset>
          </div>
        </Disclosure>
      )}
    </>
  );
}
