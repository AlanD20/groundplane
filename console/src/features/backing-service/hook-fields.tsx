import { useEffect, useId } from "react";
import { Trash2 } from "lucide-react";
import { Tooltip } from "@/components/ui/tooltip";
import type { BackingHooks } from "./api";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { ArgumentList } from "@/components/common/argument-list";
import { FormSection } from "@/components/ui/form-section";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";

const events = [
  {
    key: "attach",
    label: "On attach",
    description:
      "Provision one consumer and write its declared facts to $GP_RESULT_FILE.",
  },
  {
    key: "detach",
    label: "On detach",
    description:
      "Remove that consumer’s provisioned resources. Saved facts are available as GP_FACT_*.",
  },
  {
    key: "before_stop",
    label: "Before stop",
    description:
      "Run before GP stops this shared service. A failure prevents the operation.",
  },
  {
    key: "after_start",
    label: "After start",
    description:
      "Run after GP starts this shared service. There is no individual consumer.",
  },
] as const;

export function BackingHookFields({
  value,
  onChange,
  onError,
}: {
  value: BackingHooks;
  onChange: (value: BackingHooks) => void;
  onError: (message: string | null) => void;
}) {
  const id = useId();
  useEffect(() => {
    const missingCommand = events.find(({ key }) => {
      const hook = value[key];
      return hook && !hook.command?.[0]?.trim();
    });
    if (missingCommand) {
      onError(`Enter an executable for ${missingCommand.label}.`);
      return;
    }
    const invalidTimeout = events.some(({ key }) => {
      const hook = value[key];
      return (
        hook &&
        (!Number.isInteger(hook.timeout_seconds) ||
          hook.timeout_seconds < 1 ||
          hook.timeout_seconds > 900)
      );
    });
    onError(
      invalidTimeout
        ? "Every enabled hook needs a timeout from 1 to 900 seconds."
        : null,
    );
  }, [value, onError]);
  const facts = value.facts ?? [];
  const inputs = value.inputs ?? [];

  return (
    <div className="flex min-w-0 flex-col gap-5">
      <FormSection
        title="Provisioning hooks (optional)"
        description="Commands run inside the backing container."
      >
        <p className="text-xs text-muted-foreground sm:col-span-2">
          The image needs /bin/sh, timeout with kill-after support, and basic
          file utilities. Your commands must handle retries safely. Do not put
          secrets in command text or print them.
        </p>
        {events.map((event) => {
          const hook = value[event.key];
          return (
            <div
              key={event.key}
              className="grid min-w-0 gap-3 rounded-lg border border-border p-3 sm:col-span-2"
            >
              <label className="flex items-center gap-2 text-sm font-medium">
                <Checkbox
                  checked={!!hook}
                  onChange={(e) => {
                    const next = { ...value };
                    if (e.target.checked) {
                      next[event.key] = { command: [], timeout_seconds: 0 };
                    } else {
                      delete next[event.key];
                    }
                    onChange(next);
                  }}
                />
                {event.label}
              </label>
              <p className="text-xs text-muted-foreground">
                {event.description}
              </p>
              {hook && (
                <>
                  <HookCommand
                    key={`${id}-${event.key}`}
                    id={`${id}-${event.key}`}
                    command={hook.command ?? []}
                    onChange={(command) =>
                      onChange({ ...value, [event.key]: { ...hook, command } })
                    }
                  />
                  <div className="grid gap-1.5">
                    <Label htmlFor={`${id}-${event.key}-timeout`}>
                      Timeout (seconds)
                    </Label>
                    <Input
                      id={`${id}-${event.key}-timeout`}
                      type="number"
                      min={1}
                      max={900}
                      value={hook.timeout_seconds || ""}
                      onChange={(e) =>
                        onChange({
                          ...value,
                          [event.key]: {
                            ...hook,
                            timeout_seconds: Number(e.target.value),
                          },
                        })
                      }
                    />
                    {(!Number.isInteger(hook.timeout_seconds) ||
                      hook.timeout_seconds < 1 ||
                      hook.timeout_seconds > 900) && (
                      <p className="text-xs text-destructive">
                        Enter a whole number from 1 to 900. There is no default
                        timeout.
                      </p>
                    )}
                  </div>
                </>
              )}
            </div>
          );
        })}
      </FormSection>

      <FormSection
        title="Hook inputs"
        description="Additional inputs for your commands."
      >
        {inputs.map((input, index) => {
          const source = input.generate
            ? "password"
            : "secret_ref" in input
              ? "secret"
              : "literal";
          const replace = (next: typeof input) =>
            onChange({
              ...value,
              inputs: inputs.map((item, i) => (i === index ? next : item)),
            });
          return (
            <div
              key={index}
              className="relative grid min-w-0 items-start gap-3 rounded-lg border border-border p-3 pr-12 sm:col-span-2 sm:grid-cols-2"
            >
              <div className="grid gap-1.5">
                <Label htmlFor={`${id}-input-${index}`}>Input key</Label>
                <Input
                  id={`${id}-input-${index}`}
                  value={input.key}
                  placeholder="PORT"
                  onChange={(e) => replace({ ...input, key: e.target.value })}
                />
                <p className="text-xs text-muted-foreground">
                  Available as GP_INPUT_{input.key || "KEY"}
                </p>
              </div>
              <div className="grid gap-1.5">
                <Label htmlFor={`${id}-source-${index}`}>Value source</Label>
                <Select
                  id={`${id}-source-${index}`}
                  value={source}
                  options={[
                    { value: "literal", label: "Plain value" },
                    { value: "secret", label: "Configuration reference" },
                    { value: "password", label: "Generate an Attach password" },
                  ]}
                  onValueChange={(next) =>
                    replace(
                      next === "password"
                        ? { key: input.key, generate: "password" }
                        : next === "secret"
                          ? { key: input.key, secret_ref: "" }
                          : { key: input.key, value: "" },
                    )
                  }
                />
              </div>
              {source !== "password" && (
                <div className="grid gap-1.5 sm:col-span-2">
                  <Label htmlFor={`${id}-value-${index}`}>
                    {source === "secret"
                      ? "Configuration value ID"
                      : "Plain value"}
                  </Label>
                  <Input
                    id={`${id}-value-${index}`}
                    value={
                      source === "secret"
                        ? (input.secret_ref ?? "")
                        : (input.value ?? "")
                    }
                    onChange={(e) =>
                      replace(
                        source === "secret"
                          ? { key: input.key, secret_ref: e.target.value }
                          : { key: input.key, value: e.target.value },
                      )
                    }
                  />
                </div>
              )}
              <Tooltip content="Remove input">
                <Button
                  type="button"
                  variant="ghost"
                  size="icon-sm"
                  aria-label={`Remove input ${input.key || index + 1}`}
                  className="absolute right-2 top-2 text-destructive hover:bg-destructive/10 hover:text-destructive"
                  onClick={() =>
                    onChange({
                      ...value,
                      inputs: inputs.filter((_, i) => i !== index),
                    })
                  }
                >
                  <Trash2 aria-hidden className="size-4" />
                </Button>
              </Tooltip>
            </div>
          );
        })}
        <Button
          type="button"
          variant="outline"
          onClick={() =>
            onChange({ ...value, inputs: [...inputs, { key: "", value: "" }] })
          }
        >
          Add input
        </Button>
      </FormSection>

      <FormSection
        title="Output facts"
        description="Output KEY=value pairs. Mark credentials as sensitive."
      >
        <p className="text-xs text-muted-foreground sm:col-span-2">
          Complete the Attach before applying a Blueprint that uses these facts.
          Producing and consuming new hook facts in the same apply is not
          supported.
        </p>
        {facts.map((fact, index) => (
          <div
            key={index}
            className="flex flex-wrap items-end gap-3 sm:col-span-2"
          >
            <div className="grid min-w-0 flex-1 gap-1.5">
              <Label htmlFor={`${id}-fact-${index}`}>Fact key</Label>
              <Input
                id={`${id}-fact-${index}`}
                value={fact.key}
                placeholder="PASSWORD"
                onChange={(e) =>
                  onChange({
                    ...value,
                    facts: facts.map((item, i) =>
                      i === index ? { ...item, key: e.target.value } : item,
                    ),
                  })
                }
              />
            </div>
            <label className="flex h-9 items-center gap-2 text-sm">
              <Checkbox
                checked={fact.secret}
                onChange={(e) =>
                  onChange({
                    ...value,
                    facts: facts.map((item, i) =>
                      i === index
                        ? { ...item, secret: e.target.checked }
                        : item,
                    ),
                  })
                }
              />{" "}
              Sensitive
            </label>
            <Button
              type="button"
              variant="ghost"
              className="text-destructive hover:text-destructive"
              onClick={() =>
                onChange({
                  ...value,
                  facts: facts.filter((_, i) => i !== index),
                })
              }
            >
              Remove fact
            </Button>
          </div>
        ))}
        <Button
          type="button"
          variant="outline"
          onClick={() =>
            onChange({
              ...value,
              facts: [...facts, { key: "", secret: false }],
            })
          }
        >
          Add fact
        </Button>
      </FormSection>
    </div>
  );
}

function HookCommand({
  id,
  command,
  onChange,
}: {
  id: string;
  command: string[];
  onChange: (command: string[]) => void;
}) {
  const [executable = "", ...args] = command;
  return (
    <div className="grid min-w-0 gap-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Label htmlFor={id}>Executable</Label>
        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={() =>
            onChange([
              "/bin/sh",
              "-c",
              "# Replace this comment with your hook script\nexit 0",
            ])
          }
          disabled={!!executable || args.length > 0}
        >
          Insert shell example
        </Button>
      </div>
      <Input
        id={id}
        className="font-mono"
        spellCheck={false}
        placeholder="/bin/sh"
        value={executable}
        aria-invalid={!executable.trim()}
        aria-describedby={!executable.trim() ? `${id}-error` : undefined}
        onChange={(event) => onChange([event.target.value, ...args])}
      />
      {!executable.trim() && (
        <p id={`${id}-error`} className="text-xs text-destructive">
          Enter the executable to run inside the container.
        </p>
      )}
      <ArgumentList
        id={`${id}-args`}
        label="Arguments"
        description="Each field is one literal argument. For /bin/sh, enter -c first and the full script in the next field."
        values={args}
        onChange={(values) => onChange([executable, ...values])}
        emptyLabel="No arguments"
        resetLabel={false}
        multiline
      />
    </div>
  );
}
