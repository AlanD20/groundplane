import { useId } from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import type { ChatHost, HostCommandPolicyMode } from "./api";
import {
  maximumRules,
  resolveRule,
  type CommandRuleDraft,
} from "./host-command-policy-model";

const modes = [
  { value: "ask", label: "Ask every time" },
  { value: "auto", label: "Auto-approve exact rules" },
  { value: "no_approval", label: "No approval for restricted commands" },
];
const commandKinds = [
  { value: "executable", label: "Executable and arguments" },
  { value: "script", label: "Script" },
];
export function HostCommandPolicyFields({
  mode,
  rules,
  hosts,
  disabled,
  onModeChange,
  onAdd,
  onRemove,
  onRuleChange,
}: {
  mode: HostCommandPolicyMode;
  rules: CommandRuleDraft[];
  hosts: ChatHost[];
  disabled: boolean;
  onModeChange: (mode: HostCommandPolicyMode) => void;
  onAdd: () => void;
  onRemove: (id: number) => void;
  onRuleChange: (rule: CommandRuleDraft) => void;
}) {
  const id = useId();
  return (
    <fieldset
      className="space-y-2 rounded-lg border border-border p-3"
      disabled={disabled}
    >
      <legend className="px-1 text-sm font-medium">
        Restricted host commands
      </legend>
      <Label htmlFor={`${id}-review`}>Command review</Label>
      <Select
        id={`${id}-review`}
        value={mode}
        options={modes}
        disabled={disabled}
        onValueChange={(next) => {
          if (next === "ask" || next === "auto" || next === "no_approval")
            onModeChange(next);
        }}
      />
      <p className="text-xs text-muted-foreground">
        Privileged actions and Groundplane changes still ask for approval.
        Restricted commands have no access to host credentials.
      </p>
      {mode !== "ask" && !hosts.length && (
        <p className="text-xs text-destructive">
          Select a host for this review policy.
        </p>
      )}
      {mode === "no_approval" && hosts.length > 0 && (
        <p className="text-xs text-warning">
          This chat can run restricted commands on its selected hosts without
          asking.
        </p>
      )}
      {mode === "auto" && (
        <div className="space-y-3">
          <p className="text-xs text-muted-foreground">
            Each rule matches one host and exact command text. Other commands
            still ask.
          </p>
          {rules.map((rule, index) => (
            <CommandRuleFields
              key={rule.id}
              rule={rule}
              hosts={hosts}
              disabled={disabled}
              title={`Rule ${index + 1}`}
              onChange={onRuleChange}
              onRemove={() => onRemove(rule.id)}
            />
          ))}
          {hosts.length > 0 && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={disabled || rules.length >= maximumRules}
              onClick={onAdd}
            >
              Add exact rule
            </Button>
          )}
        </div>
      )}
    </fieldset>
  );
}

function CommandRuleFields({
  rule,
  hosts,
  disabled,
  title,
  onChange,
  onRemove,
}: {
  rule: CommandRuleDraft;
  hosts: ChatHost[];
  disabled: boolean;
  title: string;
  onChange: (next: CommandRuleDraft) => void;
  onRemove: () => void;
}) {
  const id = useId();
  const { error } = resolveRule(rule, hosts);
  const hostOptions = hosts.map((host) => ({
    value: host.id,
    label: host.kind === "controller" ? `${host.name} · Controller` : host.name,
  }));
  const validHost = hostOptions.some(({ value }) => value === rule.host);

  return (
    <div
      role="group"
      aria-labelledby={`${id}-title`}
      className="space-y-2 rounded-md border border-border p-2"
    >
      <div className="flex flex-wrap items-center justify-between gap-1">
        <h4 id={`${id}-title`} className="text-xs font-medium">
          {title}
        </h4>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={disabled}
          onClick={onRemove}
          aria-label={`Remove ${title.toLowerCase()}`}
        >
          Remove
        </Button>
      </div>
      <div className="grid gap-2 @xs:grid-cols-2">
        <div className="min-w-0 space-y-1">
          <Label htmlFor={`${id}-host`}>Host</Label>
          <Select
            id={`${id}-host`}
            options={hostOptions}
            value={validHost ? rule.host : null}
            placeholder="Choose a host"
            disabled={disabled || !hosts.length}
            onValueChange={(host) => onChange({ ...rule, host })}
          />
        </div>
        <div className="min-w-0 space-y-1">
          <Label htmlFor={`${id}-kind`}>Command type</Label>
          <Select
            id={`${id}-kind`}
            options={commandKinds}
            value={rule.kind}
            disabled={disabled}
            onValueChange={(kind) => {
              if (kind === "script" || kind === "executable")
                onChange({ ...rule, kind });
            }}
          />
        </div>
      </div>
      {rule.kind === "script" ? (
        <div className="space-y-1">
          <Label htmlFor={`${id}-script`}>Exact script text</Label>
          <Textarea
            id={`${id}-script`}
            value={rule.script}
            className="font-mono"
            spellCheck={false}
            onChange={(event) =>
              onChange({ ...rule, script: event.target.value })
            }
          />
        </div>
      ) : (
        <>
          <div className="space-y-1">
            <Label htmlFor={`${id}-executable`}>Executable path</Label>
            <Input
              id={`${id}-executable`}
              value={rule.executable}
              className="font-mono"
              placeholder="/bin/echo"
              spellCheck={false}
              onChange={(event) =>
                onChange({ ...rule, executable: event.target.value })
              }
            />
          </div>
          <div className="space-y-1">
            <Label htmlFor={`${id}-arguments`}>
              Arguments (JSON array, optional)
            </Label>
            <Input
              id={`${id}-arguments`}
              value={rule.argumentsJSON}
              className="font-mono"
              placeholder={'["hello world", ""]'}
              spellCheck={false}
              onChange={(event) =>
                onChange({ ...rule, argumentsJSON: event.target.value })
              }
            />
          </div>
        </>
      )}
      {error && <p className="text-xs text-destructive">{error}</p>}
    </div>
  );
}
