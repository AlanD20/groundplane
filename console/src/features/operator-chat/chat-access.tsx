import { useId, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import {
  initialAccess,
  type ChatAccess,
  type ChatHost,
  type HostCommandPolicyMode,
} from "./api";
import { HostCommandPolicyFields } from "./host-command-policy";
import {
  commandRuleDraft,
  resolveCommandPolicy,
} from "./host-command-policy-model";

const modes = [
  { value: "read_only", label: "Read only" },
  { value: "read_write", label: "Read + write" },
];
const scopes = [
  { value: "all", label: "All" },
  { value: "controller", label: "Controller" },
  { value: "agents", label: "Agents" },
];

export function ChatAccessForm({
  access,
  hosts,
  busy,
  close,
  save,
}: {
  access?: ChatAccess;
  hosts: ChatHost[];
  busy: boolean;
  close: () => void;
  save: (access: ChatAccess) => Promise<boolean>;
}) {
  const id = useId();
  const [values, setValues] = useState(access ?? initialAccess);
  const [confirmed, setConfirmed] = useState(false);
  const [commandMode, setCommandMode] = useState<HostCommandPolicyMode>(
    access?.host_command_policy?.mode ?? "ask",
  );
  const [rules, setRules] = useState(() =>
    (access?.host_command_policy?.rules ?? []).map((rule, index) =>
      commandRuleDraft(index, rule),
    ),
  );
  const nextRule = useRef(rules.length);
  const agents = hosts.filter(
    ({ kind, colocated_agent }) => kind === "agent" || colocated_agent,
  );
  const selected = agents.filter(({ id }) => values.agent_ids.includes(id));
  const allSelected = agents.length > 0 && selected.length === agents.length;
  const ruleHosts =
    values.hosts === "all"
      ? hosts
      : values.hosts === "controller"
        ? hosts.filter(({ kind }) => kind === "controller")
        : selected;
  const write = values.mode === "read_write";
  const grantWrite = write && access?.mode !== "read_write";
  const { policy, invalid } = resolveCommandPolicy(
    write ? commandMode : "ask",
    rules,
    ruleHosts,
  );
  const cannotSave = busy || invalid || (grantWrite && !confirmed);

  return (
    <form
      className="space-y-3"
      onSubmit={(event) => {
        event.preventDefault();
        if (cannotSave) return;
        void save({
          mode: values.mode,
          hosts: values.hosts,
          agent_ids:
            values.hosts === "agents" ? selected.map(({ id }) => id) : [],
          ...(policy ? { host_command_policy: policy } : {}),
        }).then((saved) => {
          if (saved) close();
        });
      }}
    >
      <h3 className="text-sm font-semibold">Session access</h3>
      <div className="grid gap-3 @xs:grid-cols-2">
        <div className="space-y-1">
          <Label htmlFor={`${id}-mode`}>Mode</Label>
          <Select
            id={`${id}-mode`}
            value={values.mode}
            options={modes}
            disabled={busy}
            onValueChange={(mode) => {
              if (mode === "read_only" || mode === "read_write")
                setValues((current) => ({ ...current, mode }));
              setConfirmed(false);
            }}
          />
        </div>
        <div className="space-y-1">
          <Label htmlFor={`${id}-hosts`}>Linux host access</Label>
          <Select
            id={`${id}-hosts`}
            value={values.hosts}
            options={scopes}
            disabled={busy}
            onValueChange={(hosts) => {
              if (
                hosts === "all" ||
                hosts === "controller" ||
                hosts === "agents"
              )
                setValues((current) => ({ ...current, hosts }));
            }}
          />
        </div>
      </div>
      {values.hosts === "agents" &&
        (agents.length > 0 ? (
          <fieldset
            className="max-h-44 space-y-2 overflow-auto rounded-lg border border-border px-3 py-2"
            disabled={busy}
          >
            <legend className="sr-only">Eligible Agents</legend>
            <label className="flex items-center gap-2 text-sm font-medium">
              <Checkbox
                ref={(input) => {
                  if (input)
                    input.indeterminate = selected.length > 0 && !allSelected;
                }}
                checked={allSelected}
                onChange={(event) => {
                  const agent_ids = event.target.checked
                    ? agents.map(({ id }) => id)
                    : [];
                  setValues((current) => ({ ...current, agent_ids }));
                }}
              />
              Select all agents
            </label>
            {agents.map((agent) => (
              <label key={agent.id} className="flex items-center gap-2 text-sm">
                <Checkbox
                  checked={values.agent_ids.includes(agent.id)}
                  onChange={(event) => {
                    const checked = event.target.checked;
                    setValues((current) => ({
                      ...current,
                      agent_ids: checked
                        ? [...current.agent_ids, agent.id]
                        : current.agent_ids.filter((id) => id !== agent.id),
                    }));
                  }}
                />
                <span className="min-w-0 break-words">
                  {agent.colocated_agent
                    ? `${agent.name} · Local Agent`
                    : agent.name}
                </span>
              </label>
            ))}
          </fieldset>
        ) : (
          <p className="text-xs text-muted-foreground">No eligible Agents.</p>
        ))}
      {write && (
        <HostCommandPolicyFields
          mode={commandMode}
          rules={rules}
          hosts={ruleHosts}
          disabled={busy}
          onModeChange={setCommandMode}
          onAdd={() => {
            const draft = commandRuleDraft(nextRule.current++);
            draft.host = ruleHosts.length === 1 ? ruleHosts[0].id : "";
            setRules((current) => [...current, draft]);
          }}
          onRemove={(ruleID) =>
            setRules((current) => current.filter(({ id }) => id !== ruleID))
          }
          onRuleChange={(rule) =>
            setRules((current) =>
              current.map((item) => (item.id === rule.id ? rule : item)),
            )
          }
        />
      )}
      {grantWrite && (
        <label className="flex items-start gap-2 rounded-lg border border-warning/40 bg-warning/10 p-2 text-sm">
          <Checkbox
            checked={confirmed}
            disabled={busy}
            className="mt-1"
            onChange={(event) => setConfirmed(event.target.checked)}
          />
          <span>
            Allow this chat to propose changes and run restricted host commands
            under the selected review policy.
          </span>
        </label>
      )}
      <p className="text-xs text-muted-foreground">
        Access applies to the selected host identities. New or replaced hosts
        need a new grant.
      </p>
      <div className="flex flex-wrap gap-2">
        <Button type="submit" size="sm" disabled={cannotSave}>
          Apply access
        </Button>
        <Button type="button" size="sm" variant="outline" onClick={close}>
          Close
        </Button>
      </div>
    </form>
  );
}

export function hostScopeLabel(access: ChatAccess) {
  if (access.hosts === "all") return "All hosts";
  if (access.hosts === "controller") return "Controller";
  if (!access.agent_ids.length) return "Agents · none selected";
  return `Agents · ${access.agent_ids.length} selected`;
}
