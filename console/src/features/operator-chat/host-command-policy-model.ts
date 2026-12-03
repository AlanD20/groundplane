import type {
  ChatHost,
  HostCommandPolicy,
  HostCommandPolicyMode,
  HostCommandRule,
} from "./api";

export const maximumRules = 32;
const maximumArguments = 32;
const maximumCommandBytes = 2048;
const utf8 = new TextEncoder();

export type CommandRuleDraft = {
  id: number;
  host: string;
  kind: "executable" | "script";
  executable: string;
  argumentsJSON: string;
  script: string;
};

export function commandRuleDraft(
  id: number,
  rule?: HostCommandRule,
): CommandRuleDraft {
  return {
    id,
    host: rule?.host_id ?? "",
    kind: rule?.script ? "script" : "executable",
    executable: rule?.executable ?? "",
    argumentsJSON: rule?.args?.length ? JSON.stringify(rule.args) : "",
    script: rule?.script ?? "",
  };
}

function parseArguments(value: string): string[] | undefined {
  if (!value.trim()) return [];
  try {
    const parsed: unknown = JSON.parse(value);
    if (
      Array.isArray(parsed) &&
      parsed.every((entry) => typeof entry === "string")
    )
      return parsed;
  } catch {
    return undefined;
  }
}

function validText(value: string) {
  return !/[\uD800-\uDFFF]/u.test(value) && !value.includes("\0");
}

export function resolveRule(draft: CommandRuleDraft, hosts: ChatHost[]) {
  if (!hosts.some(({ id }) => id === draft.host))
    return { error: "Choose a host in this chat’s access scope." };
  const host_id = draft.host;
  if (draft.kind === "script") {
    if (
      !draft.script ||
      !validText(draft.script) ||
      utf8.encode(draft.script).length > maximumCommandBytes
    )
      return { error: "Enter exact script text up to 2,048 bytes." };
    return { rule: { host_id, script: draft.script } };
  }

  const executable = draft.executable;
  if (
    !executable.startsWith("/") ||
    /\p{Cc}/u.test(executable) ||
    !validText(executable) ||
    executable
      .slice(1)
      .split("/")
      .some((part) => !part || part === "." || part === "..")
  )
    return { error: "Enter an absolute executable path, such as /bin/echo." };
  const args = parseArguments(draft.argumentsJSON);
  if (!args || args.length > maximumArguments || !args.every(validText))
    return { error: "Use a JSON array of up to 32 literal string arguments." };
  if (
    [executable, ...args].reduce(
      (size, value) => size + utf8.encode(value).length,
      0,
    ) > maximumCommandBytes
  )
    return {
      error: "The executable and arguments may total up to 2,048 bytes.",
    };
  return { rule: { host_id, executable, args } };
}

export function resolveCommandPolicy(
  mode: HostCommandPolicyMode,
  rules: CommandRuleDraft[],
  hosts: ChatHost[],
): { policy?: HostCommandPolicy; invalid: boolean } {
  if (mode === "ask") return { invalid: false };
  if (!hosts.length) return { invalid: true };
  if (mode === "no_approval") return { policy: { mode }, invalid: false };
  const accepted = rules.flatMap((rule) => resolveRule(rule, hosts).rule ?? []);
  if (accepted.length !== rules.length || accepted.length > maximumRules)
    return { invalid: true };
  return { policy: { mode, rules: accepted }, invalid: false };
}
