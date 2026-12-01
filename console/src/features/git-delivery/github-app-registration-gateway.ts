import type { Scope } from "./api-runtime";

export type GitHubAppRegistrationInput = {
  name: string;
  previews: boolean;
  consoleOrigin: string;
} & (
  { account: "personal" } | { account: "organization"; organization: string }
);

export type GitHubAppRegistrationLaunch = {
  id: string;
  expiresAt: string;
  browserURL: string;
};

export type GitHubAppRegistrationStatus = { expiresAt: string } & (
  | {
      phase:
        | "awaiting_github"
        | "exchanging"
        | "exchange_unknown"
        | "expired"
        | "cancelled";
    }
  | { phase: "awaiting_installation"; appSlug: string; installURL: string }
  | { phase: "connected"; connectionId: string }
);

export type GitHubAppInstallation = {
  id: number;
  account: string;
  accountType: "personal" | "organization";
  eligibility:
    | "eligible"
    | "suspended"
    | "wrong_account"
    | "all_repositories"
    | "permissions_changed"
    | "no_repositories";
  repositorySelection: "selected" | "all";
  repositories?: { fullNames: readonly string[]; hasMore: boolean };
};

export interface GitHubAppRegistrationGateway {
  begin(
    scope: Scope,
    input: GitHubAppRegistrationInput,
    signal: AbortSignal,
  ): Promise<GitHubAppRegistrationLaunch>;
  status(
    scope: Scope,
    id: string,
    signal: AbortSignal,
  ): Promise<GitHubAppRegistrationStatus>;
  checkInstallations(
    scope: Scope,
    id: string,
    signal: AbortSignal,
  ): Promise<{ installations: readonly GitHubAppInstallation[] }>;
  connect(
    scope: Scope,
    id: string,
    input: { installationId: number },
    signal: AbortSignal,
  ): Promise<{ phase: "connected"; connectionId: string }>;
  cancel(scope: Scope, id: string, signal: AbortSignal): Promise<void>;
}

export type GitHubAppRegistrationEntry = {
  gateway: GitHubAppRegistrationGateway;
  continuationId?: string;
  onContinuationConsumed?: () => void;
};

export function canConnectGitHubInstallation(item: GitHubAppInstallation) {
  return (
    item.eligibility === "eligible" && item.repositorySelection === "selected"
  );
}

const githubOrigin = "https://github.com";
const registrationLaunchPath = "/github/app-registration/launch";
export const registrationContinuationKey = "githubRegistration";

export function githubRegistrationConsoleOrigin(value: string) {
  const raw = value.trim();
  const match =
    /^https?:\/\/(localhost|(?:0|[1-9]\d{0,2})(?:\.(?:0|[1-9]\d{0,2})){3})(?::([1-9]\d{0,4}))?\/?$/.exec(
      raw,
    );
  if (!match || Number(match[2]) > 65535) return undefined;
  const host = match[1];
  if (host !== "localhost") {
    const address = host.split(".").map(Number);
    const [first, second] = address;
    if (
      address.some((octet) => octet > 255) ||
      !(
        first === 10 ||
        first === 127 ||
        (first === 172 && second >= 16 && second <= 31) ||
        (first === 192 && second === 168) ||
        (first === 100 && second >= 64 && second <= 127)
      )
    )
      return undefined;
  }
  return new URL(raw).origin;
}

export function githubRegistrationOriginRecovery(
  requested: string,
  current: URL,
  approvedOrigins: string | undefined,
) {
  const origins =
    approvedOrigins?.split(",").map((value) => value.trim()) ?? [];
  const allowed = origins.filter(
    (origin) => githubRegistrationConsoleOrigin(origin) === origin,
  );
  const approved = allowed.includes(requested);
  const primary = origins[0];
  const target = approved
    ? requested
    : allowed.includes(primary)
      ? primary
      : undefined;
  if (!target || target === current.origin) return { approved };
  const destination = new URL(target);
  destination.pathname = current.pathname;
  if (current.searchParams.get("view") === "integrations")
    destination.searchParams.set("view", "integrations");
  return { approved, destination };
}

export function isGitHubRegistrationID(value: string) {
  return /^ghr_[0-7][0-9A-HJKMNP-TV-Z]{25}$/.test(value);
}

export function githubRegistrationContinuation(search: URLSearchParams) {
  const values = search.getAll(registrationContinuationKey);
  return values.length === 1 && isGitHubRegistrationID(values[0])
    ? values[0]
    : undefined;
}

export function githubRegistrationLaunchURL(
  offered: string,
  origin: string,
  scope: Scope,
  id: string,
): URL | undefined {
  try {
    const url = new URL(offered, origin);
    if (
      url.origin === origin &&
      url.pathname === registrationLaunchPath &&
      !url.username &&
      !url.password &&
      /^#[A-Za-z0-9_-]{43}$/.test(url.hash) &&
      url.searchParams.size === 3 &&
      url.searchParams.get("id") === id &&
      url.searchParams.get("scope_kind") === scope.kind &&
      url.searchParams.get("scope_id") === scope.id
    )
      return url;
  } catch {
    return undefined;
  }
}

function githubURL(value: string, path: string): URL | undefined {
  try {
    const url = new URL(value);
    if (
      url.origin === githubOrigin &&
      url.pathname === path &&
      !url.hash &&
      !url.username &&
      !url.password
    )
      return url;
  } catch {
    return undefined;
  }
}

export function githubInstallationURL(
  value: string,
  slug: string,
): string | undefined {
  if (!/^[a-z0-9][a-z0-9-]{0,99}$/.test(slug)) return;
  const url = githubURL(value, `/apps/${slug}/installations/new`);
  if (url && !url.search) return url.href;
}
