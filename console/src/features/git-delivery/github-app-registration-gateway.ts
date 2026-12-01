import type { Scope } from "./api-runtime";

export type GitHubAppRegistrationInput = {
  name: string;
  previews: boolean;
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

export function configuredConsoleURL(
  origin: string | undefined,
  current: URL,
): URL | undefined {
  if (!origin || origin === current.origin) return;
  try {
    const url = new URL(origin);
    if (!["http:", "https:"].includes(url.protocol) || url.origin !== origin)
      return;
    url.pathname = current.pathname;
    if (current.searchParams.get("view") === "integrations")
      url.searchParams.set("view", "integrations");
    return url;
  } catch {
    return;
  }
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
