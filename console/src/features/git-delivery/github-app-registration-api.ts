import type { components } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import type { Scope } from "./api-runtime";
import {
  isGitHubRegistrationID,
  type GitHubAppInstallation,
  type GitHubAppRegistrationGateway,
  type GitHubAppRegistrationStatus,
} from "./github-app-registration-gateway";
import type { useGitDeliveryReplay } from "./replay-runtime";

type Schemas = components["schemas"];
type Registration = Schemas["GitHubAppRegistration"];
type ReplayWrite = ReturnType<typeof useGitDeliveryReplay>["write"];

const registrations = "/github-app-registrations";
const pageLimit = 100;
const maximumPages = 100;

function registrationPath(id: string) {
  if (!isGitHubRegistrationID(id))
    throw new Error("Invalid GitHub App setup ID.");
  return `${registrations}/${encodeURIComponent(id)}`;
}

function scopeQuery(scope: Scope) {
  return new URLSearchParams({ scope_kind: scope.kind, scope_id: scope.id });
}

function sameScope(returned: Scope, requested: Scope) {
  return returned.id === requested.id && returned.kind === requested.kind;
}

function registeredStatus(
  registration: Registration,
  scope: Scope,
  expectedId: string,
): GitHubAppRegistrationStatus {
  if (registration.id !== expectedId || !sameScope(registration.scope, scope))
    throw new Error("Unexpected GitHub App setup scope.");
  const { phase, expires_at: expiresAt } = registration;
  if (!Number.isFinite(Date.parse(expiresAt)))
    throw new Error("Invalid GitHub App setup expiry.");
  switch (phase) {
    case "awaiting_installation":
      if (!registration.app_slug || !registration.install_url)
        throw new Error("GitHub App installation is unavailable.");
      return {
        phase,
        expiresAt,
        appSlug: registration.app_slug,
        installURL: registration.install_url,
      };
    case "connected":
      if (!registration.connection_id)
        throw new Error("GitHub App connection is unavailable.");
      return { phase, expiresAt, connectionId: registration.connection_id };
    case "awaiting_github":
    case "exchanging":
    case "exchange_unknown":
    case "cancelled":
    case "expired":
      return { phase, expiresAt };
  }
  throw new Error("GitHub App setup status is unavailable.");
}

async function checkInstallations(
  scope: Scope,
  id: string,
  signal: AbortSignal,
) {
  const path = `${registrationPath(id)}/installations`;
  const query = scopeQuery(scope);
  query.set("limit", String(pageLimit));
  const installations: GitHubAppInstallation[] = [];
  const seenIds = new Set<number>();
  const seenCursors = new Set<string>();
  for (let page = 0; page < maximumPages; page++) {
    signal.throwIfAborted();
    const response = await controllerRequest<
      Schemas["GitHubAppRegistrationInstallations"]
    >(`${path}?${query}`, 200, { signal });
    signal.throwIfAborted();
    if (!Array.isArray(response.installations))
      throw new Error("Invalid GitHub installation inventory. Check again.");
    for (const choice of response.installations) {
      if (
        !Number.isSafeInteger(choice.id) ||
        choice.id < 1 ||
        seenIds.has(choice.id)
      )
        throw new Error("Invalid GitHub installation inventory. Check again.");
      seenIds.add(choice.id);
      installations.push({
        id: choice.id,
        account: choice.account,
        accountType:
          choice.account_type === "Organization" ? "organization" : "personal",
        eligibility: choice.eligibility,
        repositorySelection: choice.repository_selection,
        repositories: choice.repositories ? {
          fullNames: choice.repositories.map((repo) => repo.full_name),
          hasMore: choice.has_more_repositories ?? false,
        } : undefined,
      });
    }
    const cursor = response.next_cursor;
    if (!cursor) return { installations };
    if (seenCursors.has(cursor))
      throw new Error(
        "GitHub installation inventory repeated a page. Check again.",
      );
    seenCursors.add(cursor);
    query.set("cursor", cursor);
  }
  throw new Error(
    "GitHub installation inventory exceeded the supported limit.",
  );
}

export function createGitHubAppRegistrationGateway(
  write: ReplayWrite,
): GitHubAppRegistrationGateway {
  return {
    async begin(scope, input, signal) {
      const { consoleOrigin, ...registrationInput } = input;
      const body: Schemas["GitHubAppRegistrationBeginRequest"] = {
        scope,
        ...registrationInput,
      };
      const response = await write(
        "begin",
        JSON.stringify([body, consoleOrigin]),
        (key) =>
          controllerRequest<Schemas["GitHubAppRegistrationLaunch"]>(
            registrations,
            201,
            {
              method: "POST",
              body,
              signal,
              idempotencyKey: key,
              consoleOrigin,
            },
          ),
      );
      const { registration, browser_url: browserURL } = response;
      if (!isGitHubRegistrationID(registration.id) || !browserURL)
        throw new Error("GitHub App setup link is unavailable.");
      const status = registeredStatus(registration, scope, registration.id);
      if (status.phase !== "awaiting_github")
        throw new Error("GitHub App setup is already in progress.");
      return { id: registration.id, expiresAt: status.expiresAt, browserURL };
    },
    async status(scope, id, signal) {
      const result = await controllerRequest<Registration>(
        `${registrationPath(id)}?${scopeQuery(scope)}`,
        200,
        { signal },
      );
      return registeredStatus(result, scope, id);
    },
    checkInstallations,
    async connect(scope, id, input, signal) {
      const body: Schemas["GitHubAppRegistrationConnectRequest"] = {
        installation_id: input.installationId,
      };
      const connection = await write(
        `connect:${id}`,
        JSON.stringify(body),
        (key) =>
          controllerRequest<Schemas["GitHubConnection"]>(
            `${registrationPath(id)}/connect?${scopeQuery(scope)}`,
            201,
            { method: "POST", body, signal, idempotencyKey: key },
          ),
      );
      if (
        !sameScope(connection.scope, scope) ||
        connection.installation_id !== input.installationId ||
        !connection.id
      )
        throw new Error("Unexpected GitHub App connection.");
      return { phase: "connected", connectionId: connection.id };
    },
    cancel(scope, id, signal) {
      return write(`cancel:${id}`, id, (key) =>
        controllerRequest<void>(
          `${registrationPath(id)}?${scopeQuery(scope)}`,
          204,
          { method: "DELETE", signal, idempotencyKey: key },
        ),
      );
    },
  };
}
