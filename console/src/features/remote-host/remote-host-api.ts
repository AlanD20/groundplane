import type { components, operations } from "@/lib/api.generated";
import { controllerRequest } from "@/lib/controller-json-request";
import { ControllerRequestError } from "@/lib/controller-request-errors";

export type RemoteHost = components["schemas"]["RemoteHost"];
export type RemoteHostRegistration =
  components["schemas"]["RemoteHostRegistration"];
export type RemoteHostPage =
  operations["remote-host.list"]["responses"][200]["content"]["application/json"];

const remoteHosts = "/remote-hosts";

export function isRemoteEnrollmentUnavailable(error: unknown): boolean {
  return (
    error instanceof ControllerRequestError &&
    error.status === 503 &&
    error.detail === "Remote Host enrollment is unavailable"
  );
}

export function listRemoteHosts(
  cursor: string,
  signal: AbortSignal,
  limit = 10,
) {
  const query = new URLSearchParams({ limit: String(limit) });
  if (cursor) query.set("cursor", cursor);
  return controllerRequest<RemoteHostPage>(`${remoteHosts}?${query}`, 200, {
    signal,
  });
}

export async function listAllRemoteHosts(signal: AbortSignal) {
  const hosts: RemoteHost[] = [];
  const seen = new Set<string>();
  let cursor = "";
  do {
    const page = await listRemoteHosts(cursor, signal, 200);
    hosts.push(...(page.items ?? []));
    cursor = page.next_cursor ?? "";
    if (cursor) {
      if (seen.has(cursor))
        throw new Error("Remote Host pagination did not advance.");
      seen.add(cursor);
    }
  } while (cursor);
  return hosts;
}

function hostPath(id: string) {
  return `${remoteHosts}/${encodeURIComponent(id)}`;
}

export function readRemoteHost(id: string, signal: AbortSignal) {
  return controllerRequest<RemoteHost>(hostPath(id), 200, { signal });
}

export function removeRemoteHost(id: string, idempotencyKey: string) {
  return controllerRequest<void>(hostPath(id), 204, {
    method: "DELETE",
    idempotencyKey,
  });
}

export function fetchRemoteImage(
  host: string,
  image: string,
  idempotencyKey: string,
) {
  const body = {
    image,
  } satisfies components["schemas"]["RemoteImageFetchRequest"];
  type Receipt =
    operations["remote-host.fetch-image"]["responses"][202]["content"]["application/json"];
  return controllerRequest<Receipt>(
    `/hosts/${encodeURIComponent(host)}/images/fetch`,
    202,
    {
      method: "POST",
      body,
      idempotencyKey,
    },
  );
}

export function createRemoteHost(name: string, idempotencyKey: string) {
  const body = {
    name,
  } satisfies components["schemas"]["RemoteHostCreateRequest"];
  return controllerRequest<RemoteHost>(remoteHosts, 201, {
    method: "POST",
    body,
    idempotencyKey,
  });
}

function registrationPath(id: string) {
  return `${hostPath(id)}/registration`;
}

export function issueRemoteRegistration(
  host: RemoteHost,
  idempotencyKey: string,
) {
  const body = {
    expected_generation: host.generation,
  } satisfies components["schemas"]["RemoteHostRegistrationRequest"];
  return controllerRequest<RemoteHostRegistration>(
    registrationPath(host.id),
    201,
    {
      method: "POST",
      body,
      idempotencyKey,
    },
  );
}

export function revealRemoteRegistration(
  hostId: string,
  registrationId: string,
) {
  const query = new URLSearchParams({ registration_id: registrationId });
  return controllerRequest<RemoteHostRegistration>(
    `${registrationPath(hostId)}/reveal?${query}`,
    200,
    { method: "POST" },
  );
}

export function cancelRemoteRegistration(
  hostId: string,
  registrationId: string,
  idempotencyKey: string,
) {
  const query = new URLSearchParams({ registration_id: registrationId });
  return controllerRequest<void>(`${registrationPath(hostId)}?${query}`, 204, {
    method: "DELETE",
    idempotencyKey,
  });
}

export function revokeRemoteEnrollment(
  host: RemoteHost,
  idempotencyKey: string,
) {
  return controllerRequest<void>(
    `${hostPath(host.id)}/enrollment?${new URLSearchParams({ generation: String(host.generation) })}`,
    204,
    {
      method: "DELETE",
      idempotencyKey,
    },
  );
}
