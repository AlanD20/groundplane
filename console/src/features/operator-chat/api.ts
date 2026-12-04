import { controllerRequest } from "@/lib/controller-json-request";
import { controllerResponseError } from "@/lib/controller-request-errors";
import type { components } from "@/lib/api.generated";

export type AccessMode = "read_only" | "read_write";
export type HostScope = "all" | "controller" | "agents";
export type HostCommandPolicyMode = "ask" | "auto" | "no_approval";
export type HostCommandRule = {
  host_id: string;
  executable?: string;
  args?: string[];
  script?: string;
};
export type HostCommandPolicy = {
  mode: HostCommandPolicyMode;
  rules?: HostCommandRule[];
};
export type ChatAccess = {
  mode: AccessMode;
  hosts: HostScope;
  agent_ids: string[];
  host_command_policy?: HostCommandPolicy;
};
export const initialAccess: ChatAccess = {
  mode: "read_only",
  hosts: "agents",
  agent_ids: [],
};
export type ChatProvider = "chatgpt" | "openai" | "anthropic";
export type ChatConnection = {
  id: string;
  provider: ChatProvider;
  label: string;
  model: string;
};
export type ChatModel = { slug: string; display_name: string };
export type ChatHost = {
  id: string;
  name: string;
  kind: "controller" | "agent";
  colocated_agent?: boolean;
};
export type ChatAvailability = {
  enabled: boolean;
  available: boolean;
  authenticated: boolean;
  origin?: string;
  hosts: ChatHost[];
  connections: ChatConnection[];
};
export type ChatSession = ChatAccess & {
  id: string;
  stream_id: string;
  connection_id: string;
  model: string;
};
export type ChatHistoryItem = {
  id: string;
  connection_id: string;
  model: string;
  title: string;
  created_at: string;
  updated_at: string;
};
const eventKinds = [
  "user",
  "text",
  "tool_started",
  "tool_result",
  "approval",
  "done",
  "error",
  "stopped",
  "scope",
] as const;
export type ChatEvent = {
  sequence: number;
  kind: (typeof eventKinds)[number];
  text?: string;
  tool?: string;
  target?: string;
  approval_id?: string;
  task_id?: string;
  command?: string;
  status?: string;
};

const root = "/operator-chat";
const sessionPath = (id: string) =>
  `${root}/sessions/${encodeURIComponent(id)}`;

export type ChatGPTHandoff = {
  origin: string;
  code: string;
  expires_at: string;
  connection_id: string;
};

export function readAvailability(signal?: AbortSignal) {
  return controllerRequest<ChatAvailability>(root, 200, { signal });
}

export function enableOperatorChat(origin: string, idempotencyKey: string) {
  return controllerRequest<ChatAvailability>(`${root}/setup`, 200, {
    method: "POST",
    body: { origin } satisfies components["schemas"]["OperatorChatSetup"],
    consoleOrigin: window.location.origin,
    idempotencyKey,
  });
}

export function openBrowserSession(signal: AbortSignal) {
  return controllerRequest<undefined>(`${root}/browser`, 204, {
    method: "POST",
    consoleOrigin: window.location.origin,
    signal,
  });
}

export function issueCLIChatCredential() {
  return controllerRequest<{ credential: string; expires_at: string }>(
    `${root}/auth/cli`,
    200,
    { method: "POST" },
  );
}

export function startSession(
  connectionId: string,
  page: string,
  idempotencyKey: string,
  model?: string,
) {
  return controllerRequest<ChatSession>(`${root}/sessions`, 201, {
    method: "POST",
    body: { ...initialAccess, connection_id: connectionId, page, model },
    idempotencyKey,
  });
}

export function readChatHistory(
  limit: number,
  offset: number,
  signal: AbortSignal,
) {
  const query = new URLSearchParams({
    limit: String(limit),
    offset: String(offset),
  });
  return controllerRequest<ChatHistoryItem[]>(`${root}/history?${query}`, 200, {
    signal,
  });
}

export function reopenChat(id: string, signal?: AbortSignal) {
  return controllerRequest<ChatSession>(
    `${root}/history/${encodeURIComponent(id)}/open`,
    200,
    { method: "POST", signal },
  );
}

export function readConnectionModels(id: string, signal: AbortSignal) {
  return controllerRequest<ChatModel[]>(
    `${root}/connections/${encodeURIComponent(id)}/models`,
    200,
    { signal },
  );
}

export function saveAccess(
  id: string,
  access: ChatAccess,
  idempotencyKey: string,
) {
  return controllerRequest<ChatSession>(`${sessionPath(id)}/access`, 200, {
    method: "PUT",
    body: access,
    idempotencyKey,
  });
}

export async function sendMessage(
  id: string,
  message: components["schemas"]["OperatorChatMessage"],
  idempotencyKey: string,
) {
  // The Controller accepts a turn with an empty 202 response. The durable
  // user event confirms it in the transcript.
  const path = `/api/v1${sessionPath(id)}/messages`;
  const response = await fetch(path, {
    method: "POST",
    headers: {
      Accept: "application/json",
      "Content-Type": "application/json",
      "Idempotency-Key": idempotencyKey,
    },
    body: JSON.stringify(message),
    redirect: "error",
  });
  if (response.status !== 202)
    throw await controllerResponseError(response, "POST", path);
  await response.body?.cancel();
}

export function replyToApproval(
  id: string,
  approvalID: string,
  approve: boolean,
  idempotencyKey: string,
) {
  return controllerRequest<unknown>(
    `${sessionPath(id)}/approvals/${encodeURIComponent(approvalID)}`,
    204,
    { method: "POST", body: { approve }, idempotencyKey },
  );
}

export function stopChat(id: string, idempotencyKey: string) {
  return controllerRequest<undefined>(`${sessionPath(id)}/stop`, 204, {
    method: "POST",
    idempotencyKey,
  });
}

export function deleteChat(id: string, idempotencyKey: string) {
  return controllerRequest<undefined>(sessionPath(id), 204, {
    method: "DELETE",
    idempotencyKey,
  });
}

export function addConnection(
  body: {
    provider: Exclude<ChatProvider, "chatgpt">;
    label: string;
    model: string;
    secret: string;
  },
  idempotencyKey: string,
) {
  return controllerRequest<ChatConnection>(`${root}/connections`, 201, {
    method: "POST",
    body,
    idempotencyKey,
  });
}

export function startChatGPTHandoff(idempotencyKey: string) {
  return controllerRequest<ChatGPTHandoff>(
    `${root}/connections/chatgpt/start`,
    [200, 201],
    { method: "POST", idempotencyKey },
  );
}

export function removeConnection(id: string, idempotencyKey: string) {
  return controllerRequest<undefined>(
    `${root}/connections/${encodeURIComponent(id)}`,
    204,
    { method: "DELETE", idempotencyKey },
  );
}

function parseEvent(frame: string): ChatEvent | undefined {
  let eventType = "";
  let id = "";
  const data: string[] = [];
  for (const line of frame.split(/\r?\n/)) {
    const colon = line.indexOf(":");
    const field = line.slice(0, colon);
    const value = line.slice(colon + 1).replace(/^ /, "");
    if (field === "event") eventType = value;
    if (field === "id") id = value;
    if (field === "data") data.push(value);
  }
  if (!data.length) return;
  if (eventType !== "chat") throw new Error("Unrecognized chat stream event.");
  const event: ChatEvent = JSON.parse(data.join("\n"));
  if (
    !event ||
    !Number.isSafeInteger(event.sequence) ||
    event.sequence < 1 ||
    id !== String(event.sequence) ||
    !eventKinds.includes(event.kind) ||
    [
      event.text,
      event.tool,
      event.target,
      event.approval_id,
      event.task_id,
      event.command,
      event.status,
    ].some((value) => value !== undefined && typeof value !== "string")
  ) {
    throw new Error("Invalid chat stream event.");
  }
  return event;
}

export async function readChatEvents(
  id: string,
  streamID: string,
  after: number,
  signal: AbortSignal,
  connected: () => void,
  receive: (event: ChatEvent) => void,
) {
  const query = new URLSearchParams({ stream_id: streamID, after: String(after) });
  const path = `/api/v1${sessionPath(id)}/events?${query}`;
  const response = await fetch(path, {
    headers: { Accept: "text/event-stream" },
    cache: "no-store",
    redirect: "error",
    signal,
  });
  if (!response.ok) throw await controllerResponseError(response, "GET", path);
  if (
    response.headers.get("content-type")?.split(";")[0].trim() !==
      "text/event-stream" ||
    !response.body
  ) {
    await response.body?.cancel();
    throw new Error("The Controller returned an invalid chat stream.");
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let buffer = "";
  try {
    connected();
    for (;;) {
      const { value, done } = await reader.read();
      if (signal.aborted) return;
      buffer += decoder.decode(value, { stream: !done });
      let boundary = /\r?\n\r?\n/.exec(buffer);
      while (boundary) {
        if (boundary.index > 262_144)
          throw new Error("Chat stream event too large.");
        const event = parseEvent(buffer.slice(0, boundary.index));
        if (event) receive(event);
        buffer = buffer.slice(boundary.index + boundary[0].length);
        boundary = /\r?\n\r?\n/.exec(buffer);
      }
      if (buffer.length > 262_144)
        throw new Error("Chat stream event too large.");
      if (done) return;
    }
  } finally {
    await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}
