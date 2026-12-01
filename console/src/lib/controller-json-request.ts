import {
  ControllerTransportError,
  controllerResponseError,
} from "./controller-request-errors";
import { newULID } from "./utils";
import { reportAcceptedTasks } from "@/features/task/accepted-tasks";
import { reportResourceChange } from "./resource-observation";

export async function controllerRequest<Response>(
  path: string,
  expectedStatus: number | readonly number[],
  init: {
    method?: "GET" | "POST" | "PATCH" | "PUT" | "DELETE";
    body?: unknown;
    signal?: AbortSignal;
    idempotencyKey?: string;
    ifMatch?: string;
    readOnlyPost?: boolean;
    consoleOrigin?: string;
    onResponseHeaders?: (headers: Headers) => void;
  } = {},
): Promise<Response> {
  const method = init.method ?? "GET";
  const mutating =
    method !== "GET" && !(method === "POST" && init.readOnlyPost);
  const headers = new Headers({ Accept: "application/json" });
  if (init.body !== undefined) headers.set("Content-Type", "application/json");
  if (mutating)
    headers.set("Idempotency-Key", init.idempotencyKey ?? newULID());
  if (init.ifMatch) headers.set("If-Match", init.ifMatch);
  if (init.consoleOrigin)
    headers.set("X-GP-Console-Origin", init.consoleOrigin);
  const requestBody =
    init.body === undefined ? undefined : JSON.stringify(init.body);
  let response: globalThis.Response;
  try {
    response = await fetch(`/api/v1${path}`, {
      method,
      headers,
      body: requestBody,
      signal: init.signal,
      redirect: init.consoleOrigin ? "error" : undefined,
    });
  } catch (error) {
    const detail =
      error instanceof Error
        ? error.message
        : "request failed before an HTTP response";
    throw new ControllerTransportError(`${method} ${path}: ${detail}`, error);
  }
  if (
    !(typeof expectedStatus === "number"
      ? response.status === expectedStatus
      : expectedStatus.includes(response.status))
  ) {
    throw await controllerResponseError(response, method, path);
  }
  init.onResponseHeaders?.(response.headers);
  const body: unknown =
    response.status === 204 ? undefined : await response.json();
  if (mutating) {
    reportResourceChange(true);
    reportAcceptedTasks(body);
  }
  return body as Response;
}

export function waitForRequest<T>(
  request: Promise<T>,
  signal?: AbortSignal,
): Promise<T> {
  if (!signal) return request;
  if (signal.aborted)
    return Promise.reject(
      signal.reason ?? new DOMException("Aborted", "AbortError"),
    );
  return new Promise<T>((resolve, reject) => {
    const abort = () =>
      reject(signal.reason ?? new DOMException("Aborted", "AbortError"));
    signal.addEventListener("abort", abort, { once: true });
    void request
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}
