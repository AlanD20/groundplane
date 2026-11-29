import { useEffect, useState } from "react";
import {
  listAllRemoteHosts,
  type RemoteHost,
} from "@/features/remote-host/remote-host-api";
import { ControllerRequestError } from "@/lib/controller-request-errors";

export const localDeploymentHost = "local";

export function useDeploymentHosts(enabled: boolean, owner: string) {
  const [retry, setRetry] = useState(0);
  const key = `${owner}:${retry}`;
  const [result, setResult] = useState<{
    key: string;
    hosts: RemoteHost[];
    error?: string;
  }>();

  useEffect(() => {
    if (!enabled) return;
    const request = new AbortController();
    void listAllRemoteHosts(request.signal).then(
      (hosts) => {
        if (!request.signal.aborted)
          setResult({
            key,
            hosts: hosts.filter((host) => host.state === "enrolled"),
          });
      },
      (cause: unknown) => {
        if (request.signal.aborted) return;
        const unavailable =
          cause instanceof ControllerRequestError && cause.status === 404;
        setResult({
          key,
          hosts: [],
          ...(unavailable ? {} : { error: "Unable to load remote Hosts." }),
        });
      },
    );
    return () => request.abort();
  }, [enabled, key]);

  const current = result?.key === key ? result : undefined;
  const hosts = current?.hosts ?? [];
  const names = new Map<string, number>();
  for (const host of hosts)
    names.set(host.name, (names.get(host.name) ?? 0) + 1);
  const options = hosts
    .map((host) => ({
      value: host.id,
      label:
        names.get(host.name) === 1 ? host.name : `${host.name} (${host.id})`,
    }))
    .sort((a, b) => a.label.localeCompare(b.label));

  return {
    hosts,
    options,
    loading: enabled && !current,
    error: current?.error,
    retry: () => setRetry((attempt) => attempt + 1),
  };
}
