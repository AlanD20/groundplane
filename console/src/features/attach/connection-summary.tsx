import { CopyButton } from "@/components/common/copy-button";
import type { Service } from "@/lib/types";
import type { ReactNode } from "react";

const adapterPorts = new Map([
  ["postgres", "5432"],
  ["mysql", "3306"],
  ["valkey", "6379"],
]);

export function connectionAddress(service: Service) {
  const host = `gp-${service.id.toLowerCase().replaceAll("_", "-")}`;
  const configuredPort =
    service.expose.length === 1
      ? /^([1-9]\d{0,4})(?:\/tcp)?$/.exec(service.expose[0])?.[1]
      : undefined;
  const port = adapterPorts.get(service.adapter ?? "") ?? configuredPort;
  return { host, port, endpoint: port ? `${host}:${port}` : host };
}

export function ConnectionSummary({
  endpoint,
  fields,
}: {
  endpoint?: string;
  fields: { label: string; value: ReactNode }[];
}) {
  return (
    <dl className="grid grid-cols-2 items-start gap-3 rounded-lg bg-muted/50 p-3 @[36rem]:flex @[36rem]:flex-wrap @[36rem]:gap-x-5">
      {endpoint && (
        <div className="col-span-2 min-w-0">
          <dt className="mb-1 text-xs text-muted-foreground">
            Private endpoint
          </dt>
          <dd className="flex items-center gap-1 font-mono text-xs [overflow-wrap:anywhere]">
            {endpoint}
            <CopyButton value={endpoint} iconOnly label="Copy endpoint" />
          </dd>
        </div>
      )}
      {fields.map(({ label, value }) => (
        <div key={label} className="min-w-0">
          <dt className="mb-1 text-xs text-muted-foreground">{label}</dt>
          <dd className="min-h-7 text-sm [overflow-wrap:anywhere]">{value}</dd>
        </div>
      ))}
    </dl>
  );
}
