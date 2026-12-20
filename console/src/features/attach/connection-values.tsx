import { Link } from "react-router-dom";
import { FactRow, factGridColumns } from "./fact-row";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";
import type { Attach, Environment, EnvironmentEntry } from "@/lib/types";

function factIdentity(grantAttachId: string | undefined, key: string) {
  return JSON.stringify([grantAttachId ?? "", key]);
}

export function ConnectionValues({
  attach,
  env,
}: {
  attach: Attach;
  env: Environment;
}) {
  const service = env.services.find(
    (item) => item.id === attach.serviceId || item.name === attach.service,
  );
  const mappings = new Map<string, EnvironmentEntry[]>();
  for (const entry of env.entries) {
    if (entry.source.kind !== "fact" || entry.source.attachId !== attach.id)
      continue;
    const identity = factIdentity(
      entry.source.grantAttachId,
      entry.source.fact,
    );
    const entries = mappings.get(identity) ?? [];
    entries.push(entry);
    mappings.set(identity, entries);
  }
  const sets = attach.factSets.filter(({ facts }) => facts.length > 0);
  const valueCount = sets.reduce((count, { facts }) => count + facts.length, 0);
  const mappedCount = sets.reduce(
    (count, { grantAttachId, facts }) =>
      count +
      facts.filter(({ key }) => mappings.has(factIdentity(grantAttachId, key)))
        .length,
    0,
  );

  return (
    <section aria-label="Connection values and usage" className="space-y-3">
      <header className="flex flex-wrap items-baseline justify-between gap-2">
        <h3 className="text-sm font-semibold">Connection values</h3>
        {valueCount > 0 && (
          <span className="text-xs text-muted-foreground">
            {mappedCount} of {valueCount} mapped
          </span>
        )}
      </header>
      {!valueCount && !attach.factLoadError && (
        <p className="rounded-lg bg-muted/50 p-3 text-sm text-muted-foreground">
          {attach.status === "healthy"
            ? "This connection provides no configuration values."
            : "Values will appear when this connection is ready."}
        </p>
      )}
      {valueCount > 0 && (
        <div
          aria-hidden
          className={cn(
            "hidden gap-2 border-b border-border pb-2 text-xs font-medium text-muted-foreground @[38rem]:grid",
            factGridColumns,
          )}
        >
          <span>Key</span>
          <span>Value</span>
          <span>Used in</span>
        </div>
      )}
      {sets.map((set) => (
        <div
          key={set.grantAttachId ?? "own"}
          className="divide-y divide-border"
        >
          {set.grantAttachId && (
            <p className="pb-2 text-xs font-medium text-muted-foreground">
              Shared credentials ·{" "}
              {env.attaches.find(
                (candidate) => candidate.id === set.grantAttachId,
              )?.name ?? set.grantAttachId}
            </p>
          )}
          {set.facts.map((fact) => {
            const usedBy =
              mappings.get(factIdentity(set.grantAttachId, fact.key)) ?? [];
            const query = new URLSearchParams({
              view: "overview",
              service: service?.id ?? "",
              serviceTab: "entries",
              fromConnection: attach.id,
              connectionValue: fact.key,
            });
            if (set.grantAttachId)
              query.set("connectionGrant", set.grantAttachId);
            return (
              <div key={fact.key} className="py-2">
                <FactRow
                  attachId={attach.id}
                  grantAttachId={set.grantAttachId}
                  k={fact.key}
                  secret={fact.secret}
                  usage={
                    <div className="flex min-w-0 flex-wrap items-center gap-1.5 text-xs text-muted-foreground">
                      {usedBy.map((entry) => (
                        <Badge
                          key={entry.id}
                          variant="muted"
                          className="max-w-full whitespace-normal [overflow-wrap:anywhere]"
                        >
                          {entry.key ?? entry.path}
                        </Badge>
                      ))}
                      {service ? (
                        <Link
                          className="text-primary hover:underline"
                          to={`?${query}`}
                          aria-label={`Use ${fact.key} in variable`}
                        >
                          Use in variable
                        </Link>
                      ) : (
                        !usedBy.length && <span>Unmapped</span>
                      )}
                    </div>
                  }
                />
              </div>
            );
          })}
        </div>
      ))}
    </section>
  );
}
