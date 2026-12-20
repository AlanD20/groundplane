import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import type { Environment, Service } from "@/lib/types";
import { Database } from "lucide-react";
import { FactRow } from "./fact-row";
import { ConnectionInspection } from "./connection-inspection";

export function FactsCard({
  env,
  service,
}: {
  env: Environment;
  service?: Service;
}) {
  const attaches = env.attaches.filter(
    (attach) =>
      (!service || attach.serviceId === service.id) &&
      (attach.factLoadError || attach.factSets.some((set) => set.facts.length)),
  );

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Database className="size-4 text-muted-foreground" /> Connection
          values
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        {attaches.length > 0 && (
          <p className="text-xs text-muted-foreground">
            Use Configuration to make a connection value available to a Service.
          </p>
        )}
        <ConnectionInspection
          scope={service?.id ?? env.id}
          env={env}
          attaches={attaches}
          showValues
        >
          {({ attach, backingName }) => (
            <>
              <header className="border-b border-border pb-3">
                <h3 className="text-sm font-semibold [overflow-wrap:anywhere]">
                  {attach.name}
                </h3>
                <p className="text-xs text-muted-foreground">
                  {[attach.service, backingName].filter(Boolean).join(" · ")}
                </p>
              </header>
              {attach.factLoadError && (
                <p
                  role="alert"
                  className="text-sm text-destructive [overflow-wrap:anywhere]"
                >
                  {attach.factLoadError}
                </p>
              )}
              {attach.factSets
                .filter((set) => set.facts.length > 0)
                .map((set) => (
                  <div
                    key={set.grantAttachId ?? "own"}
                    className="divide-y divide-border [&>div]:py-3"
                  >
                    {set.grantAttachId && (
                      <p className="py-2 text-xs font-medium text-muted-foreground">
                        Granted by{" "}
                        {env.attaches.find(
                          (item) => item.id === set.grantAttachId,
                        )?.name ?? set.grantAttachId}
                      </p>
                    )}
                    {set.facts.map((fact) => (
                      <FactRow
                        key={fact.key}
                        attachId={attach.id}
                        grantAttachId={set.grantAttachId}
                        k={fact.key}
                        secret={fact.secret}
                      />
                    ))}
                  </div>
                ))}
            </>
          )}
        </ConnectionInspection>
      </CardContent>
    </Card>
  );
}
