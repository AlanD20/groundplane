import type { ReactNode } from "react";
import { ShieldCheck } from "lucide-react";
import { ResourcePanel } from "./resource-panel";
import { IconTile } from "./icon-tile";

export function ConfigurationPanel({
  title = "Configuration",
  actions,
  description,
  children,
}: {
  title?: string;
  actions?: ReactNode;
  description: ReactNode;
  children: ReactNode;
}) {
  return (
    <ResourcePanel
      title={
        <span className="flex items-center gap-2.5">
          <IconTile>
            <ShieldCheck aria-hidden />
          </IconTile>
          {title}
        </span>
      }
      actions={actions}
    >
      <p className="text-sm text-muted-foreground">{description}</p>
      {children}
    </ResourcePanel>
  );
}
