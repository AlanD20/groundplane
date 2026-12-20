import type { ReactNode } from "react";
import { cn } from "@/lib/utils";

export function ComparisonTable({
  label,
  fieldLabel = "Setting",
  currentLabel = "Current",
  proposedLabel,
  className,
  labelClassName,
  children,
  groups,
}: {
  label: string;
  fieldLabel?: string;
  currentLabel?: string;
  proposedLabel?: string;
  className?: string;
  labelClassName?: string;
  children?: ReactNode;
  groups?: { title: string; rows: ReactNode }[];
}) {
  return (
    <div className="overflow-hidden rounded-lg border border-border">
      <table
        aria-label={label}
        className={cn(
          "w-full table-fixed text-left text-sm [overflow-wrap:anywhere]",
          className,
        )}
      >
        <thead className="border-b border-border bg-sidebar text-xs">
          <tr>
            <th
              scope="col"
              className={cn("p-2 font-medium sm:px-3", labelClassName)}
            >
              {fieldLabel}
            </th>
            <th scope="col" className="p-2 font-medium sm:px-3">
              {currentLabel}
            </th>
            {proposedLabel !== undefined && (
              <th scope="col" className="p-2 font-medium sm:px-3">
                {proposedLabel}
              </th>
            )}
          </tr>
        </thead>
        {groups ? (
          groups.map(({ title, rows }) => (
            <tbody
              key={title}
              className="divide-y divide-border border-b border-border last:border-b-0"
            >
              <tr>
                <th
                  scope="rowgroup"
                  colSpan={proposedLabel === undefined ? 2 : 3}
                  className="bg-muted/25 px-2 py-1.5 text-xs font-semibold text-muted-foreground sm:px-3"
                >
                  {title}
                </th>
              </tr>
              {rows}
            </tbody>
          ))
        ) : (
          <tbody className="divide-y divide-border">{children}</tbody>
        )}
      </table>
    </div>
  );
}

export function ComparisonRow({
  label,
  current,
  proposed,
  changed,
  className,
  currentClassName,
  proposedClassName,
}: {
  label: ReactNode;
  current: ReactNode;
  proposed?: ReactNode;
  changed?: boolean;
  className?: string;
  currentClassName?: string;
  proposedClassName?: string;
}) {
  return (
    <tr className={cn("align-top", className)}>
      <th scope="row" className="p-2 font-medium sm:px-3">
        {label}
      </th>
      <td className={cn("p-2 sm:px-3", currentClassName)}>{current}</td>
      {proposed !== undefined && (
        <td
          className={cn(
            "p-2 sm:px-3",
            changed && "bg-accent/40",
            proposedClassName,
          )}
        >
          {changed && <span className="sr-only">Changed. </span>}
          {proposed}
        </td>
      )}
    </tr>
  );
}
