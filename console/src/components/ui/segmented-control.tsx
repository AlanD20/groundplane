import type { ComponentProps, ReactNode } from "react";
import { Button } from "./button";

export function SegmentedControl({
  label,
  children,
}: {
  label: string;
  children: ReactNode;
}) {
  return (
    <div
      role="group"
      aria-label={label}
      className="inline-flex max-w-full flex-wrap gap-0.5 rounded-lg border border-border bg-card p-0.5"
    >
      {children}
    </div>
  );
}

export function Segment({
  selected,
  ...props
}: Pick<ComponentProps<typeof Button>, "children" | "disabled" | "onClick"> & {
  selected: boolean;
}) {
  return (
    <Button
      type="button"
      size="sm"
      variant="ghost"
      aria-pressed={selected}
      className="selection-surface h-auto min-h-7 max-w-full whitespace-normal"
      {...props}
    />
  );
}
