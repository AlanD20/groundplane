import { ChevronLeft, ChevronRight } from "lucide-react";
import { Button } from "@/components/ui/button";

export function DetailNavigation({
  backLabel,
  onBack,
  index,
  count,
  onSelect,
}: {
  backLabel: string;
  onBack: () => void;
  index: number;
  count: number;
  onSelect: (index: number) => void;
}) {
  return (
    <nav
      aria-label="Result navigation"
      className="flex flex-wrap items-center justify-between gap-2 border-b pb-3"
    >
      <Button size="sm" variant="ghost" onClick={onBack}>
        <ChevronLeft />
        {backLabel}
      </Button>
      {index >= 0 && index < count && (
        <div className="flex items-center gap-2 text-xs text-muted-foreground tabular-nums">
          <Button
            size="icon-sm"
            variant="outline"
            aria-label="Previous result"
            disabled={index === 0}
            onClick={() => onSelect(index - 1)}
          >
            <ChevronLeft />
          </Button>
          <span role="status">
            {index + 1} of {count}
          </span>
          <Button
            size="icon-sm"
            variant="outline"
            aria-label="Next result"
            disabled={index + 1 >= count}
            onClick={() => onSelect(index + 1)}
          >
            <ChevronRight />
          </Button>
        </div>
      )}
    </nav>
  );
}
