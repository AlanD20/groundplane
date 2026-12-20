import { CopyButton } from "@/components/common/copy-button";
import {
  RevealValue,
  valueActionWidth,
} from "@/components/common/reveal-value";
import { cn } from "@/lib/utils";
import { useEffect, useState, type ReactNode } from "react";
import { revealAttachFactValue } from "./api";

type FactIdentity = {
  attachId: string;
  grantAttachId?: string;
  k: string;
};

export const factGridColumns =
  "@[38rem]:grid-cols-[minmax(7rem,1fr)_minmax(0,2fr)_minmax(7rem,1fr)]";

export function FactRow({
  attachId,
  grantAttachId,
  k,
  secret,
  usage,
}: FactIdentity & { secret: boolean; usage?: ReactNode }) {
  const identity = `${attachId}/${grantAttachId ?? ""}/${k}`;
  return (
    <div
      className={cn(
        "grid min-w-0 items-center gap-2",
        usage
          ? factGridColumns
          : "@[24rem]:grid-cols-[minmax(0,min(10rem,45%))_minmax(0,1fr)]",
      )}
    >
      <span className="min-w-0 font-mono text-xs text-muted-foreground [overflow-wrap:anywhere]">
        {k}
      </span>
      {secret ? (
        <RevealValue
          key={identity}
          label={k}
          loadValue={() => revealAttachFactValue(attachId, k, grantAttachId)}
        />
      ) : (
        <PublicFactValue
          key={identity}
          attachId={attachId}
          grantAttachId={grantAttachId}
          k={k}
        />
      )}
      {usage}
    </div>
  );
}

function PublicFactValue({ attachId, grantAttachId, k }: FactIdentity) {
  const [value, setValue] = useState<string>();
  const [unavailable, setUnavailable] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    void revealAttachFactValue(
      attachId,
      k,
      grantAttachId,
      controller.signal,
    ).then(
      (result) => {
        if (!controller.signal.aborted) setValue(result);
      },
      () => {
        if (!controller.signal.aborted) setUnavailable(true);
      },
    );
    return () => controller.abort();
  }, [attachId, grantAttachId, k]);

  return (
    <div className="flex min-w-0 items-center gap-1">
      <code
        className="h-9 min-w-0 flex-1 overflow-x-auto rounded-md bg-muted px-3 py-2 font-mono text-sm whitespace-pre"
        aria-label={k}
        aria-busy={value === undefined && !unavailable}
      >
        {value || (
          <span className="font-sans text-xs text-muted-foreground">
            {value === ""
              ? "Empty value"
              : unavailable
                ? "Unavailable"
                : "Loading…"}
          </span>
        )}
      </code>
      <span className="size-8 shrink-0" aria-hidden />
      {value === undefined ? (
        <span className={`h-9 shrink-0 ${valueActionWidth}`} aria-hidden />
      ) : (
        <CopyButton
          className={`h-9 shrink-0 ${valueActionWidth}`}
          value={value}
          label="Copy"
        />
      )}
    </div>
  );
}
