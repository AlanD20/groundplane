import { CopyButton } from "@/components/common/copy-button";
import { Disclosure } from "@/components/common/disclosure";
import { EmptySecretValueBadge } from "@/components/common/empty-secret-value-badge";
import { RevealValue } from "@/components/common/reveal-value";
import { Badge } from "@/components/ui/badge";
import { Button, buttonVariants } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import type { EnvironmentEntry } from "@/lib/types";
import { cn } from "@/lib/utils";
import {
  Braces,
  File,
  KeyRound,
  Link2,
  MoreHorizontal,
  Pencil,
  Trash2,
  X,
} from "lucide-react";
import { useEffect, useRef, type ReactNode } from "react";
import { Link } from "react-router-dom";
import { entryExposureLabel } from "./entry-exposure";

export const entryRowGrid =
  "grid min-w-0 grid-cols-[minmax(0,1fr)_auto] items-center gap-x-4 gap-y-2 @3xl:grid-cols-[minmax(0,1.1fr)_minmax(0,1.4fr)_minmax(0,0.8fr)_7rem]";

export function EntryRow({
  entry,
  environmentName,
  editing,
  editor,
  focused,
  source,
  sourceHref,
  value,
  loadValue,
  dependents,
  disabled,
  onEdit,
  onRemove,
  onCreateAlias,
}: {
  entry: EnvironmentEntry;
  environmentName: string;
  editing: boolean;
  editor?: ReactNode;
  focused: boolean;
  source: string;
  sourceHref?: string;
  value?: string;
  loadValue?: () => Promise<string>;
  dependents: number;
  disabled: boolean;
  onEdit?: () => void;
  onRemove?: () => void;
  onCreateAlias?: () => void;
}) {
  const row = useRef<HTMLLIElement>(null);
  useEffect(() => {
    if (!focused) return;
    row.current?.scrollIntoView({ block: "nearest" });
    row.current?.focus({ preventScroll: true });
  }, [focused]);

  const label = entry.key ?? entry.path ?? entry.id;
  const file = entry.type === "file";
  const alias = entry.source.kind === "entry_ref";
  const kindLabel = alias
    ? entry.secret
      ? "Secret alias"
      : "Alias"
    : file
      ? entry.secret
        ? "Secret file"
        : "File"
      : entry.secret
        ? "Secret"
        : "Variable";
  const Icon = alias ? Link2 : file ? File : entry.secret ? KeyRound : Braces;
  const preview =
    value === undefined ? null : (
      <div className="flex min-w-0 items-start gap-1">
        <code className="block min-h-8 max-h-40 min-w-0 flex-1 overflow-auto rounded-md bg-muted/50 px-2 py-1.5 font-mono text-xs whitespace-pre-wrap [overflow-wrap:anywhere]">
          {value === "" ? (
            <span className="font-sans italic text-muted-foreground">
              Empty value
            </span>
          ) : (
            value
          )}
        </code>
        <CopyButton value={value} label="Copy value" iconOnly />
      </div>
    );
  const sourceKey =
    entry.source.kind === "entry_ref" ? entry.source.entryRef : undefined;

  return (
    <li
      ref={row}
      tabIndex={-1}
      aria-label={label}
      className={cn(
        "scroll-mt-24 px-4 py-3 focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring",
        editing && "bg-primary/5",
      )}
    >
      <div className={entryRowGrid}>
        <div className="min-w-0 space-y-1">
          <div className="flex min-w-0 items-center gap-1.5">
            <Icon
              className="size-4 shrink-0 text-muted-foreground"
              aria-hidden
            />
            <span
              className="min-w-0 font-mono text-sm font-medium [overflow-wrap:anywhere]"
              title={"Owned by Environment " + environmentName}
            >
              {label}
            </span>
            <CopyButton
              value={label}
              label={file ? "Copy path" : "Copy key"}
              iconOnly
            />
          </div>
          <div className="flex flex-wrap gap-1.5">
            <Badge variant="outline">{kindLabel}</Badge>
            <Badge variant="outline">
              {(entry.encryption ?? (entry.secret ? "age" : "none")) === "age"
                ? "Encrypted"
                : "Unencrypted"}
            </Badge>
            {entry.secret && (
              <EmptySecretValueBadge empty={entry.emptySecretValue} />
            )}
          </div>
        </div>

        <div className="col-span-2 min-w-0 space-y-1 @3xl:col-span-1 @3xl:col-start-2 @3xl:row-start-1">
          {sourceKey && sourceHref ? (
            <Link
              to={sourceHref}
              preventScrollReset
              className="inline-flex min-w-0 max-w-full items-center gap-1.5 rounded-sm font-mono text-xs font-medium text-primary underline-offset-2 hover:underline focus-visible:outline-2 focus-visible:outline-ring"
              aria-label={"Go to source variable " + sourceKey}
            >
              <Link2 aria-hidden className="size-3.5 shrink-0" />
              <span className="[overflow-wrap:anywhere]">{sourceKey}</span>
            </Link>
          ) : (
            entry.source.kind !== "literal" && (
              <p className="text-xs text-muted-foreground [overflow-wrap:anywhere]">
                {source}
              </p>
            )
          )}
          {loadValue ? (
            <RevealValue
              loadValue={loadValue}
              label={label}
              file={file}
              sensitive={entry.secret}
            />
          ) : file && value !== undefined ? (
            <Disclosure
              className="min-w-0 rounded-md border border-border"
              summaryClassName="cursor-pointer px-2 py-1.5 text-xs text-muted-foreground"
              summary={<>Preview file contents</>}
            >
              <div className="min-w-0 border-t border-border p-2">
                {preview}
              </div>
            </Disclosure>
          ) : (
            (preview ??
            (entry.source.kind === "literal" && (
              <span className="text-xs text-muted-foreground">
                Value unavailable
              </span>
            )))
          )}
        </div>

        <div className="col-span-2 min-w-0 space-y-1 @3xl:col-span-1 @3xl:col-start-3 @3xl:row-start-1">
          <p
            className="text-xs [overflow-wrap:anywhere]"
            title={entryExposureLabel(entry.exposure)}
          >
            {entryExposureLabel(entry.exposure, true)}
          </p>
          {dependents > 0 && (
            <p className="text-xs text-muted-foreground">
              Used by {dependents} {dependents === 1 ? "alias" : "aliases"}
            </p>
          )}
        </div>

        <div className="col-start-2 row-start-1 flex justify-end gap-0.5 @3xl:col-start-4">
          {onCreateAlias && (
            <Button
              variant="ghost"
              size="icon-sm"
              disabled={disabled}
              onClick={onCreateAlias}
              title={"Create alias for " + label}
              aria-label={"Create alias for " + label}
            >
              <Link2 className="size-3.5" />
            </Button>
          )}
          {onEdit && (
            <Button
              variant="ghost"
              size="icon-sm"
              disabled={disabled}
              onClick={onEdit}
              aria-expanded={editing}
              title={editing ? "Close editor" : "Edit " + label}
              aria-label={editing ? "Close editor" : "Edit " + label}
            >
              {editing ? (
                <X className="size-3.5" />
              ) : (
                <Pencil className="size-3.5" />
              )}
            </Button>
          )}
          {onRemove && (
            <DropdownMenu>
              <DropdownMenuTrigger
                disabled={disabled}
                aria-label={"More actions for " + label}
                className={buttonVariants({
                  variant: "ghost",
                  size: "icon-sm",
                })}
              >
                <MoreHorizontal className="size-4" />
              </DropdownMenuTrigger>
              <DropdownMenuContent>
                <DropdownMenuItem variant="destructive" onClick={onRemove}>
                  <Trash2 /> Remove {kindLabel.toLowerCase()}
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          )}
        </div>
      </div>
      {editor}
    </li>
  );
}
