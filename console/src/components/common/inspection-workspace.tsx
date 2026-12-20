import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { cn } from "@/lib/utils";
import { ChevronLeft, ChevronRight, PanelLeft } from "lucide-react";
import {
  useId,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";

export type InspectionItem = {
  id: string;
  label: string;
  description?: string;
  icon?: ReactNode;
  status?: ReactNode;
};

export function InspectionWorkspace({
  title,
  items,
  selectedId,
  selectionDisabled = false,
  onSelect,
  selectionLabel,
  detailsLabel,
  emptyMessage,
  toolbar,
  footer,
  pagination,
  totalCount,
  actionId,
  children,
}: {
  title: string;
  items: InspectionItem[];
  selectedId?: string;
  selectionDisabled?: boolean;
  onSelect: (id: string) => void;
  selectionLabel: string;
  detailsLabel: string;
  emptyMessage: string;
  toolbar: ReactNode;
  footer?: ReactNode;
  pagination?: {
    ids: readonly string[];
    pageSize: number;
    setPage: (page: number) => void;
  };
  totalCount?: number;
  actionId?: string;
  children: ReactNode;
}) {
  const listId = useId();
  const [listCollapsed, setListCollapsed] = useState(false);
  const [mobileDetails, setMobileDetails] = useState(false);
  const workspace = useRef<HTMLDivElement>(null);
  const list = useRef<HTMLDivElement>(null);
  const rows = useRef<HTMLUListElement>(null);
  const selectedRow = useRef<HTMLButtonElement>(null);
  const detail = useRef<HTMLElement>(null);
  const mobileBack = useRef<HTMLButtonElement>(null);
  const focusTarget = useRef<"row" | "list" | "details" | null>(null);
  const orderedIds = pagination?.ids ?? items.map(({ id }) => id);
  const selectedIndex = selectedId ? orderedIds.indexOf(selectedId) : -1;
  const itemLabel = selectionLabel.replace(/^select /i, "").toLowerCase();
  const showMobileDetails = mobileDetails && !!selectedId;

  useLayoutEffect(() => {
    const card = list.current;
    const page = card?.closest("main");
    if (!card || !page) return;

    const measure = () => {
      card.style.setProperty(
        "--list-top",
        Math.min(16, page.clientHeight - card.offsetHeight - 16) + "px",
      );
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(card);
    observer.observe(page);
    return () => observer.disconnect();
  }, []);

  useLayoutEffect(() => {
    const row = selectedRow.current;
    const listRows = rows.current;
    if (row && listRows && row.getClientRects().length) {
      const { top, bottom } = row.getBoundingClientRect();
      const bounds = listRows.getBoundingClientRect();
      if (top < bounds.top) listRows.scrollTop -= bounds.top - top + 4;
      if (bottom > bounds.bottom)
        listRows.scrollTop += bottom - bounds.bottom + 4;
    }

    if (focusTarget.current === "list")
      workspace.current?.scrollIntoView({ block: "start" });
    if (focusTarget.current === "row" || focusTarget.current === "list") {
      row?.focus({ preventScroll: true });
    }
    if (
      focusTarget.current === "details" &&
      mobileBack.current?.getClientRects().length
    ) {
      workspace.current?.scrollIntoView({ block: "start" });
      detail.current?.focus({ preventScroll: true });
    }
    focusTarget.current = null;
  }, [selectedId, listCollapsed, mobileDetails]);

  function selectAt(index: number) {
    const id = orderedIds[index];
    if (!id || selectionDisabled) return;
    if (pagination && !items.some((item) => item.id === id)) {
      pagination.setPage(Math.floor(index / pagination.pageSize));
    }
    onSelect(id);
  }

  return (
    <div ref={workspace} className="@container min-w-0 scroll-mt-3">
      <div
        className={cn(
          "grid min-w-0 items-start gap-4",
          !listCollapsed &&
            "@min-[50rem]:grid-cols-[minmax(15rem,19rem)_minmax(0,1fr)]",
        )}
      >
        <Card
          id={listId}
          ref={list}
          className={cn(
            "min-w-0 @min-[50rem]:sticky @min-[50rem]:top-(--list-top)",
            showMobileDetails && "hidden",
            listCollapsed ? "@min-[50rem]:hidden" : "@min-[50rem]:block",
          )}
        >
          <CardHeader className="gap-3 px-4 py-3">
            <div className="flex items-baseline justify-between gap-2">
              <CardTitle>{title}</CardTitle>
              <span className="shrink-0 text-xs tabular-nums text-muted-foreground">
                {orderedIds.length}
                {totalCount !== undefined &&
                  totalCount !== orderedIds.length &&
                  ` of ${totalCount}`}
              </span>
            </div>
            {toolbar}
          </CardHeader>
          <CardContent className="space-y-2 p-2">
            {items.length ? (
              <ul
                ref={rows}
                aria-label={selectionLabel}
                className="max-h-96 space-y-0.5 overflow-y-auto p-1"
              >
                {items.map(({ id, label, description, icon, status }) => (
                  <li key={id}>
                    <button
                      ref={id === selectedId ? selectedRow : undefined}
                      type="button"
                      data-action-id={actionId}
                      aria-pressed={id === selectedId}
                      disabled={selectionDisabled && id !== selectedId}
                      onClick={() => {
                        if (!mobileDetails) focusTarget.current = "details";
                        setMobileDetails(true);
                        onSelect(id);
                      }}
                      onKeyDown={(event) => {
                        const offset =
                          event.key === "ArrowDown"
                            ? 1
                            : event.key === "ArrowUp"
                              ? -1
                              : 0;
                        if (
                          !offset ||
                          selectionDisabled ||
                          event.altKey ||
                          event.ctrlKey ||
                          event.metaKey ||
                          event.shiftKey
                        )
                          return;
                        event.preventDefault();
                        const index = orderedIds.indexOf(id) + offset;
                        if (!orderedIds[index]) return;
                        if (orderedIds[index] === selectedId) {
                          selectedRow.current?.focus();
                          return;
                        }
                        focusTarget.current = "row";
                        selectAt(index);
                      }}
                      className="flex min-h-11 w-full min-w-0 items-center gap-2 rounded-md border border-transparent px-2.5 py-1 text-left text-sm hover:bg-muted/60 focus-visible:outline-2 focus-visible:outline-ring aria-pressed:border-border aria-pressed:bg-accent aria-pressed:shadow-[inset_3px_0_var(--primary)] disabled:opacity-60"
                    >
                      {icon && (
                        <span
                          aria-hidden
                          className="shrink-0 text-muted-foreground"
                        >
                          {icon}
                        </span>
                      )}
                      <span className="min-w-0 flex-1 [overflow-wrap:anywhere]">
                        <span className="block font-medium">{label}</span>
                        {description && (
                          <span className="block text-xs text-muted-foreground">
                            {description}
                          </span>
                        )}
                      </span>
                      {status}
                      {id === selectedId && (
                        <ChevronRight
                          className="size-3.5 shrink-0 text-primary"
                          aria-hidden
                        />
                      )}
                    </button>
                  </li>
                ))}
              </ul>
            ) : (
              <p
                role="status"
                className="px-2 py-3 text-sm text-muted-foreground"
              >
                {emptyMessage}
              </p>
            )}
            {footer && <div className="px-2 pb-1">{footer}</div>}
          </CardContent>
        </Card>
        <section
          ref={detail}
          tabIndex={-1}
          aria-label={detailsLabel}
          className={cn(
            "min-h-[clamp(20rem,65dvh,42rem)] min-w-0 rounded-xl border border-border bg-card outline-none [overflow-anchor:none] @min-[50rem]:block @min-[50rem]:min-h-[clamp(32rem,80dvh,56rem)]",
            !showMobileDetails && "hidden",
          )}
        >
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-3 py-2">
            <Button
              ref={mobileBack}
              size="sm"
              variant="outline"
              className="@min-[50rem]:hidden"
              aria-controls={listId}
              onClick={() => {
                focusTarget.current = "list";
                setMobileDetails(false);
              }}
            >
              <ChevronLeft aria-hidden /> List
            </Button>
            <Button
              size="sm"
              variant="ghost"
              className="hidden @min-[50rem]:inline-flex"
              aria-controls={listId}
              aria-expanded={!listCollapsed}
              onClick={() => setListCollapsed(!listCollapsed)}
            >
              <PanelLeft aria-hidden />{" "}
              {listCollapsed ? "Show list" : "Hide list"}
            </Button>
            {selectedIndex >= 0 && (
              <nav
                aria-label={`${itemLabel} navigation`}
                className="flex items-center gap-2"
              >
                <Button
                  size="icon-sm"
                  variant="ghost"
                  aria-label={`Previous ${itemLabel}`}
                  disabled={selectionDisabled || selectedIndex === 0}
                  onClick={() => selectAt(selectedIndex - 1)}
                >
                  <ChevronLeft aria-hidden />
                </Button>
                <span
                  role="status"
                  className="text-xs tabular-nums text-muted-foreground"
                >
                  {selectedIndex + 1} of {orderedIds.length}
                </span>
                <Button
                  size="icon-sm"
                  variant="ghost"
                  aria-label={`Next ${itemLabel}`}
                  disabled={
                    selectionDisabled || selectedIndex + 1 === orderedIds.length
                  }
                  onClick={() => selectAt(selectedIndex + 1)}
                >
                  <ChevronRight aria-hidden />
                </Button>
              </nav>
            )}
          </div>
          <div className="space-y-3 p-4">
            {(selectedId && children) || (
              <p className="text-sm text-muted-foreground">{emptyMessage}</p>
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
