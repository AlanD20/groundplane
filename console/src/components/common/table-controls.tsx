import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Select, type SelectOption } from "@/components/ui/select";
import { TableHead } from "@/components/ui/table";
import { tablePageSizes, type TablePageSize } from "@/lib/console-preferences";
import { useStore } from "@/lib/store";
import {
  ArrowDown,
  ArrowUp,
  ArrowUpDown,
  ChevronLeft,
  ChevronRight,
  RotateCcw,
  Search,
} from "lucide-react";
import {
  useEffect,
  useState,
  type ComponentProps,
  type ReactNode,
} from "react";

type Direction = "asc" | "desc";
type SortState = {
  field: string;
  direction: Direction;
  sortBy: (field: string) => void;
};

type CollectionFilter = {
  label: string;
  value: string;
  options: SelectOption[];
  onValueChange: (value: string) => void;
  defaultValue?: string;
  searchable?: boolean;
};

function initialValue(filter: CollectionFilter) {
  return filter.defaultValue ?? filter.options[0]?.value ?? "";
}

export function CollectionToolbar({
  query,
  onQueryChange,
  label,
  filters = [],
  onReset,
  children,
}: {
  query: string;
  onQueryChange: (value: string) => void;
  label: string;
  filters?: CollectionFilter[];
  onReset?: () => void;
  children?: ReactNode;
}) {
  const active = filters.filter(
    (filter) => filter.value !== initialValue(filter),
  );
  return (
    <div className="@container flex min-w-0 flex-wrap items-center gap-2">
      <div
        className={
          filters.length
            ? "relative min-w-0 grow basis-50 @max-sm:order-first @max-sm:basis-[calc(100%-2.5rem)]"
            : "relative min-w-0 grow basis-50"
        }
      >
        <Search
          aria-hidden
          className="pointer-events-none absolute top-3 left-3 size-4 text-muted-foreground"
        />
        <Input
          type="search"
          aria-label={`Search ${label}`}
          placeholder={`Search ${label}…`}
          value={query}
          onChange={(event) => onQueryChange(event.target.value)}
          className="pl-9"
        />
      </div>
      {filters.map((filter) => (
        <Select
          key={filter.label}
          aria-label={filter.label}
          value={filter.value}
          placeholder={
            filter.options.find((option) => option.value === filter.value)
              ?.label ?? filter.label
          }
          searchable={filter.searchable}
          options={filter.options}
          onValueChange={filter.onValueChange}
          className="w-auto grow basis-32 @2xl:grow-0 @2xl:basis-40"
        />
      ))}
      {children}
      {filters.length > 0 && (
        <Button
          size="sm"
          variant="ghost"
          className="@max-sm:order-first @max-sm:size-8 @max-sm:p-0"
          disabled={!query && !active.length}
          title="Reset search and filters"
          aria-label={`Reset ${label} search and filters`}
          onClick={
            onReset ??
            (() => {
              if (query) onQueryChange("");
              for (const filter of active)
                filter.onValueChange(initialValue(filter));
            })
          }
        >
          <RotateCcw className="@sm:hidden" />
          <span className="@max-sm:hidden">Reset</span>
        </Button>
      )}
    </div>
  );
}

export function ListToolbar({
  query,
  onQueryChange,
  sort,
  fields,
  label,
  children,
}: {
  query: string;
  onQueryChange: (value: string) => void;
  sort: SortState;
  fields: { value: string; label: string }[];
  label: string;
  children?: ReactNode;
}) {
  return (
    <CollectionToolbar
      query={query}
      onQueryChange={onQueryChange}
      label={label}
    >
      {children}
      <ListSortControls label={label} fields={fields} sort={sort} />
    </CollectionToolbar>
  );
}

export function ListSortControls({
  label,
  fields,
  sort,
}: {
  label: string;
  fields: { value: string; label: string }[];
  sort: SortState;
}) {
  return (
    <div className="flex items-center gap-1">
      <Select
        aria-label={`Sort ${label} by`}
        className="w-36"
        value={sort.field}
        options={fields}
        onValueChange={sort.sortBy}
      />
      <Button
        variant="outline"
        size="icon"
        aria-label={`${sort.direction === "asc" ? "Ascending" : "Descending"} ${label} sort; reverse order`}
        onClick={() => sort.sortBy(sort.field)}
      >
        {sort.direction === "asc" ? (
          <ArrowUp className="size-4" />
        ) : (
          <ArrowDown className="size-4" />
        )}
      </Button>
    </div>
  );
}

export function useTableView<T>(
  items: readonly T[],
  values: Record<string, (item: T) => string | number>,
  initialField: string,
  initialDirection: Direction = "asc",
  resetKey = "",
) {
  const [sort, setSort] = useState({
    field: initialField,
    direction: initialDirection,
  });
  const { defaultTablePageSize } = useStore();
  const [selectedPageSize, setPageSize] = useState<TablePageSize>();
  const pageSize = selectedPageSize ?? defaultTablePageSize;
  const [position, setPosition] = useState({ key: resetKey, page: 0 });
  useEffect(() => {
    setPosition({ key: resetKey, page: 0 });
  }, [resetKey, pageSize]);
  const sorted = [...items].sort((a, b) => {
    const left = values[sort.field](a),
      right = values[sort.field](b);
    const order =
      typeof left === "number" && typeof right === "number"
        ? left - right
        : String(left).localeCompare(String(right), undefined, {
            numeric: true,
          });
    return sort.direction === "asc" ? order : -order;
  });
  const pages = Math.max(1, Math.ceil(sorted.length / pageSize));
  const page = Math.min(
    position.key === resetKey ? position.page : 0,
    pages - 1,
  );
  const setPage = (next: number) =>
    setPosition({
      key: resetKey,
      page: Math.max(0, Math.min(next, pages - 1)),
    });
  return {
    rows: sorted.slice(page * pageSize, (page + 1) * pageSize),
    sortedRows: sorted,
    total: sorted.length,
    page,
    pages,
    pageSize,
    setPage,
    setPageSize: (size: TablePageSize) => {
      setPageSize(size);
      setPage(0);
    },
    ...sort,
    sortBy: (field: string) => {
      if (!values[field]) return;
      setSort({
        field,
        direction:
          sort.field === field && sort.direction === "asc" ? "desc" : "asc",
      });
      setPage(0);
    },
  };
}

export function TableSortHead({
  sort,
  field,
  children,
  ...props
}: ComponentProps<typeof TableHead> & { sort: SortState; field: string }) {
  const active = sort.field === field;
  const Icon = active
    ? sort.direction === "asc"
      ? ArrowUp
      : ArrowDown
    : ArrowUpDown;
  return (
    <TableHead
      {...props}
      aria-sort={
        active
          ? sort.direction === "asc"
            ? "ascending"
            : "descending"
          : "none"
      }
    >
      <Button
        variant="ghost"
        size="content"
        className="gap-1 text-[13px] text-inherit"
        onClick={() => sort.sortBy(field)}
      >
        {children}
        <Icon
          aria-hidden
          className={`size-3.5 shrink-0 ${active ? "text-primary" : "opacity-50"}`}
        />
      </Button>
    </TableHead>
  );
}

export function TablePagination({
  table,
  label = "Rows",
}: {
  table: {
    page: number;
    pages: number;
    total: number;
    pageSize: TablePageSize;
    setPage: (page: number) => void;
    setPageSize: (size: TablePageSize) => void;
  };
  label?: string;
}) {
  if (!table.total) return null;
  return (
    <nav
      aria-label={`${label} pagination`}
      className="flex flex-wrap items-center justify-between gap-3 border-t border-border pt-3"
    >
      <label className="flex items-center gap-2 text-xs text-muted-foreground">
        {label} per page
        <Select
          aria-label={`${label} per page`}
          className="h-8 w-20 bg-card"
          value={String(table.pageSize)}
          options={tablePageSizes.map((size) => ({
            value: String(size),
            label: String(size),
          }))}
          onValueChange={(value) => {
            const size = tablePageSizes.find((size) => String(size) === value);
            if (size) table.setPageSize(size);
          }}
        />
      </label>
      <div className="flex flex-wrap items-center gap-2">
        <span
          role="status"
          className="text-xs text-muted-foreground tabular-nums"
        >
          {table.total ? table.page * table.pageSize + 1 : 0}–
          {Math.min((table.page + 1) * table.pageSize, table.total)} of{" "}
          {table.total}
        </span>
        <Button
          variant="outline"
          size="sm"
          aria-label={`Previous ${label.toLowerCase()} page`}
          disabled={table.page === 0}
          onClick={() => table.setPage(table.page - 1)}
        >
          <ChevronLeft className="size-4" />
        </Button>
        <span className="text-xs text-muted-foreground tabular-nums">
          {table.page + 1} / {table.pages}
        </span>
        <Button
          variant="outline"
          size="sm"
          aria-label={`Next ${label.toLowerCase()} page`}
          disabled={table.page + 1 >= table.pages}
          onClick={() => table.setPage(table.page + 1)}
        >
          <ChevronRight className="size-4" />
        </Button>
      </div>
    </nav>
  );
}
