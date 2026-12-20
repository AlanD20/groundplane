import { CollectionToolbar } from "@/components/common/table-controls";
import { Segment, SegmentedControl } from "@/components/ui/segmented-control";

const filters = [
  ["all", "All"],
  ["variable", "Variables"],
  ["secret", "Secrets"],
  ["file", "Files"],
  ["alias", "Aliases"],
] as const;

export function ConfigurationToolbar({
  search,
  onSearch,
  filter,
  onFilter,
  total,
  aliases = false,
  children,
}: {
  search: string;
  onSearch: (value: string) => void;
  filter: string;
  onFilter: (value: string) => void;
  total: number;
  aliases?: boolean;
  children?: React.ReactNode;
}) {
  return (
    <CollectionToolbar
      label="configuration"
      query={search}
      onQueryChange={onSearch}
    >
      <SegmentedControl label="Configuration type">
        {filters.map(([id, label]) =>
          id === "alias" && !aliases ? null : (
            <Segment
              key={id}
              selected={filter === id}
              onClick={() => onFilter(id)}
            >
              {label}
              {id === "all" && <span className="tabular-nums">{total}</span>}
            </Segment>
          ),
        )}
      </SegmentedControl>
      {children}
    </CollectionToolbar>
  );
}
