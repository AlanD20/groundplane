import { ResourceTable } from "@/components/common/resource-table";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { useMemo } from "react";
import { parseDocument, stringify } from "yaml";

const MAX_ROWS = 100;
const MAX_VALUE_LENGTH = 600;
const MAX_PATH_DEPTH = 20;

type Row = {
  path: string;
  current?: string;
  proposed?: string;
};

function read(source: string): unknown {
  const document = parseDocument(source, { intAsBigInt: true });
  if (document.errors.length || document.warnings.length)
    throw new Error("This YAML cannot be compared in the browser.");
  return document.toJS({ mapAsMap: true, maxAliasCount: 100 });
}

function decompose(current: string, proposed: string) {
  const rows: Row[] = [];
  let limited = false;

  function toYAML(value: unknown): string | undefined {
    if (value === undefined) return undefined;
    return stringify(value, { lineWidth: 0, sortMapEntries: true }).trimEnd();
  }

  function shorten(value?: string) {
    if (value === undefined || value.length <= MAX_VALUE_LENGTH) return value;
    limited = true;
    return value.slice(0, MAX_VALUE_LENGTH) + "…";
  }

  function visit(before: unknown, after: unknown, path: string[]) {
    if (Object.is(before, after)) return;
    if (
      before instanceof Map &&
      after instanceof Map &&
      path.length < MAX_PATH_DEPTH
    ) {
      const keys = new Set([...before.keys(), ...after.keys()]);
      for (const key of keys) {
        visit(before.get(key), after.get(key), [...path, String(key)]);
        if (rows.length > MAX_ROWS) break;
      }
      return;
    }
    const currentValue = toYAML(before);
    const proposedValue = toYAML(after);
    if (currentValue === proposedValue) return;
    rows.push({
      path: path.join(" › ") || "Document",
      current: shorten(currentValue),
      proposed: shorten(proposedValue),
    });
  }

  try {
    if (current !== proposed) visit(read(current), read(proposed), []);
    return {
      rows: rows.slice(0, MAX_ROWS),
      limited: limited || rows.length > MAX_ROWS,
    };
  } catch {
    return null;
  }
}

export function BlueprintDocumentComparison({
  current,
  proposed,
  bundled,
}: {
  current: string;
  proposed: string;
  bundled: boolean;
}) {
  const comparison = useMemo(
    () => decompose(current, proposed),
    [current, proposed],
  );
  return (
    <section className="min-w-0 space-y-2">
      <h3 className="text-sm font-semibold">Blueprint changes</h3>
      {bundled && (
        <p className="text-xs text-muted-foreground">
          This compares the saved YAML with the proposed root file. Controller
          validation uses the complete bundle, including Compose layers and
          interpolation.
        </p>
      )}
      {!comparison ? (
        <p className="text-sm text-muted-foreground">
          A field comparison is unavailable for this YAML. Return to the editor
          to inspect the draft.
        </p>
      ) : comparison.rows.length === 0 ? (
        <p className="text-sm text-muted-foreground">No YAML values changed.</p>
      ) : (
        <>
          <ResourceTable>
            <Table className="table-fixed [overflow-wrap:anywhere]">
              <TableHeader>
                <TableRow>
                  <TableHead>Setting</TableHead>
                  <TableHead>Current</TableHead>
                  <TableHead>Proposed</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {comparison.rows.map(({ path, current, proposed }, index) => (
                  <TableRow key={index}>
                    <th
                      scope="row"
                      className="px-[13px] py-3 align-top font-mono text-xs font-medium"
                    >
                      {path}
                    </th>
                    <TableCell className="align-top text-xs">
                      <ComparisonValue value={current} />
                    </TableCell>
                    <TableCell className="border-l border-border bg-accent/65 align-top text-xs">
                      <ComparisonValue value={proposed} />
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </ResourceTable>
          {comparison.limited && (
            <p className="text-xs text-muted-foreground">
              Long values or additional changes are available in the YAML
              editor.
            </p>
          )}
        </>
      )}
    </section>
  );
}

function ComparisonValue({ value }: { value?: string }) {
  return value === undefined ? (
    <span className="text-muted-foreground">Absent</span>
  ) : (
    <code className="whitespace-pre-wrap">{value}</code>
  );
}
