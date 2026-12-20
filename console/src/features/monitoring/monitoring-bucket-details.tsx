import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  pointCenter,
  pointForTime,
  type MonitoringChartBucketPoint,
  type MonitoringChartSeries,
} from "./monitoring-chart-geometry";
import { useMemo } from "react";

const timestampFormat = {
  day: "2-digit",
  month: "short",
  year: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
  hourCycle: "h23",
  timeZoneName: "shortOffset",
} satisfies Intl.DateTimeFormatOptions;

const metrics = ["Average", "Min", "Max"];
const metricCell =
  "min-w-0 px-1 py-1 text-right text-xs [overflow-wrap:anywhere] @[40rem]:whitespace-nowrap";

function ReadingLabel({ children }: { children: string }) {
  return (
    <span
      aria-hidden="true"
      className="block text-muted-foreground @[40rem]:hidden"
    >
      {children}
    </span>
  );
}

function formatValue(
  value: number | null,
  unit: string,
  formatter: Intl.NumberFormat,
  resolution: number,
): string {
  if (value === null || !Number.isFinite(value)) return "Unavailable";
  const tiny = value > 0 && value < resolution / 2;
  return `${tiny ? "<" : ""}${formatter.format(tiny ? resolution : value)} ${unit}`;
}

function formatCoverage(valid: number, expected: number): string {
  if (expected === 0) return "Not applicable";
  return `${valid.toLocaleString()} / ${expected.toLocaleString()}`;
}

export function MonitoringBucketDetails({
  id,
  series,
  bucket,
  label,
  pinned,
  timeZone,
  decimalPlaces,
}: {
  readonly id: string;
  readonly series: readonly MonitoringChartSeries[];
  readonly bucket: MonitoringChartBucketPoint;
  readonly label: string;
  readonly pinned: boolean;
  readonly timeZone: string;
  readonly decimalPlaces: number;
}) {
  const time = pointCenter(bucket);
  const formatter = useMemo(
    () =>
      new Intl.NumberFormat(undefined, {
        minimumFractionDigits: decimalPlaces,
        maximumFractionDigits: decimalPlaces,
      }),
    [decimalPlaces],
  );
  const clock = useMemo(
    () =>
      new Intl.DateTimeFormat(undefined, {
        ...timestampFormat,
        timeZone,
      }),
    [timeZone],
  );
  return (
    <div
      id={id}
      className="@container min-w-0 border-t border-border bg-card px-3 py-2"
    >
      <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1 text-xs">
        <span className="shrink-0 font-semibold text-primary">{label}</span>
        <time
          className="min-w-0 text-muted-foreground"
          dateTime={new Date(bucket.from).toISOString()}
        >
          {clock.formatRange(bucket.from, bucket.to)}
        </time>
        <span className="ml-auto hidden shrink-0 text-muted-foreground @[40rem]:inline">
          {pinned ? "Enter to unpin" : "Enter to pin"}
        </span>
      </div>
      <div className="mt-1 overflow-x-auto">
        <Table
          aria-label={`${label} metrics`}
          className="block text-xs leading-4 tabular-nums @[40rem]:table"
        >
          <TableHeader className="@max-[40rem]:sr-only">
            <TableRow className="border-b-0 hover:bg-transparent">
              <TableHead className="border-b-0 bg-transparent px-0 py-1 text-xs">
                Series
              </TableHead>
              {[...metrics, "Samples", "Contributors"].map((name) => (
                <TableHead
                  key={name}
                  className="border-b-0 bg-transparent px-1 py-1 text-right text-xs"
                >
                  {name}
                </TableHead>
              ))}
            </TableRow>
          </TableHeader>
          <TableBody className="block @[40rem]:table-row-group">
            {series.map((item) => {
              const point = pointForTime(item, time);
              return (
                <TableRow
                  key={item.id}
                  className="grid grid-cols-6 border-t border-b-0 hover:bg-transparent @[40rem]:table-row"
                >
                  <TableHead
                    scope="row"
                    className="border-b-0 col-span-full bg-transparent px-0 py-1 text-xs text-foreground"
                  >
                    <span className="flex items-center gap-1.5 whitespace-nowrap">
                      <span
                        aria-hidden="true"
                        className="size-2 rounded-full"
                        style={{ backgroundColor: item.color }}
                      />
                      {item.label}
                    </span>
                  </TableHead>
                  {point?.average != null ? (
                    <>
                      {[point.average, point.minimum, point.maximum].map(
                        (value, index) => (
                          <TableCell
                            key={index}
                            className={`col-span-2 ${metricCell}`}
                          >
                            <ReadingLabel>{metrics[index]}</ReadingLabel>
                            {formatValue(
                              value,
                              item.unit,
                              formatter,
                              10 ** -decimalPlaces,
                            )}
                          </TableCell>
                        ),
                      )}
                    </>
                  ) : (
                    <TableCell
                      colSpan={3}
                      className="col-span-full px-1 py-1 text-xs text-muted-foreground"
                    >
                      No samples in this interval
                    </TableCell>
                  )}
                  <TableCell className={`col-span-3 ${metricCell}`}>
                    <ReadingLabel>Samples</ReadingLabel>
                    {formatCoverage(
                      point?.validSamples ?? 0,
                      point?.expectedSamples ?? 0,
                    )}
                  </TableCell>
                  <TableCell className={`col-span-3 ${metricCell}`}>
                    <ReadingLabel>Contributors</ReadingLabel>
                    {formatCoverage(
                      point?.validContributions ?? 0,
                      point?.expectedContributions ?? 0,
                    )}
                  </TableCell>
                </TableRow>
              );
            })}
          </TableBody>
        </Table>
      </div>
    </div>
  );
}
