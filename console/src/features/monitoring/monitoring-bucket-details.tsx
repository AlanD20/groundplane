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

const metricCell = "whitespace-nowrap px-1 py-1 text-xs";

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
    <div id={id} className="min-w-0 border-t border-border bg-card px-3 py-2">
      <div className="flex min-w-0 items-center gap-2 text-xs">
        <span className="shrink-0 font-semibold text-primary">{label}</span>
        <time
          className="min-w-0 truncate text-muted-foreground"
          dateTime={new Date(bucket.from).toISOString()}
        >
          {clock.formatRange(bucket.from, bucket.to)}
        </time>
        <span className="ml-auto hidden shrink-0 text-muted-foreground sm:inline">
          {pinned ? "Enter to unpin" : "Enter to pin"}
        </span>
      </div>
      <div className="mt-1 overflow-x-auto">
        <Table
          aria-label={`${label} metrics`}
          className="min-w-[40rem] table-fixed text-xs leading-4 tabular-nums"
        >
          <TableHeader>
            <TableRow className="border-b-0 hover:bg-transparent">
              <TableHead className="w-1/5 border-b-0 bg-transparent px-0 py-1 text-xs">
                Series
              </TableHead>
              {["Average", "Min", "Max", "Samples", "Contributors"].map(
                (name) => (
                  <TableHead
                    key={name}
                    className="border-b-0 bg-transparent px-1 py-1 text-xs"
                  >
                    {name}
                  </TableHead>
                ),
              )}
            </TableRow>
          </TableHeader>
          <TableBody>
            {series.map((item) => {
              const point = pointForTime(item, time);
              return (
                <TableRow
                  key={item.id}
                  className="border-t border-b-0 hover:bg-transparent"
                >
                  <TableHead
                    scope="row"
                    className="border-b-0 bg-transparent px-0 py-1 text-xs text-foreground"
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
                          <TableCell key={index} className={metricCell}>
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
                      className="px-1 py-1 text-xs text-muted-foreground"
                    >
                      No samples in this interval
                    </TableCell>
                  )}
                  <TableCell className={metricCell}>
                    {formatCoverage(
                      point?.validSamples ?? 0,
                      point?.expectedSamples ?? 0,
                    )}
                  </TableCell>
                  <TableCell className={metricCell}>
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
