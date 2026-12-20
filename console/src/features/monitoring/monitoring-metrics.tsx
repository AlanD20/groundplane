import { EmptyState } from "@/components/common/empty-state";
import { SummaryItem } from "@/components/common/resource-panel";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { useWorkspaceFullscreen } from "@/components/common/use-workspace-fullscreen";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/select";
import {
  readChartTimeZone,
  saveChartTimeZone,
} from "@/lib/console-preferences";
import { formatTimestamp } from "@/lib/format-timestamp";
import { Activity, Maximize, Minimize, Pause, Play } from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import type { MonitoringRange, MonitoringResponse } from "./api";
import {
  formatMetric,
  byteUnits,
  type ByteUnit,
  metricAverage,
  metricGroups,
  metricSeries,
  type MonitoringValues,
} from "./metric-projection";
import { HealthOverview } from "./health-overview";
import type { monitoringHealth } from "./health-summary";
import { MonitoringChart } from "./monitoring-chart";
import { MonitoringStatusBadge } from "./monitoring-status";
import type { useMonitoringQuery } from "./use-monitoring-query";

export function MonitoringMetrics({
  query,
  response,
  range,
  onRangeChange,
  health,
}: {
  query: ReturnType<typeof useMonitoringQuery>;
  response: MonitoringResponse;
  range: MonitoringRange;
  onRangeChange: (range: MonitoringRange) => void;
  health?: ReturnType<typeof monitoringHealth>;
}) {
  const [chartTimeZone, setChartTimeZone] = useState(readChartTimeZone);
  const [metric, setMetric] = useState("cpu");
  const [byteUnit, setByteUnit] = useState<ByteUnit>("Auto");
  const fullscreenButton = useRef<HTMLButtonElement>(null);
  const [fullscreen, setFullscreen] = useWorkspaceFullscreen(undefined, () =>
    fullscreenButton.current?.focus({ preventScroll: true }),
  );
  const selected =
    metricGroups.find((group) => group.id === metric) ?? metricGroups[0];
  const canSelectUnits = selected.metrics[0]?.unit.startsWith("MiB");

  const subject =
    response.host ??
    response.tenant ??
    response.project ??
    response.environment ??
    response.service ??
    response.backing?.runtime;
  const historyUnavailable = response.history_status !== "available";
  const scopeKey = `${response.scope.kind}/${response.scope.id}`;
  const historyKey = `${scopeKey}/${response.window.range}`;
  const availableHistory = historyUnavailable ? undefined : subject?.history;
  const [lastHistory, setLastHistory] = useState<{
    key: string;
    buckets: NonNullable<typeof availableHistory>;
    window: MonitoringResponse["window"];
  }>();
  useEffect(() => {
    if (availableHistory) {
      setLastHistory({
        key: historyKey,
        buckets: availableHistory,
        window: response.window,
      });
    }
  }, [availableHistory, historyKey, response.window]);
  const retainedHistory =
    historyUnavailable && lastHistory?.key === historyKey
      ? lastHistory
      : undefined;
  const history = retainedHistory?.buckets ?? availableHistory;
  const series = useMemo(
    () => metricSeries(history ?? [], selected, byteUnit),
    [history, selected, byteUnit],
  );
  const { start, end } = retainedHistory?.window ?? response.window;
  const chartWindow = useMemo(
    () => ({ from: Date.parse(start), to: Date.parse(end) }),
    [start, end],
  );
  const timeZone = useMemo(
    () =>
      chartTimeZone === "local"
        ? Intl.DateTimeFormat().resolvedOptions().timeZone
        : "UTC",
    [chartTimeZone],
  );
  if (!subject?.live)
    return (
      <div className="space-y-3">
        {health && <HealthOverview summary={health} />}
        <EmptyState
          title="Resource usage unavailable"
          description="The Controller returned no resource measurements for this view."
        />
      </div>
    );

  const live = subject.live;
  const owners = live.coverage.eligible_resources;
  const reporting = live.coverage.sampled_resources;
  const refreshError = query.pageMatches ? query.error : undefined;
  const rangeControls = (
    <>
      <Select
        aria-label="Monitoring history range"
        className="w-24"
        value={range}
        onValueChange={(value) => onRangeChange(value as MonitoringRange)}
        options={[
          { value: "1h", label: "1 hour" },
          { value: "6h", label: "6 hours" },
          { value: "24h", label: "24 hours" },
          { value: "7d", label: "7 days" },
        ]}
      />
      <Button
        variant="outline"
        size="sm"
        onClick={() => query.setPaused(!query.paused)}
      >
        {query.paused ? <Play /> : <Pause />}
        {query.paused ? "Resume live" : "Pause live"}
      </Button>
    </>
  );

  return (
    <div className="min-w-0 space-y-4">
      <section
        aria-label={`${response.scope.name} monitoring summary`}
        className="divide-y divide-border overflow-hidden rounded-xl border border-border bg-card"
      >
        {health && <HealthOverview summary={health} embedded />}
        <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-2 px-4 py-3">
          <h2 className="flex items-center gap-2 text-sm font-semibold">
            <Activity aria-hidden className="size-4 text-primary" />
            Resource usage
          </h2>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
            <MonitoringStatusBadge live={live} now={query.now} />
            {owners > 0 && response.scope.kind !== "host" && (
              <span>
                {reporting}/{owners} {owners === 1 ? "service" : "services"}{" "}
                reporting
              </span>
            )}
            <span className="tabular-nums">
              {live.observed_at
                ? `Observed ${formatTimestamp(live.observed_at, "Unavailable", { seconds: true })}`
                : "No current sample"}
            </span>
            {query.paused && <span>Live refresh paused</span>}
          </div>
          {refreshError && (
            <p role="alert" className="w-full text-xs text-warning">
              Showing the last response. Refresh failed: {refreshError}
            </p>
          )}
        </div>
        <LiveSummary
          host={response.scope.kind === "host"}
          values={live.status === "unavailable" ? {} : live.values}
        />
      </section>

      <div
        className={
          fullscreen
            ? "workspace-fullscreen overflow-y-auto bg-card [&>[data-slot=card]]:min-h-full [&>[data-slot=card]]:rounded-none"
            : undefined
        }
      >
        <Card>
          <CardHeader className="flex-row flex-wrap items-center justify-between gap-3">
            <CardTitle>
              <h2>{selected.label} history</h2>
            </CardTitle>
            <div
              className="flex min-w-0 flex-wrap items-center gap-2"
              role="group"
              aria-label="History window"
            >
              {rangeControls}
              <Button
                ref={fullscreenButton}
                variant="outline"
                size="sm"
                aria-pressed={fullscreen}
                onClick={() => setFullscreen(!fullscreen)}
              >
                {fullscreen ? <Minimize /> : <Maximize />}
                {fullscreen ? "Exit fullscreen" : "Fullscreen"}
              </Button>
            </div>
          </CardHeader>
          <CardContent className="space-y-3">
            <div
              className="flex min-w-0 flex-wrap items-center gap-2"
              role="group"
              aria-label="Chart display"
            >
              <Select
                aria-label="Monitoring metric"
                className="w-48 max-w-full"
                value={selected.id}
                onValueChange={setMetric}
                options={metricGroups.map((group) => ({
                  value: group.id,
                  label: group.label,
                }))}
              />
              {canSelectUnits && (
                <Select
                  aria-label="Chart units"
                  className="w-24"
                  value={byteUnit}
                  onValueChange={(value) => setByteUnit(value as ByteUnit)}
                  options={byteUnits.map((unit) => ({
                    value: unit,
                    label: unit,
                  }))}
                />
              )}
              <Select
                aria-label="Chart time zone"
                className="w-28"
                value={chartTimeZone}
                onValueChange={(value) => {
                  const next = value === "local" ? "local" : "utc";
                  setChartTimeZone(next);
                  saveChartTimeZone(next);
                }}
                options={[
                  { value: "utc", label: "UTC" },
                  { value: "local", label: "Local time" },
                ]}
              />
            </div>
            {query.loading && response.window.range !== range && (
              <p role="status" className="text-xs text-muted-foreground">
                Loading the selected range…
              </p>
            )}
            {fullscreen && refreshError && (
              <p role="alert" className="text-xs text-warning">
                {refreshError}
              </p>
            )}
            {selected.description && (
              <p className="text-xs text-muted-foreground">
                {selected.id === "cpu-utilization" && !response.host
                  ? history?.some(
                      (bucket) =>
                        metricAverage(bucket.values, "cpu_cores") !== null,
                    ) &&
                    !history.some(
                      (bucket) =>
                        (metricAverage(bucket.values, "cpu_limit_cores") ?? 0) >
                        0,
                    )
                    ? "CPU usage is recorded for this window, but no configured CPU limit was reported. Select CPU usage to see cores."
                    : "CPU usage as a percentage of the workload’s configured limit. Gaps appear when the recorded usage and limits cannot establish a percentage."
                  : selected.description}
              </p>
            )}
            <MonitoringChart
              scopeKey={`${scopeKey}/${selected.id}/${byteUnit}`}
              scopedLabel={response.scope.name}
              rangeLabel={response.window.range}
              window={chartWindow}
              series={series}
              timeZone={timeZone}
              height={
                fullscreen
                  ? "max(280px, calc(100dvh - 13rem - var(--terminal-dock-height, 0px)))"
                  : undefined
              }
            />
            {historyUnavailable && (
              <p role="status" className="text-xs text-warning">
                {retainedHistory?.buckets.length
                  ? "Historical storage is unavailable. Showing the last available history."
                  : "Historical storage is unavailable."}
              </p>
            )}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}

function LiveSummary({
  values,
  host,
}: {
  values: MonitoringValues;
  host: boolean;
}) {
  const cpuCores = metricAverage(values, "cpu_cores");
  const measuredRatio = metricAverage(values, "cpu_utilization_ratio");
  const limit = metricAverage(values, "cpu_limit_cores");
  const limitRatio =
    cpuCores !== null && limit !== null && limit > 0 ? cpuCores / limit : null;
  const ratio = measuredRatio ?? (host ? null : limitRatio);
  const workingSet = metricAverage(values, "memory_working_set_bytes");
  const memory = workingSet ?? metricAverage(values, "memory_used_bytes");
  const volumeUsage = metricAverage(values, "persistent_volume_used_bytes");
  const hostDiskUsage = metricAverage(values, "disk_used_bytes");
  const storage =
    volumeUsage ??
    hostDiskUsage ??
    metricAverage(values, "writable_layer_bytes");
  const storageLabel =
    volumeUsage !== null
      ? "Persistent volumes"
      : hostDiskUsage !== null
        ? "Disk used"
        : storage !== null
          ? "Writable layers"
          : "Storage";
  return (
    <dl className="grid grid-cols-2 sm:grid-cols-4">
      <SummaryItem
        className="px-4 py-3.5"
        label={
          cpuCores !== null || ratio === null ? "CPU usage" : "CPU utilization"
        }
      >
        {cpuCores === null
          ? formatMetric(ratio, "%")
          : formatMetric(cpuCores, "cores")}
        {cpuCores !== null && ratio !== null && (
          <span className="mt-0.5 block text-xs font-normal tracking-normal text-muted-foreground">
            {formatMetric(ratio, "%")}{" "}
            {host
              ? "of host capacity"
              : `of limit (${formatMetric(limit, "cores")})`}
          </span>
        )}
      </SummaryItem>
      <SummaryItem
        className="px-4 py-3.5"
        label={workingSet !== null ? "Memory working set" : "Memory used"}
      >
        {formatMetric(memory, "bytes")}
      </SummaryItem>
      <SummaryItem className="px-4 py-3.5" label="Network receive">
        {formatMetric(
          metricAverage(values, "network_receive_bytes_per_second"),
          "bytes/s",
        )}
      </SummaryItem>
      <SummaryItem className="px-4 py-3.5" label={storageLabel}>
        {formatMetric(storage, "bytes")}
      </SummaryItem>
    </dl>
  );
}
