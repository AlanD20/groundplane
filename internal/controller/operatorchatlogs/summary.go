package operatorchatlogs

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maxLineBytes = 32 * 1024

type summary struct {
	WindowMinutes   int            `json:"window_minutes"`
	MaximumLines    int            `json:"maximum_lines"`
	LinesInWindow   int            `json:"lines_in_window"`
	Status          string         `json:"subscription_status"`
	DiagnosticLines int            `json:"diagnostic_lines"`
	Counts          map[string]int `json:"counts"`
	FirstMatch      *time.Time     `json:"first_match_minute,omitempty"`
	LastMatch       *time.Time     `json:"last_match_minute,omitempty"`
}

func readRecent(
	ctx context.Context, open opener, serviceID string, end time.Time, readTimeout time.Duration,
) (summary, error) {
	read, stop := context.WithTimeout(ctx, readTimeout)
	defer stop()
	stream, err := open(read, serviceID, linesLimit, false)
	if err != nil {
		return summary{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		stream.Cancel(cleanup)
	}()
	result := summary{WindowMinutes: int(window.Minutes()), MaximumLines: linesLimit, Counts: make(map[string]int)}
	since := end.Add(-window)
	events := stream.Events()
	for range linesLimit {
		select {
		case <-read.Done():
			result.Status = "time_limit"
			return result, ctx.Err()
		case event, open := <-events:
			if !open {
				// The native stream does not expose a distinct mid-read disconnect.
				result.Status = "stream_ended"
				return result, ctx.Err()
			}
			result.add(serviceID, since, end, event)
		}
	}
	result.Status = "line_limit"
	return result, ctx.Err()
}

func (result *summary) add(serviceID string, since, end time.Time, event *agentpb.LogEvent) {
	timestamp := event.GetTimestamp()
	if event.GetServiceId() != serviceID || timestamp == nil || timestamp.CheckValid() != nil {
		return
	}
	observed := timestamp.AsTime()
	if observed.Before(since) || observed.After(end) {
		return
	}
	result.LinesInWindow++
	line := event.GetLine()
	if len(line) > maxLineBytes || event.GetTruncated() {
		return
	}
	if !result.classify(strings.ToLower(line)) {
		return
	}
	result.DiagnosticLines++
	minute := observed.UTC().Truncate(time.Minute)
	if result.FirstMatch == nil || minute.Before(*result.FirstMatch) {
		result.FirstMatch = &minute
	}
	if result.LastMatch == nil || minute.After(*result.LastMatch) {
		result.LastMatch = &minute
	}
}

func (result *summary) classify(line string) bool {
	matched := false
	timedOut := containsAny(line, "timed out", "timeout", "deadline exceeded")
	readiness := containsAny(line, "readiness", "health check", "healthcheck")
	for _, indicator := range []struct {
		match bool
		name  string
	}{
		{timedOut && readiness, "readiness_timeout"},
		{timedOut && !readiness, "timeout"},
		{containsAny(line, "connection refused", "econnrefused"), "connection_refused"},
		{containsAny(line, "crash loop", "crashloop", "restart limit", "restart backoff"), "restart_failure"},
		{containsAny(line, "permission denied", "operation not permitted", "eacces"), "permission_denied"},
		{containsAny(line, "out of memory", "oomkilled", "oom killed", "cannot allocate memory"), "memory_failure"},
		{containsAny(line, "no such host", "enotfound", "eai_again", "temporary failure in name resolution"), "dns_failure"},
		{containsAny(line, "no space left on device", "enospc", "disk quota exceeded"), "storage_full"},
	} {
		if indicator.match {
			result.Counts[indicator.name]++
			matched = true
		}
	}
	return matched
}

func containsAny(line string, fragments ...string) bool {
	for _, fragment := range fragments {
		if strings.Contains(line, fragment) {
			return true
		}
	}
	return false
}
