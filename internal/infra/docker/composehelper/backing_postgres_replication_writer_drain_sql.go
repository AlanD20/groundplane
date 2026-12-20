package composehelper

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// Inspect the whole cluster using one stats snapshot. An ordinary TCP client
// and its parallel workers may drain. Local sessions, unattributed workers,
// logical replication and prepared transactions require separate resolution.
const postgresWriterDrainCensus = `WITH activity AS MATERIALIZED (
	SELECT pid, backend_type, backend_start, client_addr, client_port, leader_pid, datid
	FROM pg_catalog.pg_stat_activity WHERE pid <> pg_backend_pid()
), remote AS MATERIALIZED (
	SELECT pid, backend_start FROM activity WHERE backend_type = 'client backend'
	AND client_addr IS NOT NULL AND client_port > 0 AND isfinite(backend_start)
), census AS (
	SELECT NOT EXISTS (
		SELECT 1 FROM activity a
		WHERE COALESCE(a.backend_type, '') NOT IN ('autovacuum launcher', 'autovacuum worker',
			'logical replication launcher', 'background writer', 'checkpointer', 'archiver', 'walwriter')
		AND (a.backend_type IS DISTINCT FROM 'walsender' OR a.datid IS NOT NULL)
		AND NOT EXISTS (SELECT 1 FROM remote r WHERE r.pid = a.pid)
		AND (a.backend_type IS DISTINCT FROM 'parallel worker'
			OR NOT EXISTS (SELECT 1 FROM remote r WHERE r.pid = a.leader_pid))
	) AS no_local_writers,
	NOT EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts) AS no_prepared_transactions,
	NOT EXISTS (SELECT 1 FROM pg_catalog.pg_subscription WHERE subenabled)
		AND NOT EXISTS (SELECT 1 FROM activity WHERE backend_type = 'logical replication worker') AS no_logical_writers
)`

type postgresWriterDrainCensusResult struct {
	Backends               []backingchange.PostgresReplicationWriterBackend
	NoLocalWriters         bool
	NoPreparedTransactions bool
	NoLogicalWriters       bool
}

func readPostgresWriterDrainCensus(
	ctx context.Context,
	commands runner.Runner,
	id string,
) (postgresWriterDrainCensusResult, error) {
	var zero postgresWriterDrainCensusResult
	limit := backingchange.MaximumPostgresReplicationDrainBackends + 1
	sql := postgresWriterDrainCensus + fmt.Sprintf(`
	SELECT json_build_object(
		'Backends', COALESCE((SELECT json_agg(json_build_object('pid', pid, 'started_at',
			to_char(backend_start AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')) ORDER BY pid)
			FROM (SELECT * FROM remote ORDER BY pid LIMIT %d) selected), '[]'::json),
		'NoLocalWriters', no_local_writers, 'NoPreparedTransactions', no_prepared_transactions,
		'NoLogicalWriters', no_logical_writers) FROM census`, limit)
	raw, err := runPostgresReplicationSQL(ctx, commands, id, sql, true, 16*1024)
	defer clear(raw)
	if err != nil {
		return zero, err
	}
	var result postgresWriterDrainCensusResult
	if json.Unmarshal(raw, &result) != nil || len(result.Backends) >= limit ||
		!validPostgresWriterDrainBackends(
			result.Backends,
		) || !result.NoLocalWriters || !result.NoPreparedTransactions || !result.NoLogicalWriters {
		return zero, invalidReplicationProbe()
	}
	return result, nil
}

func validPostgresWriterDrainBackends(backends []backingchange.PostgresReplicationWriterBackend) bool {
	if len(backends) > backingchange.MaximumPostgresReplicationDrainBackends {
		return false
	}
	var last int32
	for _, backend := range backends {
		at := backend.StartedAt
		if backend.PID <= last || at.IsZero() || at.Location() != time.UTC || at.Year() < 1970 || at.Year() > 9999 ||
			at.Nanosecond()%1000 != 0 {
			return false
		}
		last = backend.PID
	}
	return true
}

// PostgresReplicationWriterDrainApplicationName identifies an admitted drain
// connection in the original primary's pg_stat_activity, even after the
// Docker client has returned. Revisions identify grants on that Controller.
func PostgresReplicationWriterDrainApplicationName(grantRevision int64) string {
	if grantRevision <= 0 {
		return ""
	}
	return "gp_writer_drain_" + strconv.FormatInt(grantRevision, 16)
}

func terminatePostgresWriterDrainBackends(ctx context.Context, commands runner.Runner, id string,
	grant backingchange.PostgresReplicationWriterDrainGrant,
) error {
	if grant.Replay || !validPostgresWriterDrainGrant(grant, grant.Preflight.Intent) {
		return invalidReplicationProbe()
	}
	return terminateApprovedPostgresWriterBackends(
		ctx,
		commands,
		id,
		grant.Revision,
		grant.ExpiresAt,
		grant.Preflight.Backends,
	)
}

func terminateApprovedPostgresWriterBackends(ctx context.Context, commands runner.Runner, id string,
	revision int64, deadline time.Time, backends []backingchange.PostgresReplicationWriterBackend,
) error {
	name := PostgresReplicationWriterDrainApplicationName(revision)
	expires := deadline.UTC().Truncate(time.Microsecond)
	startsBefore := expires.Add(-postgresReplicationSlotStatementTimeout)
	if ctx.Err() != nil || name == "" || !time.Now().Before(startsBefore) || len(backends) == 0 ||
		!validPostgresWriterDrainBackends(backends) {
		return invalidReplicationProbe()
	}
	var query strings.Builder
	query.WriteString(postgresWriterDrainCensus + `, approved(pid, backend_start) AS (VALUES `)
	for index, backend := range backends {
		if index > 0 {
			query.WriteByte(',')
		}
		fmt.Fprintf(&query, "(%d,'%s'::timestamptz)", backend.PID, backend.StartedAt.Format(time.RFC3339Nano))
	}
	// An approved backend may have closed, but a new PID/start identity
	// refuses the whole drain. Check the server clock in each guarded effect
	// as well as reserving a full statement timeout before the query starts.
	fmt.Fprintf(&query, `) SELECT CASE WHEN pg_catalog.current_setting('application_name') = '%s'
		AND pg_catalog.clock_timestamp() < '%s'::timestamptz AND NOT pg_catalog.pg_is_in_recovery()
		AND no_local_writers AND no_prepared_transactions AND no_logical_writers
		AND NOT EXISTS (SELECT pid, backend_start FROM remote EXCEPT SELECT pid, backend_start FROM approved)
		THEN (SELECT COALESCE(bool_and(CASE WHEN pg_catalog.clock_timestamp() < '%s'::timestamptz
			THEN pg_catalog.pg_terminate_backend(pid) ELSE false END), true) FROM remote)
		ELSE false END FROM census`, name, startsBefore.Format(time.RFC3339Nano), expires.Format(time.RFC3339Nano))
	raw, err := runNamedPostgresReplicationSQL(ctx, commands, id, query.String(), true, 1024, name)
	defer clear(raw)
	if err != nil {
		return err
	}
	if string(raw) != "t\n" {
		return invalidReplicationProbe()
	}
	return nil
}
