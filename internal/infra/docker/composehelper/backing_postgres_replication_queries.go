package composehelper

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type replicationQuery uint8

const (
	replicationIdentify replicationQuery = iota + 1
	replicationPrimary
	replicationSender
	replicationReplay
	replicationWriterCensus
)

func runPostgresReplicationQuery(
	ctx context.Context,
	taskRunner runner.Runner,
	id string,
	kind replicationQuery,
) ([]byte, error) {
	const connection = "host=" + postgres16protocol.SocketDirectory + " port=5432 user=postgres dbname=postgres passfile=/dev/null"
	dsn := connection
	var query string
	switch kind {
	case replicationIdentify:
		query, dsn = "IDENTIFY_SYSTEM", connection+" replication=true"
	case replicationPrimary:
		query = `SELECT current_setting('server_version'), pg_is_in_recovery(),
			CASE WHEN NOT pg_is_in_recovery() THEN pg_current_wal_insert_lsn() END`
	case replicationSender:
		query = `SELECT w.pid, w.client_port, host(w.client_addr), s.slot_name, w.state
			FROM pg_catalog.pg_stat_replication w JOIN pg_catalog.pg_replication_slots s ON s.active_pid = w.pid
			WHERE s.slot_type = 'physical' AND s.active AND NOT s.temporary AND w.usename = s.slot_name
			AND EXISTS (SELECT 1 FROM pg_catalog.pg_stat_ssl tls WHERE tls.pid = w.pid AND tls.ssl AND tls.client_dn IS NOT NULL)`
	case replicationReplay:
		query = `SELECT current_setting('server_version'), pg_is_in_recovery(), pg_get_wal_replay_pause_state(),
			status, received_tli, flushed_lsn, pg_last_wal_replay_lsn(), sender_host, sender_port, slot_name
			FROM pg_catalog.pg_stat_wal_receiver`
	case replicationWriterCensus:
		query = postgresWriterDrainCensus + ` SELECT no_local_writers AND no_prepared_transactions AND no_logical_writers
			AND NOT EXISTS (SELECT 1 FROM remote) FROM census`
	default:
		return nil, invalidReplicationProbe()
	}
	if !validReplicationDockerID(id) {
		return nil, invalidReplicationProbe()
	}
	result, err := runEntryCommand(
		ctx,
		taskRunner,
		runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 2 * 1024,
			Args: []string{
				"container",
				"exec",
				"--user=70:70",
				"--env=PGCONNECT_TIMEOUT=3",
				"--env=PGSERVICEFILE=/dev/null",
				"--env=PGOPTIONS=-c search_path=pg_catalog -c statement_timeout=4s -c default_transaction_read_only=on -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
				id,
				"/usr/local/bin/psql",
				"--dbname=" + dsn,
				"--no-password",
				"--no-psqlrc",
				"--quiet",
				"--tuples-only",
				"--no-align",
				"--set=ON_ERROR_STOP=1",
				"--command",
				query,
			}},
	)
	return result.Stdout, err
}

type postgresReplicationQueryRunner func(context.Context, string, replicationQuery) ([]byte, error)

func confirmPostgresReplicationWriterCensus(
	ctx context.Context,
	input postgresReplicationPair,
	run postgresReplicationQueryRunner,
) error {
	fields, err := replicationFields(ctx, run, input.Source.Target.ContainerID, replicationWriterCensus, 1)
	if err != nil {
		return err
	}
	if fields[0] != "t" {
		return invalidReplicationProbe()
	}
	return nil
}

func observePostgresReplication(ctx context.Context, input postgresReplicationPair, run postgresReplicationQueryRunner,
	step backingchange.Step,
) (backingchange.PostgresReplicationSource, backingchange.PostgresReplicationCandidate, error) {
	var source backingchange.PostgresReplicationSource
	var candidate backingchange.PostgresReplicationCandidate
	id := input.Source.Target.ContainerID
	fields, err := replicationFields(ctx, run, id, replicationPrimary, 3)
	if err != nil {
		return source, candidate, err
	}
	version, err := postgres16protocol.ParseServerVersion(fields[0])
	if err != nil || fields[1] != "f" {
		return source, candidate, invalidReplicationProbe()
	}
	insert, err := postgres16protocol.ParseWALLSN(fields[2])
	if err != nil {
		return source, candidate, err
	}
	identity, err := waitForPostgresReplicationFlush(ctx, run, id, input.SourceFloor, insert)
	if err != nil {
		return source, candidate, err
	}
	source = backingchange.PostgresReplicationSource{
		Runtime:       input.Source.Generation,
		Identity:      identity,
		ServerVersion: version,
	}
	if step == backingchange.FenceOriginal {
		return source, candidate, nil
	}
	replay, err := observePostgresStandby(ctx, input, run)
	if err != nil {
		return source, candidate, err
	}
	after, err := replicationIdentity(ctx, run, id)
	if err != nil || !meetsPostgresReplicationFloor(after, identity) ||
		replay.Before.SystemID != identity.SystemID || replay.After.SystemID != identity.SystemID ||
		replay.Before.Timeline != identity.Timeline || replay.After.Timeline != identity.Timeline {
		return source, candidate, invalidReplicationProbe()
	}
	return source, backingchange.PostgresReplicationCandidate{Runtime: input.Candidate.Generation,
		StreamingFrom: input.Source.Generation, Replay: replay}, nil
}

// Once the writers have drained, use a fixed insertion boundary so the
// normal WAL writer can flush acknowledged asynchronous commits. Re-reading
// the insertion position would chase unrelated background WAL.
func waitForPostgresReplicationFlush(ctx context.Context, run postgresReplicationQueryRunner, id string,
	floor postgres16protocol.ReplicationIdentity, insert uint64,
) (postgres16protocol.ReplicationIdentity, error) {
	var zero postgres16protocol.ReplicationIdentity
	bounded, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	check := time.NewTimer(0)
	defer check.Stop()
	for {
		select {
		case <-bounded.Done():
			return zero, bounded.Err()
		case <-check.C:
		}
		identity, err := replicationIdentity(bounded, run, id)
		if err != nil {
			return zero, err
		}
		if !meetsPostgresReplicationFloor(identity, floor) {
			return zero, invalidReplicationProbe()
		}
		flush, _ := postgres16protocol.ParseWALLSN(identity.FlushLSN)
		if flush >= insert {
			return identity, nil
		}
		floor = identity
		check.Reset(50 * time.Millisecond)
	}
}

func meetsPostgresReplicationFloor(observed, floor postgres16protocol.ReplicationIdentity) bool {
	if !samePostgresReplicationLineage(observed, floor) {
		return false
	}
	observedFlush, observedErr := postgres16protocol.ParseWALLSN(observed.FlushLSN)
	floorFlush, floorErr := postgres16protocol.ParseWALLSN(floor.FlushLSN)
	return observedErr == nil && floorErr == nil && observedFlush >= floorFlush
}

func observePostgresStandby(ctx context.Context, input postgresReplicationPair, run postgresReplicationQueryRunner) (
	postgres16protocol.PhysicalReplay, error,
) {
	var zero postgres16protocol.PhysicalReplay
	sender, err := replicationSenderIdentity(ctx, input, run)
	if err != nil {
		return zero, err
	}
	id := input.Candidate.Target.ContainerID
	before, err := replicationIdentity(ctx, run, id)
	if err != nil {
		return zero, err
	}
	fields, err := replicationFields(ctx, run, id, replicationReplay, 10)
	if err != nil {
		return zero, err
	}
	version, err := postgres16protocol.ParseServerVersion(fields[0])
	timeline := positiveReplicationNumber(fields[4], 32)
	if err != nil || fields[1] != "t" || timeline == 0 ||
		fields[7] != input.Source.Address.String() || fields[8] != "5432" || fields[9] != input.Slot {
		return zero, invalidReplicationProbe()
	}
	after, err := replicationIdentity(ctx, run, id)
	if err != nil {
		return zero, err
	}
	readback, err := replicationSenderIdentity(ctx, input, run)
	if err != nil || readback != sender {
		return zero, invalidReplicationProbe()
	}
	return postgres16protocol.PhysicalReplay{Before: before, After: after, ServerVersion: version, InRecovery: true,
		ReplayPauseState: fields[2], ReceiverStatus: fields[3], ReceiverTimeline: uint32(timeline),
		ReceiverFlushLSN: fields[5], ReplayLSN: fields[6]}, nil
}

func replicationSenderIdentity(
	ctx context.Context,
	input postgresReplicationPair,
	run postgresReplicationQueryRunner,
) ([2]uint64, error) {
	fields, err := replicationFields(ctx, run, input.Source.Target.ContainerID, replicationSender, 5)
	if err != nil {
		return [2]uint64{}, err
	}
	pid, port := positiveReplicationNumber(fields[0], 32), positiveReplicationNumber(fields[1], 16)
	if pid == 0 || port == 0 || fields[2] != input.Candidate.Address.String() || fields[3] != input.Slot ||
		fields[4] != "streaming" {
		return [2]uint64{}, invalidReplicationProbe()
	}
	return [2]uint64{pid, port}, nil
}

func replicationIdentity(
	ctx context.Context,
	run postgresReplicationQueryRunner,
	id string,
) (postgres16protocol.ReplicationIdentity, error) {
	fields, err := replicationFields(ctx, run, id, replicationIdentify, 4)
	if err != nil {
		return postgres16protocol.ReplicationIdentity{}, err
	}
	identity := postgres16protocol.ReplicationIdentity{
		SystemID: fields[0],
		Timeline: uint32(positiveReplicationNumber(fields[1], 32)),
		FlushLSN: fields[2],
	}
	if fields[3] != "" || identity.Validate() != nil {
		return postgres16protocol.ReplicationIdentity{}, invalidReplicationProbe()
	}
	return identity, nil
}

func replicationFields(
	ctx context.Context,
	run postgresReplicationQueryRunner,
	id string,
	kind replicationQuery,
	n int,
) ([]string, error) {
	raw, err := run(ctx, id, kind)
	defer clear(raw)
	if err != nil {
		return nil, err
	}
	row, ok := strings.CutSuffix(string(raw), "\n")
	if !ok || strings.ContainsAny(row, "\r\n\x00") || len(row) > 1024 {
		return nil, invalidReplicationProbe()
	}
	fields := strings.Split(row, "|")
	if len(fields) != n {
		return nil, invalidReplicationProbe()
	}
	return fields, nil
}

func positiveReplicationNumber(value string, bits int) uint64 {
	parsed, err := strconv.ParseUint(value, 10, bits)
	if err != nil || strconv.FormatUint(parsed, 10) != value {
		return 0
	}
	return parsed
}

func validReplicationSlot(value string) bool {
	if !strings.HasPrefix(value, "gp_") || len(value) < 4 || len(value) > 63 {
		return false
	}
	for _, character := range value {
		if !(character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || character == '_') {
			return false
		}
	}
	return true
}
