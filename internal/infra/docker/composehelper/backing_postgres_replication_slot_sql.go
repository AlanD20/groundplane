package composehelper

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func observePostgresReplicationSlot(ctx context.Context, taskRunner runner.Runner, id, slot string,
	attest func(context.Context) error,
) (postgresReplicationSlotObservation, error) {
	var zero postgresReplicationSlotObservation
	if !validReplicationSlot(slot) {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, taskRunner, id, kind)
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil {
		return zero, err
	}
	keepLimit, err := readPostgresReplicationSlotLimit(ctx, taskRunner, id)
	if err != nil {
		return zero, err
	}
	current, err := readPostgresReplicationPhysicalSlot(ctx, taskRunner, id, slot)
	if err != nil {
		return zero, err
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil || !samePostgresReplicationLineage(before, after) {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	return postgresReplicationSlotObservation{
		Source:       after,
		ObservedAt:   time.Now().UTC(),
		WALKeepLimit: keepLimit,
		Slot:         current,
	}, nil
}

func readPostgresReplicationSlotLimit(ctx context.Context, taskRunner runner.Runner, id string) (int64, error) {
	const sql = `SELECT setting
		FROM pg_catalog.pg_settings
		WHERE name = 'max_slot_wal_keep_size' AND unit = 'MB'
			AND current_setting('server_version_num')::integer / 10000 = 16
			AND NOT pg_is_in_recovery() AND current_setting('wal_level') IN ('replica', 'logical')
			AND current_setting('max_wal_senders')::integer > 0 AND current_setting('max_replication_slots')::integer > 0`
	raw, err := runPostgresSlotSQL(ctx, taskRunner, id, sql, true)
	if err != nil {
		return 0, err
	}
	defer clear(raw)
	return parsePostgresReplicationWALLimit(strings.TrimSuffix(string(raw), "\n"))
}

func readPostgresReplicationPhysicalSlot(
	ctx context.Context,
	taskRunner runner.Runner,
	id, slot string,
) (*postgresReplicationPhysicalSlot, error) {
	// Slot names are generated from the sealed task and validated before the
	// single restricted character set is inserted into this fixed statement.
	if !validReplicationSlot(slot) {
		return nil, invalidReplicationProbe()
	}
	sql := `SELECT slot_name, slot_type, temporary, active, restart_lsn, wal_status, safe_wal_size
		FROM pg_catalog.pg_replication_slots WHERE slot_name = '` + slot + `'`
	raw, err := runPostgresSlotSQL(ctx, taskRunner, id, sql, true)
	if err != nil {
		return nil, err
	}
	defer clear(raw)
	if len(raw) == 0 {
		return nil, nil
	}
	fields := strings.Split(strings.TrimSuffix(string(raw), "\n"), "|")
	if len(fields) != 7 || fields[0] != slot || fields[1] != "physical" || fields[2] != "f" || fields[3] != "f" {
		return nil, invalidReplicationProbe()
	}
	available, err := strconv.ParseInt(fields[6], 10, 64)
	if err != nil || strconv.FormatInt(available, 10) != fields[6] {
		return nil, invalidReplicationProbe()
	}
	return &postgresReplicationPhysicalSlot{
		Name:        slot,
		RestartLSN:  fields[4],
		WALStatus:   fields[5],
		SafeWALSize: available,
	}, nil
}

const postgresReplicationSlotStatementTimeout = 4 * time.Second

func createPostgresReplicationSlot(
	ctx context.Context,
	taskRunner runner.Runner,
	id, slot string,
	deadline time.Time,
) error {
	startsBefore := deadline.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	if !validReplicationSlot(slot) || !time.Now().Before(startsBefore) {
		return invalidReplicationProbe()
	}
	// PostgreSQL checks the same cutoff if Docker accepts the exec but delays
	// starting psql. The lateral call needs the materialized CTE's allowed row.
	sql := `WITH admitted_slot AS MATERIALIZED (
		SELECT '` + slot + `'::name AS slot_name
		WHERE pg_catalog.clock_timestamp() < '` + startsBefore.Format(time.RFC3339Nano) + `'::timestamptz
		)
		SELECT reserved.slot_name, reserved.lsn FROM admitted_slot
		CROSS JOIN LATERAL pg_catalog.pg_create_physical_replication_slot(admitted_slot.slot_name, true, false) AS reserved`
	output, err := runNamedPostgresReplicationSQL(ctx, taskRunner, id, sql, false, 2*1024, slot)
	clear(output)
	return err
}

func runPostgresSlotSQL(ctx context.Context, taskRunner runner.Runner, id, sql string, readOnly bool) ([]byte, error) {
	return runPostgresReplicationSQL(ctx, taskRunner, id, sql, readOnly, 2*1024)
}

func runPostgresReplicationSQL(
	ctx context.Context,
	taskRunner runner.Runner,
	id, sql string,
	readOnly bool,
	captureLimit int64,
) ([]byte, error) {
	return runNamedPostgresReplicationSQL(ctx, taskRunner, id, sql, readOnly, captureLimit, "groundplane-replication")
}

func runNamedPostgresReplicationSQL(ctx context.Context, taskRunner runner.Runner, id, sql string, readOnly bool,
	captureLimit int64, applicationName string,
) ([]byte, error) {
	if !validReplicationDockerID(id) {
		return nil, invalidReplicationProbe()
	}
	connection := "host=" + postgres16protocol.SocketDirectory + " port=5432 user=postgres dbname=postgres passfile=/dev/null"
	mode := "off"
	if readOnly {
		mode = "on"
	}
	result, err := runEntryCommand(
		ctx,
		taskRunner,
		runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: captureLimit,
			Args: []string{
				"container",
				"exec",
				"--user=70:70",
				"--env=PGCONNECT_TIMEOUT=3",
				"--env=PGSERVICEFILE=/dev/null",
				"--env=PGAPPNAME=" + applicationName,
				"--env=PGOPTIONS=-c search_path=pg_catalog -c statement_timeout=" + postgresReplicationSlotStatementTimeout.String() +
					" -c default_transaction_read_only=" + mode +
					" -c local_preload_libraries= -c session_preload_libraries= -c dynamic_library_path=",
				id,
				"/usr/local/bin/psql",
				"--dbname=" + connection,
				"--no-password",
				"--no-psqlrc",
				"--quiet",
				"--tuples-only",
				"--no-align",
				"--set=ON_ERROR_STOP=1",
				"--command",
				sql,
			}},
	)
	return result.Stdout, err
}

func attestPostgresSlotSource(ctx context.Context, taskRunner runner.Runner, input PostgresReplicationSlotInput,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error),
) error {
	return attestPostgresSlotSourceWithSeed(ctx, taskRunner, input, inspect, "")
}

func attestPostgresSlotSourceWithSeed(ctx context.Context, taskRunner runner.Runner, input PostgresReplicationSlotInput,
	inspect func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error), seedWorkerID string,
) error {
	source := input.Source
	observed, err := inspect(ctx, source.Target)
	if err != nil || observed.Status != backingfence.Running || observed.ContainerID != source.Target.ContainerID ||
		!observed.StartedAt.Equal(source.Target.StartedAt) {
		return invalidReplicationProbe()
	}
	data, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, source.Target)
	if err != nil || data != source.Data {
		return invalidReplicationProbe()
	}
	socket, err := readPostgresRuntimeSocketMount(ctx, taskRunner, source.Target, source.ConfigHash)
	if err != nil {
		return err
	}
	return inspectPostgresReplicationSocketVolumeWithSeed(ctx, taskRunner, source.Target, socket, seedWorkerID)
}
