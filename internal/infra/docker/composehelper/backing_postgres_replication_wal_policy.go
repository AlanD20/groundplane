package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PostgresReplicationWALPolicyPreflight records a stable view of the primary's
// live WAL policy and the exact proposed auto.conf replacement. The hashes
// carry no authored config bytes. A zero ProposedLimit means the source
// already has an effective bound within budget and needs no config change.
type PostgresReplicationWALPolicyPreflight = backingchange.PostgresReplicationWALPolicyPreflight

type postgresReplicationWALPolicyState struct {
	Setting              string
	Source               string
	SourceFile           string
	ConfigLoadedAt       time.Time
	PendingRestart       bool
	HasConfigErrors      bool
	HasFilePolicy        bool
	HasForeignFilePolicy bool
	HasSlots             bool
}

// ObservePostgresReplicationWALPolicy compares live state on both sides of a
// descriptor-safe config read. A proposal is read-only and carries no authority
// to publish a change, reload the source, or create a slot.
func ObservePostgresReplicationWALPolicy(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
) (
	_ PostgresReplicationWALPolicyPreflight, resultErr error,
) {
	var zero PostgresReplicationWALPolicyPreflight
	intent, err := scope.intent()
	if err != nil || ctx == nil || commands == nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()
	executor, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func(ctx context.Context) error {
		return attestPostgresSlotSource(ctx, commands, scope, executor.Inspect)
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	id := scope.Source.Target.ContainerID
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	lineage, err := replicationIdentity(ctx, query, id)
	if err != nil {
		return zero, err
	}
	before, err := readPostgresReplicationWALPolicyState(ctx, commands, id)
	if err != nil {
		return zero, err
	}
	proposal, err := planPostgresReplicationWALPolicy(intent, before)
	if err != nil {
		return zero, err
	}
	if proposal.ProposedLimit > 0 {
		files, err := ReadPostgresReplicationSourceConfigFiles(ctx, scope)
		if err != nil {
			return zero, err
		}
		defer files.Clear()
		if err := sealPostgresReplicationWALConfig(&proposal, files.Auto); err != nil {
			return zero, err
		}
	}
	after, err := readPostgresReplicationWALPolicyState(ctx, commands, id)
	if err != nil || before != after {
		return zero, invalidReplicationProbe()
	}
	current, err := replicationIdentity(ctx, query, id)
	priorLSN, _ := postgres16protocol.ParseWALLSN(lineage.FlushLSN)
	currentLSN, _ := postgres16protocol.ParseWALLSN(current.FlushLSN)
	if err != nil || !samePostgresReplicationLineage(lineage, current) || currentLSN < priorLSN {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	proposal.ObservedAt, proposal.Source = time.Now().UTC(), current
	if !slotObservationTime(scope.Attempt, proposal.ObservedAt) {
		return zero, invalidReplicationProbe()
	}
	return proposal, nil
}

func readPostgresReplicationWALPolicyState(
	ctx context.Context,
	commands runner.Runner,
	id string,
) (postgresReplicationWALPolicyState, error) {
	const sql = `SELECT json_build_object(
		'Setting', setting, 'Source', source, 'SourceFile', COALESCE(sourcefile, ''), 'PendingRestart', pending_restart,
		'ConfigLoadedAt', to_char(pg_conf_load_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
		'HasConfigErrors', EXISTS (SELECT FROM pg_catalog.pg_file_settings WHERE error IS NOT NULL),
		'HasFilePolicy', EXISTS (SELECT FROM pg_catalog.pg_file_settings WHERE name = 'max_slot_wal_keep_size'),
		'HasForeignFilePolicy', EXISTS (SELECT FROM pg_catalog.pg_file_settings
			WHERE name = 'max_slot_wal_keep_size'
			AND sourcefile IS DISTINCT FROM (current_setting('data_directory') || '/postgresql.auto.conf')),
		'HasSlots', EXISTS (SELECT FROM pg_catalog.pg_replication_slots))
		FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size' AND unit = 'MB' AND context = 'sighup'
		AND current_setting('server_version_num')::integer / 10000 = 16 AND NOT pg_is_in_recovery()
		AND current_setting('data_directory') = '` + postgresReplicationSourcePGData + `'
		AND current_setting('config_file') = current_setting('data_directory') || '/postgresql.conf'
		AND current_setting('wal_level') IN ('replica', 'logical') AND current_setting('max_wal_senders')::integer > 0
		AND current_setting('max_replication_slots')::integer > 0`
	raw, err := runPostgresSlotSQL(ctx, commands, id, sql, true)
	defer clear(raw)
	if err != nil {
		return postgresReplicationWALPolicyState{}, err
	}
	var state postgresReplicationWALPolicyState
	if json.Unmarshal(raw, &state) != nil || state.ConfigLoadedAt.IsZero() {
		return postgresReplicationWALPolicyState{}, invalidReplicationProbe()
	}
	return state, nil
}

const postgresWALMiB = int64(1 << 20)

func planPostgresReplicationWALPolicy(intent PostgresReplicationSlotIntent, state postgresReplicationWALPolicyState,
) (PostgresReplicationWALPolicyPreflight, error) {
	var zero PostgresReplicationWALPolicyPreflight
	limit, err := parsePostgresReplicationWALLimit(state.Setting)
	if err != nil || state.PendingRestart || state.HasConfigErrors {
		return zero, invalidReplicationProbe()
	}
	policy := PostgresReplicationWALPolicyPreflight{
		Intent:         intent,
		ConfigLoadedAt: state.ConfigLoadedAt,
		CurrentLimit:   limit,
	}
	if limit > 0 && limit <= intent.MaximumRetainedWALBytes {
		return policy, nil
	}
	if limit != -1 || state.Source != "default" || state.HasFilePolicy || state.HasSlots {
		return zero, errs.New(
			errs.KindRequestUnavailable,
			"PostgreSQL WAL retention needs a compatible limit before replication",
		)
	}
	proposed := intent.MaximumRetainedWALBytes / postgresWALMiB
	if proposed <= 0 || proposed > 1<<31-1 {
		return zero, invalidReplicationProbe()
	}
	policy.ProposedLimit = proposed * postgresWALMiB
	return policy, nil
}

func sealPostgresReplicationWALConfig(policy *PostgresReplicationWALPolicyPreflight, prior []byte) error {
	if prior == nil || len(prior) > 1024*1024 || bytes.ContainsRune(prior, '\x00') {
		return invalidReplicationProbe()
	}
	next := postgresReplicationWALConfig(prior, policy.ProposedLimit/postgresWALMiB)
	defer clear(next)
	policy.PriorAutoSHA256, policy.NextAutoSHA256 = postgresReplicationFileSHA(prior), postgresReplicationFileSHA(next)
	return nil
}

func parsePostgresReplicationWALLimit(value string) (int64, error) {
	setting, err := strconv.ParseInt(value, 10, 32)
	if err != nil || strconv.FormatInt(setting, 10) != value || setting < -1 {
		return 0, invalidReplicationProbe()
	}
	if setting == -1 {
		return -1, nil
	}
	return setting * postgresWALMiB, nil
}

func postgresReplicationWALConfig(prior []byte, mebibytes int64) []byte {
	next := append(bytes.Clone(prior), "\n# Groundplane replication WAL reservation\nmax_slot_wal_keep_size = "...)
	next = strconv.AppendInt(next, mebibytes, 10)
	return append(next, '\n')
}
