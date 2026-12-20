package composehelper

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

// ConfirmInterruptedPostgresReplicationWriterFenceStandby reattests only
// standby custody. The caller separately verifies the exact accepted boot
// and retained native claim before and after the writer census.
func ConfirmInterruptedPostgresReplicationWriterFenceStandby(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
) error {
	return confirmInterruptedPostgresReplicationPrivateStandby(ctx, commands, standby, storage, create, tls, false)
}

// ConfirmInterruptedPostgresReplicationPromotedStandby reattests private
// runtime custody when the original seed has already removed standby.signal.
func ConfirmInterruptedPostgresReplicationPromotedStandby(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
) error {
	return confirmInterruptedPostgresReplicationPrivateStandby(ctx, commands, standby, storage, create, tls, true)
}

func confirmInterruptedPostgresReplicationPrivateStandby(
	ctx context.Context,
	commands runner.Runner,
	standby PostgresReplicationStandbyInput,
	storage PostgresReplicationStandbyStorage,
	create backingchange.PostgresReplicationStandbyCreateGrant,
	tls backingchange.PostgresReplicationTLSProof,
	promoted bool,
) error {
	if ctx == nil || commands == nil || !standby.valid() || tls.Validate() != nil ||
		time.Now().
			Before(standby.Scope.Attempt.Deadline) ||
		create.Preflight.Placement.Validate(standby.Scope.Attempt.ID) != nil ||
		!validPostgresReplicationCreateGrant(standby, create) {
		return invalidReplicationProbe()
	}
	runtime, err := inspectPrivatePostgresStandby(ctx, commands, standby)
	if err != nil || !runtime.running() {
		return invalidReplicationProbe()
	}
	// Access-volume labels were written against the original protected source
	// receipt. The later launch and verification bind the Created revision.
	standby.ProtectedAccess, standby.ProtectedAccessRevision = create.Preflight.SourceReceiptEvidence, create.Preflight.SourceReceiptRevision
	access, err := checkInterruptedPostgresPrivateVolumeCustody(
		ctx,
		commands,
		PostgresReplicationStandbyInterruptionInput{
			Bridge: PostgresReplicationPrivateBridge{Standby: standby}, Storage: storage, TLS: tls, Create: create,
		},
		runtime,
		promoted,
	)
	if err != nil || !access {
		return invalidReplicationProbe()
	}
	return nil
}

func readInterruptedPostgresWriterFenceCensus(ctx context.Context, commands runner.Runner, id string,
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
	if json.Unmarshal(raw, &result) != nil || result.Backends == nil ||
		!validPostgresWriterDrainBackends(result.Backends) {
		return zero, invalidReplicationProbe()
	}
	return result, nil
}
