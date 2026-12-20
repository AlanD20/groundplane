package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// ObserveInterruptedPostgresReplicationWAL reads the captured live primary
// after its original forward window. It does not exchange files or reload.
func ObserveInterruptedPostgresReplicationWAL(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant,
	confirmClaim func(context.Context) error,
) (_ backingchange.PostgresReplicationWALRecoveryObservation, resultErr error) {
	var zero backingchange.PostgresReplicationWALRecoveryObservation
	intent, err := scope.intent()
	if err != nil || ctx == nil || commands == nil || confirmClaim == nil ||
		time.Now().Before(scope.Attempt.Deadline) ||
		grant.Validate(scope.Attempt, intent, grant.VerifyCandidateRevision) != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationWALInstallWindow)
	defer cancel()
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest, err := postgresWALRetirementAttestor(ctx, commands, scope, fence, confirmClaim)
	if err != nil {
		return zero, err
	}
	id := scope.Source.Target.ContainerID
	effects := postgresReplicationWALRecoveryRead{
		attest: attest,
		inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) {
			return inspectPostgresReplicationWALFiles(scope, grant)
		},
		state: func(ctx context.Context) (postgresReplicationWALPolicyState, error) {
			return readPostgresReplicationWALPolicyState(ctx, commands, id)
		},
		lineage: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, error) {
			return replicationIdentity(
				ctx,
				func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
					return runPostgresReplicationQuery(ctx, commands, id, kind)
				},
				id,
			)
		},
	}
	observed, err := observeInterruptedPostgresReplicationWAL(ctx, grant, effects)
	if err != nil {
		return zero, err
	}
	if err := confirmClaim(ctx); err != nil {
		return zero, err
	}
	if observed.Validate(scope.Attempt, grant) != nil || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}

// Pin the current boot once per recovery operation. Only live inspection
// uses this copy. The WAL journal and install grant retain the original boot.
func postgresWALRetirementAttestor(ctx context.Context, commands runner.Runner, live PostgresReplicationSlotInput,
	fence *backingfence.Executor, confirmClaim func(context.Context) error,
) (func(context.Context) error, error) {
	if err := confirmClaim(ctx); err != nil {
		return nil, err
	}
	boot, err := postgresRetirementSourceBoot(ctx, commands, live)
	if err != nil {
		return nil, err
	}
	live.Source.Target.StartedAt = boot
	return func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSource(ctx, commands, live, fence.Inspect)
	}, nil
}

type postgresReplicationWALRecoveryRead struct {
	attest  func(context.Context) error
	inspect func(context.Context) (PostgresReplicationWALFileCustody, error)
	state   func(context.Context) (postgresReplicationWALPolicyState, error)
	lineage func(context.Context) (postgres16protocol.ReplicationIdentity, error)
}

func observeInterruptedPostgresReplicationWAL(
	ctx context.Context,
	grant backingchange.PostgresReplicationWALInstallGrant,
	effects postgresReplicationWALRecoveryRead,
) (backingchange.PostgresReplicationWALRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationWALRecoveryObservation
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	custody, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	before, err := effects.state(ctx)
	if err != nil {
		return zero, err
	}
	limit, err := interruptedPostgresReplicationWALLimit(grant, custody, before)
	if err != nil {
		return zero, err
	}
	lineage, err := effects.lineage(ctx)
	if err != nil || !atLeastPostgresReplicationWALLineage(grant.Policy.Source, lineage) {
		return zero, invalidReplicationProbe()
	}
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	after, err := effects.state(ctx)
	if err != nil || before != after {
		return zero, invalidReplicationProbe()
	}
	last, err := effects.inspect(ctx)
	if err != nil || last != custody || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return backingchange.PostgresReplicationWALRecoveryObservation{
		InstallRevision: grant.Revision, Custody: custody, Source: lineage, ActiveLimit: limit,
		ConfigLoadedAt: before.ConfigLoadedAt, ObservedAt: time.Now().UTC(),
	}, nil
}

func interruptedPostgresReplicationWALLimit(grant backingchange.PostgresReplicationWALInstallGrant,
	custody PostgresReplicationWALFileCustody, state postgresReplicationWALPolicyState,
) (int64, error) {
	limit, err := parsePostgresReplicationWALLimit(state.Setting)
	if err != nil || state.PendingRestart || state.HasConfigErrors || state.HasForeignFilePolicy || state.HasSlots ||
		state.ConfigLoadedAt.Before(grant.Policy.ConfigLoadedAt) {
		return 0, invalidReplicationProbe()
	}
	defaultLoaded := limit == -1 && state.Source == "default" && state.SourceFile == ""
	// pg_file_settings reflects the bytes now on disk, even when pg_settings
	// still reports the old runtime default after an interrupted publication.
	switch custody.State {
	case PostgresReplicationWALOriginal, PostgresReplicationWALStaged:
		if defaultLoaded && !state.HasFilePolicy {
			return limit, nil
		}
	case PostgresReplicationWALPublished:
		if state.HasFilePolicy && (defaultLoaded || limit == grant.Policy.ProposedLimit &&
			state.Source == "configuration file" && state.SourceFile == postgresReplicationSourcePGData+"/postgresql.auto.conf" &&
			!state.ConfigLoadedAt.Before(custody.StagedAt)) {
			return limit, nil
		}
	}
	return 0, invalidReplicationProbe()
}
