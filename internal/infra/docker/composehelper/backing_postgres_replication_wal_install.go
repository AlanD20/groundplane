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

type PostgresReplicationWALFileState = backingchange.PostgresReplicationWALFileState

const (
	PostgresReplicationWALOriginal  = backingchange.PostgresReplicationWALOriginal
	PostgresReplicationWALStaged    = backingchange.PostgresReplicationWALStaged
	PostgresReplicationWALPublished = backingchange.PostgresReplicationWALPublished
)

// PostgresReplicationWALFileCustody classifies only the exact attempt journal
// and active auto.conf. A published file alone is not proof of an SQL reload.
type PostgresReplicationWALFileCustody = backingchange.PostgresReplicationWALFileCustody

// InspectPostgresReplicationWALFileCustody reopens the exact live source and
// confirms physical file custody without publishing, reloading, or restoring.
func InspectPostgresReplicationWALFileCustody(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant,
) (_ PostgresReplicationWALFileCustody, resultErr error) {
	var zero PostgresReplicationWALFileCustody
	intent, err := scope.intent()
	if err != nil || ctx == nil || commands == nil ||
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
	if err := attestPostgresSlotSource(ctx, commands, scope, fence.Inspect); err != nil {
		return zero, err
	}
	first, err := inspectPostgresReplicationWALFiles(scope, grant)
	if err != nil {
		return zero, err
	}
	if err := attestPostgresSlotSource(ctx, commands, scope, fence.Inspect); err != nil {
		return zero, err
	}
	last, err := inspectPostgresReplicationWALFiles(scope, grant)
	if err != nil || last != first || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return last, nil
}

// InstallPostgresReplicationWALPolicy publishes one exact auto.conf exchange
// under the admitted grant and asks the source to reload once. Replay can
// only confirm the applied setting against the retained original inode.
func InstallPostgresReplicationWALPolicy(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	grant backingchange.PostgresReplicationWALInstallGrant,
	confirmClaim func(context.Context) error,
) (_ backingchange.PostgresReplicationWALInstalled, resultErr error) {
	var zero backingchange.PostgresReplicationWALInstalled
	intent, err := scope.intent()
	if err != nil || ctx == nil || commands == nil || confirmClaim == nil ||
		grant.Validate(scope.Attempt, intent, grant.VerifyCandidateRevision) != nil {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, scope.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, backingchange.PostgresReplicationWALInstallWindow)
	defer limit()
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSource(ctx, commands, scope, fence.Inspect)
	}
	id := scope.Source.Target.ContainerID
	effects := postgresReplicationWALInstallEffects{
		attest: attest,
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
		publish: func(ctx context.Context, confirm func(context.Context) error) (PostgresReplicationWALFileCustody, error) {
			return publishPostgresReplicationWALFiles(ctx, scope, grant, confirm)
		},
		inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) {
			return inspectPostgresReplicationWALFiles(scope, grant)
		},
		reload: func(ctx context.Context) error { return reloadPostgresReplicationSource(ctx, commands, id) },
	}
	return installPostgresReplicationWALPolicy(ctx, grant, effects)
}

type postgresReplicationWALInstallEffects struct {
	attest  func(context.Context) error
	state   func(context.Context) (postgresReplicationWALPolicyState, error)
	lineage func(context.Context) (postgres16protocol.ReplicationIdentity, error)
	publish func(context.Context, func(context.Context) error) (PostgresReplicationWALFileCustody, error)
	inspect func(context.Context) (PostgresReplicationWALFileCustody, error)
	reload  func(context.Context) error
}

func installPostgresReplicationWALPolicy(ctx context.Context, grant backingchange.PostgresReplicationWALInstallGrant,
	effects postgresReplicationWALInstallEffects,
) (backingchange.PostgresReplicationWALInstalled, error) {
	var zero backingchange.PostgresReplicationWALInstalled
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	if grant.Replay {
		return observeInstalledPostgresReplicationWALPolicy(ctx, grant, effects)
	}
	ctx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	confirm := func(ctx context.Context) error {
		if err := effects.attest(ctx); err != nil {
			return err
		}
		lineage, err := effects.lineage(ctx)
		if err != nil || !atLeastPostgresReplicationWALLineage(grant.Policy.Source, lineage) {
			return invalidReplicationProbe()
		}
		state, err := effects.state(ctx)
		if err != nil || state.Setting != "-1" || state.Source != "default" || state.SourceFile != "" ||
			!state.ConfigLoadedAt.Equal(
				grant.Policy.ConfigLoadedAt,
			) || state.PendingRestart || state.HasConfigErrors || state.HasSlots ||
			state.HasFilePolicy {
			return invalidReplicationProbe()
		}
		return ctx.Err()
	}
	published, err := effects.publish(ctx, confirm)
	if err != nil || published.State != PostgresReplicationWALPublished {
		return zero, errors.Join(err, invalidReplicationProbe())
	}
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	confirmed, err := effects.inspect(ctx)
	if err != nil || confirmed != published || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	// Signal delivery can succeed despite a lost response. Observe the setting
	// under the original window and never send a second signal for this grant.
	reloadErr := effects.reload(ctx)
	for {
		receipt, err := observeInstalledPostgresReplicationWALPolicy(ctx, grant, effects)
		if err == nil {
			return receipt, nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, errors.Join(ctx.Err(), reloadErr, err)
		case <-timer.C:
		}
	}
}

func observeInstalledPostgresReplicationWALPolicy(
	ctx context.Context,
	grant backingchange.PostgresReplicationWALInstallGrant,
	effects postgresReplicationWALInstallEffects,
) (backingchange.PostgresReplicationWALInstalled, error) {
	var zero backingchange.PostgresReplicationWALInstalled
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	first, err := effects.inspect(ctx)
	if err != nil || first.State != PostgresReplicationWALPublished {
		return zero, invalidReplicationProbe()
	}
	state, err := effects.state(ctx)
	if err != nil {
		return zero, err
	}
	limit, err := parsePostgresReplicationWALLimit(state.Setting)
	if err != nil || limit != grant.Policy.ProposedLimit || state.Source != "configuration file" ||
		state.SourceFile != postgresReplicationSourcePGData+"/postgresql.auto.conf" || state.PendingRestart || state.HasConfigErrors ||
		!state.HasFilePolicy || state.HasForeignFilePolicy || state.HasSlots || state.ConfigLoadedAt.Before(first.StagedAt) {
		return zero, invalidReplicationProbe()
	}
	lineage, err := effects.lineage(ctx)
	if err != nil || !atLeastPostgresReplicationWALLineage(grant.Policy.Source, lineage) {
		return zero, invalidReplicationProbe()
	}
	if err := effects.attest(ctx); err != nil {
		return zero, err
	}
	last, err := effects.inspect(ctx)
	if err != nil || last != first || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	receipt := backingchange.PostgresReplicationWALInstalled{GrantRevision: grant.Revision, PriorFile: last.PriorFile,
		ActiveFile: last.NextFile, ActiveAutoSHA256: grant.Policy.NextAutoSHA256, Source: lineage,
		WALKeepLimit: limit, ConfigLoadedAt: state.ConfigLoadedAt, ObservedAt: time.Now().UTC()}
	if receipt.Validate(grant) != nil {
		return zero, invalidReplicationProbe()
	}
	return receipt, nil
}

func atLeastPostgresReplicationWALLineage(prior, next postgres16protocol.ReplicationIdentity) bool {
	previousLSN, previousErr := postgres16protocol.ParseWALLSN(prior.FlushLSN)
	currentLSN, currentErr := postgres16protocol.ParseWALLSN(next.FlushLSN)
	return previousErr == nil && currentErr == nil && samePostgresReplicationLineage(prior, next) &&
		currentLSN >= previousLSN
}
