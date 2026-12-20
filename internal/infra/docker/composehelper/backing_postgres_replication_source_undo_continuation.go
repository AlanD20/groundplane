package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

type postgresReplicationSourceContinuationIntent struct {
	Revision            int64                                                               `json:"revision"`
	ObservationRevision int64                                                               `json:"observation_revision"`
	Before              backingchange.PostgresReplicationProtectedSourceFileUndoObservation `json:"before"`
	RecordedAt          time.Time                                                           `json:"recorded_at"`
}

// InspectInterruptedPostgresReplicationSourceFileUndo observes the expired
// authority's durable marker and safe deferred file placement.
func InspectInterruptedPostgresReplicationSourceFileUndo(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	previous *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	seedHelperID string,
	confirmClaim func(context.Context) error,
) (result backingchange.PostgresReplicationProtectedSourceFileUndoObservation, resultErr error) {
	now := time.Now().UTC()
	if !undo.Replay || undo.Validate(scope.Attempt, install, actor) != nil || now.Before(undo.ExpiresAt) ||
		previous != nil && (!previous.Replay || previous.Validate(scope.Attempt, install, undo, actor) != nil ||
			now.Before(previous.ExpiresAt)) {
		return result, invalidReplicationProbe()
	}
	resultErr = withPostgresReplicationSourceUndoReadback(
		ctx,
		commands,
		scope,
		manifest,
		install,
		time.Time{},
		seedHelperID,
		confirmClaim,
		func(ctx context.Context, intent postgresReplicationSourceFileIntent, attest func(context.Context) error) error {
			var err error
			result, err = observePostgresReplicationSourceUndo(
				ctx,
				scope,
				intent,
				manifest,
				install,
				undo,
				previous,
				actor,
				attest,
			)
			return err
		},
	)
	return result, resultErr
}

// ContinuePostgresReplicationSourceFileUndo executes only the exchanges
// remaining in the new observation. Replay verifies completed custody.
func ContinuePostgresReplicationSourceFileUndo(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	continuation backingchange.PostgresReplicationProtectedSourceContinueUndoGrant,
	actor workexecution.Identity,
	seedHelperID string,
	confirmClaim func(context.Context) error,
) (result backingchange.PostgresReplicationProtectedSourceFilesRestored, resultErr error) {
	now := time.Now().UTC()
	if !undo.Replay || continuation.Validate(scope.Attempt, install, undo, actor) != nil ||
		now.Before(continuation.AdmittedAt) || !continuation.Replay && !now.Before(continuation.ExpiresAt) ||
		actor != continuation.Actor && now.Before(continuation.ExpiresAt) {
		return result, invalidReplicationProbe()
	}
	var deadline time.Time
	if !continuation.Replay {
		deadline = continuation.ExpiresAt
	}
	resultErr = withPostgresReplicationSourceUndoReadback(
		ctx,
		commands,
		scope,
		manifest,
		install,
		deadline,
		seedHelperID,
		confirmClaim,
		func(ctx context.Context, intent postgresReplicationSourceFileIntent, attest func(context.Context) error) error {
			var err error
			result, err = continuePostgresReplicationSourceUndo(
				ctx,
				scope,
				intent,
				manifest,
				install,
				undo,
				continuation,
				actor,
				attest,
			)
			return err
		},
	)
	return result, resultErr
}

func withPostgresReplicationSourceUndoReadback(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	deadline time.Time,
	seedHelperID string,
	confirmClaim func(context.Context) error,
	run func(context.Context, postgresReplicationSourceFileIntent, func(context.Context) error) error,
) (resultErr error) {
	if ctx == nil || commands == nil || confirmClaim == nil {
		return invalidReplicationProbe()
	}
	intent, err := postgresReplicationSourceIntentFromManifest(scope, manifest, install)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationProtectedSourceFileUndoWindow)
	defer cancel()
	if !deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSourceWithSeed(ctx, commands, scope, fence.Inspect, seedHelperID)
	}
	if err := attest(ctx); err != nil {
		return err
	}
	return run(ctx, intent, attest)
}
