package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type PostgresReplicationPrivatePromotion struct {
	Fence           PostgresReplicationWriterFence
	Isolation       backingchange.PostgresReplicationWriterFenceObservation
	Intent          backingchange.PostgresReplicationPrivatePromotionIntent
	Cutoff          []byte
	ConfirmPromoted func(context.Context, PostgresReplicationStandbyInput, backingchange.PostgresReplicationStandbyPlacement) error
}

type AdmitPostgresReplicationPrivatePromotion func(context.Context, backingchange.PostgresReplicationPrivatePromotionPreflight) (
	backingchange.PostgresReplicationPrivatePromotionGrant, error,
)

type postgresPrivatePromotionEffects struct {
	replay   func(context.Context) (postgres16protocol.PhysicalReplay, error)
	inspect  func(context.Context) (postgresPrivatePromotionState, error)
	finish   func(context.Context) (postgres16protocol.ReplicationIdentity, uint32, string, error)
	dispatch func(context.Context, backingchange.PostgresReplicationPrivatePromotionGrant)
}

// PromotePostgresPrivateStandby promotes the exact replaying private standby.
// No network, volume, or restart authority changes during this step.
func PromotePostgresPrivateStandby(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotion,
	admit AdmitPostgresReplicationPrivatePromotion,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	if admit == nil {
		return zero, invalidReplicationProbe()
	}
	effects, err := input.effects(ctx, commands)
	if err != nil {
		return zero, err
	}
	ctx, cancel := input.bounded(ctx)
	defer cancel()
	return promotePostgresPrivateStandby(ctx, input.Intent, effects, admit)
}

// ObservePostgresPrivatePromotion reopens a consumed promotion grant without
// sending another signal to the database.
func ObservePostgresPrivatePromotion(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationPrivatePromotion,
	grant backingchange.PostgresReplicationPrivatePromotionGrant,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	if !grant.Replay || !validPostgresPrivatePromotionGrant(grant, input.Intent) {
		return zero, invalidReplicationProbe()
	}
	effects, err := input.effects(ctx, commands)
	if err != nil {
		return zero, err
	}
	ctx, cancel := input.bounded(ctx)
	defer cancel()
	return readPostgresPrivatePromotion(ctx, effects, grant)
}

func (input PostgresReplicationPrivatePromotion) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := input.Fence.Probe.Standby.Scope.Attempt.Deadline
	if limit := time.Now().Add(40 * time.Second); limit.Before(deadline) {
		deadline = limit
	}
	return context.WithDeadline(ctx, deadline)
}

func (input PostgresReplicationPrivatePromotion) effects(
	ctx context.Context,
	commands runner.Runner,
) (postgresPrivatePromotionEffects, error) {
	var zero postgresPrivatePromotionEffects
	pair, err := input.open()
	if err != nil || ctx == nil || commands == nil {
		return zero, invalidReplicationProbe()
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	attest := func(ctx context.Context, fence PostgresReplicationWriterFence) error {
		if err := ConfirmPostgresReplicationWriterFence(ctx, commands, fence, input.Isolation, input.Intent.IsolationEvidence); err != nil {
			return err
		}
		return confirmPostgresReplicationWriterCensus(ctx, pair, query)
	}
	id := pair.Candidate.Target.ContainerID
	return postgresPrivatePromotionEffects{
		replay: func(ctx context.Context) (postgres16protocol.PhysicalReplay, error) {
			if err := attest(ctx, input.Fence); err != nil {
				return postgres16protocol.PhysicalReplay{}, err
			}
			return readPrivatePostgresStandbyProof(ctx, query, pair, input.Intent.Source)
		},
		inspect: func(ctx context.Context) (postgresPrivatePromotionState, error) {
			return readPostgresPrivatePromotionState(ctx, commands, id)
		},
		finish: func(ctx context.Context) (postgres16protocol.ReplicationIdentity, uint32, string, error) {
			fence := input.Fence
			fence.Probe.ConfirmStandby = input.ConfirmPromoted
			return readPostgresPromotedIdentity(ctx, commands, query, id, func() error { return attest(ctx, fence) })
		},
		dispatch: func(ctx context.Context, grant backingchange.PostgresReplicationPrivatePromotionGrant) {
			dispatchPostgresPrivatePromotion(ctx, commands, id, grant)
		},
	}, nil
}

func (input PostgresReplicationPrivatePromotion) open() (postgresReplicationPair, error) {
	var zero postgresReplicationPair
	probe, intent := input.Fence.Probe, input.Intent
	pair, err := probe.open(backingchange.EnableCandidate)
	isolation, isolationErr := input.Isolation.Reference()
	if err != nil || isolationErr != nil || intent.Validate() != nil || intent.Standby != probe.Verified ||
		input.ConfirmPromoted == nil || *probe.Cutover.Pending != intent.Effect || len(probe.Cutover.Receipts) != 3 ||
		isolation != intent.IsolationEvidence || input.Isolation.Intent != input.Fence.Intent {
		return zero, invalidReplicationProbe()
	}
	receipts := pair.Cutover.Receipts
	fence, replay := receipts[1], receipts[2]
	if input.Fence.Intent.Validate(probe.Verified) != nil || input.Fence.Intent.Binding.Mode != pair.Plan.Mode ||
		input.Fence.Intent.Effect != fence.Effect || fence.Proof != intent.IsolationEvidence ||
		fence.FinalCommit != intent.CutoffEvidence || replay.Proof != intent.ReplayEvidence {
		return zero, invalidReplicationProbe()
	}
	source, err := backingchange.OpenPostgresReplicationCutoff(
		pair.Plan,
		fence.Effect,
		fence.Proof,
		fence.FinalCommit,
		input.Cutoff,
		pair.SourceFloor,
	)
	if err != nil || source.Identity != intent.Source {
		return zero, invalidReplicationProbe()
	}
	return pair, nil
}

func promotePostgresPrivateStandby(ctx context.Context, intent backingchange.PostgresReplicationPrivatePromotionIntent,
	effects postgresPrivatePromotionEffects, admit AdmitPostgresReplicationPrivatePromotion,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	proof, err := effects.replay(ctx)
	if err != nil {
		return zero, err
	}
	preflight := backingchange.PostgresReplicationPrivatePromotionPreflight{Intent: intent, Replay: proof,
		PrivateOnly: true, OriginalIsolated: true, ObservedAt: time.Now().UTC()}
	if err := preflight.Validate(); err != nil {
		return zero, err
	}
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || grant.Preflight != preflight || !validPostgresPrivatePromotionGrant(grant, intent) {
		return zero, invalidReplicationProbe()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	current, err := effects.replay(dispatch)
	if err != nil {
		return zero, err
	}
	floor, _ := postgres16protocol.ParseWALLSN(preflight.Replay.ReplayLSN)
	replayed, err := postgres16protocol.ParseWALLSN(current.ReplayLSN)
	if err != nil || replayed < floor || current.ValidateCutoff(intent.Source) != nil {
		return zero, invalidReplicationProbe()
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	effects.dispatch(dispatch, grant)
	// A Docker or SQL response cannot establish promotion. Inspect the same
	// process on its new timeline without issuing a second command.
	return readPostgresPrivatePromotion(ctx, effects, grant)
}

func readPostgresPrivatePromotion(ctx context.Context, effects postgresPrivatePromotionEffects,
	grant backingchange.PostgresReplicationPrivatePromotionGrant,
) (backingchange.PostgresReplicationPrivatePromotionObservation, error) {
	var zero backingchange.PostgresReplicationPrivatePromotionObservation
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	check := time.NewTimer(0)
	defer check.Stop()
	for {
		select {
		case <-bounded.Done():
			return zero, bounded.Err()
		case <-check.C:
		}
		state, err := effects.inspect(bounded)
		if err != nil {
			return zero, err
		}
		if state.InRecovery || state.Receiving {
			check.Reset(100 * time.Millisecond)
			continue
		}
		identity, parent, fork, err := effects.finish(ctx)
		if err != nil {
			return zero, err
		}
		report := backingchange.PostgresReplicationPrivatePromotionObservation{
			GrantRevision:    grant.Revision,
			Intent:           grant.Preflight.Intent,
			Promoted:         identity,
			ParentTimeline:   parent,
			ForkLSN:          fork,
			PrivateOnly:      true,
			OriginalIsolated: true,
			ObservedAt:       time.Now().UTC(),
		}
		if err := report.Validate(grant); err != nil {
			return zero, err
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return report, nil
	}
}

func readPostgresPromotedIdentity(
	ctx context.Context,
	commands runner.Runner,
	query postgresReplicationQueryRunner,
	id string,
	attest func() error,
) (postgres16protocol.ReplicationIdentity, uint32, string, error) {
	var zero postgres16protocol.ReplicationIdentity
	if err := attest(); err != nil {
		return zero, 0, "", err
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil {
		return zero, 0, "", err
	}
	parent, fork, err := readPostgresPromotionTimelineFork(ctx, commands, id, before.Timeline)
	if err != nil {
		return zero, 0, "", err
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil || !meetsPostgresReplicationFloor(after, before) {
		return zero, 0, "", invalidReplicationProbe()
	}
	state, err := readPostgresPrivatePromotionState(ctx, commands, id)
	if err != nil || state.InRecovery || state.Receiving {
		return zero, 0, "", invalidReplicationProbe()
	}
	if err := attest(); err != nil {
		return zero, 0, "", err
	}
	return after, parent, fork, nil
}

func validPostgresPrivatePromotionGrant(grant backingchange.PostgresReplicationPrivatePromotionGrant,
	intent backingchange.PostgresReplicationPrivatePromotionIntent,
) bool {
	return grant.Preflight.Intent == intent && grant.Preflight.Validate() == nil &&
		grant.Revision > intent.EnableRevision &&
		!grant.AdmittedAt.Before(grant.Preflight.ObservedAt) &&
		!grant.AdmittedAt.After(time.Now()) &&
		grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationPrivatePromotionWindow
}
