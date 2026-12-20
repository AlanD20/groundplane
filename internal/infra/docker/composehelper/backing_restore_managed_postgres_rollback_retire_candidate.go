package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetireManagedPostgresRollbackCandidate removes the exact discarded container
// after the Controller has committed the restored original's serving proof.
// The rollback lifecycle claim must remain held through this operation.
func RetireManagedPostgresRollbackCandidate(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
) (resultErr error) {
	saved := input.Assignment
	if ctx == nil || commands == nil || saved.Fenced == nil || saved.Serving == nil ||
		saved.Plan.CandidateMayHaveWritten && !saved.Plan.Request.DiscardCandidateWrites {
		return invalidManagedPostgresRollbackCandidateRetirement()
	}
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(input.Attempt, saved)
	if err != nil {
		return err
	}
	clear(wire.GetManagedPostgresRollback())
	ctx, expire := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer expire()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()

	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, engine.Close()) }()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, proxy.Close()) }()
	readServing := func() error {
		return verifyManagedPostgresRollbackRetirementServing(ctx, commands, engine, proxy, saved)
	}
	if err := readServing(); err != nil {
		return err
	}
	target := saved.Current.Primary
	actual, err := engine.Inspect(ctx, target)
	if err != nil {
		return err
	}
	if err := verifyPostgresRollbackRetirementStorage(
		ctx,
		input.VolumeRoot,
		target,
		saved.Fenced.Candidate.Storage,
	); err != nil {
		return err
	}
	if actual.Status == backingfence.Absent {
		return nil
	}
	expected := managedPostgresRollbackFenceObservation(saved.Fenced.Candidate)
	if !sameManagedPostgresCleanupFence(actual, expected) {
		return invalidManagedPostgresRollbackCandidateRetirement()
	}
	if err := removeFencedPostgresRollbackContainer(ctx, engine, target); err != nil {
		return err
	}
	return readServing()
}

func verifyManagedPostgresRollbackRetirementServing(
	ctx context.Context,
	commands runner.Runner,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
	saved executionplan.ManagedPostgresRollbackAssignment,
) error {
	readback := saved.Serving.Readback
	original := saved.Original.Primary
	original.StartedAt = readback.OriginalStartedAt
	actual, err := engine.Inspect(ctx, original)
	if err != nil || actual.Status != backingfence.Running ||
		actual.RestartDisabled != (readback.Policy.Name == "no") {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresRollbackCandidateRetirement(), err)
	}
	network, err := networkname.New(saved.Current.UpstreamNetwork.ID)
	if err != nil {
		return err
	}
	started := StartedPostgresRestore{
		Prepared:   executionplan.DormantBackingCandidate{ContainerID: original.ContainerID},
		EndpointID: readback.OriginalEndpointID,
	}
	if err := verifyManagedPostgresStartBridge(
		ctx, postgresRollbackAgentRunner{Runner: commands}, network, saved.Current, &started,
	); err != nil {
		return err
	}
	selected := managedPostgresRollbackFenceProxy(saved)
	selected.Destination.StartedAt = original.StartedAt
	selected.DestinationEndpointID = readback.OriginalEndpointID
	route, err := proxy.Inspect(ctx, selected, saved.Authority.Reverse)
	if err != nil || route != readback.Route || !route.Converged(saved.Authority.Reverse.After.Generation) {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresRollbackCandidateRetirement(), err)
	}
	return ctx.Err()
}

func invalidManagedPostgresRollbackCandidateRetirement() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback requires its exact fenced replacement and restored serving route",
	)
}
