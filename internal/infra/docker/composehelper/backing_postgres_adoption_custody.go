package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type ManagedPostgresAdoptionCustodyInput struct {
	Attempt                 workexecution.Attempt
	Approved                workexecution.Input
	Plan, IncumbentArtifact []byte
	VolumeRoot              string
}

// ManagedPostgresAdoptionCustody records the current incumbent and its exact
// PGDATA directory. The original alias is live during preflight and must be
// vacant after a confirmed clean retirement. This observation grants no
// transfer, new mount or alias update.
type ManagedPostgresAdoptionCustody struct {
	AttemptID        string
	Approved         workexecution.Input
	Original         backingfence.Observation
	Storage          backingchange.PostgresStorageIdentity
	VolumeID         string
	VolumeKey        string
	ConsumerDockerID string
	EndpointID       string
	AliasVacant      bool
	ObservedAt       time.Time
}

type managedAdoptionIncumbent struct {
	input    ManagedPostgresAdoptionCustodyInput
	plan     executionplan.ManagedPostgresAdoptionPlan
	prior    backingchange.DirectPredecessor
	artifact *agentpb.ComposeArtifact
	observer postgresRollbackObserver
}

// ObserveManagedPostgresAdoptionCustody is a bounded pre-cutover inspection.
// The caller must retain the native Backing and consumer Work exclusions
// through later fencing. No Docker or PostgreSQL mutation is issued here.
func ObserveManagedPostgresAdoptionCustody(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionCustodyInput,
) (result ManagedPostgresAdoptionCustody, resultErr error) {
	bound, err := openManagedAdoptionIncumbent(ctx, commands, input)
	if err != nil {
		return result, err
	}
	defer clear(bound.artifact.CanonicalYaml)
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	live, err := ObserveManagedPostgresAdoptionPreflight(ctx, commands, ManagedPostgresAdoptionPreflightInput{
		Actor: input.Attempt.Executor, VolumeRoot: input.VolumeRoot, PriorReference: bound.plan.Prior,
		PriorRuntime: bound.plan.PriorBytes, AppliedArtifact: input.IncumbentArtifact, ConsumerSubnet: bound.plan.Preflight.ConsumerSubnet,
	})
	if err != nil {
		return result, err
	}
	if !matchesManagedPostgresCustodyPreflight(bound.plan.Preflight, live) {
		return result, invalidManagedPostgresAdoptionCustody()
	}
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return result, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			result = ManagedPostgresAdoptionCustody{}
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return bound.observe(ctx, postgresRollbackAgentRunner{Runner: commands}, executor, false)
}

func openManagedAdoptionIncumbent(ctx context.Context, commands runner.Runner,
	input ManagedPostgresAdoptionCustodyInput,
) (managedAdoptionIncumbent, error) {
	var zero managedAdoptionIncumbent
	attempt, now := input.Attempt, time.Now().UTC()
	if ctx == nil || commands == nil || attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || attempt.Executor.Executor != workexecution.Agent ||
		attempt.Input.ID != input.Approved.ID || attempt.Input == input.Approved ||
		now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return openReviewedAdoptionIncumbent(input, attempt.Executor)
}

func openReviewedAdoptionIncumbent(
	input ManagedPostgresAdoptionCustodyInput,
	observerIdentity workexecution.Identity,
) (managedAdoptionIncumbent, error) {
	var zero managedAdoptionIncumbent
	attempt := input.Attempt
	if attempt.Validate() != nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		attempt.Executor.Executor != workexecution.Agent || observerIdentity.Validate() != nil ||
		observerIdentity.Executor != workexecution.Agent || observerIdentity.HostID != attempt.Executor.HostID ||
		observerIdentity.Generation < attempt.Executor.Generation ||
		observerIdentity.Generation == attempt.Executor.Generation && observerIdentity != attempt.Executor ||
		attempt.Input.ID != input.Approved.ID || attempt.Input == input.Approved {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	plan, err := executionplan.OpenManagedPostgresAdoptionPlan(input.Plan, input.Approved, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	target, err := executionplan.OpenPostgresRecoveryCatalogTarget(plan.PriorBytes, plan.Prior, input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	if plan.Preflight.Actor != attempt.Executor || plan.Preflight.ObservedAt.After(*attempt.StartedAt) ||
		target.Predecessor.HostID != attempt.Executor.HostID {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	artifact, err := openPostgresRecoveryCatalogArtifact(PostgresRecoveryCatalogInput{
		VolumeRoot: input.VolumeRoot, PostgresRecoveryCatalogTarget: target, AppliedArtifact: input.IncumbentArtifact,
	})
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(observerIdentity.AgentID, input.VolumeRoot)
	if err != nil {
		clear(artifact.CanonicalYaml)
		return zero, err
	}
	return managedAdoptionIncumbent{
		input:    input,
		plan:     plan,
		prior:    target.Predecessor,
		artifact: artifact,
		observer: observer,
	}, nil
}

func matchesManagedPostgresCustodyPreflight(reviewed, current executionplan.ManagedPostgresAdoptionPreflight) bool {
	if current.ObservedAt.Before(reviewed.ObservedAt) {
		return false
	}
	current.ObservedAt = reviewed.ObservedAt
	return current == reviewed
}

func (bound managedAdoptionIncumbent) observe(
	ctx context.Context,
	commands runner.Runner,
	executor *backingfence.Executor,
	stopped bool,
) (ManagedPostgresAdoptionCustody, error) {
	var zero ManagedPostgresAdoptionCustody
	target := bound.prior.Target
	original, err := executor.Inspect(ctx, target)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresAdoptionIncumbent(original, target, stopped) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if _, err := readPostgresRollbackOriginalImage(ctx, commands, target, bound.artifact); err != nil {
		return zero, err
	}
	data, err := InspectPostgresRetainedData(ctx, bound.input.VolumeRoot, target)
	if err != nil {
		return zero, err
	}
	if backingchange.PostgresStorageIdentity(data) != bound.plan.Preflight.Storage {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if err := bound.inspectDockerCustody(ctx, commands, stopped); err != nil {
		return zero, err
	}
	rechecked, err := executor.Inspect(ctx, target)
	if err != nil {
		return zero, err
	}
	dataAgain, err := InspectPostgresRetainedData(ctx, bound.input.VolumeRoot, target)
	if err != nil {
		return zero, err
	}
	observedAt := time.Now().UTC()
	if !samePostgresRollbackObservation(original, rechecked) || data != dataAgain || ctx.Err() != nil ||
		!observedAt.Before(bound.input.Attempt.Deadline) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return ManagedPostgresAdoptionCustody{AttemptID: bound.input.Attempt.ID, Approved: bound.input.Approved,
		Original: rechecked, Storage: backingchange.PostgresStorageIdentity(data), VolumeID: target.DataVolumeID,
		VolumeKey: target.DataVolumeKey, ConsumerDockerID: bound.plan.Preflight.ConsumerDockerID,
		EndpointID: bound.plan.Preflight.ConsumerEndpointID, AliasVacant: stopped, ObservedAt: observedAt}, nil
}

func validManagedPostgresAdoptionIncumbent(
	observation backingfence.Observation,
	target backingchange.FenceTarget,
	stopped bool,
) bool {
	if observation.ContainerID != target.ContainerID || !observation.StartedAt.Equal(target.StartedAt) {
		return false
	}
	if stopped {
		return observation.Status == backingfence.Exited && observation.Fenced() && observation.ExitCode == 0
	}
	return observation.Status == backingfence.Running
}

func invalidManagedPostgresAdoptionCustody() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL adoption requires exact incumbent storage, container and consumer endpoint custody",
	)
}
