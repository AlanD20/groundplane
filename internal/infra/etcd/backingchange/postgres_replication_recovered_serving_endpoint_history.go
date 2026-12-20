package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationServingEndpoint struct {
	Endpoint       InterruptedPostgresReplicationEndpoint
	Switch         change.Receipt
	SwitchRevision int64
	Floor          executionplan.PostgresReplicationServingStarted
	Conditions     []keyvalue.Condition
}

// ReadInterruptedPostgresReplicationServingEndpoint opens the original
// Start, activation and switch at the current revision. It retains the
// serving network and exact observed PostgreSQL lineage.
func (repository *Repository) ReadInterruptedPostgresReplicationServingEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingEndpoint, error) {
	return repository.readInterruptedPostgresReplicationCommittedEndpoint(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedReplicationServing,
	)
}

// ReadInterruptedPostgresReplicationRetirementEndpoint reopens the committed
// endpoint and its earlier runtime authority while the original is being retired.
func (repository *Repository) ReadInterruptedPostgresReplicationRetirementEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingEndpoint, error) {
	return repository.readInterruptedPostgresReplicationCommittedEndpoint(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedReplicationRetirement,
	)
}

// ReadInterruptedPostgresReplicationRestartEndpoint reopens the committed route
// and runtime authority after original retirement, before publication.
func (repository *Repository) ReadInterruptedPostgresReplicationRestartEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationServingEndpoint, error) {
	return repository.readInterruptedPostgresReplicationCommittedEndpoint(
		ctx,
		ref,
		revision,
		actor,
		at,
		interruptedReplicationRestartPolicy,
	)
}

func (repository *Repository) readInterruptedPostgresReplicationCommittedEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
	boundary interruptedReplicationEndpointBoundary,
) (InterruptedPostgresReplicationServingEndpoint, error) {
	var zero InterruptedPostgresReplicationServingEndpoint
	endpoint, err := repository.readInterruptedPostgresReplicationEndpoint(ctx, ref, revision, actor, at, boundary)
	if err != nil {
		return zero, err
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	result := InterruptedPostgresReplicationServingEndpoint{Endpoint: endpoint,
		Switch: loaded.state.Cutover.Receipts[4], Floor: endpoint.Activation.ServingFloor()}
	var guards []keyvalue.Condition
	if loaded.state.Plan.Mode == change.Direct {
		saved, receipt, recorded, ready, err := repository.readPostgresReplicationDirectEndpoint(
			ctx, ref, revision, loaded, endpoint.Activation, at,
		)
		if err != nil {
			return zero, err
		}
		if receipt != result.Switch {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
		result.Floor, result.SwitchRevision, guards = saved.Observation.Serving, recorded, ready
	} else {
		saved, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
		if err != nil {
			return zero, err
		}
		if saved.started != endpoint.Activation.startedCandidate() || saved.report.ObservedAt.After(at) {
			return zero, invalidPostgresReplicationServingEndpoint()
		}
		result.SwitchRevision, guards = saved.guard.ModRevision, saved.guards
	}
	if result.SwitchRevision <= endpoint.Activation.ReplayRevision {
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	result.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, endpoint.Conditions, guards,
	)
	return result, err
}
