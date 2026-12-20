package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) prepareManagedAdoptionRestoredRuntime(
	ctx context.Context,
	basis managedAdoptionCompensationBasis,
	chain managedAdoptionCompensationChain,
	terminal workexecution.Attempt,
	observed ManagedPostgresAdoptionCompensated,
) (workqueue.Change, error) {
	var zero workqueue.Change
	prior, plan := basis.Reservation.prior.Predecessor, basis.Reservation.plan
	target := prior.Target
	if observed.StartedAt.Equal(target.StartedAt) {
		return zero, nil
	}
	key := backingpostgresruntime.Key(target.EnvironmentID, target.ServiceID)
	current := keyvalue.Condition{Key: key, ModRevision: prior.ServingRevision}
	if !slices.Contains(basis.Guards, current) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if row == nil || row.ModRevision != current.ModRevision {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	runtime, err := backingpostgresruntime.Decode(row.Value)
	if err != nil {
		return zero, err
	}
	defer clear(runtime.Artifact)
	network, err := networkname.New(prior.ConsumerNetworkID)
	if err != nil {
		return zero, err
	}
	lastStage := len(chain.Stages) - 1
	var policyRevision int64
	if target.RestartPolicy.Name != "" && target.RestartPolicy.Name != "no" {
		policyRevision = chain.Stages[lastStage].Revision
	}
	runtime.Restoral = &backingpostgresruntime.Restoral{
		Attempt: basis.Forward, RecoveryAttempt: &terminal, Predecessor: prior,
		Original: executionplan.PostgresRollbackStartedRuntime{
			ContainerID: observed.ContainerID, LocalImageID: target.ImageID, ArtifactSHA256: prior.AppliedArtifactSHA256,
			NetworkID: observed.ConsumerDockerID, EndpointID: observed.ConsumerEndpointID, Address: observed.ConsumerIP.String(),
			StartedAt: observed.StartedAt, Storage: plan.Preflight.Storage,
		},
		StableAlias: observed.StableAlias, NetworkName: network, ServerVersion: observed.Primary.ServerVersion,
		PostmasterStartedAt: observed.Primary.PostmasterStartedAt, ObservedAt: observed.ObservedAt,
		RunningRevision: chain.Stages[lastStage-1].Revision, PolicyRevision: policyRevision,
	}
	value, err := backingpostgresruntime.Encode(runtime)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: []keyvalue.Condition{current},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}

func (repository *Repository) replayManagedAdoptionCompensated(
	ctx context.Context,
	auth agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	observed ManagedPostgresAdoptionCompensated,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noEvidence workexecution.Input
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	guards, err := auth.Conditions()
	if err != nil {
		return zero, noEvidence, err
	}
	if !view.CurrentExecutor || view.ActiveAttempt || !slices.Contains(guards, keyvalue.Condition{
		Key: workqueue.ExecutorKey(attempt.Executor), ModRevision: view.ExecutorRevision,
	}) || attempt.Direction != workexecution.Recovery || attempt.FinishedAt == nil || attempt.Result == nil ||
		attempt.Outcome != workexecution.Succeeded || item.Phase != workexecution.Settled || item.Cleanup != workexecution.CleanupComplete ||
		item.CleanupResult == nil || *item.CleanupResult != *attempt.Result || item.Result == nil || at.Before(*attempt.FinishedAt) ||
		item.Operation != workexecution.BackingChange || item.ID != ManagedPostgresAdoptionWorkID(view.Work.Task.Task) ||
		view.Work.Item.Revision != view.Attempt.Revision ||
		view.Checkpoint.Record != nil &&
			(view.Checkpoint.Record.Evidence != observed.Evidence || view.Checkpoint.Revision != observed.Revision) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	key, boundaryKey := managedAdoptionCompensatedKey(item.ID), managedAdoptionRecoveryKey(item.ID)
	lastStage := managedAdoptionCompensationActions[len(managedAdoptionCompensationActions)-1]
	lastKey := managedAdoptionCompensationKey(item.ID, lastStage, true)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.Work.ReadRevision, key, boundaryKey, lastKey)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearValues(rows)
	row, boundary, last := rows[0], rows[1], rows[2]
	if row == nil || row.Version != 1 || row.ModRevision != view.Attempt.Revision ||
		boundary == nil || boundary.Version != 1 || boundary.ModRevision >= observed.Revision ||
		last == nil || last.Version != 1 || last.ModRevision != observed.Revision ||
		managedAdoptionFenceEvidence(attempt.Input, last.Value) != observed.Evidence {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	saved, err := recordcodec.Decode[managedAdoptionCompensatedReceipt](row.Value, managedAdoptionCompensatedKind)
	forward, forwardErr := recordcodec.Decode[managedAdoptionRecoveryBoundary](
		boundary.Value,
		managedAdoptionRecoveryKind,
	)
	if err != nil || forwardErr != nil || saved.ForwardAttemptID != forward.ForwardAttemptID ||
		saved.RecoveryAttemptID != attempt.ID ||
		saved.Observed != observed ||
		!saved.RecordedAt.Equal(*attempt.FinishedAt) ||
		saved.BoundaryRevision != boundary.ModRevision ||
		saved.BoundaryEvidence != *item.Result ||
		managedAdoptionFenceEvidence(attempt.Input, row.Value) != *attempt.Result ||
		managedAdoptionFenceEvidence(attempt.Input, boundary.Value) != saved.BoundaryEvidence {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
		keyvalue.Condition{Key: boundaryKey, ModRevision: boundary.ModRevision},
		keyvalue.Condition{Key: lastKey, ModRevision: last.ModRevision},
		keyvalue.Condition{Key: workqueue.ItemKey(item.ID), ModRevision: view.Work.Item.Revision},
		keyvalue.Condition{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		keyvalue.Condition{Key: workqueue.CheckpointKey(attempt.ID), ModRevision: view.Checkpoint.Revision})
	return workqueue.Change{Conditions: guards}, *attempt.Result, nil
}
