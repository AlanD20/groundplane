package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type ManagedPostgresAdoptionCompensated = executionplan.ManagedPostgresAdoptionCompensated

const managedAdoptionCompensatedKind = "managed-postgres-adoption-compensated"

type managedAdoptionCompensatedReceipt struct {
	ForwardAttemptID  string                             `json:"forward_attempt_id"`
	RecoveryAttemptID string                             `json:"recovery_attempt_id"`
	BoundaryRevision  int64                              `json:"boundary_revision"`
	BoundaryEvidence  workexecution.Input                `json:"boundary_evidence"`
	Observed          ManagedPostgresAdoptionCompensated `json:"observed"`
	RecordedAt        time.Time                          `json:"recorded_at"`
}

func managedAdoptionCompensatedKey(workID string) string {
	return managedAdoptionRecoveryKey(workID) + "/compensated"
}

// PrepareManagedPostgresAdoptionCompensated settles only after the ordered
// absence receipts and a fresh verification of the original SQL endpoint.
// The same transaction restores the incumbent runtime witness when its boot
// changed and releases the unneeded upstream reservation.
func (repository *Repository) PrepareManagedPostgresAdoptionCompensated(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	observed ManagedPostgresAdoptionCompensated,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noEvidence workexecution.Input
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil || !recordcodec.IsCanonicalUTC(at) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	view, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, auth.Identity())
	if err != nil {
		return zero, noEvidence, err
	}
	if view.Attempt.Attempt.FinishedAt != nil {
		return repository.replayManagedAdoptionCompensated(ctx, auth, view, observed, at)
	}
	basis, chain, err := repository.openAuthenticatedManagedAdoptionCompensation(ctx, queue, auth, view, volumeRoot)
	if err != nil {
		return zero, noEvidence, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	if !chain.validCompensated(basis, observed, at) {
		return zero, noEvidence, invalidManagedPostgresAdoptionWork()
	}
	return repository.prepareManagedAdoptionCompensated(ctx, queue, basis, chain, observed, at)
}

func (repository *Repository) prepareManagedAdoptionCompensated(
	ctx context.Context,
	queue *workqueue.Repository,
	basis managedAdoptionCompensationBasis,
	chain managedAdoptionCompensationChain,
	observed ManagedPostgresAdoptionCompensated,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	var zero workqueue.Change
	var noEvidence workexecution.Input
	view, plan := basis.View, basis.Reservation.plan
	attempt, task := view.Attempt.Attempt, view.Work.Task.Task
	saved := managedAdoptionCompensatedReceipt{ForwardAttemptID: basis.Forward.ID, RecoveryAttemptID: attempt.ID,
		BoundaryRevision: basis.BoundaryRevision, BoundaryEvidence: basis.BoundaryRef, Observed: observed, RecordedAt: at}
	raw, err := recordcodec.Encode(managedAdoptionCompensatedKind, saved)
	if err != nil {
		return zero, noEvidence, err
	}
	defer clear(raw)
	result := managedAdoptionFenceEvidence(attempt.Input, raw)
	completion, err := queue.ReadCompletionAt(ctx, view)
	if err != nil {
		return zero, noEvidence, err
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		Evidence:       result,
		EffectsSettled: true,
	}
	_, terminal, err := workexecution.Finish(view.Work.Item.Item, attempt, completion.Result, at)
	if err != nil {
		return zero, noEvidence, err
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	restored, err := repository.prepareManagedAdoptionRestoredRuntime(ctx, basis, chain, terminal, observed)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearMutationValues(restored.Mutations)
	release, err := networkreservations.NewPlanner(repository.store).PrepareManagedPostgresAdoptionUpstreamRelease(
		ctx, task.Scope.ProjectID, task.Scope.EnvironmentID, plan.Preflight.ConsumerNetworkID, plan.UpstreamNetworkID,
		plan.Preflight.ConsumerSubnet, plan.UpstreamSubnet, view.Work.ReadRevision, basis.Reservation.guard.ModRevision,
	)
	if err != nil {
		return zero, noEvidence, err
	}
	defer keyvalue.ClearMutationValues(release.Mutations)
	key := managedAdoptionCompensatedKey(attempt.WorkItemID)
	checks := append(
		slices.Clone(chain.Guards),
		keyvalue.Condition{Key: key},
		keyvalue.Condition{Key: ManagedPostgresInstallationKey(task.Scope.ProjectID)},
	)
	joined, err := workqueue.JoinChanges(
		settled,
		release,
		restored,
		workqueue.Change{Conditions: checks, Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: key, Value: raw},
			{Type: keyvalue.MutationDelete, Key: basis.Reservation.guard.Key},
		}},
	)
	if err != nil {
		return zero, noEvidence, err
	}
	if err := backupruntime.ValidateBackupRuntimeTransactionBounds(joined.Conditions, joined.Mutations); err != nil {
		return zero, noEvidence, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return joined, result, nil
}

func (chain managedAdoptionCompensationChain) validCompensated(basis managedAdoptionCompensationBasis,
	observed ManagedPostgresAdoptionCompensated, at time.Time,
) bool {
	last := len(chain.Stages) - 1
	if chain.Sequence != 2*uint64(len(chain.Stages)) || observed.Revision != chain.Revision ||
		observed.Evidence != chain.Evidence || !recordcodec.IsCanonicalUTC(observed.ObservedAt) ||
		observed.ObservedAt.After(at) || at.Sub(observed.ObservedAt) > 30*time.Second ||
		observed.ObservedAt.Before(*basis.View.Attempt.Attempt.StartedAt) ||
		!observed.ObservedAt.Before(basis.View.Attempt.Attempt.Deadline) || at.Before(chain.LastAt) {
		return false
	}
	restart, runtime := chain.Stages[last].Report, chain.Stages[last-1].Report
	plan, prior := basis.Reservation.plan, basis.Reservation.prior.Predecessor.Target
	if restart == nil || runtime == nil || observed.ContainerID != prior.ContainerID ||
		!observed.StartedAt.Equal(runtime.StartedAt) || !observed.StartedAt.Equal(restart.StartedAt) ||
		observed.RestartDisabled != restart.RestartDisabled || observed.ConsumerDockerID != plan.Preflight.ConsumerDockerID ||
		!recordcodec.ValidNonZeroSHA256(
			observed.ConsumerEndpointID,
		) || observed.ConsumerEndpointID == observed.ConsumerDockerID ||
		observed.StableAlias != plan.Preflight.StableAlias ||
		ipam.ValidateUsableIPv4(plan.Preflight.ConsumerSubnet, observed.ConsumerIP) != nil ||
		observed.Primary.Validate() != nil || observed.Primary.SystemID != plan.Preflight.Primary.SystemID ||
		observed.Primary.ServerVersion != plan.Preflight.Primary.ServerVersion ||
		observed.Primary.PostmasterStartedAt.Before(plan.Preflight.Primary.PostmasterStartedAt) ||
		observed.Primary.PostmasterStartedAt.Before(observed.StartedAt.Truncate(time.Microsecond)) ||
		observed.Primary.PostmasterStartedAt.After(
			observed.ObservedAt,
		) || observed.ObservedAt.Before(restart.ObservedAt) {
		return false
	}
	if observed.StartedAt.Equal(prior.StartedAt) {
		return observed.ConsumerEndpointID == plan.Preflight.ConsumerEndpointID &&
			observed.ConsumerIP == plan.Preflight.ConsumerIP &&
			observed.Primary == plan.Preflight.Primary
	}
	return observed.StartedAt.After(prior.StartedAt)
}
