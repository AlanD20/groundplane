package backingservices

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedAdoptionRecoveryKind = "managed-postgres-adoption-recovery"

type managedAdoptionRecoveryBoundary struct {
	ForwardAttemptID string                                                `json:"forward_attempt_id"`
	Checkpoint       workexecution.Input                                   `json:"checkpoint"`
	CheckpointRev    int64                                                 `json:"checkpoint_revision"`
	Approved         workexecution.Input                                   `json:"approved"`
	RecordedAt       time.Time                                             `json:"recorded_at"`
	Effects          executionplan.ManagedPostgresAdoptionRecoveryBoundary `json:"effects"`
}

func managedAdoptionRecoveryKey(workID string) string {
	return ManagedPostgresAdoptionWorkKey(workID) + "/recovery"
}

// PrepareManagedPostgresAdoptionRecovery captures the unresolved forward
// boundary while retaining Work claims for a dedicated recovery attempt.
func (repository *Repository) PrepareManagedPostgresAdoptionRecovery(ctx context.Context, queue *workqueue.Repository,
	view workqueue.ResumeView, auth agentregistration.WorkAuthorization, volumeRoot string, at time.Time,
) (workqueue.Change, error) {
	var zero workqueue.Change
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	task, actor := view.Work.Task.Task, auth.Identity()
	if repository == nil || queue == nil || item.ID != ManagedPostgresAdoptionWorkID(task) ||
		task.Action != workexecution.ActionUpdate ||
		item.Phase != workexecution.Running ||
		attempt.Number != 1 ||
		attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil ||
		view.Checkpoint.Record == nil ||
		!recordcodec.IsCanonicalUTC(at) ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != attempt.Executor.HostID ||
		!task.PublicationComplete {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	guards, err := auth.Conditions()
	if err != nil {
		return zero, err
	}
	if !slices.Contains(
		guards,
		keyvalue.Condition{Key: workqueue.ExecutorKey(actor), ModRevision: view.ExecutorRevision},
	) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	var completion workqueue.Completion
	if view.CurrentExecutor {
		if actor != attempt.Executor || at.Before(attempt.Deadline) {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		completion, err = queue.ReadCompletionAt(ctx, view)
	} else {
		if actor.Generation <= attempt.Executor.Generation {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		completion, err = queue.ReadInterruptedAt(ctx, view, workexecution.BackingChange)
	}
	if err != nil {
		return zero, err
	}
	claims := make([]keyvalue.Condition, 0, len(completion.Claims))
	for _, claim := range completion.Claims {
		claims = append(claims, keyvalue.Condition{Key: workqueue.ClaimKey(claim.Claim), ModRevision: claim.Revision})
	}
	basis, err := repository.readManagedPostgresAdoptionFenceBasis(
		ctx,
		queue,
		view,
		*attempt.StartedAt,
		guards,
		claims,
		volumeRoot,
		true,
	)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	effects, guards, err := repository.captureManagedPostgresAdoptionRecovery(ctx, basis, at)
	if err != nil || effects.Disable == nil {
		return zero, err
	}
	return prepareManagedPostgresAdoptionRecovery(basis, completion, effects, guards, at)
}

func (repository *Repository) captureManagedPostgresAdoptionRecovery(
	ctx context.Context,
	basis managedAdoptionFenceBasis,
	at time.Time,
) (executionplan.ManagedPostgresAdoptionRecoveryBoundary, []keyvalue.Condition, error) {
	var zero executionplan.ManagedPostgresAdoptionRecoveryBoundary
	if basis.View.Checkpoint.Record.Sequence <= 3 {
		keys := managedAdoptionFenceKeys(basis.View.Attempt.Attempt.WorkItemID)
		rows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, keys[:]...)
		if err != nil {
			return zero, nil, err
		}
		defer keyvalue.ClearValues(rows)
		chain, err := basis.openFenceChain(rows)
		if err != nil {
			return zero, nil, err
		}
		if chain.DisableRevision == 0 {
			return zero, nil, invalidManagedPostgresAdoptionWork()
		}
		if at.Before(chain.Disable.ExpiresAt) || at.Before(chain.Shutdown.ExpiresAt) {
			return zero, nil, nil
		}
		return captureAdoptionFenceBoundary(chain), chain.Guards, nil
	}
	chain, err := repository.loadManagedAdoptionRuntimeChain(ctx, basis)
	if err != nil {
		return zero, nil, err
	}
	if at.Before(chain.fence.Shutdown.ExpiresAt) {
		return zero, nil, nil
	}
	boundary := captureAdoptionFenceBoundary(chain.fence)
	for _, stage := range chain.stages {
		if at.Before(stage.admission.ExpiresAt) {
			return zero, nil, nil
		}
		if stage.admissionRevision == 0 {
			break
		}
		entry := executionplan.ManagedPostgresAdoptionRuntimeBoundary{
			Grant: executionplan.ManagedPostgresAdoptionRuntimeGrant{
				Action: stage.admission.Action, Revision: stage.admissionRevision,
				AdmittedAt: stage.admission.AdmittedAt, ExpiresAt: stage.admission.ExpiresAt},
		}
		if stage.receiptRevision > 0 {
			report := stage.receipt.Report
			entry.Report = &report
		}
		boundary.Runtime = append(boundary.Runtime, entry)
	}
	return boundary, chain.guards, nil
}

func captureAdoptionFenceBoundary(
	chain managedAdoptionFenceChain,
) executionplan.ManagedPostgresAdoptionRecoveryBoundary {
	disable := chain.Disable.reopen(chain.DisableRevision)
	boundary := executionplan.ManagedPostgresAdoptionRecoveryBoundary{Disable: &disable}
	if chain.ShutdownRevision > 0 {
		shutdown := chain.Shutdown.reopen(chain.ShutdownRevision)
		boundary.Shutdown = &shutdown
	}
	if chain.ReceiptRevision > 0 {
		boundary.FenceReport, boundary.FenceEvidence, boundary.FenceRevision = chain.Receipt.Report, chain.Proof, chain.ReceiptRevision
	}
	return boundary
}

func prepareManagedPostgresAdoptionRecovery(basis managedAdoptionFenceBasis, completion workqueue.Completion,
	effects executionplan.ManagedPostgresAdoptionRecoveryBoundary, guards []keyvalue.Condition, at time.Time,
) (workqueue.Change, error) {
	task, attempt := basis.View.Work.Task.Task, basis.View.Attempt.Attempt
	checkpoint := basis.View.Checkpoint
	boundary := managedAdoptionRecoveryBoundary{ForwardAttemptID: attempt.ID, Checkpoint: checkpoint.Record.Evidence,
		CheckpointRev: checkpoint.Revision, Approved: basis.Approved, RecordedAt: at, Effects: effects}
	raw, err := recordcodec.Encode(managedAdoptionRecoveryKind, boundary)
	if err != nil {
		return workqueue.Change{}, err
	}
	outcome := workexecution.Failed
	if task.Stop != nil {
		outcome = task.Stop.Outcome
	} else if basis.View.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:  outcome,
		Evidence: managedAdoptionFenceEvidence(attempt.Input, raw),
	}
	recovery, err := workqueue.PrepareCompletionWithRecovery(completion, at.Add(15*time.Minute))
	if err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	key := managedAdoptionRecoveryKey(attempt.WorkItemID)
	return workqueue.JoinChanges(
		recovery,
		workqueue.Change{Conditions: append(slices.Clone(guards), keyvalue.Condition{Key: key}),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	)
}
