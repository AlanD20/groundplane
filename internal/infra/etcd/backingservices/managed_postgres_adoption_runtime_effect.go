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

func (repository *Repository) PrepareManagedPostgresAdoptionRuntimeAction(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	action executionplan.ManagedPostgresAdoptionRuntimeAction,
	volumeRoot string,
	at time.Time,
) (workqueue.Change, executionplan.ManagedPostgresAdoptionRuntimeGrant, error) {
	var zero executionplan.ManagedPostgresAdoptionRuntimeGrant
	basis, err := repository.loadManagedAdoptionFenceBasis(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return workqueue.Change{}, zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	chain, err := repository.loadManagedAdoptionRuntimeChain(ctx, basis)
	if err != nil {
		return workqueue.Change{}, zero, err
	}
	slot := slices.Index(managedAdoptionRuntimeActions[:], action.Action)
	if slot < 0 || !recordcodec.IsCanonicalUTC(at) {
		return workqueue.Change{}, zero, invalidManagedPostgresAdoptionFence()
	}
	stage := chain.stages[slot]
	if stage.admissionRevision > 0 {
		if action != stage.admission.Action || at.Before(stage.admission.AdmittedAt) {
			return workqueue.Change{}, zero, invalidManagedPostgresAdoptionFence()
		}
		grant := executionplan.ManagedPostgresAdoptionRuntimeGrant{Action: action, Revision: stage.admissionRevision,
			AdmittedAt: stage.admission.AdmittedAt, ExpiresAt: stage.admission.ExpiresAt}
		if stage.receiptRevision > 0 {
			report := stage.receipt.Report
			grant.Saved = &report
		}
		return workqueue.Change{}, grant, nil
	}
	attempt, task, item := basis.View.Attempt.Attempt, basis.View.Work.Task.Task, basis.View.Work.Item.Item
	if task.Stop != nil || item.ForwardRevoked || int(chain.sequence-chain.fence.Sequence) != 2*slot ||
		action != chain.expectedAction(basis, slot) || at.Before(chain.recordedAt) ||
		!at.Before(attempt.Deadline) || !at.Before(task.Deadline) {
		return workqueue.Change{}, zero, invalidManagedPostgresAdoptionFence()
	}
	expires := managedAdoptionActionExpiry(at, attempt.Deadline, task.Deadline)
	saved := managedAdoptionRuntimeAdmission{
		Executor:   attempt.Executor,
		Action:     action,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}
	raw, err := recordcodec.Encode(managedAdoptionRuntimeAdmissionKind, saved)
	if err != nil {
		return workqueue.Change{}, zero, err
	}
	change, _, err := prepareManagedAdoptionRuntimeCheckpoint(basis, chain, action.Action, false, raw, at)
	return change, executionplan.ManagedPostgresAdoptionRuntimeGrant{
		Action:     action,
		AdmittedAt: at,
		ExpiresAt:  expires,
	}, err
}

func (repository *Repository) PrepareManagedPostgresAdoptionRuntimeReport(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	report executionplan.ManagedPostgresAdoptionRuntimeReport,
	volumeRoot string,
	at time.Time,
) (PreparedManagedPostgresAdoptionFenceReceipt, error) {
	var zero PreparedManagedPostgresAdoptionFenceReceipt
	basis, err := repository.loadManagedAdoptionFenceBasis(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	chain, err := repository.loadManagedAdoptionRuntimeChain(ctx, basis)
	if err != nil {
		return zero, err
	}
	slot := slices.Index(managedAdoptionRuntimeActions[:], report.Action.Action)
	if slot < 0 || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	stage := chain.stages[slot]
	if stage.receiptRevision > 0 {
		if report != stage.receipt.Report || at.Before(stage.receipt.RecordedAt) {
			return zero, invalidManagedPostgresAdoptionFence()
		}
		return PreparedManagedPostgresAdoptionFenceReceipt{
			Proof:    stage.receiptProof,
			Revision: stage.receiptRevision,
		}, nil
	}
	if int(chain.sequence-chain.fence.Sequence) != 2*slot+1 || !chain.validReport(basis, slot, report, at) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	saved := managedAdoptionRuntimeReceipt{
		Executor:   basis.View.Attempt.Attempt.Executor,
		Report:     report,
		RecordedAt: at,
	}
	raw, err := recordcodec.Encode(managedAdoptionRuntimeReceiptKind, saved)
	if err != nil {
		return zero, err
	}
	change, proof, err := prepareManagedAdoptionRuntimeCheckpoint(basis, chain, report.Action.Action, true, raw, at)
	return PreparedManagedPostgresAdoptionFenceReceipt{Change: change, Proof: proof}, err
}

func prepareManagedAdoptionRuntimeCheckpoint(basis managedAdoptionFenceBasis, chain managedAdoptionRuntimeChain,
	action executionplan.ManagedPostgresAdoptionRuntimeActionKind, receipt bool, raw []byte, at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	attempt, task := basis.View.Attempt.Attempt, basis.View.Work.Task.Task
	proof := managedAdoptionFenceEvidence(attempt.Input, raw)
	native, err := workqueue.PrepareCheckpoint(basis.View.Work.Item, basis.View.Attempt, basis.View.Checkpoint,
		workexecution.Checkpoint{AttemptID: attempt.ID, Sequence: chain.sequence + 1,
			StageID: managedAdoptionRuntimeStageID(task, action, receipt), Evidence: proof, RecordedAt: at})
	if err != nil {
		clear(raw)
		return workqueue.Change{}, workexecution.Input{}, err
	}
	checks := slices.Clone(chain.guards)
	if !receipt {
		checks = append(checks, keyvalue.Condition{Key: workqueue.HostForwardFenceKey(attempt.Executor.HostID)})
	}
	key := managedAdoptionRuntimeKey(attempt.WorkItemID, action, receipt)
	change, err := workqueue.JoinChanges(native, workqueue.Change{Conditions: checks,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}})
	if err != nil {
		clear(raw)
	}
	return change, proof, err
}

func (repository *Repository) readManagedPostgresAdoptionRuntimeCompletion(
	ctx context.Context,
	basis managedAdoptionFenceBasis,
) ([]executionplan.ManagedPostgresAdoptionRuntimeReport, workexecution.Input, int64, []keyvalue.Condition, error) {
	chain, err := repository.loadManagedAdoptionRuntimeChain(ctx, basis)
	if err != nil {
		return nil, workexecution.Input{}, 0, nil, err
	}
	if int(chain.sequence-chain.fence.Sequence) != 2*len(chain.stages) {
		return nil, workexecution.Input{}, 0, nil, invalidManagedPostgresAdoptionFence()
	}
	reports := make([]executionplan.ManagedPostgresAdoptionRuntimeReport, len(chain.stages))
	for index := range chain.stages {
		reports[index] = chain.stages[index].receipt.Report
	}
	return reports, chain.proof, chain.revision, chain.guards, nil
}
