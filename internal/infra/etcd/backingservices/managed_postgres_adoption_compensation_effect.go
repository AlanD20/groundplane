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

type PreparedManagedPostgresAdoptionCompensationAction struct {
	Change workqueue.Change
	Grant  executionplan.ManagedPostgresAdoptionCompensationGrant
}

type PreparedManagedPostgresAdoptionCompensationReport struct {
	Change         workqueue.Change
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareManagedPostgresAdoptionCompensationAction admits exactly one stage
// after its predecessor receipts. Reopening an existing grant never marks it
// fresh, and returns its immutable receipt if it has already been reported.
func (repository *Repository) PrepareManagedPostgresAdoptionCompensationAction(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	action executionplan.ManagedPostgresAdoptionCompensationAction,
	volumeRoot string,
	at time.Time,
) (PreparedManagedPostgresAdoptionCompensationAction, error) {
	var zero PreparedManagedPostgresAdoptionCompensationAction
	slot := slices.Index(managedAdoptionCompensationActions[:], action.Action)
	if slot < 0 || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	basis, chain, err := repository.loadAuthenticatedManagedAdoptionCompensation(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	stage := chain.Stages[slot]
	if stage.Grant.Revision > 0 {
		grant := stage.Grant
		if grant.Action.AttemptID != basis.View.Attempt.Attempt.ID || action != grant.Action ||
			at.Before(grant.AdmittedAt) {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		grant.Saved = stage.Report
		return PreparedManagedPostgresAdoptionCompensationAction{
			Change: workqueue.Change{Conditions: chain.Guards},
			Grant:  grant,
		}, nil
	}
	attempt := basis.View.Attempt.Attempt
	if chain.Sequence != 2*uint64(slot) || at.Before(chain.LastAt) || at.Before(*attempt.StartedAt) ||
		!at.Before(attempt.Deadline) ||
		!chain.validAction(basis, slot, action) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	admission := managedAdoptionCompensationAdmission{Executor: attempt.Executor, Action: action, AdmittedAt: at,
		ExpiresAt: managedAdoptionCompensationExpiry(at, attempt.Deadline)}
	raw, err := recordcodec.Encode(managedAdoptionCompensationAdmissionKind, admission)
	if err != nil {
		return zero, err
	}
	change, _, err := prepareManagedAdoptionCompensationCheckpoint(basis, chain, action.Action, false, raw, at)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresAdoptionCompensationAction{Change: change,
		Grant: executionplan.ManagedPostgresAdoptionCompensationGrant{
			Action:     action,
			AdmittedAt: at,
			ExpiresAt:  admission.ExpiresAt,
		}}, nil
}

// PrepareManagedPostgresAdoptionCompensationReport commits one authenticated
// observation or returns the original revision for an exact retry.
func (repository *Repository) PrepareManagedPostgresAdoptionCompensationReport(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	report executionplan.ManagedPostgresAdoptionCompensationReport,
	volumeRoot string,
	at time.Time,
) (PreparedManagedPostgresAdoptionCompensationReport, error) {
	var zero PreparedManagedPostgresAdoptionCompensationReport
	slot := slices.Index(managedAdoptionCompensationActions[:], report.Action.Action)
	if slot < 0 || !recordcodec.IsCanonicalUTC(at) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	basis, chain, err := repository.loadAuthenticatedManagedAdoptionCompensation(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return zero, err
	}
	defer clear(basis.Reservation.plan.PriorBytes)
	stage := chain.Stages[slot]
	if stage.Report != nil {
		if report != *stage.Report || at.Before(report.ObservedAt) {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		return PreparedManagedPostgresAdoptionCompensationReport{Change: workqueue.Change{Conditions: chain.Guards},
			Evidence: stage.Evidence, ReplayRevision: stage.Revision}, nil
	}
	if chain.Sequence != 2*uint64(slot)+1 || at.Before(chain.LastAt) || !chain.validReport(basis, slot, report, at) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	attempt := basis.View.Attempt.Attempt
	saved := managedAdoptionCompensationReceipt{
		AttemptID:  attempt.ID,
		Executor:   attempt.Executor,
		Report:     report,
		RecordedAt: at,
	}
	raw, err := recordcodec.Encode(managedAdoptionCompensationReceiptKind, saved)
	if err != nil {
		return zero, err
	}
	change, proof, err := prepareManagedAdoptionCompensationCheckpoint(
		basis,
		chain,
		report.Action.Action,
		true,
		raw,
		at,
	)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresAdoptionCompensationReport{Change: change, Evidence: proof}, nil
}

func (repository *Repository) loadAuthenticatedManagedAdoptionCompensation(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	volumeRoot string,
) (managedAdoptionCompensationBasis, managedAdoptionCompensationChain, error) {
	var zero managedAdoptionCompensationBasis
	var noChain managedAdoptionCompensationChain
	if repository == nil || queue == nil || keyvalue.ValidateContext(ctx) != nil {
		return zero, noChain, invalidManagedPostgresAdoptionWork()
	}
	view, err := queue.ReadResume(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, auth.Identity())
	if err != nil {
		return zero, noChain, err
	}
	return repository.openAuthenticatedManagedAdoptionCompensation(ctx, queue, auth, view, volumeRoot)
}

func (repository *Repository) openAuthenticatedManagedAdoptionCompensation(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	volumeRoot string,
) (managedAdoptionCompensationBasis, managedAdoptionCompensationChain, error) {
	var zero managedAdoptionCompensationBasis
	var noChain managedAdoptionCompensationChain
	guards, err := auth.Conditions()
	if err != nil {
		return zero, noChain, err
	}
	attempt := view.Attempt.Attempt
	if attempt.StartedAt == nil || attempt.Executor != auth.Identity() ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: workqueue.ExecutorKey(attempt.Executor), ModRevision: view.ExecutorRevision},
		) {
		return zero, noChain, invalidManagedPostgresAdoptionWork()
	}
	basis, err := repository.loadManagedPostgresAdoptionCompensationBasis(ctx, queue, view, volumeRoot)
	if err != nil {
		return zero, noChain, err
	}
	basis.Guards, err = joinManagedAdoptionFenceGuards(basis.Guards, guards)
	if err != nil {
		clear(basis.Reservation.plan.PriorBytes)
		return zero, noChain, err
	}
	chain, err := repository.loadManagedAdoptionCompensationChain(ctx, basis)
	if err != nil {
		clear(basis.Reservation.plan.PriorBytes)
		return zero, noChain, err
	}
	return basis, chain, nil
}

func prepareManagedAdoptionCompensationCheckpoint(
	basis managedAdoptionCompensationBasis,
	chain managedAdoptionCompensationChain,
	action executionplan.ManagedPostgresAdoptionCompensationActionKind,
	receipt bool,
	raw []byte,
	at time.Time,
) (workqueue.Change, workexecution.Input, error) {
	view, attempt := basis.View, basis.View.Attempt.Attempt
	proof := managedAdoptionFenceEvidence(attempt.Input, raw)
	native, err := workqueue.PrepareCheckpoint(view.Work.Item, view.Attempt, view.Checkpoint, workexecution.Checkpoint{
		AttemptID: attempt.ID, Sequence: chain.Sequence - uint64(len(basis.Retained)) + 1,
		StageID:  managedAdoptionCompensationStage(view.Work.Task.Task, action, receipt),
		Evidence: proof, RecordedAt: at,
	})
	if err != nil {
		clear(raw)
		return workqueue.Change{}, workexecution.Input{}, err
	}
	key := managedAdoptionCompensationKey(attempt.WorkItemID, action, receipt)
	change, err := workqueue.JoinChanges(native, workqueue.Change{Conditions: chain.Guards,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}})
	if err != nil {
		clear(raw)
	}
	return change, proof, err
}
