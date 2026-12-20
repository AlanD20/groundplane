package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

var managedAdoptionCompensationActions = [...]executionplan.ManagedPostgresAdoptionCompensationActionKind{
	executionplan.ManagedPostgresAdoptionDisableProxyRestart,
	executionplan.ManagedPostgresAdoptionStopProxy,
	executionplan.ManagedPostgresAdoptionRemoveProxy,
	executionplan.ManagedPostgresAdoptionDisablePrimaryRestart,
	executionplan.ManagedPostgresAdoptionStopPrimary,
	executionplan.ManagedPostgresAdoptionRemovePrimary,
	executionplan.ManagedPostgresAdoptionRemoveUpstream,
	executionplan.ManagedPostgresAdoptionRemoveSocket,
	executionplan.ManagedPostgresAdoptionStartIncumbent,
	executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy,
}

const (
	managedAdoptionCompensationAdmissionKind = "managed-postgres-adoption-compensation-admission"
	managedAdoptionCompensationReceiptKind   = "managed-postgres-adoption-compensation-receipt"
)

type managedAdoptionCompensationAdmission struct {
	Executor   workexecution.Identity                                  `json:"executor"`
	Action     executionplan.ManagedPostgresAdoptionCompensationAction `json:"action"`
	AdmittedAt time.Time                                               `json:"admitted_at"`
	ExpiresAt  time.Time                                               `json:"expires_at"`
}

type managedAdoptionCompensationReceipt struct {
	AttemptID  string                                                  `json:"attempt_id"`
	Executor   workexecution.Identity                                  `json:"executor"`
	Report     executionplan.ManagedPostgresAdoptionCompensationReport `json:"report"`
	RecordedAt time.Time                                               `json:"recorded_at"`
}

type managedAdoptionCompensationChain struct {
	Stages   [len(managedAdoptionCompensationActions)]executionplan.ManagedPostgresAdoptionCompensationBoundary
	Cursor   []managedAdoptionCompensationCursor
	Sequence uint64
	Revision int64
	Evidence workexecution.Input
	LastAt   time.Time
	Guards   []keyvalue.Condition
}

func managedAdoptionCompensationKey(
	workID string,
	action executionplan.ManagedPostgresAdoptionCompensationActionKind,
	receipt bool,
) string {
	key := managedAdoptionRecoveryKey(workID) + "/compensation/" + string(action)
	if receipt {
		return key + "/receipt"
	}
	return key + "/admission"
}

func managedAdoptionCompensationStage(
	task workexecution.Task,
	action executionplan.ManagedPostgresAdoptionCompensationActionKind,
	receipt bool,
) string {
	return ids.DeriveAt(
		ids.KindStep,
		task.CreatedAt,
		task.ID,
		"managed-postgres-adoption/compensation/"+string(action)+managedAdoptionRuntimePhase(receipt),
	)
}

func (repository *Repository) readManagedAdoptionCompensationHistory(
	ctx context.Context,
	basis managedAdoptionCompensationBasis,
) ([]executionplan.ManagedPostgresAdoptionCompensationBoundary, []keyvalue.Condition, error) {
	chain, err := repository.loadManagedAdoptionCompensationChain(ctx, basis)
	if err != nil {
		return nil, nil, err
	}
	used := (chain.Sequence + 1) / 2
	return chain.Stages[:used], chain.Guards, nil
}

func (repository *Repository) loadManagedAdoptionCompensationChain(
	ctx context.Context,
	basis managedAdoptionCompensationBasis,
) (managedAdoptionCompensationChain, error) {
	var zero managedAdoptionCompensationChain
	attempt, view := basis.View.Attempt.Attempt, basis.View
	keys := make([]string, 0, 2*len(managedAdoptionCompensationActions))
	for _, action := range managedAdoptionCompensationActions {
		keys = append(keys, managedAdoptionCompensationKey(attempt.WorkItemID, action, false),
			managedAdoptionCompensationKey(attempt.WorkItemID, action, true))
	}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, view.Work.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	chain := managedAdoptionCompensationChain{
		Revision: basis.BoundaryRevision, Evidence: basis.BoundaryRef,
	}
	var latestAction executionplan.ManagedPostgresAdoptionCompensationActionKind
	checks := make([]keyvalue.Condition, len(keys))
	for index, row := range rows {
		checks[index].Key = keys[index]
		if row == nil {
			if index < len(basis.Retained) {
				return zero, invalidManagedPostgresAdoptionWork()
			}
			continue
		}
		cursor := managedAdoptionCompensationCursor{
			Revision: row.ModRevision,
			Evidence: managedAdoptionFenceEvidence(attempt.Input, row.Value),
		}
		retained := index < len(basis.Retained)
		if row.Version != 1 || uint64(index) != chain.Sequence || row.ModRevision <= chain.Revision ||
			retained && cursor != basis.Retained[index] ||
			!retained && (attempt.StartedAt == nil || row.ModRevision <= basis.TakeoverRevision) {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		latestAction = managedAdoptionCompensationActions[index/2]
		var ok bool
		if index%2 == 0 {
			ok = chain.openAdmission(basis, index/2, row, retained)
		} else {
			ok = chain.openReceipt(basis, index/2, row, retained)
		}
		if !ok {
			return zero, invalidManagedPostgresAdoptionWork()
		}
		chain.Sequence++
		chain.Cursor = append(chain.Cursor, cursor)
		chain.Revision, chain.Evidence = cursor.Revision, cursor.Evidence
		checks[index].ModRevision = row.ModRevision
	}
	if !managedAdoptionCompensationCheckpointMatches(basis, chain, latestAction) {
		return zero, invalidManagedPostgresAdoptionWork()
	}
	if chain.LastAt.Before(attempt.AssignedAt) {
		chain.LastAt = attempt.AssignedAt
	}
	chain.Guards, err = joinManagedAdoptionFenceGuards(basis.Guards, checks)
	return chain, err
}

func managedAdoptionCompensationCheckpointMatches(
	basis managedAdoptionCompensationBasis,
	chain managedAdoptionCompensationChain,
	action executionplan.ManagedPostgresAdoptionCompensationActionKind,
) bool {
	view, attempt := basis.View, basis.View.Attempt.Attempt
	checkpoint := view.Checkpoint
	currentSequence := chain.Sequence - uint64(len(basis.Retained))
	if currentSequence == 0 {
		return checkpoint.Record == nil && checkpoint.Revision == 0
	}
	return checkpoint.Record != nil && checkpoint.Revision == chain.Revision &&
		checkpoint.Record.Sequence == currentSequence &&
		checkpoint.Record.AttemptID == attempt.ID &&
		checkpoint.Record.Evidence == chain.Evidence &&
		checkpoint.Record.StageID == managedAdoptionCompensationStage(
			view.Work.Task.Task,
			action,
			chain.Sequence%2 == 0,
		) &&
		checkpoint.Record.RecordedAt.Equal(chain.LastAt)
}

func (chain *managedAdoptionCompensationChain) openAdmission(basis managedAdoptionCompensationBasis, slot int,
	row *keyvalue.KeyValue, retained bool,
) bool {
	saved, err := recordcodec.Decode[managedAdoptionCompensationAdmission](
		row.Value,
		managedAdoptionCompensationAdmissionKind,
	)
	attempt := basis.View.Attempt.Attempt
	if err != nil || saved.AdmittedAt.Before(chain.LastAt) ||
		!validManagedAdoptionCompensationOwner(attempt, saved.Executor, saved.Action.AttemptID, retained) {
		return false
	}
	if !retained && (!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || saved.AdmittedAt.Before(*attempt.StartedAt) ||
		!saved.AdmittedAt.Before(attempt.Deadline) || !saved.ExpiresAt.Equal(managedAdoptionCompensationExpiry(saved.AdmittedAt, attempt.Deadline)) ||
		!chain.validAction(basis, slot, saved.Action)) {
		return false
	}
	chain.Stages[slot].Grant = executionplan.ManagedPostgresAdoptionCompensationGrant{
		Action: saved.Action, Revision: row.ModRevision, AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt,
	}
	chain.LastAt = saved.AdmittedAt
	return true
}

func (chain *managedAdoptionCompensationChain) openReceipt(basis managedAdoptionCompensationBasis, slot int,
	row *keyvalue.KeyValue, retained bool,
) bool {
	saved, err := recordcodec.Decode[managedAdoptionCompensationReceipt](
		row.Value,
		managedAdoptionCompensationReceiptKind,
	)
	stage := &chain.Stages[slot]
	if err != nil || saved.RecordedAt.Before(chain.LastAt) ||
		!validManagedAdoptionCompensationOwner(basis.View.Attempt.Attempt, saved.Executor, saved.AttemptID, retained) ||
		!retained && !chain.validReport(basis, slot, saved.Report, saved.RecordedAt) {
		return false
	}
	stage.Report, stage.Revision = &saved.Report, row.ModRevision
	stage.Evidence = managedAdoptionFenceEvidence(basis.View.Attempt.Attempt.Input, row.Value)
	chain.LastAt = saved.RecordedAt
	return true
}

func validManagedAdoptionCompensationOwner(
	attempt workexecution.Attempt,
	owner workexecution.Identity,
	ownerAttempt string,
	retained bool,
) bool {
	if retained {
		return owner.Executor == workexecution.Agent && owner.HostID == attempt.Executor.HostID &&
			owner.Generation < attempt.Executor.Generation && ids.Validate(ids.KindAttempt, ownerAttempt) == nil && ownerAttempt != attempt.ID
	}
	return owner == attempt.Executor && ownerAttempt == attempt.ID
}

func managedAdoptionCompensationExpiry(at, deadline time.Time) time.Time {
	return managedAdoptionActionExpiry(at, deadline, deadline)
}
