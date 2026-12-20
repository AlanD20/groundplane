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

var managedAdoptionRuntimeActions = [...]executionplan.ManagedPostgresAdoptionRuntimeActionKind{
	executionplan.ManagedPostgresAdoptionCreateUpstream,
	executionplan.ManagedPostgresAdoptionCreateSocket,
	executionplan.ManagedPostgresAdoptionCreatePrimary,
	executionplan.ManagedPostgresAdoptionStartPrimary,
	executionplan.ManagedPostgresAdoptionCreateProxy,
	executionplan.ManagedPostgresAdoptionStartProxy,
	executionplan.ManagedPostgresAdoptionEnablePrimaryRestart,
	executionplan.ManagedPostgresAdoptionEnableProxyRestart,
}

const (
	managedAdoptionRuntimeAdmissionKind = "managed-postgres-adoption-runtime-admission"
	managedAdoptionRuntimeReceiptKind   = "managed-postgres-adoption-runtime-receipt"
)

type managedAdoptionRuntimeAdmission struct {
	Executor   workexecution.Identity                             `json:"executor"`
	Action     executionplan.ManagedPostgresAdoptionRuntimeAction `json:"action"`
	AdmittedAt time.Time                                          `json:"admitted_at"`
	ExpiresAt  time.Time                                          `json:"expires_at"`
}

type managedAdoptionRuntimeReceipt struct {
	Executor   workexecution.Identity                             `json:"executor"`
	Report     executionplan.ManagedPostgresAdoptionRuntimeReport `json:"report"`
	RecordedAt time.Time                                          `json:"recorded_at"`
}

type managedAdoptionRuntimeStage struct {
	admission         managedAdoptionRuntimeAdmission
	admissionRevision int64
	receipt           managedAdoptionRuntimeReceipt
	receiptRevision   int64
	receiptProof      workexecution.Input
}

type managedAdoptionRuntimeChain struct {
	fence      managedAdoptionFenceChain
	runtime    executionplan.ManagedPostgresAdoptionRuntime
	stages     [len(managedAdoptionRuntimeActions)]managedAdoptionRuntimeStage
	sequence   uint64
	revision   int64
	proof      workexecution.Input
	recordedAt time.Time
	guards     []keyvalue.Condition
}

func managedAdoptionRuntimeKey(
	workID string,
	action executionplan.ManagedPostgresAdoptionRuntimeActionKind,
	receipt bool,
) string {
	return ManagedPostgresAdoptionWorkKey(workID) + "/runtime/" + string(action) + managedAdoptionRuntimePhase(receipt)
}

func managedAdoptionRuntimeStageID(
	task workexecution.Task,
	action executionplan.ManagedPostgresAdoptionRuntimeActionKind,
	receipt bool,
) string {
	return ids.DeriveAt(
		ids.KindStep,
		task.CreatedAt,
		task.ID,
		"managed-postgres-adoption/runtime/"+string(action)+managedAdoptionRuntimePhase(receipt),
	)
}

func managedAdoptionRuntimePhase(receipt bool) string {
	if receipt {
		return "/receipt"
	}
	return "/admission"
}

func (repository *Repository) loadManagedAdoptionRuntimeChain(ctx context.Context, basis managedAdoptionFenceBasis,
) (managedAdoptionRuntimeChain, error) {
	var zero managedAdoptionRuntimeChain
	attempt, task := basis.View.Attempt.Attempt, basis.View.Work.Task.Task
	fenceKeys := managedAdoptionFenceKeys(attempt.WorkItemID)
	fenceRows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, fenceKeys[:]...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(fenceRows)
	fence, err := basis.openManagedAdoptionFenceRows(fenceRows)
	if err != nil || fence.ReceiptRevision == 0 {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	runtime, _, err := basis.Reservation.plan.Runtime(basis.volumeRoot)
	if err != nil {
		return zero, err
	}
	var keys []string
	for _, action := range managedAdoptionRuntimeActions {
		keys = append(keys, managedAdoptionRuntimeKey(attempt.WorkItemID, action, false),
			managedAdoptionRuntimeKey(attempt.WorkItemID, action, true))
	}
	rows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	chain := managedAdoptionRuntimeChain{fence: fence, runtime: runtime, sequence: fence.Sequence,
		revision: fence.ReceiptRevision, proof: fence.Proof, recordedAt: fence.headRecordedAt}
	stageID := managedAdoptionFenceStage(task, managedAdoptionCleanStop)
	guards := make([]keyvalue.Condition, len(keys))
	for index := range keys {
		guards[index].Key = keys[index]
		row := rows[index]
		if row == nil {
			continue
		}
		if int(chain.sequence-fence.Sequence) != index || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision <= chain.revision || !chain.openRow(basis, index, row) {
			return zero, invalidManagedPostgresAdoptionFence()
		}
		chain.sequence++
		chain.revision, chain.proof = row.ModRevision, managedAdoptionFenceEvidence(attempt.Input, row.Value)
		guards[index].ModRevision = row.ModRevision
		stageID = managedAdoptionRuntimeStageID(task, managedAdoptionRuntimeActions[index/2], index%2 == 1)
	}
	checkpoint := basis.View.Checkpoint
	if checkpoint.Record == nil || checkpoint.Revision != chain.revision || checkpoint.Record.AttemptID != attempt.ID ||
		checkpoint.Record.Sequence != chain.sequence || checkpoint.Record.StageID != stageID ||
		checkpoint.Record.Evidence != chain.proof || !checkpoint.Record.RecordedAt.Equal(chain.recordedAt) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	chain.guards, err = joinManagedAdoptionFenceGuards(fence.Guards, guards)
	return chain, err
}

func (chain *managedAdoptionRuntimeChain) openRow(
	basis managedAdoptionFenceBasis,
	index int,
	row *keyvalue.KeyValue,
) bool {
	slot := index / 2
	stage := &chain.stages[slot]
	attempt := basis.View.Attempt.Attempt
	if index%2 == 0 {
		saved, err := recordcodec.Decode[managedAdoptionRuntimeAdmission](
			row.Value,
			managedAdoptionRuntimeAdmissionKind,
		)
		if err != nil || saved.Executor != attempt.Executor || saved.Action != chain.expectedAction(basis, slot) ||
			!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || saved.AdmittedAt.Before(chain.recordedAt) ||
			!saved.ExpiresAt.Equal(
				managedAdoptionActionExpiry(saved.AdmittedAt, attempt.Deadline, basis.View.Work.Task.Task.Deadline),
			) ||
			!saved.ExpiresAt.After(saved.AdmittedAt) {
			return false
		}
		stage.admission, stage.admissionRevision, chain.recordedAt = saved, row.ModRevision, saved.AdmittedAt
		return true
	}
	saved, err := recordcodec.Decode[managedAdoptionRuntimeReceipt](row.Value, managedAdoptionRuntimeReceiptKind)
	if err != nil || saved.Executor != attempt.Executor ||
		!chain.validReport(basis, slot, saved.Report, saved.RecordedAt) {
		return false
	}
	stage.receipt, stage.receiptRevision, chain.recordedAt = saved, row.ModRevision, saved.RecordedAt
	stage.receiptProof = managedAdoptionFenceEvidence(attempt.Input, row.Value)
	return true
}
