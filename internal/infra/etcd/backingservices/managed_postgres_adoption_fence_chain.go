package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedAdoptionCleanStop = "clean-stop"

type managedAdoptionFenceChain struct {
	Disable          storedManagedAdoptionFenceAction
	DisableRevision  int64
	Shutdown         storedManagedAdoptionFenceAction
	ShutdownRevision int64
	Receipt          storedManagedAdoptionFenceReceipt
	ReceiptRevision  int64
	Sequence         uint64
	Proof            workexecution.Input
	Guards           []keyvalue.Condition
	headRevision     int64
	headRecordedAt   time.Time
}

func (repository *Repository) loadManagedAdoptionFence(
	ctx context.Context,
	queue *workqueue.Repository,
	auth agentregistration.WorkAuthorization,
	ref ManagedPostgresAdoptionAttempt,
	volumeRoot string,
) (managedAdoptionFenceBasis, managedAdoptionFenceChain, error) {
	basis, err := repository.loadManagedAdoptionFenceBasis(ctx, queue, auth, ref, volumeRoot)
	if err != nil {
		return managedAdoptionFenceBasis{}, managedAdoptionFenceChain{}, err
	}
	keys := managedAdoptionFenceKeys(ref.WorkID)
	rows, err := readManagedAdoptionFenceRows(ctx, repository, basis.View.Work.ReadRevision, keys[:]...)
	if err != nil {
		return managedAdoptionFenceBasis{}, managedAdoptionFenceChain{}, err
	}
	defer keyvalue.ClearValues(rows)
	chain, err := basis.openFenceChain(rows)
	return basis, chain, err
}

func managedAdoptionFenceKeys(workID string) [3]string {
	return [3]string{
		managedAdoptionFenceKey(workID, string(executionplan.ManagedPostgresAdoptionDisableRestart)),
		managedAdoptionFenceKey(workID, string(executionplan.ManagedPostgresAdoptionRequestShutdown)),
		managedAdoptionFenceKey(workID, managedAdoptionCleanStop),
	}
}

func (basis managedAdoptionFenceBasis) openFenceChain(rows []*keyvalue.KeyValue) (managedAdoptionFenceChain, error) {
	result, err := basis.openManagedAdoptionFenceRows(rows)
	if err != nil {
		return managedAdoptionFenceChain{}, err
	}
	checkpoint := basis.View.Checkpoint
	if result.Sequence == 0 {
		if checkpoint.Record != nil || checkpoint.Revision != 0 {
			return managedAdoptionFenceChain{}, invalidManagedPostgresAdoptionFence()
		}
		return result, nil
	}
	stages := [3]string{string(executionplan.ManagedPostgresAdoptionDisableRestart),
		string(executionplan.ManagedPostgresAdoptionRequestShutdown), managedAdoptionCleanStop}
	attempt, task := basis.View.Attempt.Attempt, basis.View.Work.Task.Task
	if checkpoint.Record == nil || checkpoint.Revision != result.headRevision ||
		checkpoint.Record.AttemptID != attempt.ID ||
		checkpoint.Record.Sequence != result.Sequence ||
		checkpoint.Record.StageID != managedAdoptionFenceStage(task, stages[result.Sequence-1]) ||
		checkpoint.Record.Evidence != result.Proof ||
		!checkpoint.Record.RecordedAt.Equal(result.headRecordedAt) {
		return managedAdoptionFenceChain{}, invalidManagedPostgresAdoptionFence()
	}
	return result, nil
}

func (basis managedAdoptionFenceBasis) openManagedAdoptionFenceRows(
	rows []*keyvalue.KeyValue,
) (managedAdoptionFenceChain, error) {
	var zero managedAdoptionFenceChain
	if len(rows) != 3 {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	attempt := basis.View.Attempt.Attempt
	keys := managedAdoptionFenceKeys(attempt.WorkItemID)
	guards := make([]keyvalue.Condition, len(keys))
	var result managedAdoptionFenceChain
	var latestAt time.Time
	previous := basis.Reservation.guard.ModRevision
	for index, row := range rows {
		guards[index].Key = keys[index]
		if row == nil {
			continue
		}
		if int(result.Sequence) != index || row.Version != 1 || row.Key != keys[index] || row.ModRevision <= previous {
			return zero, invalidManagedPostgresAdoptionFence()
		}
		guards[index].ModRevision = row.ModRevision
		switch index {
		case 0:
			saved, err := basis.openFenceAction(row.Value, executionplan.ManagedPostgresAdoptionDisableRestart, 0)
			if err != nil {
				return zero, err
			}
			result.Disable, result.DisableRevision, latestAt = saved, row.ModRevision, saved.AdmittedAt
		case 1:
			saved, err := basis.openFenceAction(
				row.Value,
				executionplan.ManagedPostgresAdoptionRequestShutdown,
				result.DisableRevision,
			)
			if err != nil || saved.AdmittedAt.Before(result.Disable.AdmittedAt) {
				return zero, invalidManagedPostgresAdoptionFence()
			}
			result.Shutdown, result.ShutdownRevision, latestAt = saved, row.ModRevision, saved.AdmittedAt
		case 2:
			saved, err := recordcodec.Decode[storedManagedAdoptionFenceReceipt](
				row.Value,
				managedAdoptionFenceReceiptKind,
			)
			if err != nil || saved.Executor != attempt.Executor || !recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
				!basis.validFenceReport(
					result,
					saved.Report,
					saved.RecordedAt,
				) || saved.RecordedAt.Sub(saved.Report.ObservedAt) > 30*time.Second {
				return zero, invalidManagedPostgresAdoptionFence()
			}
			result.Receipt, result.ReceiptRevision, latestAt = saved, row.ModRevision, saved.RecordedAt
		}
		result.Sequence++
		result.Proof = managedAdoptionFenceEvidence(attempt.Input, row.Value)
		previous = row.ModRevision
	}
	joined, err := joinManagedAdoptionFenceGuards(basis.Guards, guards)
	if err != nil {
		return zero, err
	}
	result.Guards = joined
	result.headRevision, result.headRecordedAt = previous, latestAt
	return result, nil
}

func (basis managedAdoptionFenceBasis) openFenceAction(
	raw []byte,
	kind executionplan.ManagedPostgresAdoptionFenceActionKind,
	previous int64,
) (storedManagedAdoptionFenceAction, error) {
	var zero storedManagedAdoptionFenceAction
	attempt := basis.View.Attempt.Attempt
	saved, err := recordcodec.Decode[storedManagedAdoptionFenceAction](raw, managedAdoptionFenceActionKind)
	if err != nil || saved.Executor != attempt.Executor || saved.Action != basis.action(kind, previous) ||
		!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		saved.AdmittedAt.Before(*attempt.StartedAt) || !saved.AdmittedAt.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(
			managedAdoptionActionExpiry(saved.AdmittedAt, attempt.Deadline, basis.View.Work.Task.Task.Deadline),
		) {
		return zero, invalidManagedPostgresAdoptionFence()
	}
	return saved, nil
}
