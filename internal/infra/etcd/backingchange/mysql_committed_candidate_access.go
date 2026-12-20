package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// MySQLCommittedCandidateAccess keeps the non-secret Stage 1 proof tied to
// the exact dormant candidate and currently reviewed consumer generations.
// A sealed empty cohort has no Stage 1 proof.
type MySQLCommittedCandidateAccess struct {
	Proof      *MySQLInstanceAccessProof
	Revision   int64
	Dormant    executionplan.DormantBackingCandidate
	Conditions []keyvalue.Condition
}

func (repository *Repository) ReadMySQLCommittedCandidateAccess(ctx context.Context, ref AttemptRef, revision int64,
	at time.Time,
) (MySQLCommittedCandidateAccess, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return MySQLCommittedCandidateAccess{}, err
	}
	return repository.readMySQLCommittedCandidateAccessFromSnapshot(ctx, ref, loaded, at)
}

func (repository *Repository) readMySQLCommittedCandidateAccessFromSnapshot(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	at time.Time,
) (MySQLCommittedCandidateAccess, error) {
	empty, err := InstanceConsumerReference(loaded.state.Plan.Consumers.ID, nil)
	if err != nil || empty == loaded.state.Plan.Consumers {
		return MySQLCommittedCandidateAccess{}, err
	}
	revision := loaded.view.Work.ReadRevision
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return MySQLCommittedCandidateAccess{}, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	result, err := repository.readMySQLCommittedCandidateAccess(ctx, ref, loaded, inputs, at)
	if err != nil || result.Proof == nil {
		return result, err
	}
	result.Conditions, err = JoinPostgresCredentialReadConditions(result.Conditions, []keyvalue.Condition{inputGuard})
	if err != nil {
		return MySQLCommittedCandidateAccess{}, err
	}
	return result, nil
}

func (repository *Repository) readMySQLCommittedCandidateAccess(ctx context.Context, ref AttemptRef, loaded snapshot,
	inputs InstanceInputs, at time.Time,
) (MySQLCommittedCandidateAccess, error) {
	var zero MySQLCommittedCandidateAccess
	if len(inputs.Access) == 0 {
		return zero, nil
	}
	attempt, state, revision := loaded.view.Attempt.Attempt, loaded.state, loaded.view.Work.ReadRevision
	if state.Plan.Mode != change.Direct || state.Plan.Operation != change.RestoreInstance ||
		len(state.Cutover.Receipts) == 0 ||
		!loaded.view.CurrentExecutor ||
		!loaded.view.ActiveAttempt ||
		attempt.StartedAt == nil ||
		at.Before(*attempt.StartedAt) {
		return zero, invalidMySQLInstanceAccessProof()
	}
	keys := mySQLFenceHistoryKeys(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, keys[:]...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	dormant, err := decodeMySQLAccessDormant(rows, keys, revision)
	if err != nil || rows[mySQLHistoryReceipt] == nil || rows[mySQLHistoryReceipt].ModRevision > loaded.stateRevision {
		return zero, invalidMySQLInstanceAccessProof()
	}
	fence, err := repository.readMySQLAccessFenceBoundary(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	// Historical physical observations must still fit their original window.
	// A later stage reopens the completed evidence without a fresh old boot.
	historicalAt := at
	if !historicalAt.Before(attempt.Deadline) {
		historicalAt = attempt.Deadline.Add(-time.Nanosecond)
	}
	result := MySQLFenceCandidateAuthority{
		Attempt:       attempt,
		Plan:          state.Plan,
		Inputs:        inputs,
		FenceRevision: fence.ModRevision,
		FenceGranted:  historicalAt,
		Verified:      state.Cutover.Receipts[0],
		Dormant:       dormant,
	}
	history, guards, err := openRetainedMySQLFenceHistory(ref, revision, &result, keys, rows)
	if err != nil {
		return zero, err
	}
	initial := PreparedInstanceGrant{PreparedGrant: PreparedGrant{
		Effect: result.Verified.Effect, ReplayRevision: rows[mySQLHistoryGrant].ModRevision,
		Change: workqueue.Change{Conditions: guards[:1]},
	}, Inputs: inputs}
	index, err := repository.PrepareInstanceRestoreSourceIndex(ctx, ref, revision, initial)
	if err != nil {
		return zero, err
	}
	if len(index.Mutations) != 0 {
		keyvalue.ClearMutationValues(index.Mutations)
		return zero, invalidMySQLInstanceAccessProof()
	}
	access, proofGuard, accessGuards, err := repository.readMySQLHandoffAccessProof(ctx, ref, loaded, inputs,
		rows[mySQLHistoryGrant].ModRevision, rows[mySQLHistoryLaunch].ModRevision, rows[mySQLHistoryLoader].ModRevision,
		history.Candidate, at)
	if err != nil ||
		!matchesMySQLCommittedAccessHandoff(
			access,
			proofGuard.ModRevision,
			history,
			rows[mySQLHistoryShutdown].ModRevision,
		) {
		return zero, invalidMySQLInstanceAccessProof()
	}
	if fence.Key != "" {
		guards = append(guards, fence)
	}
	var absenceGuards []keyvalue.Condition
	if len(inputs.PriorAbsence) != 0 && len(state.Cutover.Receipts) >= 2 {
		absenceGuards, err = repository.readCommittedMySQLConnectedAbsence(ctx, ref, loaded, inputs, dormant, at)
		if err != nil {
			return zero, err
		}
	}
	guards, err = JoinPostgresCredentialReadConditions(
		loaded.guards(ref),
		guards,
		index.Conditions,
		accessGuards,
		absenceGuards,
		[]keyvalue.Condition{proofGuard},
	)
	if err != nil {
		return zero, err
	}
	return MySQLCommittedCandidateAccess{
		Proof:      &access.Proof,
		Revision:   proofGuard.ModRevision,
		Dormant:    dormant,
		Conditions: guards,
	}, nil
}

func reviewedMySQLFenceAttachIDs(access []backupplanning.InstanceRestoreConsumer) []string {
	result := make([]string, len(access))
	for index, consumer := range access {
		result[index] = consumer.AttachID
	}
	return result
}

func (repository *Repository) readMySQLAccessFenceBoundary(ctx context.Context, ref AttemptRef, loaded snapshot,
) (keyvalue.Condition, error) {
	var effect change.Effect
	progressed := len(loaded.state.Cutover.Receipts) > 1
	if progressed {
		effect = loaded.state.Cutover.Receipts[1].Effect
	} else if pending := loaded.state.Cutover.Pending; pending != nil {
		effect = *pending
	} else {
		return keyvalue.Condition{}, nil
	}
	if effect.Step != change.FenceOriginal || effect.Sequence != 2 {
		return keyvalue.Condition{}, invalidMySQLInstanceAccessProof()
	}
	key, revision := GrantKey(ref.WorkID, 2), loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedGrant](grantKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || grant != (storedGrant{Attempt: ref, Effect: effect}) ||
		progressed &&
			rows[0].ModRevision >= loaded.stateRevision || !progressed && rows[0].ModRevision != loaded.stateRevision {
		return keyvalue.Condition{}, invalidMySQLInstanceAccessProof()
	}
	return keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}, nil
}

func decodeMySQLAccessDormant(rows []*keyvalue.KeyValue, keys [mySQLHistoryRecords]string, revision int64,
) (executionplan.DormantBackingCandidate, error) {
	if rows[mySQLHistoryAdopted] == nil {
		return executionplan.DormantBackingCandidate{}, invalidMySQLInstanceAccessProof()
	}
	return readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		rows[mySQLHistoryDormant],
		keys[mySQLHistoryDormant],
		rows[mySQLHistoryAdopted].ModRevision,
		revision,
	)
}

func matchesMySQLCommittedAccessHandoff(access storedMySQLInstanceAccessProof, proofRevision int64,
	history retainedMySQLFenceHistory, shutdownRevision int64,
) bool {
	return proofRevision > access.Basis.LoaderRevision && proofRevision < shutdownRevision &&
		history.Shutdown.GetCandidateId() == access.Observation.ContainerID &&
		history.Shutdown.GetSourceVolume() == access.Observation.DataVolume &&
		history.Shutdown.GetSourceDevice() == access.Observation.DataDevice &&
		history.Shutdown.GetSourceInode() == access.Observation.DataInode
}
