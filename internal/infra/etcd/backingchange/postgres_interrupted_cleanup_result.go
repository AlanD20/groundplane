package backingchange

import (
	"bytes"
	"context"
	"strings"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresInterruptedCleanupResultKind = "backing-instance-postgres-interrupted-cleanup-result"

func postgresInterruptedCleanupResultKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/result"
}

type storedPostgresInterruptedCleanupResult struct {
	Attempt                    AttemptRef                                         `json:"attempt"`
	Replacement                workexecution.Identity                             `json:"replacement"`
	Plan                       workexecution.Input                                `json:"plan"`
	Readback                   executionplan.InterruptedPostgresCandidateReadback `json:"readback"`
	Outcome                    workexecution.Outcome                              `json:"outcome"`
	RecordedAt                 time.Time                                          `json:"recorded_at"`
	ShutdownRevision           int64                                              `json:"shutdown_revision,omitempty"`
	TransferRevision           int64                                              `json:"transfer_revision,omitempty"`
	RetirementRevision         int64                                              `json:"retirement_revision,omitempty"`
	PlacementRevision          int64                                              `json:"placement_revision,omitempty"`
	AdoptionDestinationAbsent  bool                                               `json:"adoption_destination_absent,omitempty"`
	Adopted                    *executionplan.DormantPostgresRetirementReadback   `json:"adopted,omitempty"`
	LogicalObservationRevision int64                                              `json:"logical_observation_revision,omitempty"`
	LogicalLaunchRevision      int64                                              `json:"logical_launch_revision,omitempty"`
	LogicalImportRevision      int64                                              `json:"logical_import_revision,omitempty"`
	LogicalPayload             change.PostgresStorageIdentity                     `json:"logical_payload,omitzero"`
}

type PreparedPostgresCandidateCleanupResult struct {
	Change         workqueue.Change
	ReplayRevision int64
}

// PrepareInterruptedPostgresCandidateResult releases the old attempt only
// after its replacement proves confined cleanup. The caller must commit with
// the authenticated replacement session guards.
func (repository *Repository) PrepareInterruptedPostgresCandidateResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback executionplan.InterruptedPostgresCandidateReadback,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readPostgresCandidateCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.Replacement != replacement || saved.Readback != readback || saved.ShutdownRevision != 0 {
			return zero, conflict("PostgreSQL candidate cleanup replay differs from its settled observation")
		}
		return PreparedPostgresCandidateCleanupResult{
			Change:         workqueue.Change{Conditions: append(loaded.guards(ref), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	grant, err := repository.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, revision, replacement, at)
	if err != nil {
		return zero, err
	}
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision <= 0 || !matchesPostgresCandidateCleanupReadback(readback, ref, grant.Plan,
		grant.CandidateGrantRevision, grant.ReplayRevision, grant.Launch.GetContainerId()) ||
		readback.ObservedAt.Before(grant.RecordedAt) || readback.ObservedAt.After(at) {
		return zero, conflict("PostgreSQL candidate cleanup observation differs from its committed grant")
	}
	completion, err := repository.work.ReadBackingCandidateCleanupAt(ctx, view, grant.CandidateGrantRevision)
	if err != nil {
		return zero, err
	}
	locks, err := repository.prepareLockRelease(ctx, loaded, nil, ref)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	outcome := workexecution.Failed
	if view.Work.Task.Task.Stop != nil {
		outcome = view.Work.Task.Task.Stop.Outcome
	} else if view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	return preparePostgresCandidateCleanupCompletion(completion, grant, locks, storedPostgresInterruptedCleanupResult{
		Attempt: ref, Replacement: grant.Replacement, Plan: grant.Forward.Input, Readback: readback, Outcome: outcome, RecordedAt: at.UTC(),
	})
}

func preparePostgresCandidateCleanupCompletion(
	completion workqueue.Completion,
	grant PreparedPostgresCandidateCleanup,
	locks workqueue.Change,
	result storedPostgresInterruptedCleanupResult,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	proof, err := encode(postgresInterruptedCleanupResultKind, result)
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	completion.At = result.RecordedAt
	completion.Result = workexecution.Completion{
		Outcome:        result.Outcome,
		Evidence:       evidence(proof, grant.Forward.Input),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	key, source := postgresInterruptedCleanupResultKey(
		result.Attempt,
	), instanceRestoreSourceIndexKey(
		result.Readback.SourceRecoveryKey[:],
	)
	joined, err := workqueue.JoinChanges(settled, grant.Change, locks, workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: key}, {Key: source, ModRevision: grant.CandidateGrantRevision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: proof},
			{Type: keyvalue.MutationDelete, Key: source}},
	})
	if err != nil {
		return zero, err
	}
	joined.Mutations = keyvalue.CloneMutations(joined.Mutations)
	return PreparedPostgresCandidateCleanupResult{Change: joined}, nil
}

func matchesPostgresCandidateCleanupReadback(
	readback executionplan.InterruptedPostgresCandidateReadback,
	ref AttemptRef,
	plan change.Plan,
	candidateRev, cleanupRev int64,
	containerID string,
) bool {
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(ref.TaskID, ref.AttemptID, plan.RecoveryPoint)
	return err == nil && readback.ForwardAttemptID == ref.AttemptID && readback.RecoveryPointID == plan.RecoveryPoint &&
		readback.CandidateGrantRevision == candidateRev && candidateRev > 0 && readback.CleanupGrantRevision == cleanupRev &&
		cleanupRev > candidateRev && readback.RetainedContainerID == containerID &&
		readback.CandidateStageVolume == "gp-pg-instance-"+strings.ToLower(ref.AttemptID) &&
		bytes.Equal(readback.SourceRecoveryKey[:], digest) && recordcodec.IsCanonicalUTC(readback.ObservedAt)
}
