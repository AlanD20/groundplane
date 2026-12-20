package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresInterruptedDormantResultKind = "backing-instance-postgres-interrupted-dormant-cleanup-result"

type storedPostgresInterruptedDormantResult struct {
	Attempt     AttemptRef                                       `json:"attempt"`
	Replacement workexecution.Identity                           `json:"replacement"`
	Plan        workexecution.Input                              `json:"plan"`
	Readback    executionplan.InterruptedAdoptedPostgresReadback `json:"readback"`
	Outcome     workexecution.Outcome                            `json:"outcome"`
	RecordedAt  time.Time                                        `json:"recorded_at"`
}

// PrepareInterruptedPostgresDormantResult settles one replaced forward
// attempt only after the adopted dormant runtime and private stage are gone.
// The original writer was never fenced and remains outside this authority.
func (repository *Repository) PrepareInterruptedPostgresDormantResult(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	readback executionplan.InterruptedAdoptedPostgresReadback,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view := loaded.view
	if view.Attempt.Attempt.FinishedAt != nil {
		saved, guards, err := repository.readInterruptedDormantCleanupResult(
			ctx,
			view.Work,
			loaded.state,
			loaded.stateRevision,
			ref,
		)
		if err != nil || saved.Replacement != replacement || saved.Readback != readback {
			return zero, conflict("PostgreSQL dormant cleanup replay differs from its settled observation")
		}
		return PreparedPostgresCandidateCleanupResult{
			Change:         workqueue.Change{Conditions: append(loaded.guards(ref), guards...)},
			ReplayRevision: view.Attempt.Revision,
		}, nil
	}
	var grant PreparedPostgresDormantCleanup
	if loaded.state.Plan.Mode == change.Managed {
		var managed PreparedManagedPostgresDormantCleanup
		managed, err = repository.PrepareInterruptedManagedPostgresDormantCleanup(ctx, ref, revision, replacement, at)
		grant = managed.PreparedPostgresDormantCleanup
	} else {
		grant, err = repository.PrepareInterruptedPostgresDormantCleanup(ctx, ref, revision, replacement, at)
	}
	if err != nil {
		return zero, err
	}
	defer clear(grant.RestoreArtifact)
	defer clear(grant.RuntimeInput)
	defer clear(grant.PriorRuntime)
	defer clear(grant.PriorAbsence)
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision <= 0 ||
		!matchesPostgresCandidateCleanupReadback(readback.InterruptedPostgresCandidateReadback,
			ref, grant.Plan, grant.CandidateGrantRevision, grant.ReplayRevision, grant.Launch.GetContainerId()) ||
		!matchesDormantPostgresRetirement(
			readback,
			grant.Dormant,
			grant.VerifiedRevision,
			grant.ReplayRevision,
			grant.RecordedAt,
			at,
		) {
		return zero, conflict(
			"PostgreSQL dormant cleanup observation differs from its committed grant or adopted storage",
		)
	}
	var completion workqueue.Completion
	if grant.MissingPhaseRevision > 0 {
		completion, err = repository.work.ReadBackingManagedMissingPreStartCleanupAt(
			ctx,
			view,
			grant.MissingPhaseRevision,
		)
	} else if grant.UnusedFenceRevision > 0 {
		completion, err = repository.work.ReadBackingUnusedFenceCleanupAt(ctx, view, grant.UnusedFenceRevision)
	} else {
		completion, err = repository.work.ReadBackingDormantCandidateCleanupAt(ctx, view, grant.VerifiedRevision)
	}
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
	return prepareDormantPostgresCleanupCompletion(completion, ref, grant, locks, readback, outcome, at.UTC())
}

func prepareDormantPostgresCleanupCompletion(
	completion workqueue.Completion,
	ref AttemptRef,
	grant PreparedPostgresDormantCleanup,
	locks workqueue.Change,
	readback executionplan.InterruptedAdoptedPostgresReadback,
	outcome workexecution.Outcome,
	at time.Time,
) (PreparedPostgresCandidateCleanupResult, error) {
	var zero PreparedPostgresCandidateCleanupResult
	proof, err := encode(postgresInterruptedDormantResultKind, storedPostgresInterruptedDormantResult{Attempt: ref,
		Replacement: grant.Replacement, Plan: grant.Forward.Input, Readback: readback, Outcome: outcome, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	defer clear(proof)
	completion.At = at
	completion.Result = workexecution.Completion{
		Outcome:        outcome,
		Evidence:       evidence(proof, grant.Forward.Input),
		EffectsSettled: true,
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	key, source := postgresInterruptedCleanupResultKey(
		ref,
	), instanceRestoreSourceIndexKey(
		readback.SourceRecoveryKey[:],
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

func matchesDormantPostgresRetirement(readback executionplan.InterruptedAdoptedPostgresReadback,
	dormant executionplan.DormantBackingCandidate, verified, cleanup int64, issued, received time.Time,
) bool {
	adopted := readback.Adopted
	return recordcodec.IsCanonicalUTC(adopted.ObservedAt) && !adopted.ObservedAt.Before(issued) &&
		!readback.ObservedAt.Before(adopted.ObservedAt) && !readback.ObservedAt.After(received) &&
		adopted.ForwardAttemptID == readback.ForwardAttemptID && adopted.VerifiedRevision == verified &&
		adopted.CleanupRevision == cleanup && adopted.ContainerID == dormant.ContainerID && adopted.VolumeID == dormant.DataVolumeID &&
		adopted.DockerName == dormant.DataDockerName && adopted.Device == dormant.DataDevice && adopted.Inode == dormant.DataInode
}
