package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// PrepareVerifiedPostgresCandidate derives the first cutover receipt solely
// from committed candidate evidence. The sender supplies the original grant
// identity and confirms the same observed runtime as the saved checkpoint.
func (repository *Repository) PrepareVerifiedPostgresCandidate(ctx context.Context, ref AttemptRef, revision int64,
	request *agentpb.BackingChangeLaunchRequest, expected executionplan.DormantBackingCandidate, at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Mode != change.Direct || !request.GetLookup() ||
		executionplan.ValidateBackingChangeLaunch(request, loaded.view.Attempt.Attempt,
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1) != nil {
		return zero, conflict("verified postgres candidate requires its exact assignment and verification grant")
	}
	cutover := loaded.state.Cutover
	var effect change.Effect
	var candidate executionplan.DormantBackingCandidate
	var conditions []keyvalue.Condition
	if len(cutover.Receipts) == 0 {
		if cutover.Pending == nil || cutover.Pending.Step != change.VerifyCandidate {
			return zero, conflict("postgres candidate verification has no pending effect")
		}
		dormant, err := repository.PrepareDormantPostgresCandidate(ctx, ref, revision, request, nil, at)
		if err != nil {
			return zero, err
		}
		if dormant.Observation == nil || dormant.ReplayRevision <= 0 {
			return zero, conflict("postgres candidate verification requires a durable dormant serving runtime")
		}
		effect, candidate, conditions = *cutover.Pending, *dormant.Observation, dormant.Change.Conditions
	} else {
		// Replay may happen after a subsequent effect was granted. The committed
		// native receipt still has to match this exact immutable observation.
		effect = cutover.Receipts[0].Effect
		recorded, err := repository.readRecordedPostgresDormant(ctx, ref, revision, request.GetGrantRevision(), loaded.stateRevision)
		if err != nil {
			return zero, err
		}
		candidate, conditions = *recorded.Observation, recorded.Change.Conditions
	}
	if candidate != expected {
		return zero, conflict("postgres candidate confirmation differs from the durable dormant runtime")
	}
	generation, err := candidate.Generation()
	if err != nil {
		return zero, err
	}
	prepared, err := repository.PrepareReceipt(ctx, ref, revision, Report{GrantRevision: request.GetGrantRevision(),
		Receipt: change.Receipt{Effect: effect, Observed: generation, Proof: generation.Runtime}}, at)
	if err != nil {
		return zero, err
	}
	if prepared.ReplayRevision > 0 {
		// A replay has no writes and needs only the already verified immutable
		// candidate revision alongside the retained receipt guards.
		prepared.Change.Conditions, err = keyvalue.MergeExactGuards(prepared.Change.Conditions, conditions)
		if err != nil {
			return zero, err
		}
		return prepared, nil
	}
	joined, err := workqueue.JoinChanges(prepared.Change, workqueue.Change{Conditions: conditions})
	if err != nil {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, err
	}
	prepared.Change = joined
	return prepared, nil
}

func (repository *Repository) readRecordedPostgresDormant(ctx context.Context, ref AttemptRef, revision, grantRevision,
	stateRevision int64,
) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
	var zero PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]
	key := postgresDormantKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[0].ModRevision >= stateRevision {
		return zero, conflict("verified postgres candidate observation is unavailable for replay")
	}
	candidate, err := readCandidateCheckpoint[executionplan.DormantBackingCandidate](
		values[0],
		key,
		grantRevision,
		revision,
	)
	if err != nil {
		return zero, err
	}
	recorded := values[0].ModRevision
	return PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate]{
		Observation:    &candidate,
		ReplayRevision: recorded,
		Change:         workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: recorded}}},
	}, nil
}

func postgresDormantKey(workID string) string {
	return CandidateLaunchKey(workID) + "/postgres-dormant"
}
