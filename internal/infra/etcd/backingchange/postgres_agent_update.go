package backingchange

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// QualifyInterruptedPostgresCandidateForAgentUpdate only reads supported
// PostgreSQL recovery boundaries. The old slot and claims stay reserved.
// The update owner separately requires paused assignment and quiescence of
// the current Agent process.
func (repository *Repository) QualifyInterruptedPostgresCandidateForAgentUpdate(
	ctx context.Context,
	view workqueue.View,
	attempt workexecution.Attempt,
	current workexecution.Identity,
) (bool, error) {
	ref := AttemptRef{
		TaskID:    attempt.TaskID,
		WorkID:    attempt.WorkItemID,
		AttemptID: attempt.ID,
		Executor:  attempt.Executor,
	}
	if view.ReadRevision <= 0 || view.Task.Task.ID != ref.TaskID || view.Item.Item.ID != ref.WorkID ||
		view.Item.Item.ActiveAttemptID != ref.AttemptID || !matchPostgresAgentUpdateScope(view, attempt, current) {
		return false, nil
	}
	dispatchKey := postgresCandidateStartKey(ref.WorkID)
	dispatch, err := repository.readExact(ctx, view.ReadRevision, dispatchKey)
	if err != nil {
		return false, err
	}
	defer keyvalue.ClearValues(dispatch)
	if dispatch[0] != nil {
		loaded, err := repository.load(ctx, ref, view.ReadRevision)
		if err != nil {
			return postgresUpgradeProbeResult(err)
		}
		scope, err := repository.readInterruptedPostgresServingScope(ctx, ref, loaded, current)
		if err == nil {
			defer clearInterruptedPostgresServingInputs(scope.Inputs)
			stored, err := decode[storedPostgresCandidateStart](
				postgresCandidateStartKind,
				dispatch[0],
				dispatchKey,
				view.ReadRevision,
			)
			if err != nil {
				return postgresUpgradeProbeResult(err)
			}
			return dispatch[0].Version == 1 && dispatch[0].ModRevision == scope.DispatchRevision &&
				stored.Attempt == ref && stored.Request.Candidate == scope.Candidate.Prepared &&
				stored.Request.GrantRevision > 0 && stored.Request.GrantRevision < scope.DispatchRevision &&
				stored.FinalDataProof == scope.Cutover.Receipts[2].Proof && recordcodec.IsCanonicalUTC(stored.AdmittedAt) &&
				!stored.AdmittedAt.Before(*attempt.StartedAt) && stored.AdmittedAt.Before(attempt.Deadline) &&
				matchPostgresAgentUpdateLineage(
					view,
					attempt,
					current,
					scope.Forward,
					scope.Replacement,
					scope.Conditions,
				), nil
		}
		if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
			return false, err
		}
		// The early original-recovery boundary still requires its own proofs.
		// Unreadable state cannot qualify, and consumed Start forbids pre-fence cleanup.
		return repository.qualifyInterruptedPostgresOriginalForAgentUpdate(ctx, view, attempt, ref, current)
	}
	observed, err := repository.HasInterruptedPostgresAdoptedObservation(ctx, ref, view.ReadRevision)
	if err != nil {
		return false, err
	}
	at := time.Now().UTC()
	if observed {
		prepared, err := repository.PrepareInterruptedPostgresAdoptedCleanup(ctx, ref, view.ReadRevision, current, at)
		clearPreparedPostgresStoppedCleanup(prepared.PreparedPostgresStoppedCleanup)
		return postgresUpgradeProbeResult(err)
	}
	stopped, err := repository.HasInterruptedPostgresStoppedCheckpoint(ctx, ref, view.ReadRevision)
	if err != nil {
		return false, err
	}
	if stopped {
		prepared, err := repository.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, view.ReadRevision, current, at)
		clearPreparedPostgresStoppedCleanup(prepared)
		return postgresUpgradeProbeResult(err)
	}
	prepared, err := repository.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, view.ReadRevision, current, at)
	clearPreparedPostgresUpgradeProbe(prepared)
	return postgresUpgradeProbeResult(err)
}

func matchPostgresAgentUpdateScope(
	view workqueue.View,
	attempt workexecution.Attempt,
	current workexecution.Identity,
) bool {
	item := view.Item.Item
	return attempt.Validate() == nil && current.Validate() == nil &&
		attempt.Executor.Executor == workexecution.Agent && current.Executor == workexecution.Agent &&
		attempt.Executor.HostID == current.HostID && attempt.Executor.AgentID == current.AgentID &&
		attempt.Executor.Generation < current.Generation && attempt.Direction == workexecution.Forward &&
		attempt.StartedAt != nil && attempt.FinishedAt == nil && view.Task.Revision > 0 && view.Item.Revision > 0 &&
		item.Operation == workexecution.BackingChange && item.Phase == workexecution.Running &&
		item.TaskID == attempt.TaskID && item.AttemptNumber == attempt.Number &&
		item.Input != nil && *item.Input == attempt.Input
}

func (repository *Repository) qualifyInterruptedPostgresOriginalForAgentUpdate(ctx context.Context, view workqueue.View,
	attempt workexecution.Attempt, ref AttemptRef, current workexecution.Identity,
) (bool, error) {
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, view.ReadRevision, current)
	if err != nil {
		return postgresUpgradeProbeResult(err)
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	return matchPostgresAgentUpdateLineage(
		view,
		attempt,
		current,
		scope.Forward,
		scope.Replacement,
		scope.Conditions,
	), nil
}

func matchPostgresAgentUpdateLineage(
	view workqueue.View,
	requested workexecution.Attempt,
	current workexecution.Identity,
	saved workexecution.Attempt,
	replacement workexecution.Identity,
	guards []keyvalue.Condition,
) bool {
	return replacement == current && workexecution.SameAssignment(saved, requested) &&
		saved.StartedAt != nil && requested.StartedAt != nil && saved.StartedAt.Equal(*requested.StartedAt) &&
		slices.Contains(
			guards,
			keyvalue.Condition{Key: workqueue.TaskKey(requested.TaskID), ModRevision: view.Task.Revision},
		) &&
		slices.Contains(
			guards,
			keyvalue.Condition{Key: workqueue.ItemKey(requested.WorkItemID), ModRevision: view.Item.Revision},
		)
}

func clearPreparedPostgresUpgradeProbe(prepared PreparedPostgresCandidateCleanup) {
	clear(prepared.RestoreArtifact)
	clear(prepared.RuntimeInput)
	keyvalue.ClearMutationValues(prepared.Change.Mutations)
}

func postgresUpgradeProbeResult(err error) (bool, error) {
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return false, nil
	}
	return err == nil, err
}
