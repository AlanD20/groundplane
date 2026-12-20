package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// RequireVerifiedPostgresPreFenceAccess supplements a prepared native fence
// grant with the exact current consumer rows and the private reconciliation
// proof. The caller commits both compare sets with the fence grant.
func (repository *Repository) RequireVerifiedPostgresPreFenceAccess(ctx context.Context, ref AttemptRef, revision int64,
	grant PreparedGrant, at time.Time,
) ([]keyvalue.Condition, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	if err := loaded.validateRunning(at); err != nil {
		return nil, err
	}
	cutover, plan := loaded.state.Cutover, loaded.state.Plan
	attempt, item, task := loaded.view.Attempt.Attempt, loaded.view.Work.Item.Item, loaded.view.Work.Task.Task
	if task.Stop != nil || item.ForwardRevoked || !at.Before(attempt.Deadline) || !at.Before(task.Deadline) ||
		(plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		(plan.Operation != change.RestoreInstance && plan.Operation != change.ReplaceWithDatabase) || len(cutover.Receipts) != 1 ||
		grant.Effect.Step != change.FenceOriginal || grant.Effect.Sequence != 2 {
		return nil, conflict("PostgreSQL access proof cannot authorize this predecessor fence")
	}
	// A fresh grant must name the exact next effect, while a replay must
	// name the already committed effect at its original native revision.
	if cutover.Pending == nil {
		next, err := cutover.Begin(plan)
		if err != nil {
			return nil, err
		}
		if grant.ReplayRevision != 0 || next.Pending == nil || *next.Pending != grant.Effect {
			return nil, conflict("PostgreSQL access proof cannot authorize another candidate fence")
		}
	} else if *cutover.Pending != grant.Effect || grant.ReplayRevision != loaded.stateRevision {
		return nil, conflict("PostgreSQL access proof does not match the retained predecessor fence")
	}
	inputs, guards, err := repository.readInstanceGrantInputs(ctx, ref, revision, loaded, grant.Effect.Sequence)
	if err != nil {
		return nil, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(inputs.Artifact, *plan.RestoreArtifact)
	if err != nil || executionplan.ValidatePostgresBackingRestoreArtifact(plan, artifact) != nil {
		return nil, conflict("PostgreSQL predecessor fence does not own its reviewed PostgreSQL archive")
	}
	access, err := repository.readInstancePostgresProofAccess(ctx, plan, inputs, revision)
	if err != nil {
		return nil, err
	}
	defer access.Clear()
	_, proof, basis, err := repository.readVerifiedPostgresCandidateBasis(ctx, ref, revision, loaded)
	if err != nil {
		return nil, err
	}
	if proof.ConsumerCount != len(access.Consumers) || proof.CredentialsVerified != len(access.Credentials) {
		return nil, conflict("PostgreSQL predecessor fence lacks the complete current credential proof")
	}
	if len(access.Consumers) > 0 {
		ready, err := repository.requireConnectedPostgresAgent(ctx, ref.Executor.HostID, revision)
		if err != nil {
			return nil, err
		}
		guards = append(guards, ready)
	}
	return JoinPostgresCredentialReadConditions(loaded.guards(ref), guards, basis, access.Conditions)
}
