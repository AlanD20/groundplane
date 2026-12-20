package runtime

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

// RequireAgentUpdateReady preserves the ordinary idle rule and admits only
// the operation-owned recovery of an interrupted pre-fence PostgreSQL restore.
func (owner *localAgentWork) RequireAgentUpdateReady(
	ctx context.Context,
	agentID string,
	generation uint64,
	maximum int32,
) error {
	err := owner.RequireIdle(ctx, agentID, generation, maximum)
	if kind, _ := errs.KindOf(err); kind != errs.KindResourceInUse || owner.qualifyBacking == nil {
		return err
	}
	if err := owner.sessions.RequireAssignmentPause(ctx, agentID, generation); err != nil {
		return err
	}
	execution, err := owner.agents.MaintenanceExecution(ctx, agentID, generation)
	if err != nil {
		return err
	}
	ready, err := owner.queue.HostBackingRecoveryUpgradeWindow(
		ctx,
		execution.Identity,
		execution.Binding.ReadRevision,
		owner.qualifyBacking,
	)
	if err != nil {
		return err
	}
	if !ready {
		return blockedBackingRecoveryUpdate()
	}
	if err := owner.sessions.CheckExecutionQuiescenceForProcess(ctx, agentID, generation, execution.ProcessGeneration); err != nil {
		return err
	}
	confirmed, err := owner.agents.MaintenanceExecution(ctx, agentID, generation)
	if err != nil {
		return err
	}
	if confirmed.Identity != execution.Identity || confirmed.ProcessGeneration != execution.ProcessGeneration ||
		confirmed.Binding.HostID != execution.Binding.HostID || confirmed.ExecutorRevision != execution.ExecutorRevision {
		return errs.New(errs.KindStateConflict, "Agent executor changed during Backing Service recovery qualification")
	}
	ready, err = owner.queue.HostBackingRecoveryUpgradeWindow(
		ctx,
		confirmed.Identity,
		confirmed.Binding.ReadRevision,
		owner.qualifyBacking,
	)
	if err != nil {
		return err
	}
	if !ready {
		return blockedBackingRecoveryUpdate()
	}
	return owner.sessions.RequireAssignmentPause(ctx, agentID, generation)
}

func blockedBackingRecoveryUpdate() error {
	return errs.New(
		errs.KindResourceInUse,
		"Agent update is blocked by active work or unsupported Backing Service recovery",
	)
}
