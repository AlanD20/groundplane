package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

type nativePostgresReplicationPreparation struct {
	Scope                   composehelper.PostgresReplicationSlotInput
	VerifyCandidateRevision int64
	Bridge                  composehelper.PostgresReplicationPrivateBridgeSpec
	Created                 nativePostgresBridgeReadback
	Attached                nativePostgresBridgeReadback
}

// beginFreshPostgresReplicationChange runs the private bridge steps after
// Start confirms an empty checkpoint. The first grant must still be fresh.
func (exchange *nativeExchange) beginFreshPostgresReplicationChange(ctx context.Context, commands runner.Runner,
	attempt workexecution.Attempt, approved executionplan.PostgresRuntimeChangeAssignment, volumeRoot string,
	confirmClaim func(context.Context, workexecution.Attempt) error,
) (nativePostgresReplicationPreparation, error) {
	var progress nativePostgresReplicationPreparation
	plan, review := approved.Plan, approved.Review
	if ctx == nil || exchange == nil || exchange.journal == nil || commands == nil || confirmClaim == nil ||
		attempt.Executor != exchange.identity || plan.Operation != backingchange.ChangeRuntime ||
		approved.Cutover.Validate(plan) != nil || approved.Cutover.Plan != attempt.Input ||
		len(approved.Cutover.Receipts) != 0 || approved.Cutover.Pending != nil || approved.PendingGrantRevision != 0 ||
		environmentpath.ValidateRoot(
			volumeRoot,
		) != nil || review.SlotNonce == ([16]byte{}) || review.MaximumRetainedWALBytes <= 0 {
		return progress, invalidNativePostgresCutover()
	}
	pinned, err := review.Source.Reference(plan.PriorRuntime.ID)
	if err != nil || pinned.Runtime != *plan.PriorRuntime || pinned.VolumeID != plan.PriorVolume ||
		review.Bridge.Validate() != nil {
		return progress, invalidNativePostgresCutover()
	}
	ack, err := exchange.StartAttempt(ctx, attempt)
	if err != nil {
		return progress, err
	}
	at, err := backingChangeStart(ack, executionplan.BoundBackingChange{Attempt: attempt, Cutover: approved.Cutover})
	if err != nil {
		return progress, err
	}
	attempt.StartedAt = &at
	if err := exchange.journal.BeginBackingChange(ctx, attempt); err != nil {
		return progress, err
	}
	cutover, revision, err := exchange.grantFreshPostgresReplicationStep(
		ctx,
		attempt,
		plan,
		approved.Cutover,
		backingchange.VerifyCandidate,
	)
	if err != nil {
		return progress, err
	}
	source, topology := review.Source, review.Bridge
	progress.Scope = composehelper.PostgresReplicationSlotInput{
		Attempt:                 attempt,
		Plan:                    plan,
		Cutover:                 cutover,
		VolumeRoot:              volumeRoot,
		SlotNonce:               review.SlotNonce,
		MaximumRetainedWALBytes: review.MaximumRetainedWALBytes,
		Source: composehelper.PostgresReplicationRuntime{Generation: pinned, Target: source.Target,
			Data: composehelper.PostgresDataIdentity{
				Device: source.Storage.Device,
				Inode:  source.Storage.Inode,
			}, ConfigHash: source.ConfigHash},
	}
	progress.VerifyCandidateRevision = revision
	policy, err := composehelper.ObservePostgresReplicationWALPolicy(ctx, commands, progress.Scope)
	if err != nil {
		return progress, err
	}
	if policy.ProposedLimit > 0 {
		if err := exchange.installPostgresReplicationWALPolicy(ctx, commands, progress, policy, confirmClaim); err != nil {
			return progress, err
		}
	}
	progress.Bridge = composehelper.PostgresReplicationPrivateBridgeSpec{
		Scope:          progress.Scope,
		Network:        topology.Network,
		Subnet:         topology.Subnet,
		Gateway:        topology.Gateway,
		SourceAddress:  topology.SourceAddress,
		StandbyAddress: topology.StandbyAddress,
	}
	create := nativePostgresBridgeInput{Spec: progress.Bridge, VerifyCandidateRevision: revision,
		Action: backingchange.PostgresReplicationBridgeCreate, Phase: nativePostgresBridgeFresh}
	progress.Created, err = exchange.runPostgresReplicationPrivateBridge(ctx, attempt, create, commands)
	if err != nil {
		return progress, err
	}
	attach := nativePostgresBridgeInput{
		Spec:                    progress.Bridge,
		VerifyCandidateRevision: revision,
		Created:                 &progress.Created.Acknowledgment,
		Action:                  backingchange.PostgresReplicationBridgeAttach,
		Phase:                   nativePostgresBridgeFresh,
	}
	progress.Attached, err = exchange.runPostgresReplicationPrivateBridge(ctx, attempt, attach, commands)
	if err != nil {
		return progress, err
	}
	attached := progress.Attached.Acknowledgment.Receipt.Attached
	if attached == nil {
		return progress, invalidNativePostgresCutover()
	}
	progress.Scope.Source.EndpointID, progress.Scope.Source.Address = attached.SourceEndpointID, topology.SourceAddress
	return progress, nil
}
