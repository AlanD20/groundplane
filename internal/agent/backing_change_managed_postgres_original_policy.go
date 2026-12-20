package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func restoreManagedPostgresOriginalPolicy(
	ctx context.Context,
	session *backingChangeSession,
	delivery executionplan.ManagedPostgresOriginalDelivery,
	resume executionplan.ManagedOriginalRecoveryResume,
	request requestManagedPostgresOriginal,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error) {
	scope := delivery.Scope
	publish := delivery.Stage == executionplan.ManagedPostgresOriginalPublishStage
	if resume.Start == nil || !resume.Start.Replay || resume.Start.Preflight.Fence != scope.Fence ||
		resume.Running == nil ||
		resume.RunningRevision <= resume.StartRevision ||
		(resume.Policy == nil) != (resume.PolicyAction == 0) ||
		resume.Policy != nil && (!resume.Policy.Replay || resume.PolicyAction <= resume.RunningRevision) ||
		publish && (resume.Policy == nil || resume.PolicyRevision <= resume.PolicyAction) ||
		!publish && resume.PolicyRevision != 0 {
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	original, err := managedPostgresOriginalInput(delivery, resume, resume.Start.AdmittedBy)
	if err != nil {
		return nil, err
	}
	original.Retirement.VolumeRoot = session.volumeRoot
	input := composehelper.ManagedPostgresRecoveryOriginalPolicyInput{Original: original,
		Start:           managedPostgresOriginalStartGrant(scope, *resume.Start, resume.StartRevision),
		Running:         composehelper.ManagedPostgresRecoveryOriginalReadback(*resume.Running),
		RunningRevision: resume.RunningRevision, Actor: scope.Replacement}
	readback, err := composehelper.RestoreManagedPostgresRecoveryOriginalPolicy(
		ctx,
		session.rollback,
		input,
		func(ctx context.Context, before composehelper.ManagedPostgresRecoveryOriginalPolicyObservation) (composehelper.ManagedPostgresRecoveryOriginalPolicyGrant, error) {
			var zero composehelper.ManagedPostgresRecoveryOriginalPolicyGrant
			if resume.Policy == nil {
				ack, err := request(
					ctx,
					executionplan.ManagedPostgresOriginalPolicyGrant,
					managedPostgresOriginalPolicyObservation(before),
				)
				if err != nil {
					return zero, err
				}
				grant, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalPolicyGrant](
					ack.GetBody(),
				)
				if err != nil {
					return zero, err
				}
				resume.Policy, resume.PolicyAction = &grant, ack.GetRevision()
			}
			grant := *resume.Policy
			return composehelper.ManagedPostgresRecoveryOriginalPolicyGrant{RunningRevision: grant.RunningRevision,
				Actor: scope.Replacement, RunningEvidence: grant.RunningEvidence, Revision: resume.PolicyAction,
				Policy: grant.Policy, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.Replay}, nil
		},
	)
	if err != nil {
		return nil, err
	}
	observed := managedPostgresOriginalPolicyObservation(readback.ManagedPostgresRecoveryOriginalPolicyObservation)
	if publish {
		if readback.ActionRevision != resume.PolicyAction {
			return nil, invalidManagedPostgresOriginalRecovery()
		}
		ack, err := request(ctx, executionplan.ManagedPostgresOriginalPublish,
			executionplan.ManagedOriginalPublishReport{PolicyRevision: resume.PolicyRevision, Observed: observed})
		if err != nil {
			return nil, err
		}
		if ack.GetRevision() <= resume.PolicyRevision {
			return nil, invalidManagedPostgresOriginalRecovery()
		}
		return nil, nil
	}
	ack, err := request(ctx, executionplan.ManagedPostgresOriginalPolicyReceipt,
		executionplan.ManagedOriginalPolicyReport{ActionRevision: readback.ActionRevision, Observed: observed})
	if err != nil {
		return nil, err
	}
	next, resumed, err := openManagedPostgresOriginalNext(delivery, ack)
	if err != nil || resumed.Running == nil || *resumed.Running != *resume.Running ||
		resumed.RunningRevision != resume.RunningRevision ||
		resumed.PolicyRevision != ack.GetRevision() ||
		ack.GetRevision() <= readback.ActionRevision ||
		resumed.PolicyAction != readback.ActionRevision ||
		!sameManagedPostgresOriginalStartResume(resume, resumed) ||
		!sameManagedPostgresOriginalPolicyGrant(resume.Policy, resumed.Policy) {
		executionplan.ClearManagedPostgresOriginalDelivery(ack.GetNext())
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	return next, nil
}

func managedPostgresOriginalPolicyObservation(
	readback composehelper.ManagedPostgresRecoveryOriginalPolicyObservation,
) executionplan.ManagedOriginalPolicyObservation {
	return executionplan.ManagedOriginalPolicyObservation{
		RunningRevision:     readback.RunningRevision,
		Topology:            readback.Topology,
		Evidence:            readback.Evidence,
		ServerVersion:       readback.ServerVersion,
		PostmasterStartedAt: readback.PostmasterStartedAt,
	}
}

func sameManagedPostgresOriginalPolicyGrant(previous, next *executionplan.ManagedOriginalPolicyGrant) bool {
	if previous == nil || next == nil || !next.Replay {
		return false
	}
	proof := *previous
	proof.Replay = true
	return proof == *next
}
