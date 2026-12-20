package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func retireManagedPostgresOriginalCandidate(
	ctx context.Context,
	session *backingChangeSession,
	staging *backupruntime.Staging,
	delivery executionplan.ManagedPostgresOriginalDelivery,
	request requestManagedPostgresOriginal,
) (_ *agentpb.BackingChangeManagedPostgresOriginalDelivery, resultErr error) {
	bound, scope, assignment := delivery.Bound, delivery.Scope, delivery.Assignment
	// The exact Managed runtime has one PostgreSQL workload and pinned tools.
	services := bound.Runtime.GetCompose().GetServices()
	if len(services) != 1 || bound.VerifiedPostgresCandidate == nil || len(bound.Cutover.Receipts) < 2 {
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	postgres, err := pginstancebackup.NewRestoreExecutor(session.rollback, services[0].GetPostgresToolsImage())
	if err != nil {
		return nil, err
	}
	stages, err := instancestage.New()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := stages.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	verified := bound.Cutover.Receipts[0]
	authority := backupruntime.ManagedPostgresOriginalCandidateRetirement{
		InterruptedAdoptedPostgresCleanupDelivery: executionplan.InterruptedAdoptedPostgresCleanupDelivery{
			InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
				Forward: scope.Forward, Replacement: scope.Replacement, Plan: bound.Plan, CandidateGrant: verified.Effect,
				CandidateGrantRevision: scope.CandidateGrantRevision, Launch: delivery.PrivateLaunch, LaunchRevision: delivery.PrivateLaunchRevision,
				RestoreArtifact: assignment.GetRestoreArtifact(), RuntimeInput: assignment.GetRuntimeInput(),
			},
			Verified: verified, VerifiedRevision: scope.VerifiedRevision, Dormant: *bound.VerifiedPostgresCandidate, Shutdown: delivery.PrivateShutdown,
			PriorRuntime: assignment.GetPriorRuntimeInput(), ManagedEndpoint: bound.ManagedEndpoint, ManagedInput: bound.ManagedEndpointInput, Bound: bound,
		}, FenceRevision: scope.FenceRevision, PhaseRevision: scope.PhaseRevision, OriginalFence: managedPostgresOriginalFence(scope.Fence),
		FenceShutdownAt: scope.FenceShutdownAt, FenceExpiresAt: scope.FenceExpiresAt,
	}
	private, adopted, err := backupruntime.RetireInterruptedManagedPostgresOriginalCandidate(
		ctx,
		authority,
		session.volumeRoot,
		staging,
		stages,
		postgres,
		func(ctx context.Context, input composehelper.FencedManagedPostgresDormantCleanupInput) (composehelper.ManagedPostgresDormantCleanupReadback, error) {
			return composehelper.RemoveFencedManagedPostgresDormantCandidate(
				ctx,
				session.rollback,
				input,
				func(ctx context.Context, before composehelper.ManagedPostgresDormantCleanupObservation) (composehelper.ManagedPostgresDormantCleanupGrant, error) {
					var zero composehelper.ManagedPostgresDormantCleanupGrant
					ack, err := request(
						ctx,
						executionplan.ManagedPostgresOriginalRetireGrant,
						managedPostgresRetirementObservation(scope, before),
					)
					if err != nil {
						return zero, err
					}
					grant, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRetirementGrant](
						ack.GetBody(),
					)
					if err != nil {
						return zero, err
					}
					return composehelper.ManagedPostgresDormantCleanupGrant{VerifiedRevision: grant.VerifiedRevision,
						FenceRevision: grant.FenceRevision, PhaseRevision: grant.PhaseRevision, PriorCleanupRevision: grant.PriorCleanupRevision,
						Revision: ack.GetRevision(), AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.Replay}, nil
				},
			)
		},
	)
	if err != nil {
		return nil, err
	}
	requestBody := executionplan.ManagedOriginalRetired{CleanupRevision: adopted.CleanupRevision,
		Observation: managedPostgresRetirementObservation(
			scope,
			adopted.ManagedPostgresDormantCleanupObservation,
		), Private: private}
	ack, err := request(ctx, executionplan.ManagedPostgresOriginalRetired, requestBody)
	if err != nil {
		return nil, err
	}
	next, resumed, err := openManagedPostgresOriginalNext(delivery, ack)
	if err != nil || resumed.RetiredRevision != ack.GetRevision() || resumed.Retired != requestBody ||
		ack.GetRevision() <= adopted.CleanupRevision {
		executionplan.ClearManagedPostgresOriginalDelivery(ack.GetNext())
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	return next, nil
}

func managedPostgresOriginalFence(fence executionplan.PostgresRollbackFencedRuntime) backingfence.Observation {
	return backingfence.Observation{
		ContainerID:     fence.ContainerID,
		StartedAt:       fence.StartedAt,
		FinishedAt:      fence.FinishedAt,
		Status:          backingfence.Exited,
		RestartDisabled: true,
	}
}

func managedPostgresRetirementObservation(scope executionplan.ManagedPostgresOriginalScope,
	readback composehelper.ManagedPostgresDormantCleanupObservation,
) executionplan.ManagedOriginalRetirementObservation {
	return executionplan.ManagedOriginalRetirementObservation{Candidate: readback.Candidate,
		Fence: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: readback.Original.ContainerID,
			StartedAt:   readback.Original.StartedAt,
			FinishedAt:  readback.Original.FinishedAt,
			Storage:     scope.Fence.Storage,
		},
		CandidateAbsent: readback.CandidateAbsent, VolumeAbsent: readback.VolumeAbsent, DirectoryAbsent: readback.DirectoryAbsent,
		EndpointEpoch: readback.EndpointEpoch, ConfigSHA256: readback.ConfigSHA256, ObservedAt: readback.ObservedAt}
}
