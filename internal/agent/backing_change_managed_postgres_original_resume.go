package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func openManagedPostgresOriginalNext(delivery executionplan.ManagedPostgresOriginalDelivery,
	ack *agentpb.BackingChangeManagedPostgresOriginalAck,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, executionplan.ManagedOriginalRecoveryResume, error) {
	next := ack.GetNext()
	if next == nil || !proto.Equal(delivery.Assignment, next.GetAssignment()) {
		return nil, executionplan.ManagedOriginalRecoveryResume{}, invalidManagedPostgresOriginalRecovery()
	}
	resume, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRecoveryResume](
		next.GetResume(),
	)
	return next, resume, err
}

func managedPostgresOriginalInput(delivery executionplan.ManagedPostgresOriginalDelivery,
	resume executionplan.ManagedOriginalRecoveryResume, startActor workexecution.Identity,
) (composehelper.ManagedPostgresRecoveryOriginalInput, error) {
	var zero composehelper.ManagedPostgresRecoveryOriginalInput
	scope, bound, adopted, private := delivery.Scope, delivery.Bound, resume.Retired.Observation, resume.Retired.Private
	if startActor.Validate() != nil || startActor.Executor != workexecution.Agent ||
		startActor.HostID != scope.Replacement.HostID ||
		startActor.Generation <= scope.Forward.Executor.Generation ||
		startActor != scope.Replacement && startActor.Generation >= scope.Replacement.Generation ||
		delivery.Bound.VerifiedPostgresCandidate == nil ||
		adopted.Candidate != *bound.VerifiedPostgresCandidate ||
		adopted.Fence != scope.Fence ||
		!adopted.CandidateAbsent ||
		!adopted.VolumeAbsent ||
		!adopted.DirectoryAbsent ||
		resume.Retired.CleanupRevision <= scope.PhaseRevision ||
		resume.RetiredRevision <= resume.Retired.CleanupRevision ||
		private.ForwardAttemptID != scope.Forward.ID ||
		private.CandidateGrantRevision != scope.CandidateGrantRevision ||
		private.CleanupGrantRevision != resume.Retired.CleanupRevision ||
		private.ObservedAt.Before(adopted.ObservedAt) {
		return zero, invalidManagedPostgresOriginalRecovery()
	}
	fence := managedPostgresOriginalFence(scope.Fence)
	return composehelper.ManagedPostgresRecoveryOriginalInput{
		Retirement: composehelper.FencedManagedPostgresDormantCleanupInput{
			ManagedPostgresDormantCleanupInput: composehelper.ManagedPostgresDormantCleanupInput{
				Bound: bound, Forward: scope.Forward, Replacement: startActor, VerifiedRevision: scope.VerifiedRevision,
				RuntimeInput: delivery.Assignment.GetRuntimeInput(),
			}, FenceRevision: scope.FenceRevision, PhaseRevision: scope.PhaseRevision, OriginalFence: fence,
			FenceShutdownAt: scope.FenceShutdownAt, FenceExpiresAt: scope.FenceExpiresAt,
		},
		Retired: composehelper.ManagedPostgresDormantCleanupReadback{
			ManagedPostgresDormantCleanupObservation: composehelper.ManagedPostgresDormantCleanupObservation{
				Candidate:       adopted.Candidate,
				CandidateAbsent: adopted.CandidateAbsent,
				VolumeAbsent:    adopted.VolumeAbsent,
				DirectoryAbsent: adopted.DirectoryAbsent,
				Original:        fence,
				EndpointEpoch:   adopted.EndpointEpoch,
				ConfigSHA256:    adopted.ConfigSHA256,
				ObservedAt:      adopted.ObservedAt,
			},
			VerifiedRevision: scope.VerifiedRevision, CleanupRevision: resume.Retired.CleanupRevision,
			FenceRevision: scope.FenceRevision, PhaseRevision: scope.PhaseRevision,
		}, RetiredRevision: resume.RetiredRevision, PrimaryArtifact: delivery.OriginalArtifact, Actor: scope.Replacement,
	}, nil
}

func managedPostgresOriginalStartGrant(scope executionplan.ManagedPostgresOriginalScope,
	wire executionplan.ManagedOriginalStartGrant, revision int64,
) composehelper.ManagedPostgresRecoveryOriginalGrant {
	preflight := wire.Preflight
	return composehelper.ManagedPostgresRecoveryOriginalGrant{
		Preflight: composehelper.ManagedPostgresRecoveryOriginalPreflight{
			RetiredRevision: preflight.RetiredRevision, ForwardAttemptID: scope.Forward.ID, Replacement: wire.AdmittedBy,
			FenceRevision: preflight.FenceRevision, PhaseRevision: preflight.PhaseRevision,
			OriginalFence: managedPostgresOriginalFence(
				preflight.Fence,
			), PrimaryStorage: preflight.Fence.Storage, ObservedAt: preflight.ObservedAt,
		}, Revision: revision, AdmittedAt: wire.AdmittedAt, ExpiresAt: wire.ExpiresAt, Replay: wire.Replay,
	}
}

func restartManagedPostgresOriginal(
	ctx context.Context,
	session *backingChangeSession,
	delivery executionplan.ManagedPostgresOriginalDelivery,
	resume executionplan.ManagedOriginalRecoveryResume,
	request requestManagedPostgresOriginal,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error) {
	scope, actor := delivery.Scope, delivery.Scope.Replacement
	if resume.Running != nil || resume.RunningRevision != 0 || resume.Policy != nil || resume.PolicyAction != 0 ||
		resume.PolicyRevision != 0 ||
		(resume.Start == nil) != (resume.StartRevision == 0) {
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	if resume.Start != nil {
		if !resume.Start.Replay || resume.Start.Preflight.Fence != scope.Fence {
			return nil, invalidManagedPostgresOriginalRecovery()
		}
		actor = resume.Start.AdmittedBy
	}
	input, err := managedPostgresOriginalInput(delivery, resume, actor)
	if err != nil {
		return nil, err
	}
	input.Retirement.VolumeRoot = session.volumeRoot
	var running composehelper.ManagedPostgresRecoveryOriginalReadback
	if resume.Start == nil {
		running, err = composehelper.StartManagedPostgresRecoveryOriginal(
			ctx,
			session.rollback,
			input,
			func(ctx context.Context, before composehelper.ManagedPostgresRecoveryOriginalPreflight) (composehelper.ManagedPostgresRecoveryOriginalGrant, error) {
				var zero composehelper.ManagedPostgresRecoveryOriginalGrant
				preflight := executionplan.ManagedOriginalStartPreflight{RetiredRevision: before.RetiredRevision,
					FenceRevision: before.FenceRevision, PhaseRevision: before.PhaseRevision, Fence: scope.Fence, ObservedAt: before.ObservedAt}
				ack, err := request(ctx, executionplan.ManagedPostgresOriginalStartGrant, preflight)
				if err != nil {
					return zero, err
				}
				grant, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalStartGrant](
					ack.GetBody(),
				)
				if err != nil || grant.Preflight != preflight || grant.AdmittedBy != scope.Replacement {
					return zero, invalidManagedPostgresOriginalRecovery()
				}
				resume.Start, resume.StartRevision = &grant, ack.GetRevision()
				return managedPostgresOriginalStartGrant(scope, grant, ack.GetRevision()), nil
			},
		)
	} else {
		running, err = composehelper.ObserveManagedPostgresRecoveryOriginal(ctx, session.rollback, input,
			managedPostgresOriginalStartGrant(scope, *resume.Start, resume.StartRevision))
	}
	if err != nil {
		return nil, err
	}
	report := executionplan.ManagedOriginalRunning(running)
	ack, err := request(ctx, executionplan.ManagedPostgresOriginalRunning, report)
	if err != nil {
		return nil, err
	}
	next, resumed, err := openManagedPostgresOriginalNext(delivery, ack)
	if err != nil || resumed.Running == nil || *resumed.Running != report ||
		resumed.RunningRevision != ack.GetRevision() ||
		ack.GetRevision() <= report.StartRevision ||
		!sameManagedPostgresOriginalStartResume(resume, resumed) {
		executionplan.ClearManagedPostgresOriginalDelivery(ack.GetNext())
		return nil, invalidManagedPostgresOriginalRecovery()
	}
	return next, nil
}

func sameManagedPostgresOriginalStartResume(previous, next executionplan.ManagedOriginalRecoveryResume) bool {
	if previous.Retired != next.Retired || previous.RetiredRevision != next.RetiredRevision ||
		previous.StartRevision != next.StartRevision ||
		previous.Start == nil ||
		next.Start == nil ||
		!next.Start.Replay {
		return false
	}
	start := *previous.Start
	start.Replay = true
	return start == *next.Start
}
