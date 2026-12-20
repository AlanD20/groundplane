package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type managedOriginalRecoveryResult struct {
	receipt         ledger.PreparedReceipt
	minimumRevision int64
	retireGrant     *executionplan.ManagedOriginalRetirementGrant
	startGrant      *executionplan.ManagedOriginalStartGrant
	policyGrant     *executionplan.ManagedOriginalPolicyGrant
	next            bool
}

func (result managedOriginalRecoveryResult) acknowledgement(
	request *agentpb.BackingChangeManagedPostgresOriginalRequest,
	revision int64,
	next *agentpb.BackingChangeManagedPostgresOriginalDelivery,
) (*agentpb.BackingChangeManagedPostgresOriginalAck, error) {
	switch request.GetAction() {
	case executionplan.ManagedPostgresOriginalRetireGrant:
		return executionplan.EncodeManagedPostgresOriginalAck(request, revision, result.retireGrant, next)
	case executionplan.ManagedPostgresOriginalStartGrant:
		return executionplan.EncodeManagedPostgresOriginalAck(request, revision, result.startGrant, next)
	case executionplan.ManagedPostgresOriginalPolicyGrant:
		return executionplan.EncodeManagedPostgresOriginalAck(request, revision, result.policyGrant, next)
	default:
		return executionplan.EncodeManagedPostgresOriginalAck(request, revision, nil, next)
	}
}

func (owner *InstanceRestoreWork) prepareManagedPostgresOriginalRecoveryReport(
	ctx context.Context,
	ref ledger.AttemptRef,
	revision int64,
	scope executionplan.ManagedPostgresOriginalScope,
	request *agentpb.BackingChangeManagedPostgresOriginalRequest,
	at time.Time,
) (managedOriginalRecoveryResult, error) {
	var zero managedOriginalRecoveryResult
	switch request.GetAction() {
	case executionplan.ManagedPostgresOriginalRetireGrant:
		before, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRetirementObservation](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		observed := managedOriginalRecoveryRetirementObservation(before)
		grant, err := owner.changes.PrepareManagedPostgresOriginalRetirement(
			ctx,
			ref,
			revision,
			scope.Replacement,
			&observed,
			at,
		)
		return managedOriginalRecoveryResult{
			receipt:         ledger.PreparedReceipt{Change: grant.Change, ReplayRevision: grant.ReplayRevision},
			minimumRevision: scope.PhaseRevision,
			retireGrant: &executionplan.ManagedOriginalRetirementGrant{
				VerifiedRevision: grant.VerifiedRevision, FenceRevision: grant.FenceRevision, PhaseRevision: grant.PhaseRevision,
				PriorCleanupRevision: grant.PriorCleanupRevision, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
				Replay: grant.ReplayRevision > 0},
		}, err
	case executionplan.ManagedPostgresOriginalRetired:
		report, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRetired](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		prepared, err := owner.changes.PrepareManagedPostgresOriginalRetired(
			ctx,
			ref,
			revision,
			scope.Replacement,
			ledger.ManagedPostgresOriginalRetiredReport{
				CleanupRevision: report.CleanupRevision, Observation: managedOriginalRecoveryRetirementObservation(report.Observation), Private: report.Private,
			},
			at,
		)
		return managedOriginalRecoveryResult{
			receipt:         prepared,
			minimumRevision: report.CleanupRevision,
			next:            true,
		}, err
	case executionplan.ManagedPostgresOriginalStartGrant:
		before, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalStartPreflight](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		observed := ledger.ManagedPostgresOriginalRestartPreflight{
			RetiredRevision: before.RetiredRevision,
			FenceRevision:   before.FenceRevision,
			PhaseRevision:   before.PhaseRevision,
			Fenced:          managedOriginalRecoveryPresent(before.Fence),
			ObservedAt:      before.ObservedAt,
		}
		grant, err := owner.changes.PrepareManagedPostgresOriginalRestart(
			ctx,
			ref,
			revision,
			scope.Replacement,
			&observed,
			at,
		)
		return managedOriginalRecoveryResult{
			receipt:         ledger.PreparedReceipt{Change: grant.Change, ReplayRevision: grant.ReplayRevision},
			minimumRevision: grant.Preflight.RetiredRevision,
			startGrant: &executionplan.ManagedOriginalStartGrant{
				Preflight: executionplan.ManagedOriginalStartPreflight{
					RetiredRevision: grant.Preflight.RetiredRevision,
					FenceRevision:   grant.Preflight.FenceRevision,
					PhaseRevision:   grant.Preflight.PhaseRevision,
					Fence:           managedOriginalRecoveryFence(grant.Preflight.Fenced),
					ObservedAt:      grant.Preflight.ObservedAt,
				},
				AdmittedBy: grant.AdmittedBy, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.ReplayRevision > 0},
		}, err
	case executionplan.ManagedPostgresOriginalRunning:
		report, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalRunning](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		prepared, err := owner.changes.PrepareManagedPostgresOriginalRunning(ctx, ref, revision, scope.Replacement,
			ledger.ManagedPostgresOriginalRunningReport(report), at)
		return managedOriginalRecoveryResult{receipt: prepared, minimumRevision: report.StartRevision, next: true}, err
	case executionplan.ManagedPostgresOriginalPolicyGrant:
		before, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalPolicyObservation](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		observed := ledger.ManagedPostgresOriginalPolicyObservation(before)
		grant, err := owner.changes.PrepareManagedPostgresOriginalPolicy(
			ctx,
			ref,
			revision,
			scope.Replacement,
			&observed,
			at,
		)
		return managedOriginalRecoveryResult{
			receipt:         ledger.PreparedReceipt{Change: grant.Change, ReplayRevision: grant.ReplayRevision},
			minimumRevision: grant.RunningRevision,
			policyGrant: &executionplan.ManagedOriginalPolicyGrant{RunningRevision: grant.RunningRevision,
				RunningEvidence: grant.RunningEvidence, Policy: grant.Policy, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt,
				Replay: grant.ReplayRevision > 0},
		}, err
	case executionplan.ManagedPostgresOriginalPolicyReceipt:
		report, err := executionplan.DecodeManagedPostgresOriginalBody[executionplan.ManagedOriginalPolicyReport](
			request.GetBody(),
		)
		if err != nil {
			return zero, err
		}
		prepared, err := owner.changes.PrepareManagedPostgresOriginalPolicyReceipt(
			ctx,
			ref,
			revision,
			scope.Replacement,
			ledger.ManagedPostgresOriginalPolicyReport{
				ActionRevision: report.ActionRevision, Observed: ledger.ManagedPostgresOriginalPolicyObservation(report.Observed)},
			at,
		)
		return managedOriginalRecoveryResult{receipt: prepared, minimumRevision: report.ActionRevision, next: true}, err
	default:
		return zero, invalidBackingChangeCompletion()
	}
}

func managedOriginalRecoveryRetirementObservation(
	observed executionplan.ManagedOriginalRetirementObservation,
) ledger.ManagedPostgresOriginalRetirementObservation {
	return ledger.ManagedPostgresOriginalRetirementObservation{
		Candidate:       observed.Candidate,
		Fenced:          managedOriginalRecoveryPresent(observed.Fence),
		CandidateAbsent: observed.CandidateAbsent,
		VolumeAbsent:    observed.VolumeAbsent,
		DirectoryAbsent: observed.DirectoryAbsent,
		EndpointEpoch:   observed.EndpointEpoch,
		ConfigSHA256:    observed.ConfigSHA256,
		ObservedAt:      observed.ObservedAt,
	}
}
