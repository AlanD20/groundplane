package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	managedPostgresRollbackFenceGrantKind  = "backing_change_managed_postgres_rollback_fence_grant"
	managedPostgresRollbackFenceActionKind = "backing_change_managed_postgres_rollback_fence_action"
	managedPostgresRollbackFencedKind      = "backing_change_managed_postgres_rollback_fenced"
)

func (session *backingChangeSession) fenceManagedPostgresRollbackCurrent(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment,
) error {
	grant, err := session.native.requestManagedPostgresRollbackFenceGrant(ctx, attempt, *saved)
	if err != nil {
		return err
	}
	readback, err := composehelper.FenceManagedPostgresRollbackCandidate(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: *saved,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackFenceGrant(grant),
		func(ctx context.Context, action backingfence.Action, target backingfence.Target) (bool, error) {
			if target != saved.Current.Primary {
				return false, invalidNativeManagedPostgresRollback()
			}
			return session.native.admitManagedPostgresRollbackFenceAction(ctx, attempt, grant, action)
		},
	)
	if err != nil {
		return err
	}
	return session.native.reportManagedPostgresRollbackFenced(ctx, attempt, saved, grant, readback)
}

func (exchange *nativeExchange) requestManagedPostgresRollbackFenceGrant(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (executionplan.ManagedPostgresRollbackFenceAdmission, error) {
	var zero executionplan.ManagedPostgresRollbackFenceAdmission
	if saved.Preflight == nil || saved.PreflightRevision <= 0 || saved.Fenced != nil ||
		!validNativeRollbackObservationTime(attempt, time.Now()) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	progress, err := saved.Progress.Begin(saved.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.FenceCurrent {
		return zero, invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackFenceGrantRequest(attempt, saved.PreflightRevision)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceGrantRequest{
			BackingChangeManagedPostgresRollbackFenceGrantRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresRollbackFenceGrantKind,
		saved.PreflightRevision,
		request,
	)
	if err != nil {
		return zero, err
	}
	grant, err := executionplan.OpenManagedPostgresRollbackFenceGrant(
		response.GetBackingChangeManagedPostgresRollbackFenceGrant(),
		request,
		*progress.Pending,
	)
	if err != nil || !grant.Replay && grant.Revision <= saved.ReadRevision ||
		grant.AdmittedAt.Before(saved.Preflight.ObservedAt) ||
		grant.AdmittedAt.After(time.Now()) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	return grant, nil
}

func (exchange *nativeExchange) admitManagedPostgresRollbackFenceAction(
	ctx context.Context,
	attempt workexecution.Attempt,
	grant executionplan.ManagedPostgresRollbackFenceAdmission,
	action backingfence.Action,
) (bool, error) {
	if !validNativeRollbackObservationTime(attempt, time.Now()) {
		return false, invalidNativeManagedPostgresRollback()
	}
	var typed agentpb.BackingChangePostgresFenceAction
	switch action {
	case backingfence.DisableRestart:
		typed = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART
	case backingfence.RequestShutdown:
		typed = agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN
	default:
		return false, invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackFenceAction(
		attempt,
		executionplan.ManagedPostgresRollbackFenceAction{
			GrantRevision: grant.Revision, Effect: grant.Effect, Action: typed,
		},
	)
	if err != nil {
		return false, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFenceActionRequest{
			BackingChangeManagedPostgresRollbackFenceActionRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresRollbackFenceActionKind,
		grant.Revision,
		request,
	)
	if err != nil {
		return false, err
	}
	_, replay, err := executionplan.OpenManagedPostgresRollbackFenceActionAck(
		response.GetBackingChangeManagedPostgresRollbackFenceActionAck(),
		request,
	)
	return err == nil && !replay, err
}

func (exchange *nativeExchange) reportManagedPostgresRollbackFenced(ctx context.Context, attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment, grant executionplan.ManagedPostgresRollbackFenceAdmission,
	readback composehelper.ManagedPostgresRollbackFenceReadback,
) error {
	if !validNativeRollbackObservationTime(attempt, readback.ObservedAt) || readback.GrantRevision != grant.Revision {
		return invalidNativeManagedPostgresRollback()
	}
	original, err := nativePostgresRollbackFenced(readback.Original, readback.OriginalData)
	if err != nil || original != saved.OriginalFence {
		return invalidNativeManagedPostgresRollback()
	}
	candidate, err := nativePostgresRollbackFenced(readback.Candidate, readback.CandidateData)
	if err != nil {
		return invalidNativeManagedPostgresRollback()
	}
	candidate.StartedAt, candidate.FinishedAt = candidate.StartedAt.UTC(), candidate.FinishedAt.UTC()
	observation := executionplan.ManagedPostgresRollbackFencedObservation{GrantRevision: grant.Revision,
		PreflightEvidence: readback.PreflightEvidence, Original: original, Candidate: candidate, Route: readback.Route,
		ConfigSHA256: readback.ConfigSHA256, ObservedAt: readback.ObservedAt}
	if err := executionplan.ValidateManagedPostgresRollbackFencedObservation(attempt, *saved, grant, observation); err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackFencedReport(attempt, observation)
	if err != nil {
		return err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackFencedReport{
			BackingChangeManagedPostgresRollbackFencedReport: report,
		}},
		report.GetAttempt(),
		managedPostgresRollbackFencedKind,
		grant.Revision,
		report,
	)
	if err != nil {
		return err
	}
	receipt, err := executionplan.OpenManagedPostgresRollbackFencedAck(
		response.GetBackingChangeManagedPostgresRollbackFencedAck(),
		report,
	)
	if err != nil || receipt.Revision <= grant.Revision || receipt.Revision <= saved.ReadRevision ||
		receipt.Proof.ID != attempt.Input.ID {
		return invalidNativeManagedPostgresRollback()
	}
	saved.Fenced, saved.FenceRevision, saved.FenceProof = &observation, receipt.Revision, receipt.Proof
	saved.CheckpointRevision, saved.ReadRevision = receipt.Revision, receipt.Revision
	return nil
}
