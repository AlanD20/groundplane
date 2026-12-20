package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	managedPostgresRollbackServingKind         = "backing_change_managed_postgres_rollback_serving"
	managedPostgresRollbackServingDispatchKind = "backing_change_managed_postgres_rollback_serving_dispatch"
	managedPostgresRollbackServedKind          = "backing_change_managed_postgres_rollback_served"
)

func (session *backingChangeSession) verifyManagedPostgresRollbackServing(
	ctx context.Context,
	attempt workexecution.Attempt,
	snapshot *executionplan.ManagedPostgresRollbackAssignment,
) error {
	saved := *snapshot
	if saved.Switched == nil || saved.Serving != nil || saved.SwitchRevision != saved.CheckpointRevision ||
		!validNativeRollbackObservationTime(attempt, time.Now()) {
		return invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackServingRequest(
		attempt,
		saved.SwitchRevision,
		saved.SwitchProof,
	)
	if err != nil {
		return err
	}
	response, err := session.native.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingRequest{
			BackingChangeManagedPostgresRollbackServingRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresRollbackServingKind,
		saved.SwitchRevision,
		request,
	)
	if err != nil {
		return err
	}
	wire := response.GetBackingChangeManagedPostgresRollbackServingGrant()
	defer executionplan.ClearManagedPostgresRollbackServingGrant(wire)
	grant, err := executionplan.OpenManagedPostgresRollbackServingGrant(wire, request, saved)
	if err != nil || !grant.Replay && grant.Revision <= saved.ReadRevision || grant.AdmittedAt.After(time.Now()) {
		return invalidNativeManagedPostgresRollback()
	}
	dispatchRev := grant.DispatchRevision
	readback, err := composehelper.RestoreManagedPostgresRollbackOriginalPolicy(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: saved,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackPolicyGrant{
			Effect: grant.Effect, Revision: grant.Revision, DispatchRevision: dispatchRev,
			AdmittedAt: grant.AdmittedAt, OriginalArtifact: grant.OriginalArtifact, Before: grant.Before,
		},
		func(ctx context.Context, before executionplan.ManagedPostgresRollbackServingReadback) (int64, bool, error) {
			if err := executionplan.ValidateManagedPostgresRollbackServingBefore(attempt, saved, grant, before); err != nil {
				return 0, false, err
			}
			revision, fresh, err := session.native.dispatchManagedPostgresRollbackServing(
				ctx,
				request,
				grant.Revision,
				before,
			)
			if err != nil {
				return 0, false, err
			}
			if dispatchRev != 0 || (fresh && revision <= saved.ReadRevision) {
				return 0, false, invalidNativeManagedPostgresRollback()
			}
			dispatchRev = revision
			return revision, fresh, nil
		},
	)
	executionplan.ClearManagedPostgresRollbackServingGrant(wire)
	if err != nil {
		return err
	}
	grant.OriginalArtifact, grant.DispatchRevision = nil, dispatchRev
	observed := readback.Observation
	if err := executionplan.ValidateManagedPostgresRollbackServingObservation(attempt, saved, grant, readback.Before, observed); err != nil {
		return err
	}
	receipt, err := session.native.reportManagedPostgresRollbackServing(ctx, attempt, saved, observed)
	if err != nil {
		return err
	}
	snapshot.Serving, snapshot.ServingRevision, snapshot.ServingProof = &observed, receipt.Revision, receipt.Proof
	snapshot.ReadRevision, snapshot.CheckpointRevision = receipt.Revision, receipt.Revision
	return nil
}

func (exchange *nativeExchange) dispatchManagedPostgresRollbackServing(ctx context.Context,
	reserved *agentpb.BackingChangeManagedPostgresRollbackServingRequest, grantRevision int64,
	before executionplan.ManagedPostgresRollbackServingReadback,
) (int64, bool, error) {
	request, err := executionplan.EncodeManagedPostgresRollbackServingDispatchRequest(reserved, grantRevision, before)
	if err != nil {
		return 0, false, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingDispatchRequest{
			BackingChangeManagedPostgresRollbackServingDispatchRequest: request,
		}},
		reserved.GetAttempt(),
		managedPostgresRollbackServingDispatchKind,
		grantRevision,
		request,
	)
	if err != nil {
		return 0, false, err
	}
	revision, replay, err := executionplan.OpenManagedPostgresRollbackServingDispatchAck(
		response.GetBackingChangeManagedPostgresRollbackServingDispatchAck(),
		request,
	)
	return revision, !replay && err == nil, err
}

func (exchange *nativeExchange) reportManagedPostgresRollbackServing(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
	observed executionplan.ManagedPostgresRollbackServingObservation,
) (executionplan.ManagedPostgresRollbackServingReceipt, error) {
	var zero executionplan.ManagedPostgresRollbackServingReceipt
	if !validNativeRollbackObservationTime(attempt, observed.Readback.ObservedAt) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	report, err := executionplan.EncodeManagedPostgresRollbackServingReport(attempt, observed)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackServingReport{
			BackingChangeManagedPostgresRollbackServingReport: report,
		}},
		report.GetServingRequest().GetAttempt(),
		managedPostgresRollbackServedKind,
		observed.DispatchRevision,
		report,
	)
	if err != nil {
		return zero, err
	}
	receipt, err := executionplan.OpenManagedPostgresRollbackServingAck(
		response.GetBackingChangeManagedPostgresRollbackServingAck(),
		report,
	)
	if err != nil || receipt.Revision <= observed.DispatchRevision || receipt.Revision <= saved.ReadRevision ||
		receipt.Proof.ID != attempt.Input.ID || receipt.Proof == saved.FenceProof || receipt.Proof == saved.OriginalVerificationProof ||
		receipt.Proof == saved.StartedProof || receipt.Proof == saved.SwitchProof {
		return zero, invalidNativeManagedPostgresRollback()
	}
	return receipt, nil
}
