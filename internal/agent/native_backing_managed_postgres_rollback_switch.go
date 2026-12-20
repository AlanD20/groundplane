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
	managedPostgresRollbackSwitchKind         = "backing_change_managed_postgres_rollback_switch"
	managedPostgresRollbackSwitchDispatchKind = "backing_change_managed_postgres_rollback_switch_dispatch"
	managedPostgresRollbackSwitchedKind       = "backing_change_managed_postgres_rollback_switched"
)

func (session *backingChangeSession) switchManagedPostgresRollbackOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	snapshot *executionplan.ManagedPostgresRollbackAssignment,
) error {
	saved := *snapshot
	if saved.Started == nil || saved.Switched != nil || saved.StartedRevision != saved.CheckpointRevision ||
		!validNativeRollbackObservationTime(attempt, time.Now()) {
		return invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackSwitchRequest(
		attempt,
		saved.StartedRevision,
		saved.StartedProof,
	)
	if err != nil {
		return err
	}
	response, err := session.native.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchRequest{
			BackingChangeManagedPostgresRollbackSwitchRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresRollbackSwitchKind,
		saved.StartedRevision,
		request,
	)
	if err != nil {
		return err
	}
	wire := response.GetBackingChangeManagedPostgresRollbackSwitchGrant()
	defer executionplan.ClearManagedPostgresRollbackSwitchGrant(wire)
	grant, err := executionplan.OpenManagedPostgresRollbackSwitchGrant(wire, request, saved)
	if err != nil || !grant.Replay && grant.Revision <= saved.ReadRevision || grant.AdmittedAt.After(time.Now()) {
		return invalidNativeManagedPostgresRollback()
	}
	dispatchRev := grant.DispatchRevision
	readback, err := composehelper.SwitchManagedPostgresRollbackOriginal(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: saved,
			VolumeRoot: session.volumeRoot,
		},
		composehelper.ManagedPostgresRollbackOriginalSwitchGrant{
			Effect: grant.Effect, Revision: grant.Revision, DispatchRevision: dispatchRev,
			AdmittedAt: grant.AdmittedAt, OriginalArtifact: grant.OriginalArtifact,
		},
		func(ctx context.Context) (int64, bool, error) {
			revision, fresh, err := session.native.dispatchManagedPostgresRollbackSwitch(ctx, request, grant.Revision)
			if err != nil || dispatchRev != 0 || (fresh && revision <= saved.ReadRevision) {
				return 0, false, invalidNativeManagedPostgresRollback()
			}
			dispatchRev = revision
			return revision, fresh, nil
		},
	)
	executionplan.ClearManagedPostgresRollbackSwitchGrant(wire)
	if err != nil {
		return err
	}
	grant.OriginalArtifact, grant.DispatchRevision = nil, dispatchRev
	observed := executionplan.ManagedPostgresRollbackSwitchObservation(readback)
	if err := executionplan.ValidateManagedPostgresRollbackSwitchObservation(attempt, saved, grant, observed); err != nil {
		return err
	}
	receipt, err := session.native.reportManagedPostgresRollbackSwitch(ctx, attempt, saved, observed)
	if err != nil {
		return err
	}
	snapshot.Switched, snapshot.SwitchRevision, snapshot.SwitchProof = &observed, receipt.Revision, receipt.Proof
	snapshot.ReadRevision, snapshot.CheckpointRevision = receipt.Revision, receipt.Revision
	return nil
}

func (exchange *nativeExchange) dispatchManagedPostgresRollbackSwitch(ctx context.Context,
	reserved *agentpb.BackingChangeManagedPostgresRollbackSwitchRequest, grantRevision int64,
) (int64, bool, error) {
	request, err := executionplan.EncodeManagedPostgresRollbackSwitchDispatchRequest(reserved, grantRevision)
	if err != nil {
		return 0, false, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchDispatchRequest{
			BackingChangeManagedPostgresRollbackSwitchDispatchRequest: request,
		}},
		reserved.GetAttempt(),
		managedPostgresRollbackSwitchDispatchKind,
		grantRevision,
		request,
	)
	if err != nil {
		return 0, false, err
	}
	revision, replay, err := executionplan.OpenManagedPostgresRollbackSwitchDispatchAck(
		response.GetBackingChangeManagedPostgresRollbackSwitchDispatchAck(),
		request,
	)
	return revision, !replay && err == nil, err
}

func (exchange *nativeExchange) reportManagedPostgresRollbackSwitch(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
	observed executionplan.ManagedPostgresRollbackSwitchObservation,
) (executionplan.ManagedPostgresRollbackSwitchReceipt, error) {
	var zero executionplan.ManagedPostgresRollbackSwitchReceipt
	if !validNativeRollbackObservationTime(attempt, observed.ObservedAt) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	report, err := executionplan.EncodeManagedPostgresRollbackSwitchReport(attempt, observed)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackSwitchReport{
			BackingChangeManagedPostgresRollbackSwitchReport: report,
		}},
		report.GetAttempt(),
		managedPostgresRollbackSwitchedKind,
		observed.DispatchRevision,
		report,
	)
	if err != nil {
		return zero, err
	}
	receipt, err := executionplan.OpenManagedPostgresRollbackSwitchAck(
		response.GetBackingChangeManagedPostgresRollbackSwitchAck(),
		report,
	)
	if err != nil || receipt.Revision <= observed.DispatchRevision || receipt.Revision <= saved.ReadRevision ||
		receipt.Proof.ID != attempt.Input.ID || receipt.Proof == saved.FenceProof || receipt.Proof == saved.OriginalVerificationProof {
		return zero, invalidNativeManagedPostgresRollback()
	}
	return receipt, nil
}
