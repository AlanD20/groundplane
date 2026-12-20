package agent

import (
	"context"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	managedPostgresRollbackOriginalArtifactKind = "backing_change_managed_postgres_rollback_original_artifact"
	managedPostgresRollbackOriginalKind         = "backing_change_managed_postgres_rollback_original"
)

func (session *backingChangeSession) verifyManagedPostgresRollbackOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment,
) error {
	artifact, err := session.native.requestManagedPostgresRollbackOriginalArtifact(ctx, attempt, *saved)
	if err != nil {
		return err
	}
	readback, err := composehelper.VerifyManagedPostgresRollbackOriginal(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: *saved,
			VolumeRoot: session.volumeRoot,
		},
		artifact,
	)
	clear(artifact)
	if err != nil {
		return err
	}
	return session.native.reportManagedPostgresRollbackOriginal(
		ctx,
		attempt,
		saved,
		executionplan.ManagedPostgresRollbackOriginalObservation{
			FenceRevision: readback.FenceRevision, FenceProof: readback.FenceProof, OriginalImageID: readback.OriginalImageID,
			OriginalArtifactSHA256: readback.OriginalArtifactSHA256, Route: readback.Route, ObservedAt: readback.ObservedAt,
		},
	)
}

func (exchange *nativeExchange) requestManagedPostgresRollbackOriginalArtifact(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) ([]byte, error) {
	if saved.Fenced == nil || saved.OriginalVerified != nil || saved.FenceRevision != saved.CheckpointRevision ||
		!validNativeRollbackObservationTime(attempt, time.Now()) {
		return nil, invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackOriginalArtifactRequest(
		attempt,
		saved.FenceRevision,
		saved.FenceProof,
	)
	if err != nil {
		return nil, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalArtifactRequest{
				BackingChangeManagedPostgresRollbackOriginalArtifactRequest: request,
			},
		},
		request.GetAttempt(),
		managedPostgresRollbackOriginalArtifactKind,
		saved.FenceRevision,
		request,
	)
	if err != nil {
		return nil, err
	}
	delivery := response.GetBackingChangeManagedPostgresRollbackOriginalArtifactDelivery()
	defer executionplan.ClearManagedPostgresRollbackOriginalArtifactDelivery(delivery)
	artifact, err := executionplan.OpenManagedPostgresRollbackOriginalArtifactDelivery(delivery, request, saved)
	if err != nil {
		return nil, err
	}
	return slices.Clone(artifact), nil
}

func (exchange *nativeExchange) reportManagedPostgresRollbackOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved *executionplan.ManagedPostgresRollbackAssignment,
	observed executionplan.ManagedPostgresRollbackOriginalObservation,
) error {
	if saved.OriginalVerified != nil || !validNativeRollbackObservationTime(attempt, observed.ObservedAt) {
		return invalidNativeManagedPostgresRollback()
	}
	if err := executionplan.ValidateManagedPostgresRollbackOriginalObservation(attempt, *saved, observed); err != nil {
		return err
	}
	report, err := executionplan.EncodeManagedPostgresRollbackOriginalReport(attempt, observed)
	if err != nil {
		return err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackOriginalReport{
			BackingChangeManagedPostgresRollbackOriginalReport: report,
		}},
		report.GetAttempt(),
		managedPostgresRollbackOriginalKind,
		saved.FenceRevision,
		report,
	)
	if err != nil {
		return err
	}
	receipt, err := executionplan.OpenManagedPostgresRollbackOriginalAck(
		response.GetBackingChangeManagedPostgresRollbackOriginalAck(),
		report,
	)
	if err != nil || receipt.Revision <= saved.FenceRevision || receipt.Revision <= saved.ReadRevision ||
		receipt.Proof.ID != attempt.Input.ID {
		return invalidNativeManagedPostgresRollback()
	}
	saved.OriginalVerified, saved.OriginalVerificationRevision, saved.OriginalVerificationProof = &observed, receipt.Revision, receipt.Proof
	saved.CheckpointRevision, saved.ReadRevision = receipt.Revision, receipt.Revision
	return nil
}
