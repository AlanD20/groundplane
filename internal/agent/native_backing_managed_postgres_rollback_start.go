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
	managedPostgresRollbackEnableKind  = "backing_change_managed_postgres_rollback_enable"
	managedPostgresRollbackStartedKind = "backing_change_managed_postgres_rollback_started"
)

func (session *backingChangeSession) startManagedPostgresRollbackOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	snapshot *executionplan.ManagedPostgresRollbackAssignment,
) error {
	saved := *snapshot
	grant, err := session.native.requestManagedPostgresRollbackEnable(ctx, attempt, saved)
	if err != nil {
		return err
	}
	defer clear(grant.OriginalArtifact)
	readback, err := composehelper.StartManagedPostgresRollbackOriginal(
		ctx,
		session.rollback,
		composehelper.ManagedPostgresRollbackFenceInput{
			Attempt:    attempt,
			Assignment: saved,
			VolumeRoot: session.volumeRoot,
		},
		grant.OriginalArtifact,
		composehelper.ManagedPostgresRollbackOriginalStartGrant{
			Effect: grant.Effect, Revision: grant.Revision, AdmittedAt: grant.AdmittedAt, Replay: grant.Replay,
		},
	)
	if err != nil {
		return err
	}
	started, err := managedPostgresRollbackStartedObservation(attempt, saved, grant, readback)
	clear(grant.OriginalArtifact)
	if err != nil {
		return err
	}
	receipt, err := session.native.reportManagedPostgresRollbackStarted(ctx, attempt, saved, started)
	if err != nil {
		return err
	}
	snapshot.Started, snapshot.StartedRevision, snapshot.StartedProof = &started, receipt.Revision, receipt.Proof
	snapshot.ReadRevision, snapshot.CheckpointRevision = receipt.Revision, receipt.Revision
	return nil
}

func (exchange *nativeExchange) requestManagedPostgresRollbackEnable(ctx context.Context, attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
) (executionplan.ManagedPostgresRollbackEnableAdmission, error) {
	var zero executionplan.ManagedPostgresRollbackEnableAdmission
	if saved.Fenced == nil || saved.OriginalVerified == nil || saved.Started != nil ||
		saved.OriginalVerificationRevision != saved.CheckpointRevision || !validNativeRollbackObservationTime(attempt, time.Now()) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	request, err := executionplan.EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		saved.OriginalVerificationRevision,
		saved.OriginalVerificationProof,
	)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackEnableRequest{
			BackingChangeManagedPostgresRollbackEnableRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresRollbackEnableKind,
		saved.OriginalVerificationRevision,
		request,
	)
	if err != nil {
		return zero, err
	}
	wire := response.GetBackingChangeManagedPostgresRollbackEnableGrant()
	defer executionplan.ClearManagedPostgresRollbackEnableGrant(wire)
	grant, err := executionplan.OpenManagedPostgresRollbackEnableGrant(wire, request, saved)
	if err != nil || !grant.Replay && grant.Revision <= saved.ReadRevision || grant.AdmittedAt.After(time.Now()) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	grant.OriginalArtifact = slices.Clone(grant.OriginalArtifact)
	return grant, nil
}

func managedPostgresRollbackStartedObservation(
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
	grant executionplan.ManagedPostgresRollbackEnableAdmission,
	readback composehelper.ManagedPostgresRollbackOriginalStartReadback,
) (executionplan.ManagedPostgresRollbackStartedObservation, error) {
	var zero executionplan.ManagedPostgresRollbackStartedObservation
	if saved.Fenced == nil || readback.GrantRevision != grant.Revision ||
		readback.ConfigSHA256 != saved.Current.ConfigSHA256 {
		return zero, invalidNativeManagedPostgresRollback()
	}
	candidate, err := nativePostgresRollbackFenced(readback.Fenced.Candidate, readback.Fenced.CandidateData)
	if err != nil {
		return zero, err
	}
	candidate.StartedAt, candidate.FinishedAt = candidate.StartedAt.UTC(), candidate.FinishedAt.UTC()
	topology := readback.OriginalTopology
	started := executionplan.ManagedPostgresRollbackStartedObservation{GrantRevision: grant.Revision,
		VerificationRevision: saved.OriginalVerificationRevision, VerificationProof: saved.OriginalVerificationProof,
		OriginalContainerID: topology.Primary.ContainerID, OriginalStartedAt: topology.Primary.StartedAt,
		OriginalEndpointID: topology.PrimaryEndpointID, OriginalStorage: topology.PrimaryStorage, Candidate: candidate,
		Route: readback.Route, ObservedAt: readback.ObservedAt}
	if err := executionplan.ValidateManagedPostgresRollbackStartedObservation(attempt, saved, grant, started); err != nil {
		return zero, err
	}
	return started, nil
}

func (exchange *nativeExchange) reportManagedPostgresRollbackStarted(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.ManagedPostgresRollbackAssignment,
	observed executionplan.ManagedPostgresRollbackStartedObservation,
) (executionplan.ManagedPostgresRollbackStartedReceipt, error) {
	var zero executionplan.ManagedPostgresRollbackStartedReceipt
	if saved.Started != nil || !validNativeRollbackObservationTime(attempt, observed.ObservedAt) {
		return zero, invalidNativeManagedPostgresRollback()
	}
	report, err := executionplan.EncodeManagedPostgresRollbackStartedReport(attempt, observed)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresRollbackStartedReport{
			BackingChangeManagedPostgresRollbackStartedReport: report,
		}},
		report.GetAttempt(),
		managedPostgresRollbackStartedKind,
		observed.GrantRevision,
		report,
	)
	if err != nil {
		return zero, err
	}
	receipt, err := executionplan.OpenManagedPostgresRollbackStartedAck(
		response.GetBackingChangeManagedPostgresRollbackStartedAck(),
		report,
	)
	if err != nil || receipt.Revision <= observed.GrantRevision || receipt.Revision <= saved.ReadRevision ||
		receipt.Proof.ID != attempt.Input.ID {
		return zero, invalidNativeManagedPostgresRollback()
	}
	return receipt, nil
}
