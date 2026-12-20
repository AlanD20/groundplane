package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (session *backingChangeSession) compensateManagedPostgresAdoption(ctx context.Context,
	input executionplan.ManagedPostgresAdoptionAssignment, attempt workexecution.Attempt, confirmClaim func() error,
) error {
	capture := input.Recovery
	plan, approved, err := executionplan.CaptureManagedPostgresAdoptionPlan(input.Plan, session.volumeRoot)
	defer clear(plan)
	if err != nil || approved != input.Approved {
		return invalidManagedPostgresAdoptionWorker()
	}
	boundary := capture.Boundary
	custody := composehelper.ManagedPostgresAdoptionCustodyInput{Attempt: capture.Forward, Approved: approved,
		Plan: plan, IncumbentArtifact: input.IncumbentArtifact, VolumeRoot: session.volumeRoot}
	runtime := composehelper.ManagedPostgresAdoptionRuntimeInput{Custody: custody,
		FenceReport: boundary.FenceReport, FenceEvidence: boundary.FenceEvidence, FenceRevision: boundary.FenceRevision,
		PrimaryArtifact: input.PrimaryArtifact, ProxyArtifact: input.ProxyArtifact,
		PrimaryReference: input.Primary, ProxyReference: input.Proxy, OwnerHeadRevision: input.OwnerHeadRevision,
	}
	compensation := composehelper.ManagedPostgresAdoptionCompensationInput{Runtime: runtime, Attempt: attempt,
		DisableGrant: boundary.Disable, ShutdownGrant: boundary.Shutdown, Boundary: boundary.Runtime,
		BoundaryRevision: capture.BoundaryRevision, BoundaryEvidence: capture.BoundaryEvidence, History: capture.History,
		ConfirmClaim: func(ctx context.Context, _ workexecution.Attempt) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return confirmClaim()
		}}
	observed, err := composehelper.CompensateManagedPostgresAdoption(
		ctx,
		session.rollback,
		compensation,
		func(ctx context.Context, action executionplan.ManagedPostgresAdoptionCompensationAction) (
			executionplan.ManagedPostgresAdoptionCompensationGrant, error,
		) {
			return session.native.admitManagedPostgresAdoptionCompensation(ctx, attempt, action)
		},
		func(ctx context.Context, report executionplan.ManagedPostgresAdoptionCompensationReport) (workexecution.Input, int64, error) {
			return session.native.recordManagedPostgresAdoptionCompensation(
				ctx,
				executionplan.ManagedPostgresAdoptionCompensationRequest{
					Attempt: attempt, Report: &report,
				},
			)
		},
	)
	if err != nil {
		return err
	}
	if err := confirmClaim(); err != nil {
		return err
	}
	proof := executionplan.ManagedPostgresAdoptionCompensated{ContainerID: observed.Original.ContainerID,
		StartedAt: observed.Original.StartedAt, RestartDisabled: observed.Original.RestartDisabled, Primary: observed.Primary,
		ConsumerDockerID: observed.ConsumerDockerID, ConsumerEndpointID: observed.ConsumerEndpointID,
		ConsumerIP: observed.ConsumerIP, StableAlias: observed.StableAlias, Revision: observed.Revision,
		Evidence: observed.Evidence, ObservedAt: observed.ObservedAt}
	_, _, err = session.native.recordManagedPostgresAdoptionCompensation(
		ctx,
		executionplan.ManagedPostgresAdoptionCompensationRequest{
			Attempt: attempt, Completed: &proof,
		},
	)
	return err
}

func (exchange *nativeExchange) admitManagedPostgresAdoptionCompensation(
	ctx context.Context,
	attempt workexecution.Attempt,
	action executionplan.ManagedPostgresAdoptionCompensationAction,
) (executionplan.ManagedPostgresAdoptionCompensationGrant, error) {
	var zero executionplan.ManagedPostgresAdoptionCompensationGrant
	request, err := executionplan.EncodeManagedPostgresAdoptionCompensationRequest(
		executionplan.ManagedPostgresAdoptionCompensationRequest{
			Attempt: attempt, Action: &action,
		},
	)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionRuntime(ctx, request)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenManagedPostgresAdoptionCompensationGrant(reply, request)
}

func (exchange *nativeExchange) recordManagedPostgresAdoptionCompensation(ctx context.Context,
	result executionplan.ManagedPostgresAdoptionCompensationRequest,
) (workexecution.Input, int64, error) {
	request, err := executionplan.EncodeManagedPostgresAdoptionCompensationRequest(result)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionRuntime(ctx, request)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	return executionplan.OpenManagedPostgresAdoptionCompensationReceipt(reply, request)
}
