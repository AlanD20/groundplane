package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) reportInterruptedPostgresOriginalRunning(
	ctx context.Context,
	session *backingChangeSession,
	inspection composehelper.PostgresConsumedEnableInspectionInput,
	job *interruptedPostgresOriginalRecoveryExecution,
	delivery executionplan.InterruptedPostgresOriginalRestartDelivery,
) error {
	retirement := delivery.Retirement
	observed := executionplan.InterruptedPostgresOriginalRecoveryObservation{
		Original:                inspection.Original,
		Candidate:               inspection.Candidate,
		CandidateNeverStarted:   true,
		CandidateEndpointAbsent: true,
		CandidateRestartPolicy:  retirement.CandidateRestartPolicy,
		ObservedAt:              retirement.ObservedAt,
	}
	input := composehelper.PostgresConsumedEnableOriginalInput{
		Retirement: composehelper.PostgresConsumedEnableRetirementInput{
			Inspection: inspection, Scope: job.boundScope, Observation: observed, InspectionRevision: retirement.InspectionRevision,
			CleanupRevision: retirement.RetirementRevision, CleanupAdmittedAt: retirement.GrantedAt, Replay: true,
		},
		Retired: delivery.Retired.Candidate, RetiredRevision: delivery.RetiredRevision, OriginalApplied: delivery.OriginalArtifact,
	}
	if policy := delivery.Policy; policy != nil {
		if job.policy == nil || delivery.Issued == nil {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return workers.reportInterruptedPostgresOriginalPolicy(
			ctx,
			session,
			job,
			composehelper.PostgresConsumedEnableOriginalPolicyInput{
				Original: input, Start: physicalPostgresOriginalRestartGrant(*delivery.Issued), Serving: physicalPostgresOriginalRunning(policy.Running),
				RunningRevision: policy.RunningRevision, RunningRecordedAt: policy.RunningRecordedAt,
			},
			policy.Issued,
		)
	}
	running, start, err := workers.observeOrRestartPostgresOriginal(ctx, session, input, job, delivery.Issued)
	if err != nil {
		return err
	}
	if !running.CandidateAbsent || !running.ServingPrimary {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	report, err := executionplan.EncodeInterruptedPostgresOriginalRunningReport(
		job.scope,
		executionplan.InterruptedPostgresOriginalRunning{
			RetiredRevision: running.RetiredRevision, StartRevision: running.StartRevision, Original: running.Original,
			StableAlias: running.StableAlias, NetworkName: running.NetworkName, ServerVersion: running.ServerVersion,
			PostmasterStartedAt: running.PostmasterStartedAt, ObservedAt: running.ObservedAt,
		},
	)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.startRevision = running.StartRevision
	job.runningObservedAt = running.ObservedAt
	job.awaitingRunningAck = true
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalRunningReport{
		BackingChangePostgresOriginalRunningReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.runningAck:
		if job.policy == nil {
			return nil
		}
		return workers.reportInterruptedPostgresOriginalPolicy(
			ctx,
			session,
			job,
			composehelper.PostgresConsumedEnableOriginalPolicyInput{
				Original: input, Start: physicalPostgresOriginalRestartGrant(start), Serving: running,
				RunningRevision: job.runningRevision, RunningRecordedAt: job.runningRecordedAt,
			},
			nil,
		)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) observeOrRestartPostgresOriginal(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresConsumedEnableOriginalInput,
	job *interruptedPostgresOriginalRecoveryExecution,
	issued *executionplan.InterruptedPostgresOriginalRestartGrant,
) (composehelper.PostgresConsumedEnableOriginalServing, executionplan.InterruptedPostgresOriginalRestartGrant, error) {
	if issued != nil {
		running, err := composehelper.ObserveConsumedEnableOriginal(
			ctx,
			session.rollback,
			input,
			physicalPostgresOriginalRestartGrant(*issued),
		)
		return running, *issued, err
	}
	var accepted executionplan.InterruptedPostgresOriginalRestartGrant
	running, err := composehelper.StartConsumedEnableOriginal(
		ctx,
		session.rollback,
		input,
		func(ctx context.Context, preflight composehelper.PostgresConsumedEnableOriginalPreflight) (composehelper.PostgresConsumedEnableOriginalGrant, error) {
			if !preflight.CandidateAbsent || preflight.RetiredRevision != input.RetiredRevision ||
				preflight.Original != input.Retirement.Inspection.Original {
				return composehelper.PostgresConsumedEnableOriginalGrant{}, invalidInterruptedPostgresOriginalRecovery()
			}
			grant, err := workers.requestInterruptedPostgresOriginalRestart(
				ctx,
				session,
				job,
				executionplan.InterruptedPostgresOriginalRestartRequest{
					RetiredRevision: preflight.RetiredRevision, Original: preflight.Original,
					OriginalArtifactSHA256: job.bound.Prior.AppliedArtifactSHA256, ObservedAt: preflight.ObservedAt,
				},
			)
			if err != nil {
				return composehelper.PostgresConsumedEnableOriginalGrant{}, err
			}
			accepted = grant
			return physicalPostgresOriginalRestartGrant(grant), nil
		},
	)
	// A stored grant can be echoed to the original request as readback-only.
	// The physical start refused its dispatch; observe that exact grant.
	if err != nil && accepted.ReadbackOnly {
		running, err = composehelper.ObserveConsumedEnableOriginal(
			ctx,
			session.rollback,
			input,
			physicalPostgresOriginalRestartGrant(accepted),
		)
	}
	return running, accepted, err
}

func physicalPostgresOriginalRunning(
	running executionplan.InterruptedPostgresOriginalRunning,
) composehelper.PostgresConsumedEnableOriginalServing {
	return composehelper.PostgresConsumedEnableOriginalServing{
		RetiredRevision:     running.RetiredRevision,
		StartRevision:       running.StartRevision,
		Original:            running.Original,
		StableAlias:         running.StableAlias,
		NetworkName:         running.NetworkName,
		ServerVersion:       running.ServerVersion,
		PostmasterStartedAt: running.PostmasterStartedAt,
		ObservedAt:          running.ObservedAt,
		CandidateAbsent:     true,
		ServingPrimary:      true,
	}
}

func physicalPostgresOriginalRestartGrant(
	grant executionplan.InterruptedPostgresOriginalRestartGrant,
) composehelper.PostgresConsumedEnableOriginalGrant {
	return composehelper.PostgresConsumedEnableOriginalGrant{
		Preflight: composehelper.PostgresConsumedEnableOriginalPreflight{RetiredRevision: grant.Request.RetiredRevision,
			Original: grant.Request.Original, CandidateAbsent: true, ObservedAt: grant.Request.ObservedAt},
		Revision: grant.StartRevision, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.ReadbackOnly,
	}
}

func (workers *executionWorkers) requestInterruptedPostgresOriginalRestart(
	ctx context.Context,
	session *backingChangeSession,
	job *interruptedPostgresOriginalRecoveryExecution,
	preflight executionplan.InterruptedPostgresOriginalRestartRequest,
) (executionplan.InterruptedPostgresOriginalRestartGrant, error) {
	var zero executionplan.InterruptedPostgresOriginalRestartGrant
	request, err := executionplan.EncodeInterruptedPostgresOriginalRestartRequest(job.scope, preflight)
	if err != nil {
		return zero, err
	}
	workers.mu.Lock()
	if job.restartRequest != nil {
		workers.mu.Unlock()
		return zero, invalidInterruptedPostgresOriginalRecovery()
	}
	job.restartRequest = request
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalRestartRequest{
		BackingChangePostgresOriginalRestartRequest: request}}:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	select {
	case grant := <-job.restartGrant:
		return grant, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalRestartGrant(
	wire *agentpb.BackingChangePostgresOriginalRestartGrant,
) error {
	workID := wire.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalRestartGrant(wire, wire.GetAccepted(), workers.identity)
		return err
	}
	grant, err := executionplan.OpenInterruptedPostgresOriginalRestartGrant(wire, job.restartRequest, workers.identity)
	if err != nil {
		return err
	}
	if job.receivedRestartGrant != nil {
		previous := *job.receivedRestartGrant
		previous.ReadbackOnly = grant.ReadbackOnly
		if previous != grant {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return nil
	}
	job.receivedRestartGrant = &grant
	job.restartGrant <- grant
	return nil
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalRunningAck(
	ack *agentpb.BackingChangePostgresOriginalRunningAck,
) error {
	workID := ack.GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalRunningAck(
			ack,
			ack.GetScope(),
			workers.identity,
			ack.GetStartRevision(),
		)
		return err
	}
	revision, err := executionplan.OpenInterruptedPostgresOriginalRunningAck(
		ack,
		job.scope,
		workers.identity,
		job.startRevision,
	)
	if err != nil {
		return err
	}
	recorded := time.Unix(0, ack.GetRunningRecordedAtUnixNano()).UTC()
	if job.policy != nil && (ack.GetRunningRecordedAtUnixNano() <= 0 || recorded.Before(job.runningObservedAt)) {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	if !job.awaitingRunningAck {
		if job.runningRevision != revision || !job.runningRecordedAt.Equal(recorded) {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return nil
	}
	job.runningRevision = revision
	job.runningRecordedAt = recorded
	job.awaitingRunningAck = false
	close(job.runningAck)
	return nil
}
