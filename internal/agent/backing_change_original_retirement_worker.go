package agent

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) reportInterruptedPostgresOriginalRetirement(
	ctx context.Context,
	session *backingChangeSession,
	inspection composehelper.PostgresConsumedEnableInspectionInput,
	job *interruptedPostgresOriginalRecoveryExecution,
	grant executionplan.InterruptedPostgresOriginalRetirementGrant,
) error {
	observed := executionplan.InterruptedPostgresOriginalRecoveryObservation{
		Original:                inspection.Original,
		Candidate:               inspection.Candidate,
		CandidateNeverStarted:   true,
		CandidateEndpointAbsent: true,
		CandidateRestartPolicy:  grant.CandidateRestartPolicy,
		ObservedAt:              grant.ObservedAt,
	}
	candidate, err := composehelper.RetirePostgresConsumedEnableCandidate(
		ctx,
		session.rollback,
		composehelper.PostgresConsumedEnableRetirementInput{
			Inspection: inspection, Scope: job.boundScope, Observation: observed, InspectionRevision: grant.InspectionRevision,
			CleanupRevision: grant.RetirementRevision, CleanupAdmittedAt: grant.GrantedAt, Replay: !grant.Dispatch,
		},
	)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeInterruptedPostgresOriginalRetiredReport(job.scope, grant,
		executionplan.InterruptedPostgresOriginalRetired{Original: observed.Original, Candidate: candidate})
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.retiredCandidate = candidate
	job.awaitingRetiredAck = true
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalRetiredReport{
		BackingChangePostgresOriginalRetiredReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.retiredAck:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalRetiredAck(
	ack *agentpb.BackingChangePostgresOriginalRetiredAck,
) error {
	workID := ack.GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalRetiredAck(
			ack,
			ack.GetScope(),
			workers.identity,
			ack.GetRetirementRevision(),
		)
		return err
	}
	if job.retirement == nil {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	revision, err := executionplan.OpenInterruptedPostgresOriginalRetiredAck(
		ack,
		job.scope,
		workers.identity,
		job.retirement.RetirementRevision,
	)
	if err != nil {
		return err
	}
	if !job.awaitingRetiredAck {
		select {
		case <-job.retiredAck:
			if job.retiredRevision == revision {
				return nil
			}
		default:
		}
		return invalidInterruptedPostgresOriginalRecovery()
	}
	if delivery := ack.GetRestart(); delivery != nil {
		restart, err := executionplan.OpenInterruptedPostgresOriginalRestartDelivery(
			delivery,
			job.scope,
			job.bound,
			job.original,
			workers.identity,
		)
		if err != nil {
			return err
		}
		if restart.RetiredRevision != revision || restart.Retired.Candidate != job.retiredCandidate ||
			!sameInterruptedPostgresOriginalRetirement(restart.Retirement, *job.retirement) {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		restart.OriginalArtifact = slices.Clone(restart.OriginalArtifact)
		job.restart = &restart
	}
	job.retiredRevision = revision
	job.awaitingRetiredAck = false
	close(job.retiredAck)
	return nil
}
