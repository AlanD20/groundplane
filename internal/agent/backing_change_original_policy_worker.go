package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// All messages are scoped to the same recovery execution by workers.mu.
type interruptedPostgresOriginalPolicyExecution struct {
	request         *agentpb.BackingChangePostgresOriginalPolicyRequest
	grant           chan executionplan.InterruptedPostgresOriginalPolicyGrant
	receivedGrant   *executionplan.InterruptedPostgresOriginalPolicyGrant
	actionRevision  int64
	receiptRevision int64
	ack             chan struct{}
}

func isActivePostgresOriginalPolicy(name string) bool { return name != "" && name != "no" }

func newInterruptedPostgresOriginalPolicyExecution() *interruptedPostgresOriginalPolicyExecution {
	return &interruptedPostgresOriginalPolicyExecution{
		grant: make(chan executionplan.InterruptedPostgresOriginalPolicyGrant, 1),
		ack:   make(chan struct{}),
	}
}

func (workers *executionWorkers) reportInterruptedPostgresOriginalPolicy(
	ctx context.Context,
	session *backingChangeSession,
	job *interruptedPostgresOriginalRecoveryExecution,
	input composehelper.PostgresConsumedEnableOriginalPolicyInput,
	issued *executionplan.InterruptedPostgresOriginalPolicyGrant,
) error {
	policy, err := workers.observeOrRestorePostgresOriginalPolicy(ctx, session, job, input, issued)
	if err != nil {
		return err
	}
	if !policy.CandidateAbsent || policy.RunningRevision != input.RunningRevision ||
		policy.Original != input.Serving.Original ||
		policy.Policy != job.bound.Prior.Target.RestartPolicy {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	observation, err := executionplan.EncodeInterruptedPostgresOriginalPolicyRequest(
		job.scope,
		executionplan.InterruptedPostgresOriginalPolicyRequest{
			RunningRevision: policy.RunningRevision, Original: policy.Original, ObservedAt: policy.ObservedAt},
	)
	if err != nil {
		return err
	}
	report, err := executionplan.EncodeInterruptedPostgresOriginalPolicyReport(
		observation,
		policy.ActionRevision,
		policy.Policy,
	)
	if err != nil {
		return err
	}
	workers.mu.Lock()
	job.policy.actionRevision = policy.ActionRevision
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalPolicyReport{
		BackingChangePostgresOriginalPolicyReport: report}}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-job.policy.ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (workers *executionWorkers) observeOrRestorePostgresOriginalPolicy(
	ctx context.Context,
	session *backingChangeSession,
	job *interruptedPostgresOriginalRecoveryExecution,
	input composehelper.PostgresConsumedEnableOriginalPolicyInput,
	issued *executionplan.InterruptedPostgresOriginalPolicyGrant,
) (composehelper.PostgresConsumedEnableOriginalPolicyReadback, error) {
	if issued != nil {
		return composehelper.ObserveConsumedEnableOriginalPolicy(
			ctx,
			session.rollback,
			input,
			physicalPostgresOriginalPolicyGrant(*issued),
		)
	}
	var accepted executionplan.InterruptedPostgresOriginalPolicyGrant
	observed, err := composehelper.RestoreConsumedEnableOriginalPolicy(
		ctx,
		session.rollback,
		input,
		func(ctx context.Context, preflight composehelper.PostgresConsumedEnableOriginalPolicyObservation) (composehelper.PostgresConsumedEnableOriginalPolicyGrant, error) {
			if !preflight.CandidateAbsent || preflight.RunningRevision != input.RunningRevision ||
				preflight.Original != input.Serving.Original {
				return composehelper.PostgresConsumedEnableOriginalPolicyGrant{}, invalidInterruptedPostgresOriginalRecovery()
			}
			grant, err := workers.requestInterruptedPostgresOriginalPolicy(
				ctx,
				session,
				job,
				executionplan.InterruptedPostgresOriginalPolicyRequest{
					RunningRevision: preflight.RunningRevision, Original: preflight.Original, ObservedAt: preflight.ObservedAt,
				},
			)
			if err != nil {
				return composehelper.PostgresConsumedEnableOriginalPolicyGrant{}, err
			}
			accepted = grant
			return physicalPostgresOriginalPolicyGrant(grant), nil
		},
	)
	if err != nil && accepted.ReadbackOnly {
		return composehelper.ObserveConsumedEnableOriginalPolicy(
			ctx,
			session.rollback,
			input,
			physicalPostgresOriginalPolicyGrant(accepted),
		)
	}
	return observed, err
}

func physicalPostgresOriginalPolicyGrant(
	grant executionplan.InterruptedPostgresOriginalPolicyGrant,
) composehelper.PostgresConsumedEnableOriginalPolicyGrant {
	return composehelper.PostgresConsumedEnableOriginalPolicyGrant{RunningRevision: grant.Request.RunningRevision,
		Revision: grant.ActionRevision, Policy: grant.Policy, AdmittedAt: grant.GrantedAt, ExpiresAt: grant.ExpiresAt, Replay: grant.ReadbackOnly}
}

func (workers *executionWorkers) requestInterruptedPostgresOriginalPolicy(
	ctx context.Context,
	session *backingChangeSession,
	job *interruptedPostgresOriginalRecoveryExecution,
	preflight executionplan.InterruptedPostgresOriginalPolicyRequest,
) (executionplan.InterruptedPostgresOriginalPolicyGrant, error) {
	var zero executionplan.InterruptedPostgresOriginalPolicyGrant
	request, err := executionplan.EncodeInterruptedPostgresOriginalPolicyRequest(job.scope, preflight)
	if err != nil {
		return zero, err
	}
	workers.mu.Lock()
	policy := job.policy
	if policy.request != nil {
		workers.mu.Unlock()
		return zero, invalidInterruptedPostgresOriginalRecovery()
	}
	policy.request = request
	workers.mu.Unlock()
	select {
	case session.native.outgoing <- &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresOriginalPolicyRequest{
		BackingChangePostgresOriginalPolicyRequest: request}}:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	select {
	case grant := <-policy.grant:
		return grant, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalPolicyGrant(
	wire *agentpb.BackingChangePostgresOriginalPolicyGrant,
) error {
	workID := wire.GetAccepted().GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalPolicyGrant(wire, wire.GetAccepted(), workers.identity)
		return err
	}
	policy := job.policy
	if policy == nil {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	grant, err := executionplan.OpenInterruptedPostgresOriginalPolicyGrant(wire, policy.request, workers.identity)
	if err != nil {
		return err
	}
	if grant.Policy != job.bound.Prior.Target.RestartPolicy {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	if policy.receivedGrant != nil {
		previous := *policy.receivedGrant
		previous.ReadbackOnly = grant.ReadbackOnly
		if previous != grant {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return nil
	}
	policy.receivedGrant = &grant
	policy.grant <- grant
	return nil
}

func (workers *executionWorkers) acceptInterruptedPostgresOriginalPolicyAck(
	ack *agentpb.BackingChangePostgresOriginalPolicyAck,
) error {
	workID := ack.GetScope().GetForward().GetWorkItemId()
	workers.mu.Lock()
	defer workers.mu.Unlock()
	job := workers.active[workID].originalRecovery
	if job == nil {
		_, err := executionplan.OpenInterruptedPostgresOriginalPolicyAck(
			ack,
			ack.GetScope(),
			workers.identity,
			ack.GetActionRevision(),
		)
		return err
	}
	policy := job.policy
	if policy == nil {
		return invalidInterruptedPostgresOriginalRecovery()
	}
	revision, err := executionplan.OpenInterruptedPostgresOriginalPolicyAck(
		ack,
		job.scope,
		workers.identity,
		policy.actionRevision,
	)
	if err != nil {
		return err
	}
	if policy.receiptRevision != 0 {
		if policy.receiptRevision != revision {
			return invalidInterruptedPostgresOriginalRecovery()
		}
		return nil
	}
	policy.receiptRevision = revision
	close(policy.ack)
	return nil
}
