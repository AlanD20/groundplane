package agent

import (
	"context"
	"encoding/hex"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (session *backingChangeSession) runManagedPostgresProvision(ctx context.Context, attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision, assignment *agentpb.ManagedPostgresProvisionAssignment,
) (workexecution.Attempt, error) {
	var zero workexecution.Attempt
	if ctx == nil || assignment == nil || session == nil || session.native == nil || session.native.journal == nil ||
		session.rollback == nil ||
		session.materializer == nil ||
		session.volumeRoot != plan.VolumeRoot {
		return zero, invalidManagedPostgresProvisionAck()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	ack, err := session.native.StartAttempt(ctx, attempt)
	if err != nil {
		return zero, err
	}
	started, _, err := workexecution.DecodeAgentStartAck(ack, attempt)
	if err != nil {
		return zero, err
	}
	sequence := ack.GetCheckpointSequence()
	if sequence > managedPostgresDormantSequence+2*2 {
		return zero, invalidManagedPostgresProvisionAck()
	}
	attempt.StartedAt = &started
	pending, err := session.native.journal.BeginManagedPostgresProvision(ctx, attempt)
	if err != nil {
		return zero, err
	}
	if pending != nil {
		if failed := pending.GetBackingProvisionFailureRequest(); failed != nil {
			return session.deliverManagedPostgresProvisionFailure(ctx, attempt, plan, failed)
		}
		return session.completeManagedPostgresProvision(ctx, attempt, pending.GetBackingProvisionCompletionRequest())
	}
	request, err := session.executeManagedPostgresProvision(ctx, attempt, plan, assignment, sequence)
	if err != nil {
		return session.failManagedPostgresProvision(ctx, attempt, plan, err)
	}
	return session.completeManagedPostgresProvision(ctx, attempt, request)
}

func (session *backingChangeSession) executeManagedPostgresProvision(
	ctx context.Context,
	attempt workexecution.Attempt,
	plan backingprovision.ManagedPostgresProvision,
	assignment *agentpb.ManagedPostgresProvisionAssignment,
	sequence uint64,
) (*agentpb.BackingProvisionCompletionRequest, error) {
	wire := assignment.Plan
	storage, err := session.prepareManagedPostgresDirectories(ctx, attempt, wire)
	if err != nil {
		return nil, err
	}
	if err := session.materializeManagedPostgresBootstrap(ctx, attempt, plan, assignment.Configuration); err != nil {
		return nil, err
	}
	prepared, err := session.prepareManagedPostgresContainers(ctx, attempt, plan, wire, storage, sequence)
	if err != nil {
		return nil, err
	}
	primary, err := session.startManagedPostgresProvisionContainer(ctx, attempt, wire, prepared, nil)
	if err != nil {
		return nil, err
	}
	proxy, err := session.startManagedPostgresProvisionContainer(ctx, attempt, wire, prepared, &primary)
	if err != nil {
		return nil, err
	}
	installed, err := backupruntime.VerifyManagedPostgresProvisionedRuntime(
		ctx,
		session.volumeRoot,
		session.rollback,
		attempt.Executor,
		backupruntime.ManagedPostgresProvisionReadback{
			Attempt: attempt, Wire: wire, HeadRevision: assignment.OwnerHeadRevision, Prepared: prepared, Primary: primary, Proxy: proxy,
		},
	)
	if err != nil {
		return nil, managedPostgresLocalFailure(err)
	}
	defer clear(installed.EnvoyReadback)
	report, proof, err := backingprovision.EncodeManagedPostgresCompletion(
		installed.Topology,
		attempt.Input.ID,
		installed.EnvoyReadback,
	)
	if err != nil {
		return nil, err
	}
	if proof != installed.Proof {
		return nil, invalidManagedPostgresProvisionAck()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	digest, err := hex.DecodeString(proof.SHA256)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingProvisionCompletionRequest{
		Attempt: identity, Evidence: &agentpb.WorkInputReference{InputId: proof.ID, Sha256: digest}, ManagedPostgres: report,
	}, nil
}

func (session *backingChangeSession) startManagedPostgresProvisionContainer(
	ctx context.Context,
	attempt workexecution.Attempt,
	wire []byte,
	prepared composehelper.ManagedPostgresDormantPreparation,
	primary *composehelper.ManagedPostgresProvisionStarted,
) (composehelper.ManagedPostgresProvisionStarted, error) {
	var zero composehelper.ManagedPostgresProvisionStarted
	stage, target := backingprovision.ManagedStartPrimary, prepared.PrimaryContainer
	if primary != nil {
		stage, target = backingprovision.ManagedStartProxy, prepared.ProxyContainer
	}
	grant, err := session.native.admitManagedPostgresProvision(ctx, attempt, stage)
	if err != nil {
		return zero, err
	}
	action := composehelper.ManagedPostgresProvisionStartAction(stage)
	if recorded := grant.recorded; recorded != nil {
		if recorded.Object != target || recorded.StartedAt.Before(grant.admittedAt) ||
			recorded.StartedAt.After(recorded.ObservedAt) {
			return zero, invalidManagedPostgresProvisionAck()
		}
		return composehelper.ManagedPostgresProvisionStarted{
			Input: attempt.Input, AttemptID: attempt.ID, Action: action, ContainerID: target,
			Revision: recorded.GrantRevision, StartedAt: recorded.StartedAt, ObservedAt: recorded.ObservedAt,
		}, nil
	}
	started, err := composehelper.StartManagedPostgresProvisionContainer(
		ctx,
		session.rollback,
		session.volumeRoot,
		attempt,
		attempt.Executor,
		wire,
		prepared,
		primary,
		composehelper.ManagedPostgresProvisionStartGrant{
			Input: attempt.Input, AttemptID: attempt.ID, Action: action, ContainerID: target,
			Revision: grant.revision, AdmittedAt: grant.admittedAt, ReplayOnly: grant.replayOnly,
		},
	)
	if err != nil {
		return zero, managedPostgresLocalFailure(err)
	}
	if err := session.native.reportManagedPostgresProvision(ctx, attempt, backingprovision.ManagedPostgresObservation{
		Stage: stage, GrantRevision: started.Revision, Object: started.ContainerID, StartedAt: started.StartedAt, ObservedAt: started.ObservedAt,
	}); err != nil {
		return zero, err
	}
	return started, nil
}

func (session *backingChangeSession) completeManagedPostgresProvision(
	ctx context.Context,
	attempt workexecution.Attempt,
	request *agentpb.BackingProvisionCompletionRequest,
) (workexecution.Attempt, error) {
	if request.GetManagedPostgres() == nil {
		return workexecution.Attempt{}, invalidManagedPostgresProvisionAck()
	}
	ack, err := session.native.CompleteBackingProvision(ctx, request)
	if err != nil {
		return workexecution.Attempt{}, err
	}
	terminal, _, err := workreceipt.Terminal(
		&agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_BackingProvisionCompletionRequest{
				BackingProvisionCompletionRequest: request,
			},
		},
		&agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingProvisionCompletionAck{BackingProvisionCompletionAck: ack},
		},
		attempt,
	)
	return terminal, err
}
