package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	backingChangePostgresFinalData = "backing_change_postgres_final_data"
	backingChangePostgresStart     = "backing_change_postgres_start"
)

// ReportBackingChangePostgresFinalData returns the committed proof and receipt
// revision for the exact fenced candidate and selected historical data.
func (exchange *nativeExchange) ReportBackingChangePostgresFinalData(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, plan backingchange.Plan, fence backingchange.Receipt,
	candidate executionplan.DormantBackingCandidate, observedAt time.Time,
) (workexecution.Input, int64, error) {
	identity, err := postgresCandidateEnableAttempt(
		ctx,
		attempt,
		effect,
		backingchange.VerifyFinalData,
		3,
		revision,
		candidate,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	planRef, err := plan.Reference()
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	prior := backingchange.RuntimeGeneration{VolumeID: plan.PriorVolume}
	if plan.PriorRuntime != nil {
		prior.Runtime = *plan.PriorRuntime
	}
	if planRef != attempt.Input || !plan.Operation.ReplacesFromRecoveryPoint() ||
		(plan.Mode != backingchange.Direct && plan.Mode != backingchange.Managed) ||
		plan.RestoreArtifact == nil || candidate.Input != plan.CandidateInput || fence.Effect.Plan != planRef ||
		fence.Effect.Step != backingchange.FenceOriginal || fence.Effect.Sequence != 2 || fence.Observed != prior ||
		fence.Effect.Target != prior || fence.Proof != effect.After || fence.FinalCommit != (workexecution.Input{}) ||
		effect.FinalCommit != (workexecution.Input{}) || observedAt.Before(*attempt.StartedAt) || observedAt.After(time.Now()) ||
		!observedAt.Before(attempt.Deadline) {
		return workexecution.Input{}, 0, invalidNativePostgresEnable()
	}
	request := &agentpb.BackingChangePostgresFinalDataRequest{
		Attempt: identity, GrantRevision: revision, ObservedAtUnixNano: observedAt.UnixNano(),
		Candidate:  executionplan.EncodeDormantBackingCandidate(candidate),
		ArtifactId: plan.RestoreArtifact.ID, ArtifactSha256: plan.RestoreArtifact.SHA256,
	}
	kind, key, err := backingChangeProofResponseKey(false, revision, request, "", backingChangePostgresFinalData)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresFinalDataRequest{
			BackingChangePostgresFinalDataRequest: request,
		}},
		identity,
		kind,
		key,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	ack := response.GetBackingChangePostgresFinalDataAck()
	return workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}, ack.GetReceiptRevision(), nil
}

type postgresStartAdmission struct {
	DispatchRevision int64
	AdmittedAt       time.Time
	Replay           bool
}

// AdmitBackingChangePostgresStart returns the original committed dispatch.
// Replay identifies an admitted dispatch that must be observed before any action.
func (exchange *nativeExchange) AdmitBackingChangePostgresStart(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, candidate executionplan.DormantBackingCandidate,
) (postgresStartAdmission, error) {
	var zero postgresStartAdmission
	identity, err := postgresCandidateEnableAttempt(
		ctx,
		attempt,
		effect,
		backingchange.EnableCandidate,
		4,
		revision,
		candidate,
	)
	if err != nil {
		return zero, err
	}
	request := &agentpb.BackingChangePostgresStartRequest{
		Attempt: identity, GrantRevision: revision, Candidate: executionplan.EncodeDormantBackingCandidate(candidate),
	}
	kind, key, err := backingChangeProofResponseKey(false, revision, request, "", backingChangePostgresStart)
	if err != nil {
		return zero, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresStartRequest{
			BackingChangePostgresStartRequest: request,
		}},
		identity,
		kind,
		key,
	)
	if err != nil {
		return zero, err
	}
	ack := response.GetBackingChangePostgresStartAck()
	admitted := time.Unix(0, ack.GetAdmittedAtUnixNano()).UTC()
	if admitted.Before(*attempt.StartedAt) || !admitted.Before(attempt.Deadline) {
		return zero, invalidNativePostgresEnable()
	}
	return postgresStartAdmission{
		DispatchRevision: ack.GetDispatchRevision(),
		AdmittedAt:       admitted,
		Replay:           ack.GetReplay(),
	}, nil
}

func postgresCandidateEnableAttempt(ctx context.Context, attempt workexecution.Attempt, effect backingchange.Effect,
	step backingchange.Step, sequence uint64, revision int64, candidate executionplan.DormantBackingCandidate,
) (*agentpb.WorkAttemptIdentity, error) {
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || revision <= 0 ||
		effect.Step != step || effect.Sequence != sequence || effect.Plan != attempt.Input || effect.After.Validate() != nil {
		return nil, invalidNativePostgresEnable()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	generation, err := candidate.Generation()
	if err != nil {
		return nil, err
	}
	if generation != effect.Target {
		return nil, invalidNativePostgresEnable()
	}
	return workexecution.EncodeAgentAttempt(attempt)
}

func postgresFinalDataAckRoute(ack *agentpb.BackingChangePostgresFinalDataAck) (kind, key string, err error) {
	request := ack.GetAccepted()
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if request == nil || ack.GetReceiptRevision() <= request.GetGrantRevision() || proof.Validate() != nil {
		return "", "", invalidNativePostgresEnable()
	}
	return backingChangeProofResponseKey(false, request.GetGrantRevision(), request, "", backingChangePostgresFinalData)
}

func postgresStartAckRoute(ack *agentpb.BackingChangePostgresStartAck) (kind, key string, err error) {
	request := ack.GetAdmitted()
	if request == nil || ack.GetDispatchRevision() <= request.GetGrantRevision() || ack.GetAdmittedAtUnixNano() <= 0 {
		return "", "", invalidNativePostgresEnable()
	}
	return backingChangeProofResponseKey(false, request.GetGrantRevision(), request, "", backingChangePostgresStart)
}

func invalidNativePostgresEnable() error {
	return errs.New(errs.KindStateConflict, "postgres candidate admission differs from its pending grant")
}
