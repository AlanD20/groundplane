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

const backingChangePostgresRunning = "backing_change_postgres_running"

// ReportBackingChangePostgresRunning returns the committed proof and receipt
// revision for the exact enabled generation or Direct endpoint observation.
func (exchange *nativeExchange) ReportBackingChangePostgresRunning(
	ctx context.Context,
	attempt workexecution.Attempt,
	effect backingchange.Effect,
	grantRevision, dispatchRevision int64,
	started executionplan.StartedBackingPostgresCandidate,
	observedAt time.Time,
) (workexecution.Input, int64, error) {
	report, err := encodeNativePostgresRunningReport(
		ctx,
		attempt,
		effect,
		grantRevision,
		dispatchRevision,
		started,
		observedAt,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	kind, key, err := backingChangeProofResponseKey(false, grantRevision, report, "", backingChangePostgresRunning)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRunningReport{
			BackingChangePostgresRunningReport: report,
		}},
		report.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	ack := response.GetBackingChangePostgresRunningAck()
	return workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}, ack.GetReceiptRevision(), nil
}

func encodeNativePostgresRunningReport(ctx context.Context, attempt workexecution.Attempt, effect backingchange.Effect,
	grantRevision, dispatchRevision int64, started executionplan.StartedBackingPostgresCandidate, observedAt time.Time,
) (*agentpb.BackingChangePostgresRunningReport, error) {
	var step agentpb.BackingChangePostgresRunningStep
	var sequence uint64
	switch effect.Step {
	case backingchange.EnableCandidate:
		if dispatchRevision <= grantRevision {
			return nil, invalidNativePostgresRunning()
		}
		step, sequence = agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_ENABLED, 4
	case backingchange.SwitchEndpoint:
		if effect.EndpointEpoch != 0 || dispatchRevision != 0 {
			return nil, invalidNativePostgresRunning()
		}
		step, sequence = agentpb.BackingChangePostgresRunningStep_BACKING_CHANGE_POSTGRES_RUNNING_STEP_DIRECT_ENDPOINT, 5
	default:
		return nil, invalidNativePostgresRunning()
	}
	identity, err := postgresCandidateEnableAttempt(
		ctx,
		attempt,
		effect,
		effect.Step,
		sequence,
		grantRevision,
		started.Prepared,
	)
	if err != nil {
		return nil, err
	}
	if started.StartedAt.Before(*attempt.StartedAt) || observedAt.Before(started.StartedAt) ||
		observedAt.After(time.Now()) || !observedAt.Before(attempt.Deadline) {
		return nil, invalidNativePostgresRunning()
	}
	if err := started.Validate(); err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresRunningReport{
		Attempt: identity, GrantRevision: grantRevision, ObservedAtUnixNano: observedAt.UnixNano(),
		Started: executionplan.EncodeStartedBackingPostgresCandidate(
			started,
		), Step: step, DispatchRevision: dispatchRevision,
	}, nil
}

func postgresRunningAckRoute(ack *agentpb.BackingChangePostgresRunningAck) (kind, key string, err error) {
	report := ack.GetAccepted()
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if report == nil || ack.GetReceiptRevision() <= report.GetGrantRevision() ||
		ack.GetReceiptRevision() <= report.GetDispatchRevision() || proof.Validate() != nil {
		return "", "", invalidNativePostgresRunning()
	}
	if _, err := executionplan.DecodeStartedBackingPostgresCandidate(report.GetStarted()); err != nil {
		return "", "", err
	}
	return backingChangeProofResponseKey(false, report.GetGrantRevision(), report, "", backingChangePostgresRunning)
}

func invalidNativePostgresRunning() error {
	return errs.New(errs.KindStateConflict, "postgres running observation differs from its pending grant")
}
