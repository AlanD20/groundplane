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

const backingChangePostgresServing = "backing_change_postgres_serving"

// ReportBackingChangePostgresServing returns the committed proof and receipt
// revision for the exact granted candidate and its observed PostgreSQL process.
func (exchange *nativeExchange) ReportBackingChangePostgresServing(
	ctx context.Context,
	attempt workexecution.Attempt,
	effect backingchange.Effect,
	revision int64,
	endpoint backingchange.Receipt,
	observation executionplan.PostgresServingObservation,
) (workexecution.Input, int64, error) {
	report, err := encodeNativePostgresServingReport(ctx, attempt, effect, revision, endpoint, observation)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	kind, key, err := backingChangeProofResponseKey(false, revision, report, "", backingChangePostgresServing)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresServingReport{
			BackingChangePostgresServingReport: report,
		}},
		report.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	ack := response.GetBackingChangePostgresServingAck()
	return workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}, ack.GetReceiptRevision(), nil
}

func encodeNativePostgresServingReport(ctx context.Context, attempt workexecution.Attempt, effect backingchange.Effect,
	revision int64, endpoint backingchange.Receipt, observation executionplan.PostgresServingObservation,
) (*agentpb.BackingChangePostgresServingReport, error) {
	identity, err := postgresCandidateEnableAttempt(
		ctx,
		attempt,
		effect,
		backingchange.VerifyServing,
		6,
		revision,
		observation.Candidate.Prepared,
	)
	if err != nil {
		return nil, err
	}
	if endpoint.Effect.Step != backingchange.SwitchEndpoint || endpoint.Effect.Sequence != 5 ||
		endpoint.Effect.Plan != effect.Plan || endpoint.Proof != effect.After || endpoint.Effect.Target != effect.Target ||
		endpoint.Observed != effect.Target || endpoint.Effect.EndpointEpoch != effect.EndpointEpoch || endpoint.ObservedEndpointEpoch != effect.EndpointEpoch ||
		observation.Candidate.StartedAt.Before(*attempt.StartedAt) || observation.ObservedAt.After(time.Now()) ||
		!observation.ObservedAt.Before(attempt.Deadline) {
		return nil, invalidNativePostgresServing()
	}
	if err := observation.Validate(); err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresServingReport{
		Attempt: identity, GrantRevision: revision, Started: executionplan.EncodeStartedBackingPostgresCandidate(observation.Candidate),
		ServerVersion: observation.ServerVersion, PostmasterStartedAtUnixNano: observation.PostmasterStartedAt.UnixNano(),
		ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
	}, nil
}

func postgresServingAckRoute(ack *agentpb.BackingChangePostgresServingAck) (kind, key string, err error) {
	report := ack.GetAccepted()
	proof := workexecution.Input{ID: ack.GetProofId(), SHA256: ack.GetProofSha256()}
	if report == nil || ack.GetReceiptRevision() <= report.GetGrantRevision() || proof.Validate() != nil {
		return "", "", invalidNativePostgresServing()
	}
	started, err := executionplan.DecodeStartedBackingPostgresCandidate(report.GetStarted())
	if err != nil {
		return "", "", err
	}
	observation := executionplan.PostgresServingObservation{
		Candidate:           started,
		ServerVersion:       report.GetServerVersion(),
		PostmasterStartedAt: time.Unix(0, report.GetPostmasterStartedAtUnixNano()).UTC(),
		ObservedAt:          time.Unix(0, report.GetObservedAtUnixNano()).UTC(),
	}
	if err := observation.Validate(); err != nil {
		return "", "", err
	}
	return backingChangeProofResponseKey(false, report.GetGrantRevision(), report, "", backingChangePostgresServing)
}

func invalidNativePostgresServing() error {
	return errs.New(errs.KindStateConflict, "postgres serving observation differs from its pending grant")
}
