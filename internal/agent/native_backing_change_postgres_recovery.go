package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	backingChangePostgresRecoveryRecord = "backing_change_postgres_recovery_record"
	backingChangePostgresRecoveryLookup = "backing_change_postgres_recovery_lookup"
)

// LookupBackingChangePostgresRecovery returns nil only for explicit absence
// of the recovery observation under the exact VerifyCandidate grant.
func (exchange *nativeExchange) LookupBackingChangePostgresRecovery(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*agentpb.BackingChangePostgresRecovery, error) {
	return exchange.backingChangePostgresRecovery(ctx, attempt, effect, revision, nil)
}

// RecordBackingChangePostgresRecovery acknowledges the exact observation
// committed before the isolated cluster is stopped for storage adoption.
func (exchange *nativeExchange) RecordBackingChangePostgresRecovery(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation *agentpb.BackingChangePostgresRecovery,
) error {
	if observation == nil {
		return invalidBackingChangePostgresRecovery()
	}
	_, err := exchange.backingChangePostgresRecovery(ctx, attempt, effect, revision, observation)
	return err
}

func (exchange *nativeExchange) backingChangePostgresRecovery(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, record *agentpb.BackingChangePostgresRecovery,
) (*agentpb.BackingChangePostgresRecovery, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangePostgresRecoveryRequest{Scope: scope}
	lookup := record == nil
	if lookup {
		request.Action = &agentpb.BackingChangePostgresRecoveryRequest_Lookup{Lookup: true}
	} else {
		record = proto.CloneOf(record)
		if _, err := executionplan.DecodePostgresRecoveryObservation(record); err != nil {
			return nil, err
		}
		if !postgresRecoveryStartedInAttempt(record, attempt) {
			return nil, invalidBackingChangePostgresRecovery()
		}
		request.Action = &agentpb.BackingChangePostgresRecoveryRequest_Record{Record: record}
	}
	kind, key, err := backingChangeProofResponseKey(lookup, revision, record,
		backingChangePostgresRecoveryLookup, backingChangePostgresRecoveryRecord)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRecoveryRequest{
			BackingChangePostgresRecoveryRequest: request,
		}},
		scope.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return nil, err
	}
	observation := response.GetBackingChangePostgresRecoveryAck().GetObservation()
	if observation != nil && !postgresRecoveryStartedInAttempt(observation, attempt) {
		return nil, invalidBackingChangePostgresRecovery()
	}
	return observation, nil
}

func postgresRecoveryStartedInAttempt(
	observation *agentpb.BackingChangePostgresRecovery,
	attempt workexecution.Attempt,
) bool {
	started := time.Unix(0, observation.GetStartedAtUnixNano())
	return !started.Before(*attempt.StartedAt) && started.Before(attempt.Deadline)
}

func postgresRecoveryAckRoute(ack *agentpb.BackingChangePostgresRecoveryAck) (kind, key string, err error) {
	observation := ack.GetObservation()
	if observation == nil {
		if !ack.GetLookup() || ack.GetRecoveryRevision() != 0 {
			return "", "", invalidBackingChangePostgresRecovery()
		}
	} else {
		if ack.GetRecoveryRevision() <= ack.GetGrantRevision() {
			return "", "", invalidBackingChangePostgresRecovery()
		}
		if _, err := executionplan.DecodePostgresRecoveryObservation(observation); err != nil {
			return "", "", err
		}
	}
	return backingChangeProofResponseKey(ack.GetLookup(), ack.GetGrantRevision(), observation,
		backingChangePostgresRecoveryLookup, backingChangePostgresRecoveryRecord)
}

func invalidBackingChangePostgresRecovery() error {
	return errs.New(errs.KindStateConflict, "postgres recovery observation differs from its pending grant")
}
