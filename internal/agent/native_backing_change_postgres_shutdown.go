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
	backingChangePostgresShutdownRecord = "backing_change_postgres_shutdown_record"
	backingChangePostgresShutdownLookup = "backing_change_postgres_shutdown_lookup"
)

// LookupBackingChangePostgresShutdown returns nil for explicit absence under
// the exact VerifyCandidate grant.
func (exchange *nativeExchange) LookupBackingChangePostgresShutdown(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*agentpb.BackingChangePostgresShutdown, error) {
	return exchange.backingChangePostgresShutdown(ctx, attempt, effect, revision, nil)
}

// RecordBackingChangePostgresShutdown acknowledges the exact clean shutdown
// evidence committed before the candidate's storage can be moved.
func (exchange *nativeExchange) RecordBackingChangePostgresShutdown(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, shutdown *agentpb.BackingChangePostgresShutdown,
) error {
	if shutdown == nil {
		return invalidBackingChangePostgresShutdown()
	}
	_, err := exchange.backingChangePostgresShutdown(ctx, attempt, effect, revision, shutdown)
	return err
}

func (exchange *nativeExchange) backingChangePostgresShutdown(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, record *agentpb.BackingChangePostgresShutdown,
) (*agentpb.BackingChangePostgresShutdown, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangePostgresShutdownRequest{Scope: scope}
	lookup := record == nil
	if lookup {
		request.Action = &agentpb.BackingChangePostgresShutdownRequest_Lookup{Lookup: true}
	} else {
		record = proto.CloneOf(record)
		if _, err := executionplan.DecodePostgresShutdownObservation(record); err != nil {
			return nil, err
		}
		if !postgresShutdownWithinAttempt(record, attempt) {
			return nil, invalidBackingChangePostgresShutdown()
		}
		request.Action = &agentpb.BackingChangePostgresShutdownRequest_Record{Record: record}
	}
	kind, key, err := backingChangeProofResponseKey(lookup, revision, record,
		backingChangePostgresShutdownLookup, backingChangePostgresShutdownRecord)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresShutdownRequest{
			BackingChangePostgresShutdownRequest: request,
		}},
		scope.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return nil, err
	}
	shutdown := response.GetBackingChangePostgresShutdownAck().GetShutdown()
	if shutdown != nil && !postgresShutdownWithinAttempt(shutdown, attempt) {
		return nil, invalidBackingChangePostgresShutdown()
	}
	return shutdown, nil
}

func postgresShutdownWithinAttempt(
	shutdown *agentpb.BackingChangePostgresShutdown,
	attempt workexecution.Attempt,
) bool {
	started := time.Unix(0, shutdown.GetStartedAtUnixNano())
	finished := time.Unix(0, shutdown.GetFinishedAtUnixNano())
	return !started.Before(*attempt.StartedAt) && started.Before(finished) && finished.Before(attempt.Deadline)
}

func postgresShutdownAckRoute(ack *agentpb.BackingChangePostgresShutdownAck) (kind, key string, err error) {
	shutdown := ack.GetShutdown()
	if shutdown == nil {
		if !ack.GetLookup() || ack.GetShutdownRevision() != 0 {
			return "", "", invalidBackingChangePostgresShutdown()
		}
	} else {
		if ack.GetShutdownRevision() <= ack.GetGrantRevision() {
			return "", "", invalidBackingChangePostgresShutdown()
		}
		if _, err := executionplan.DecodePostgresShutdownObservation(shutdown); err != nil {
			return "", "", err
		}
	}
	return backingChangeProofResponseKey(ack.GetLookup(), ack.GetGrantRevision(), shutdown,
		backingChangePostgresShutdownLookup, backingChangePostgresShutdownRecord)
}

func invalidBackingChangePostgresShutdown() error {
	return errs.New(errs.KindStateConflict, "postgres shutdown observation differs from its pending grant")
}
