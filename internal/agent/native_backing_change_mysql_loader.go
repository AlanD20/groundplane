package agent

import (
	"context"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	backingChangeMySQLLoaderRecord = "backing_change_mysql_loader_record"
	backingChangeMySQLLoaderLookup = "backing_change_mysql_loader_lookup"
)

// LookupBackingChangeMySQLLoader returns explicit absence or the original
// loader and stage recorded under the exact VerifyCandidate grant.
func (exchange *nativeExchange) LookupBackingChangeMySQLLoader(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*executionplan.MySQLLoaderObservation, error) {
	observed, _, err := exchange.backingChangeMySQLLoader(ctx, attempt, effect, revision, nil)
	return observed, err
}

// RecordBackingChangeMySQLLoader returns only after the Controller has
// acknowledged this exact pre-start observation.
func (exchange *nativeExchange) RecordBackingChangeMySQLLoader(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation executionplan.MySQLLoaderObservation,
) error {
	_, _, err := exchange.backingChangeMySQLLoader(ctx, attempt, effect, revision, &observation)
	return err
}

func (exchange *nativeExchange) backingChangeMySQLLoader(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation *executionplan.MySQLLoaderObservation,
) (*executionplan.MySQLLoaderObservation, int64, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, 0, err
	}
	if scope.GetEffectSequence() != 1 || attempt.FinishedAt != nil {
		return nil, 0, invalidBackingChangeMySQLLoader()
	}
	request := &agentpb.BackingChangeMySQLLoaderRequest{Scope: scope}
	var record *agentpb.BackingChangeMySQLLoaderObservation
	lookup := observation == nil
	if lookup {
		request.Action = &agentpb.BackingChangeMySQLLoaderRequest_Lookup{Lookup: true}
	} else {
		if !mySQLLoaderWithinAttempt(*observation, attempt) {
			return nil, 0, invalidBackingChangeMySQLLoader()
		}
		record, err = executionplan.EncodeMySQLLoaderObservation(*observation)
		if err != nil {
			return nil, 0, err
		}
		request.Action = &agentpb.BackingChangeMySQLLoaderRequest_Record{Record: record}
	}
	kind, key, err := backingChangeProofResponseKey(lookup, revision, record,
		backingChangeMySQLLoaderLookup, backingChangeMySQLLoaderRecord)
	if err != nil {
		return nil, 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlLoaderRequest{
			BackingChangeMysqlLoaderRequest: request,
		}},
		scope.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return nil, 0, err
	}
	ack := response.GetBackingChangeMysqlLoaderAck()
	wire := ack.GetObservation()
	if wire == nil {
		return nil, 0, nil
	}
	stored, err := executionplan.DecodeMySQLLoaderObservation(wire)
	if err != nil {
		return nil, 0, err
	}
	if !mySQLLoaderWithinAttempt(stored, attempt) {
		return nil, 0, invalidBackingChangeMySQLLoader()
	}
	return &stored, ack.GetLoaderRevision(), nil
}

func mySQLLoaderWithinAttempt(observed executionplan.MySQLLoaderObservation, attempt workexecution.Attempt) bool {
	started := time.Unix(0, observed.StartedAtUnixNano)
	return attempt.StartedAt != nil && !started.Before(*attempt.StartedAt) && started.Before(attempt.Deadline) &&
		observed.StageVolumeName == "gp-mysql-instance-"+strings.ToLower(attempt.ID)
}

func mySQLLoaderAckRoute(ack *agentpb.BackingChangeMySQLLoaderAck) (kind, key string, err error) {
	if ack.GetGrantRevision() <= 0 {
		return "", "", invalidBackingChangeMySQLLoader()
	}
	observation := ack.GetObservation()
	if observation == nil {
		if !ack.GetLookup() || ack.GetLoaderRevision() != 0 {
			return "", "", invalidBackingChangeMySQLLoader()
		}
	} else {
		if ack.GetLoaderRevision() <= ack.GetGrantRevision() {
			return "", "", invalidBackingChangeMySQLLoader()
		}
		if _, err := executionplan.DecodeMySQLLoaderObservation(observation); err != nil {
			return "", "", err
		}
	}
	return backingChangeProofResponseKey(ack.GetLookup(), ack.GetGrantRevision(), observation,
		backingChangeMySQLLoaderLookup, backingChangeMySQLLoaderRecord)
}

func invalidBackingChangeMySQLLoader() error {
	return errs.New(errs.KindStateConflict, "MySQL loader checkpoint differs from its pending grant or assigned stage")
}
