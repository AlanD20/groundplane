package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	backingChangePostgresDormantRecord = "backing_change_postgres_dormant_record"
	backingChangePostgresDormantLookup = "backing_change_postgres_dormant_lookup"
	backingChangePostgresVerify        = "backing_change_postgres_verify"
)

// LookupBackingChangePostgresDormant returns nil for explicit absence under
// the exact VerifyCandidate grant.
func (exchange *nativeExchange) LookupBackingChangePostgresDormant(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*agentpb.BackingChangeDormantCandidate, error) {
	return exchange.backingChangePostgresDormant(ctx, attempt, effect, revision, nil)
}

// RecordBackingChangePostgresDormant acknowledges the exact committed dormant generation.
func (exchange *nativeExchange) RecordBackingChangePostgresDormant(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation *agentpb.BackingChangeDormantCandidate,
) error {
	if observation == nil {
		return invalidBackingChangePostgresDormant()
	}
	_, err := exchange.backingChangePostgresDormant(ctx, attempt, effect, revision, observation)
	return err
}

func (exchange *nativeExchange) backingChangePostgresDormant(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, record *agentpb.BackingChangeDormantCandidate,
) (*agentpb.BackingChangeDormantCandidate, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangePostgresDormantRequest{Scope: scope}
	lookup := record == nil
	if lookup {
		request.Action = &agentpb.BackingChangePostgresDormantRequest_Lookup{Lookup: true}
	} else {
		record = proto.CloneOf(record)
		if err := validateGrantedPostgresDormantCandidate(record, effect); err != nil {
			return nil, err
		}
		request.Action = &agentpb.BackingChangePostgresDormantRequest_Record{Record: record}
	}
	kind, key, err := backingChangeProofResponseKey(lookup, revision, record,
		backingChangePostgresDormantLookup, backingChangePostgresDormantRecord)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresDormantRequest{
			BackingChangePostgresDormantRequest: request,
		}},
		scope.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return nil, err
	}
	observation := response.GetBackingChangePostgresDormantAck().GetObservation()
	if observation != nil {
		if err := validateGrantedPostgresDormantCandidate(observation, effect); err != nil {
			return nil, err
		}
	}
	return observation, nil
}

// VerifyBackingChangePostgresCandidate returns the committed VerifyCandidate
// receipt revision for the exact expected dormant generation.
func (exchange *nativeExchange) VerifyBackingChangePostgresCandidate(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, expected *agentpb.BackingChangeDormantCandidate,
) (int64, error) {
	return exchange.verifyBackingChangePostgresCandidate(ctx, attempt, effect, revision, 0, expected)
}

func (exchange *nativeExchange) verifyBackingChangePostgresCandidate(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision, placementRevision int64, expected *agentpb.BackingChangeDormantCandidate,
) (int64, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return 0, err
	}
	if placementRevision != 0 && placementRevision <= revision {
		return 0, invalidBackingChangePostgresDormant()
	}
	expected = proto.CloneOf(expected)
	if err := validateGrantedPostgresDormantCandidate(expected, effect); err != nil {
		return 0, err
	}
	kind, key, err := postgresVerifyResponseKey(revision, placementRevision, expected)
	if err != nil {
		return 0, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresVerifyRequest{
			BackingChangePostgresVerifyRequest: &agentpb.BackingChangePostgresVerifyRequest{
				Scope: scope, Expected: expected, ManagedPlacementRevision: placementRevision,
			},
		}},
		scope.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return 0, err
	}
	ack := response.GetBackingChangePostgresVerifyAck()
	if ack.GetManagedPlacementRevision() != placementRevision {
		return 0, invalidBackingChangePostgresDormant()
	}
	if err := validateGrantedPostgresDormantCandidate(ack.GetObservation(), effect); err != nil {
		return 0, err
	}
	return ack.GetReceiptRevision(), nil
}

func validateGrantedPostgresDormantCandidate(
	observation *agentpb.BackingChangeDormantCandidate,
	effect backingchange.Effect,
) error {
	candidate, err := executionplan.DecodeDormantBackingCandidate(observation)
	if err != nil {
		return err
	}
	if candidate.Input != effect.CandidateInput || candidate.DataVolumeID != effect.Target.VolumeID {
		return invalidBackingChangePostgresDormant()
	}
	return nil
}

func postgresDormantAckRoute(ack *agentpb.BackingChangePostgresDormantAck) (kind, key string, err error) {
	observation := ack.GetObservation()
	if observation == nil {
		if !ack.GetLookup() || ack.GetDormantRevision() != 0 {
			return "", "", invalidBackingChangePostgresDormant()
		}
	} else {
		if ack.GetDormantRevision() <= ack.GetGrantRevision() {
			return "", "", invalidBackingChangePostgresDormant()
		}
		if _, err := executionplan.DecodeDormantBackingCandidate(observation); err != nil {
			return "", "", err
		}
	}
	return backingChangeProofResponseKey(ack.GetLookup(), ack.GetGrantRevision(), observation,
		backingChangePostgresDormantLookup, backingChangePostgresDormantRecord)
}

func postgresVerifyAckRoute(ack *agentpb.BackingChangePostgresVerifyAck) (kind, key string, err error) {
	grant, placement := ack.GetGrantRevision(), ack.GetManagedPlacementRevision()
	if grant <= 0 || ack.GetReceiptRevision() <= grant ||
		placement != 0 && (placement <= grant || ack.GetReceiptRevision() <= placement) {
		return "", "", invalidBackingChangePostgresDormant()
	}
	if _, err := executionplan.DecodeDormantBackingCandidate(ack.GetObservation()); err != nil {
		return "", "", err
	}
	return postgresVerifyResponseKey(grant, placement, ack.GetObservation())
}

func postgresVerifyResponseKey(
	grant, placement int64,
	observation *agentpb.BackingChangeDormantCandidate,
) (string, string, error) {
	if placement == 0 {
		return backingChangeProofResponseKey(false, grant, observation, "", backingChangePostgresVerify)
	}
	proof := &agentpb.BackingChangePostgresVerifyRequest{Expected: observation, ManagedPlacementRevision: placement}
	return backingChangeProofResponseKey(false, grant, proof, "", backingChangePostgresVerify)
}

func invalidBackingChangePostgresDormant() error {
	return errs.New(errs.KindStateConflict, "postgres dormant candidate differs from its pending grant")
}
