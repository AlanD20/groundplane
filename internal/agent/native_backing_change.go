package agent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const backingChangeGrantKind = "backing_change_grant"

const (
	backingChangeLaunchRecord = "backing_change_launch_record"
	backingChangeLaunchLookup = "backing_change_launch_lookup"
)

// BackingChangeGrant asks for the next exact effect after the normal Start.
// A replay carries the original committed revision for observation before acting.
func (exchange *nativeExchange) BackingChangeGrant(
	ctx context.Context, attempt workexecution.Attempt, expected backingchange.Effect,
) (int64, bool, error) {
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		expected.Sequence == 0 || expected.Plan != attempt.Input {
		return 0, false, errs.New(
			errs.KindStateConflict,
			"Backing Service grant requires an exact started forward effect",
		)
	}
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return 0, false, err
	}
	effect, err := json.Marshal(expected)
	if err != nil {
		return 0, false, errs.Wrap(errs.KindInternal, err)
	}
	message := &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeGrantRequest{
		BackingChangeGrantRequest: &agentpb.BackingChangeGrantRequest{
			Attempt:        identity,
			EffectSequence: expected.Sequence,
		},
	}}
	response, err := exchange.request(ctx, message, identity, backingChangeGrantKind, string(effect))
	if err != nil {
		return 0, false, err
	}
	return executionplan.OpenBackingChangeEffectGrant(response.GetBackingChangeEffectGrant(), attempt, expected)
}

// LookupBackingChangeLaunch returns nil only for the Controller's explicit
// acknowledgement of absence for the pending candidate grant.
func (exchange *nativeExchange) LookupBackingChangeLaunch(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*agentpb.BackingChangeCandidateLaunch, error) {
	ack, err := exchange.backingChangeLaunch(ctx, attempt, effect, revision, nil)
	return ack.GetLaunch(), err
}

// RecordBackingChangeLaunch acknowledges only the exact committed candidate.
func (exchange *nativeExchange) RecordBackingChangeLaunch(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, launch *agentpb.BackingChangeCandidateLaunch,
) error {
	if launch == nil {
		return invalidBackingChangeLaunch()
	}
	_, err := exchange.backingChangeLaunch(ctx, attempt, effect, revision, launch)
	return err
}

func (exchange *nativeExchange) backingChangeLaunch(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, record *agentpb.BackingChangeCandidateLaunch,
) (*agentpb.BackingChangeLaunchAck, error) {
	request, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	lookup := record == nil
	if !lookup {
		request.Action = &agentpb.BackingChangeLaunchRequest_Record{Record: proto.CloneOf(record)}
	}
	kind, key, err := backingChangeLaunchResponseKey(lookup, effect.Sequence, revision, request.GetRecord())
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeLaunchRequest{
			BackingChangeLaunchRequest: request,
		}},
		request.GetAttempt(),
		kind,
		key,
	)
	if err != nil {
		return nil, err
	}
	return response.GetBackingChangeLaunchAck(), nil
}

func backingChangeCandidateScope(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64,
) (*agentpb.BackingChangeLaunchRequest, error) {
	if ctx == nil || attempt.Direction != workexecution.Forward || attempt.StartedAt == nil ||
		effect.Step != backingchange.VerifyCandidate || effect.Plan != attempt.Input || effect.Sequence == 0 || revision <= 0 {
		return nil, invalidBackingChangeLaunch()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeLaunchRequest{
		Attempt: identity, EffectSequence: effect.Sequence, GrantRevision: revision,
		Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true},
	}, nil
}

func backingChangeLaunchResponseKey(
	lookup bool,
	sequence uint64,
	revision int64,
	launch *agentpb.BackingChangeCandidateLaunch,
) (
	kind, key string, err error,
) {
	if lookup {
		return backingChangeLaunchLookup, fmt.Sprintf("%d/%d", sequence, revision), nil
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(launch)
	if err != nil {
		return "", "", invalidBackingChangeLaunch()
	}
	return backingChangeLaunchRecord, fmt.Sprintf("%d/%d/%s", sequence, revision, encoded), nil
}

func invalidBackingChangeLaunch() error {
	return errs.New(errs.KindStateConflict, "backing service candidate launch differs from its pending grant")
}

func backingChangeProofResponseKey(lookup bool, revision int64, proof proto.Message, lookupKind, recordKind string) (
	kind, key string, err error,
) {
	if lookup {
		return lookupKind, strconv.FormatInt(revision, 10), nil
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(proof)
	if err != nil {
		return "", "", errs.New(
			errs.KindStateConflict,
			"backing service observation cannot be encoded for proof matching",
		)
	}
	return recordKind, fmt.Sprintf("%d/%x", revision, sha256.Sum256(encoded)), nil
}
