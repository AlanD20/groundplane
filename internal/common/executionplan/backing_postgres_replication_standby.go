package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationStandbyExchangeKind = "backing_change_postgres_replication_standby"

type PostgresReplicationStandbyRequest struct {
	VerifyCandidateRevision int64
	Launch                  *backingchange.PostgresReplicationStandbyLaunch
}

type PostgresReplicationStandbyAdmission struct {
	Launch     backingchange.PostgresReplicationStandbyLaunch
	Revision   int64
	RecordedAt time.Time
	Replay     bool
}

func EncodePostgresReplicationStandbyRequest(attempt workexecution.Attempt, request PostgresReplicationStandbyRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validPostgresReplicationStandbyRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyRequest{
		Attempt:                 identity,
		VerifyCandidateRevision: request.VerifyCandidateRevision,
		StartedAtUnixNano:       attempt.StartedAt.UnixNano(),
	}
	if request.Launch == nil {
		wire.Mode = &agentpb.BackingChangePostgresReplicationStandbyRequest_LaunchLookup{LaunchLookup: true}
		return wire, nil
	}
	raw, err := json.Marshal(request.Launch)
	if err != nil {
		return nil, err
	}
	wire.Mode = &agentpb.BackingChangePostgresReplicationStandbyRequest_Launch{Launch: raw}
	return wire, nil
}

func OpenPostgresReplicationStandbyRequest(
	wire *agentpb.BackingChangePostgresReplicationStandbyRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationStandbyRequest, error) {
	var zero PostgresReplicationStandbyRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if !openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationStandbyRequest{VerifyCandidateRevision: wire.GetVerifyCandidateRevision()}
	switch mode := wire.GetMode().(type) {
	case *agentpb.BackingChangePostgresReplicationStandbyRequest_LaunchLookup:
		if mode == nil || !mode.LaunchLookup {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationStandbyRequest_Launch:
		if mode == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Launch = new(backingchange.PostgresReplicationStandbyLaunch)
		if err := decodePostgresBridgeCanonical(mode.Launch, request.Launch); err != nil {
			return workexecution.Attempt{}, zero, err
		}
	default:
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if !validPostgresReplicationStandbyRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationStandbyRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationStandbyRequest,
) (string, error) {
	if wire.GetAttempt() == nil || wire.GetVerifyCandidateRevision() <= 0 || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func postgresReplicationStandbyWireDigest(wire proto.Message) (string, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func EncodePostgresReplicationStandbyReply(request *agentpb.BackingChangePostgresReplicationStandbyRequest,
	authenticated workexecution.Identity, admission PostgresReplicationStandbyAdmission,
) (*agentpb.BackingChangePostgresReplicationStandbyReply, error) {
	raw, err := json.Marshal(admission.Launch)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyReply{Accepted: proto.CloneOf(request), Launch: raw,
		Revision: admission.Revision, RecordedAtUnixNano: admission.RecordedAt.UnixNano(), Replay: admission.Replay}
	if _, err := OpenPostgresReplicationStandbyReply(wire, request, authenticated); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenPostgresReplicationStandbyReply(wire *agentpb.BackingChangePostgresReplicationStandbyReply,
	expected *agentpb.BackingChangePostgresReplicationStandbyRequest, authenticated workexecution.Identity,
) (PostgresReplicationStandbyAdmission, error) {
	var zero PostgresReplicationStandbyAdmission
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationStandbyRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	var launch backingchange.PostgresReplicationStandbyLaunch
	if err := decodePostgresBridgeCanonical(wire.GetLaunch(), &launch); err != nil {
		return zero, err
	}
	recorded := time.Unix(0, wire.GetRecordedAtUnixNano()).UTC()
	if !validPostgresReplicationStandbyLaunch(attempt, request.VerifyCandidateRevision, launch) ||
		!validPostgresBridgeWireInstant(recorded, launch.ObservedAt, attempt.Deadline) ||
		wire.GetRevision() <= launch.ProtectedAccessRevision ||
		request.Launch == nil && !wire.GetReplay() || request.Launch != nil && *request.Launch != launch {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationStandbyAdmission{
		Launch:     launch,
		Revision:   wire.GetRevision(),
		RecordedAt: recorded,
		Replay:     wire.GetReplay(),
	}, nil
}

func validPostgresReplicationStandbyRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyRequest,
) bool {
	return attempt.Direction == workexecution.Forward && attempt.StartedAt != nil && attempt.FinishedAt == nil &&
		validPostgresBridgeWireInstant(*attempt.StartedAt, attempt.AssignedAt, attempt.Deadline) &&
		request.VerifyCandidateRevision > 0 && (request.Launch == nil ||
		validPostgresReplicationStandbyLaunch(attempt, request.VerifyCandidateRevision, *request.Launch))
}

func openPostgresReplicationStandbyStartedAt(attempt *workexecution.Attempt, nanos int64) bool {
	started := time.Unix(0, nanos).UTC()
	if nanos <= 0 || !validPostgresBridgeWireInstant(started, attempt.AssignedAt, attempt.Deadline) {
		return false
	}
	attempt.StartedAt = &started
	return attempt.Validate() == nil
}

func validPostgresReplicationStandbyLaunch(
	attempt workexecution.Attempt,
	verifyRevision int64,
	launch backingchange.PostgresReplicationStandbyLaunch,
) bool {
	return validPostgresRollbackDigest(launch.ContainerID) && workloadimage.LocalIDValid(launch.ImageID) &&
		validPostgresRollbackDigest(launch.NetworkID) && launch.Address.Is4() && launch.Address.IsGlobalUnicast() &&
		validPostgresRollbackDigest(launch.ManifestSHA256) && launch.SeedReceiptRevision > verifyRevision &&
		launch.ProtectedAccessRevision > launch.SeedReceiptRevision &&
		validPostgresBridgeWireInstant(launch.ObservedAt, *attempt.StartedAt, attempt.Deadline)
}
