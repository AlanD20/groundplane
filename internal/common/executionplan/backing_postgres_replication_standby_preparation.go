package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationStandbyPreparationExchangeKind = "backing_change_postgres_replication_standby_preparation"

type PostgresReplicationStandbyPreparationRequest struct {
	VerifyCandidateRevision int64
	CreatedRevision         int64
	CreatedEvidence         workexecution.Input
}

type PostgresReplicationStandbyPreparationDelivery struct {
	Preparation backingchange.PostgresReplicationStandbyPreparation        `json:"preparation"`
	Created     backingchange.PostgresReplicationStandbyCreatedObservation `json:"created"`
	Seed        backingchange.PostgresReplicationSeedReceipt               `json:"seed"`
	SourceFloor postgres16protocol.ReplicationIdentity                     `json:"source_floor"`
	RecordedAt  time.Time                                                  `json:"recorded_at"`
}

func EncodePostgresReplicationStandbyPreparationRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyPreparationRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyPreparationRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validStandbyPreparationRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresReplicationStandbyPreparationRequest{Attempt: identity,
		StartedAtUnixNano: attempt.StartedAt.UnixNano(), VerifyCandidateRevision: request.VerifyCandidateRevision,
		CreatedRevision: request.CreatedRevision, CreatedEvidence: managedEndpointWireReference(request.CreatedEvidence)}, nil
}

func OpenPostgresReplicationStandbyPreparationRequest(
	wire *agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationStandbyPreparationRequest, error) {
	var zero PostgresReplicationStandbyPreparationRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil ||
		!openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationStandbyPreparationRequest{VerifyCandidateRevision: wire.GetVerifyCandidateRevision(),
		CreatedRevision: wire.GetCreatedRevision(), CreatedEvidence: managedEndpointInput(wire.GetCreatedEvidence())}
	if !validStandbyPreparationRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationStandbyPreparationRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
) (string, error) {
	if wire.GetAttempt() == nil || wire.GetVerifyCandidateRevision() <= 0 ||
		wire.GetCreatedRevision() <= wire.GetVerifyCandidateRevision() || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func EncodePostgresReplicationStandbyPreparationDelivery(
	request *agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
	authenticated workexecution.Identity,
	delivery PostgresReplicationStandbyPreparationDelivery,
) (*agentpb.BackingChangePostgresReplicationStandbyPreparationDelivery, error) {
	attempt, opened, err := OpenPostgresReplicationStandbyPreparationRequest(request, authenticated)
	if err != nil || !validStandbyPreparationDelivery(attempt, opened, delivery) {
		return nil, invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(delivery)
	if err != nil {
		return nil, err
	}
	if len(raw) > maximumPostgresReplicationBridgePayload {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresReplicationStandbyPreparationDelivery{
		Accepted:    proto.CloneOf(request),
		Preparation: raw,
	}, nil
}

func OpenPostgresReplicationStandbyPreparationDelivery(
	wire *agentpb.BackingChangePostgresReplicationStandbyPreparationDelivery,
	expected *agentpb.BackingChangePostgresReplicationStandbyPreparationRequest,
	authenticated workexecution.Identity,
) (PostgresReplicationStandbyPreparationDelivery, error) {
	var zero PostgresReplicationStandbyPreparationDelivery
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationStandbyPreparationRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	var delivery PostgresReplicationStandbyPreparationDelivery
	if err := decodePostgresBridgeCanonical(wire.GetPreparation(), &delivery); err != nil {
		return zero, err
	}
	if !validStandbyPreparationDelivery(attempt, request, delivery) {
		return zero, invalidBackingChangeDelivery()
	}
	return delivery, nil
}

func validStandbyPreparationRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyPreparationRequest,
) bool {
	return attempt.Direction == workexecution.Forward && attempt.StartedAt != nil && attempt.FinishedAt == nil &&
		validPostgresBridgeWireInstant(*attempt.StartedAt, attempt.AssignedAt, attempt.Deadline) &&
		request.VerifyCandidateRevision > 0 && request.CreatedRevision > request.VerifyCandidateRevision &&
		validManagedEndpointReference(attempt, request.CreatedEvidence)
}

func validStandbyPreparationDelivery(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyPreparationRequest,
	delivery PostgresReplicationStandbyPreparationDelivery,
) bool {
	prepared, created, seed := delivery.Preparation, delivery.Created, delivery.Seed
	placement := created.Placement
	_, sourceErr := prepared.Source.Reference(attempt.Input.ID)
	if prepared.Validate() != nil || prepared.Plan != attempt.Input || sourceErr != nil ||
		seed.Validate(attempt.ID, prepared.Source.Storage) != nil ||
		!validStandbyCreatedObservation(attempt, request.VerifyCandidateRevision, created) ||
		created.GrantRevision >= request.CreatedRevision ||
		seed.Launch.SlotReceiptRevision <= request.VerifyCandidateRevision ||
		seed.LaunchRevision >= prepared.SeedReceiptRevision ||
		prepared.SeedReceiptRevision >= created.GrantRevision ||
		prepared.Seed.ID != seed.Launch.CandidateInput.ID ||
		!validPostgresBridgeWireInstant(seed.Launch.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
		!validPostgresBridgeWireInstant(seed.StartedAt, seed.Launch.ObservedAt, attempt.Deadline) ||
		!validPostgresBridgeWireInstant(seed.ObservedAt, seed.StartedAt, attempt.Deadline) ||
		!seed.ObservedAt.Before(created.CreatedAt) ||
		!prepared.ObservedAt.Equal(created.ObservedAt) ||
		!validPostgresBridgeWireInstant(delivery.RecordedAt, created.ObservedAt, attempt.Deadline) ||
		created.ContainerID == seed.Launch.HelperContainerID ||
		prepared.ContainerID != created.ContainerID ||
		prepared.ImageReference != placement.ImageReference ||
		prepared.ImageID != placement.ImageID ||
		prepared.NetworkID != placement.NetworkID ||
		prepared.StandbyAddress != placement.Address ||
		prepared.ProtectedAccess != placement.StandbyConfig ||
		seed.Launch.StageVolume != placement.StageVolume ||
		seed.Launch.StageStorage != placement.StageStorage ||
		seed.Data != placement.DataStorage ||
		seed.ManifestSHA256 != placement.ManifestSHA256 ||
		placement.AccessStorage == prepared.Source.Storage {
		return false
	}
	floor, observed := delivery.SourceFloor, prepared.SourceIdentity
	if floor.Validate() != nil || floor.SystemID != observed.SystemID || floor.Timeline != observed.Timeline {
		return false
	}
	minimum, _ := postgres16protocol.ParseWALLSN(floor.FlushLSN)
	recorded, _ := postgres16protocol.ParseWALLSN(observed.FlushLSN)
	return recorded >= minimum
}
