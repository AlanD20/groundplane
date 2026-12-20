package executionplan

import (
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationProtectedSetupExchangeKind = "backing_change_postgres_replication_protected_setup"

type PostgresReplicationProtectedSetupAction string

const (
	PostgresReplicationProtectedSetupMaterialLookup PostgresReplicationProtectedSetupAction = "material_lookup"
	PostgresReplicationProtectedSetupMaterialProof  PostgresReplicationProtectedSetupAction = "material_proof"
	PostgresReplicationProtectedSetupInstallLookup  PostgresReplicationProtectedSetupAction = "install_lookup"
	PostgresReplicationProtectedSetupInstall        PostgresReplicationProtectedSetupAction = "install"
	PostgresReplicationProtectedSetupReceiptLookup  PostgresReplicationProtectedSetupAction = "receipt_lookup"
	PostgresReplicationProtectedSetupReceipt        PostgresReplicationProtectedSetupAction = "receipt"
)

type PostgresReplicationProtectedSetupRequest struct {
	VerifyCandidateRevision int64
	Action                  PostgresReplicationProtectedSetupAction
	Materials               *backingchange.PostgresReplicationProtectedMaterials
	Install                 *backingchange.PostgresReplicationProtectedSourceInstallRequest
	Observation             *backingchange.PostgresReplicationProtectedSourceObservation
}

type PostgresReplicationProtectedSetupReply struct {
	Revision    int64
	RecordedAt  time.Time
	Evidence    workexecution.Input
	Replay      bool
	Materials   *backingchange.PostgresReplicationProtectedMaterials
	Install     *backingchange.PostgresReplicationProtectedSourceInstallGrant
	Observation *backingchange.PostgresReplicationProtectedSourceObservation
}

func EncodePostgresReplicationProtectedSetupRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationProtectedSetupRequest,
) (*agentpb.BackingChangePostgresReplicationProtectedSetupRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validPostgresReplicationProtectedSetupRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationProtectedSetupRequest{Attempt: identity,
		VerifyCandidateRevision: request.VerifyCandidateRevision, StartedAtUnixNano: attempt.StartedAt.UnixNano()}
	switch request.Action {
	case PostgresReplicationProtectedSetupMaterialLookup:
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_MaterialLookup{
			MaterialLookup: true,
		}
	case PostgresReplicationProtectedSetupInstallLookup:
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_InstallLookup{InstallLookup: true}
	case PostgresReplicationProtectedSetupReceiptLookup:
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_ReceiptLookup{ReceiptLookup: true}
	case PostgresReplicationProtectedSetupMaterialProof:
		raw, err := json.Marshal(request.Materials)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_MaterialProof{MaterialProof: raw}
	case PostgresReplicationProtectedSetupInstall:
		raw, err := json.Marshal(request.Install)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_Install{Install: raw}
	case PostgresReplicationProtectedSetupReceipt:
		raw, err := json.Marshal(request.Observation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_Receipt{Receipt: raw}
	}
	return wire, nil
}

func OpenPostgresReplicationProtectedSetupRequest(wire *agentpb.BackingChangePostgresReplicationProtectedSetupRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationProtectedSetupRequest, error) {
	var zero PostgresReplicationProtectedSetupRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil ||
		!openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: wire.GetVerifyCandidateRevision()}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_MaterialLookup:
		if action != nil && action.MaterialLookup {
			request.Action = PostgresReplicationProtectedSetupMaterialLookup
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_InstallLookup:
		if action != nil && action.InstallLookup {
			request.Action = PostgresReplicationProtectedSetupInstallLookup
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_ReceiptLookup:
		if action != nil && action.ReceiptLookup {
			request.Action = PostgresReplicationProtectedSetupReceiptLookup
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_MaterialProof:
		request.Materials = new(backingchange.PostgresReplicationProtectedMaterials)
		if action != nil && decodePostgresBridgeCanonical(action.MaterialProof, request.Materials) == nil {
			request.Action = PostgresReplicationProtectedSetupMaterialProof
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_Install:
		request.Install = new(backingchange.PostgresReplicationProtectedSourceInstallRequest)
		if action != nil && decodePostgresBridgeCanonical(action.Install, request.Install) == nil {
			request.Action = PostgresReplicationProtectedSetupInstall
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupRequest_Receipt:
		request.Observation = new(backingchange.PostgresReplicationProtectedSourceObservation)
		if action != nil && decodePostgresBridgeCanonical(action.Receipt, request.Observation) == nil {
			request.Action = PostgresReplicationProtectedSetupReceipt
		}
	}
	if !validPostgresReplicationProtectedSetupRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationProtectedSetupRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationProtectedSetupRequest,
) (string, error) {
	if wire.GetAttempt() == nil || wire.GetVerifyCandidateRevision() <= 0 || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func validPostgresReplicationProtectedSetupRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationProtectedSetupRequest,
) bool {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		!validPostgresBridgeWireInstant(
			*attempt.StartedAt,
			attempt.AssignedAt,
			attempt.Deadline,
		) || request.VerifyCandidateRevision <= 0 {
		return false
	}
	material, install, observed := request.Materials, request.Install, request.Observation
	switch request.Action {
	case PostgresReplicationProtectedSetupMaterialLookup,
		PostgresReplicationProtectedSetupInstallLookup,
		PostgresReplicationProtectedSetupReceiptLookup:
		return material == nil && install == nil && observed == nil
	case PostgresReplicationProtectedSetupMaterialProof:
		return material != nil && install == nil && observed == nil &&
			validPostgresReplicationProtectedMaterials(attempt, *material)
	case PostgresReplicationProtectedSetupInstall:
		return material == nil && install != nil && observed == nil &&
			install.MaterialRevision > request.VerifyCandidateRevision &&
			validManagedEndpointReference(attempt, install.MaterialEvidence)
	case PostgresReplicationProtectedSetupReceipt:
		return material == nil && install == nil && observed != nil &&
			validPostgresReplicationProtectedSourceObservation(attempt, request.VerifyCandidateRevision, *observed)
	}
	return false
}

func validPostgresReplicationProtectedMaterials(
	attempt workexecution.Attempt,
	material backingchange.PostgresReplicationProtectedMaterials,
) bool {
	return material.SourceConfig.Validate() == nil && material.StandbyConfig.Validate() == nil &&
		material.SourceConfig.ID != material.StandbyConfig.ID && material.SourceConfig.ID != attempt.Input.ID &&
		material.StandbyConfig.ID != attempt.Input.ID && material.SourceConfig.SHA256 != material.StandbyConfig.SHA256 &&
		material.SourceFiles.Validate() == nil && material.TLS.Validate() == nil &&
		material.TLS.ExpiresAt.Equal(attempt.Deadline.UTC().Truncate(time.Second)) &&
		validPostgresBridgeWireInstant(material.ObservedAt, *attempt.StartedAt, material.TLS.ExpiresAt)
}

func validPostgresReplicationProtectedSourceObservation(attempt workexecution.Attempt, verifyRevision int64,
	observed backingchange.PostgresReplicationProtectedSourceObservation,
) bool {
	role := strings.TrimPrefix(observed.Role, "gp_r_")
	decoded, err := hex.DecodeString(role)
	return role != observed.Role && err == nil && len(decoded) == 24 && hex.EncodeToString(decoded) == role &&
		observed.AdmissionRevision > verifyRevision && observed.Source.Validate() == nil && observed.SourceConfig.Validate() == nil &&
		observed.SourceConfig.ID != attempt.Input.ID && validManagedEndpointReference(attempt, observed.MaterialEvidence) &&
		validPostgresBridgeWireInstant(observed.InstalledAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(observed.ConfigLoadedAt, observed.InstalledAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(observed.ObservedAt, observed.ConfigLoadedAt, attempt.Deadline)
}

func EncodePostgresReplicationProtectedSetupReply(
	request *agentpb.BackingChangePostgresReplicationProtectedSetupRequest,
	authenticated workexecution.Identity,
	reply PostgresReplicationProtectedSetupReply,
) (*agentpb.BackingChangePostgresReplicationProtectedSetupReply, error) {
	attempt, opened, err := OpenPostgresReplicationProtectedSetupRequest(request, authenticated)
	if err != nil || !validPostgresReplicationProtectedSetupReply(attempt, opened, reply) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationProtectedSetupReply{
		Accepted:           proto.CloneOf(request),
		Revision:           reply.Revision,
		RecordedAtUnixNano: reply.RecordedAt.UnixNano(),
		Evidence:           managedEndpointWireReference(reply.Evidence),
		Replay:             reply.Replay,
	}
	switch {
	case reply.Materials != nil:
		raw, err := json.Marshal(reply.Materials)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationProtectedSetupReply_Material{Material: raw}
	case reply.Install != nil:
		raw, err := json.Marshal(reply.Install)
		if err != nil {
			return nil, err
		}
		wire.ExpiresAtUnixNano = reply.Install.ExpiresAt.UnixNano()
		wire.Result = &agentpb.BackingChangePostgresReplicationProtectedSetupReply_Install{Install: raw}
	case reply.Observation != nil:
		raw, err := json.Marshal(reply.Observation)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationProtectedSetupReply_Receipt{Receipt: raw}
	}
	return wire, nil
}

func OpenPostgresReplicationProtectedSetupReply(wire *agentpb.BackingChangePostgresReplicationProtectedSetupReply,
	expected *agentpb.BackingChangePostgresReplicationProtectedSetupRequest, authenticated workexecution.Identity,
) (PostgresReplicationProtectedSetupReply, error) {
	var zero PostgresReplicationProtectedSetupReply
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationProtectedSetupRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	reply := PostgresReplicationProtectedSetupReply{
		Revision:   wire.GetRevision(),
		RecordedAt: time.Unix(0, wire.GetRecordedAtUnixNano()).UTC(),
		Replay:     wire.GetReplay(),
		Evidence:   managedEndpointInput(wire.GetEvidence()),
	}
	switch result := wire.GetResult().(type) {
	case *agentpb.BackingChangePostgresReplicationProtectedSetupReply_Material:
		reply.Materials = new(backingchange.PostgresReplicationProtectedMaterials)
		if result == nil || wire.GetExpiresAtUnixNano() != 0 || decodePostgresBridgeCanonical(result.Material, reply.Materials) != nil {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupReply_Install:
		reply.Install = new(backingchange.PostgresReplicationProtectedSourceInstallGrant)
		if result == nil || decodePostgresBridgeCanonical(result.Install, reply.Install) != nil ||
			wire.GetExpiresAtUnixNano() != reply.Install.ExpiresAt.UnixNano() {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationProtectedSetupReply_Receipt:
		reply.Observation = new(backingchange.PostgresReplicationProtectedSourceObservation)
		if result == nil || wire.GetExpiresAtUnixNano() != 0 || decodePostgresBridgeCanonical(result.Receipt, reply.Observation) != nil {
			return zero, invalidBackingChangeDelivery()
		}
	default:
		return zero, invalidBackingChangeDelivery()
	}
	if !validPostgresReplicationProtectedSetupReply(attempt, request, reply) {
		return zero, invalidBackingChangeDelivery()
	}
	return reply, nil
}

func validPostgresReplicationProtectedSetupReply(
	attempt workexecution.Attempt,
	request PostgresReplicationProtectedSetupRequest,
	reply PostgresReplicationProtectedSetupReply,
) bool {
	if reply.Revision <= request.VerifyCandidateRevision || !validManagedEndpointReference(attempt, reply.Evidence) ||
		!validPostgresBridgeWireInstant(reply.RecordedAt, *attempt.StartedAt, attempt.Deadline) {
		return false
	}
	material, install, observed := reply.Materials, reply.Install, reply.Observation
	switch request.Action {
	case PostgresReplicationProtectedSetupMaterialLookup, PostgresReplicationProtectedSetupMaterialProof:
		return material != nil && install == nil && observed == nil &&
			validPostgresReplicationProtectedMaterials(attempt, *material) &&
			!reply.RecordedAt.Before(material.ObservedAt) &&
			(request.Materials != nil && *request.Materials == *material ||
				request.Materials == nil && reply.Replay)
	case PostgresReplicationProtectedSetupInstallLookup, PostgresReplicationProtectedSetupInstall:
		return material == nil && install != nil && observed == nil && install.Revision == reply.Revision &&
			install.MaterialRevision > request.VerifyCandidateRevision && install.MaterialRevision < install.Revision &&
			install.MaterialEvidence == reply.Evidence && install.SourceConfig.Validate() == nil && install.SourceConfig.ID != attempt.Input.ID &&
			install.AdmittedAt.Equal(
				reply.RecordedAt,
			) && install.Replay == reply.Replay && validPostgresReplicationProtectedInstallExpiry(install, attempt.Deadline) &&
			(request.Install != nil && request.Install.MaterialRevision == install.MaterialRevision && request.Install.MaterialEvidence == install.MaterialEvidence ||
				request.Install == nil && reply.Replay)
	case PostgresReplicationProtectedSetupReceiptLookup, PostgresReplicationProtectedSetupReceipt:
		return material == nil && install == nil && observed != nil && observed.AdmissionRevision < reply.Revision &&
			validPostgresReplicationProtectedSourceObservation(attempt, request.VerifyCandidateRevision, *observed) &&
			!reply.RecordedAt.Before(
				observed.ObservedAt,
			) && (request.Observation != nil && *request.Observation == *observed ||
			request.Observation == nil && reply.Replay)
	}
	return false
}

func validPostgresReplicationProtectedInstallExpiry(
	install *backingchange.PostgresReplicationProtectedSourceInstallGrant,
	deadline time.Time,
) bool {
	return postgresRollbackWireInstant(install.ExpiresAt) && install.ExpiresAt.Location() == time.UTC &&
		install.ExpiresAt.After(install.AdmittedAt) && !install.ExpiresAt.After(deadline.UTC().Truncate(time.Second)) &&
		install.ExpiresAt.Sub(install.AdmittedAt) <= backingchange.PostgresReplicationProtectedSourceInstallWindow
}
