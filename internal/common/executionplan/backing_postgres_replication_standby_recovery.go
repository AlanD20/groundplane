package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationStandbyRecovery struct {
	Removal           *PostgresReplicationStandbyRemoval                         `json:"removal,omitempty"`
	Stop              *PostgresReplicationStandbyStop                            `json:"stop,omitempty"`
	Create            backingchange.PostgresReplicationStandbyCreateGrant        `json:"create"`
	CreateEvidence    workexecution.Input                                        `json:"create_evidence"`
	Created           backingchange.PostgresReplicationStandbyCreatedObservation `json:"created,omitzero"`
	CreatedRevision   int64                                                      `json:"created_revision,omitempty"`
	CreatedEvidence   workexecution.Input                                        `json:"created_evidence,omitzero"`
	CreatedRecordedAt time.Time                                                  `json:"created_recorded_at,omitzero"`
	Preparation       backingchange.PostgresReplicationStandbyPreparation        `json:"preparation,omitzero"`
	Launch            backingchange.PostgresReplicationStandbyLaunch             `json:"launch,omitzero"`
	LaunchRevision    int64                                                      `json:"launch_revision,omitempty"`
	LaunchEvidence    workexecution.Input                                        `json:"launch_evidence,omitzero"`
	LaunchRecordedAt  time.Time                                                  `json:"launch_recorded_at,omitzero"`
	LaunchExpiresAt   time.Time                                                  `json:"launch_expires_at,omitzero"`
	Startup           backingchange.PostgresReplicationStandbyObservation        `json:"startup,omitzero"`
	StartupRevision   int64                                                      `json:"startup_revision,omitempty"`
	StartupEvidence   workexecution.Input                                        `json:"startup_evidence,omitzero"`
	StartupRecordedAt time.Time                                                  `json:"startup_recorded_at,omitzero"`
}

func validPostgresReplicationStandbyRecoveryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	protected := scope.ProtectedSourceRecovery
	standby := protected.Standby
	if standby == nil {
		return true
	}
	if !validPostgresReplicationStandbyRemovalScope(scope) ||
		standby.Removal != nil && !validPostgresReplicationStandbyAccessRetirementScope(scope) {
		return false
	}
	if stop := standby.Stop; stop != nil &&
		(stop.Revision <= max(standby.Create.Revision, standby.CreatedRevision, standby.LaunchRevision, standby.StartupRevision) ||
			!validSeedRecoveryEvidence(stop.Evidence, scope.Forward.Input) || stop.Evidence == standby.StartupEvidence ||
			stop.Evidence == standby.LaunchEvidence || stop.Evidence == standby.CreatedEvidence || stop.Evidence == standby.CreateEvidence ||
			stop.Observation.State != backingchange.PostgresReplicationStandbyRunning ||
			!validPostgresReplicationStandbyRecoveryReport(scope, stop.Observation) ||
			!validPostgresReplicationStandbyStopRetryScope(scope)) {
		return false
	}
	forward, seed, create := scope.Forward, protected.SeedReceipt, standby.Create
	before, receipt := create.Preflight, protected.SourceReceipt
	placement := before.Placement
	if protected.FileUndo != nil || protected.SQLRecovery != nil || protected.SourceReceiptRevision <= 0 ||
		!create.Replay || create.Revision <= protected.SourceReceiptRevision ||
		!validSeedRecoveryEvidence(standby.CreateEvidence, forward.Input) ||
		standby.CreateEvidence == protected.SourceReceiptEvidence || standby.CreateEvidence == protected.InstallEvidence ||
		standby.CreateEvidence == protected.Install.MaterialEvidence || !before.NameVacant || !before.AccessVolumeVacant ||
		before.MaterialRevision != protected.Install.MaterialRevision || before.MaterialEvidence != protected.Install.MaterialEvidence ||
		before.SourceReceiptRevision != protected.SourceReceiptRevision || before.SourceReceiptEvidence != protected.SourceReceiptEvidence ||
		placement.Validate(forward.ID) != nil || placement.NetworkID != scope.Created.NetworkID ||
		placement.Address != scope.Review.Bridge.StandbyAddress ||
		placement.StageVolume != seed.Launch.StageVolume || placement.StageStorage != seed.Launch.StageStorage ||
		placement.DataStorage != seed.Data || placement.ManifestSHA256 != seed.ManifestSHA256 ||
		placement.AccessStorage == scope.Review.Source.Storage || placement.StandbyConfig != protected.Materials.StandbyConfig ||
		!validPostgresBridgeWireInstant(before.ObservedAt, receipt.ObservedAt, forward.Deadline) ||
		!validPostgresBridgeWireInstant(create.AdmittedAt, before.ObservedAt, forward.Deadline) ||
		!validBridgeRetirementInstant(create.ExpiresAt) || !create.ExpiresAt.After(create.AdmittedAt) ||
		create.ExpiresAt.After(
			forward.Deadline,
		) || create.ExpiresAt.Sub(create.AdmittedAt) > backingchange.PostgresReplicationStandbyCreateWindow {
		return false
	}
	if standby.CreatedRevision == 0 {
		return standby.Created == (backingchange.PostgresReplicationStandbyCreatedObservation{}) &&
			standby.CreatedEvidence == (workexecution.Input{}) && standby.CreatedRecordedAt.IsZero() &&
			standby.Preparation == (backingchange.PostgresReplicationStandbyPreparation{}) &&
			standby.LaunchRevision == 0 && validPostgresReplicationStandbyRecoveryLaunch(scope, *standby)
	}
	created, prepared, attached := standby.Created, standby.Preparation, scope.AttachRecovery.Attached
	return standby.CreatedRevision > create.Revision &&
		validSeedRecoveryEvidence(standby.CreatedEvidence, forward.Input) &&
		standby.CreatedEvidence != standby.CreateEvidence &&
		created.GrantRevision == create.Revision &&
		created.Placement == placement &&
		created.CreatedOnly &&
		validPostgresRollbackDigest(created.ContainerID) &&
		created.ContainerID != scope.Review.Source.Target.ContainerID &&
		created.ContainerID != seed.Launch.HelperContainerID &&
		created.CreatedAt.After(create.AdmittedAt) &&
		validPostgresBridgeWireInstant(created.CreatedAt, create.AdmittedAt, create.ExpiresAt) &&
		validPostgresBridgeWireInstant(created.ObservedAt, created.CreatedAt, forward.Deadline) &&
		validPostgresBridgeWireInstant(standby.CreatedRecordedAt, created.ObservedAt, forward.Deadline) &&
		prepared.Validate() == nil &&
		prepared.Plan == forward.Input &&
		prepared.Seed == scope.SeedRecovery.SeedReceiptEvidence &&
		prepared.SeedReceiptRevision == scope.SeedRecovery.SeedReceiptRevision &&
		prepared.ProtectedAccess == placement.StandbyConfig &&
		prepared.Source == scope.Review.Source &&
		prepared.SourceIdentity == receipt.Source &&
		prepared.ContainerID == created.ContainerID &&
		prepared.ImageReference == placement.ImageReference &&
		prepared.ImageID == placement.ImageID &&
		prepared.Network == scope.Review.Bridge.Network &&
		prepared.NetworkID == placement.NetworkID &&
		prepared.SourceEndpointID == attached.SourceEndpointID &&
		prepared.SourceAddress == scope.Review.Bridge.SourceAddress &&
		prepared.StandbyAddress == placement.Address &&
		prepared.ObservedAt.Equal(created.ObservedAt) &&
		validPostgresReplicationStandbyRecoveryLaunch(scope, *standby)
}

func validPostgresReplicationStandbyRecoveryLaunch(scope PostgresReplicationBridgeRetirementScope,
	standby PostgresReplicationStandbyRecovery,
) bool {
	if standby.LaunchRevision == 0 {
		return standby.Launch == (backingchange.PostgresReplicationStandbyLaunch{}) &&
			standby.LaunchEvidence == (workexecution.Input{}) && standby.LaunchRecordedAt.IsZero() &&
			standby.LaunchExpiresAt.IsZero() && standby.StartupRevision == 0 && validPostgresReplicationStandbyRecoveryStartup(scope, standby)
	}
	forward, prepared, launch := scope.Forward, standby.Preparation, standby.Launch
	return standby.LaunchRevision > standby.CreatedRevision &&
		validSeedRecoveryEvidence(standby.LaunchEvidence, forward.Input) &&
		standby.LaunchEvidence != standby.CreatedEvidence &&
		standby.LaunchEvidence != standby.CreateEvidence &&
		validPostgresReplicationStandbyLaunch(forward, scope.VerifyCandidateRevision, launch) &&
		launch.ContainerID == prepared.ContainerID &&
		launch.ImageID == prepared.ImageID &&
		launch.NetworkID == prepared.NetworkID &&
		launch.Address == prepared.StandbyAddress &&
		launch.ManifestSHA256 == standby.Create.Preflight.Placement.ManifestSHA256 &&
		launch.SeedReceiptRevision == prepared.SeedReceiptRevision &&
		launch.ProtectedAccessRevision == standby.CreatedRevision &&
		validPostgresBridgeWireInstant(launch.ObservedAt, standby.CreatedRecordedAt, forward.Deadline) &&
		validPostgresBridgeWireInstant(standby.LaunchRecordedAt, launch.ObservedAt, forward.Deadline) &&
		validBridgeRetirementInstant(standby.LaunchExpiresAt) &&
		standby.LaunchExpiresAt.After(standby.LaunchRecordedAt) &&
		!standby.LaunchExpiresAt.After(forward.Deadline) &&
		standby.LaunchExpiresAt.Sub(
			standby.LaunchRecordedAt,
		) <= backingchange.PostgresReplicationStandbyDispatchWindow &&
		validPostgresReplicationStandbyRecoveryStartup(scope, standby)
}

func validPostgresReplicationStandbyRecoveryStartup(scope PostgresReplicationBridgeRetirementScope,
	standby PostgresReplicationStandbyRecovery,
) bool {
	if standby.StartupRevision == 0 {
		return standby.Startup == (backingchange.PostgresReplicationStandbyObservation{}) &&
			standby.StartupEvidence == (workexecution.Input{}) && standby.StartupRecordedAt.IsZero()
	}
	startup := standby.Startup
	return standby.StartupRevision > standby.LaunchRevision &&
		validSeedRecoveryEvidence(standby.StartupEvidence, scope.Forward.Input) &&
		standby.StartupEvidence != standby.LaunchEvidence &&
		startup.NetworkID == standby.Launch.NetworkID &&
		startup.Address == standby.Launch.Address &&
		startup.StartedAt.After(standby.LaunchRecordedAt) &&
		startup.StartedAt.Before(standby.LaunchExpiresAt) &&
		validPostgresReplicationStandbyObservation(scope.Forward, standby.LaunchRevision, startup) &&
		validPostgresBridgeWireInstant(standby.StartupRecordedAt, startup.ObservedAt, scope.Forward.Deadline)
}

func IsPostgresReplicationStandbyRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRecoveryObserved)
	return ok
}

func EncodePostgresReplicationStandbyRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationStandbyRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRecoveryObserved{
			StandbyRecoveryObserved: raw,
		}}
	if _, _, err := DecodePostgresReplicationStandbyRecoveryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationStandbyRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationStandbyRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationStandbyRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StandbyRecoveryObserved)
	if err != nil || scope.ProtectedSourceRecovery == nil || scope.ProtectedSourceRecovery.Standby == nil ||
		scope.ProtectedSourceRecovery.Standby.Stop != nil || scope.ProtectedSourceRecovery.Standby.Removal != nil || !ok ||
		action == nil || decodePostgresBridgeCanonical(action.StandbyRecoveryObserved, &observed) != nil {
		return zero, backingchange.PostgresReplicationStandbyRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	if !validPostgresReplicationStandbyRecoveryReport(scope, observed) {
		return zero, backingchange.PostgresReplicationStandbyRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func validPostgresReplicationStandbyRecoveryReport(scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationStandbyRecoveryObservation,
) bool {
	standby := scope.ProtectedSourceRecovery.Standby
	return observed.Validate(
		scope.Forward,
		standby.Create,
		standby.Created,
		standby.CreatedRevision,
		standby.Launch,
		standby.LaunchRevision,
	) == nil &&
		(observed.StartedAt.IsZero() || observed.StartedAt.After(standby.LaunchRecordedAt) && observed.StartedAt.Before(standby.LaunchExpiresAt)) &&
		(standby.StartupRevision == 0 || observed.ContainerID == "" || observed.StartedAt.Equal(standby.Startup.StartedAt) &&
			(observed.EndpointID == "" || observed.EndpointID == standby.Startup.EndpointID))
}

func encodePostgresReplicationStandbyRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationStandbyRecoveryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.StandbyObservation == nil || !opened.StandbyObservation.Equal(*result.StandbyObservation) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.StandbyObservation = result.StandbyObservation
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationStandbyRecoveryReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationStandbyRecoveryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	standby := protected.Standby
	if wire.GetRevision() <= max(
		standby.Create.Revision,
		standby.CreatedRevision,
		standby.LaunchRevision,
		standby.StartupRevision,
	) ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == standby.CreateEvidence ||
		evidence == standby.CreatedEvidence ||
		evidence == standby.LaunchEvidence ||
		evidence == standby.StartupEvidence ||
		evidence == protected.SourceReceiptEvidence ||
		evidence == protected.InstallEvidence ||
		evidence == protected.Install.MaterialEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		StandbyObservation: &observed,
		Revision:           wire.GetRevision(),
		Evidence:           evidence,
	}, nil
}
