package executionplan

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationDirectEndpointObservation identifies the active process
// that exclusively owns the stable alias on the Direct consumer network.
type PostgresReplicationDirectEndpointObservation struct {
	StableAlias string                            `json:"stable_alias"`
	Serving     PostgresReplicationServingStarted `json:"serving"`
}

func (observation PostgresReplicationDirectEndpointObservation) Validate(
	plan backingchange.Plan, activated PostgresReplicationServingStarted,
) error {
	current := observation.Serving
	minimum, _ := postgres16protocol.ParseWALLSN(activated.Identity.FlushLSN)
	actual, _ := postgres16protocol.ParseWALLSN(current.Identity.FlushLSN)
	if plan.Validate() != nil || plan.Operation != backingchange.ChangeRuntime || plan.Mode != backingchange.Direct ||
		observation.StableAlias != backingendpoint.New(plan.Service) || !observation.valid(plan.ID) ||
		current.GrantRevision != activated.GrantRevision || current.CreatedEvidence != activated.CreatedEvidence ||
		!current.StartedAt.Equal(activated.StartedAt) || current.ObservedAt.Before(activated.ObservedAt) ||
		current.Network != activated.Network || current.NetworkID != activated.NetworkID ||
		current.EndpointID != activated.EndpointID || current.Address != activated.Address ||
		activated.Identity.Validate() != nil || current.Identity.SystemID != activated.Identity.SystemID ||
		current.Identity.Timeline != activated.Identity.Timeline || actual < minimum {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func (observation PostgresReplicationDirectEndpointObservation) Reference(
	effect backingchange.Effect,
) (workexecution.Input, error) {
	if effect.Plan.Validate() != nil || effect.Step != backingchange.SwitchEndpoint || effect.Sequence != 5 ||
		effect.EndpointEpoch != 0 || effect.Target.Runtime.Validate() != nil || ids.Validate(ids.KindVolume, effect.Target.VolumeID) != nil ||
		effect.After.Validate() != nil || effect.After.ID != effect.Plan.ID || effect.CandidateInput != (workexecution.Input{}) ||
		effect.FinalCommit != (workexecution.Input{}) || !observation.valid(effect.Plan.ID) {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	encoded, err := json.Marshal(observation)
	if err != nil || len(encoded) > maximumPostgresReplicationBridgePayload {
		return workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return instanceRestoreArtifactReference(effect.Plan.ID, encoded), nil
}

func (observation PostgresReplicationDirectEndpointObservation) valid(planID string) bool {
	serving := observation.Serving
	service := "svc_" + strings.ToUpper(strings.TrimPrefix(observation.StableAlias, "gp-svc-"))
	expectedNetwork, networkErr := networkname.New(strings.TrimPrefix(serving.Network, "gp_net_"))
	return ids.Validate(ids.KindService, service) == nil && observation.StableAlias == backingendpoint.New(service) &&
		serving.GrantRevision > 0 && serving.CreatedEvidence.Validate() == nil && serving.CreatedEvidence.ID == planID &&
		postgresRollbackWireInstant(serving.StartedAt) && postgresRollbackWireInstant(serving.ObservedAt) &&
		serving.StartedAt.Location() == time.UTC && serving.ObservedAt.Location() == time.UTC &&
		!serving.ObservedAt.Before(serving.StartedAt) && networkErr == nil && expectedNetwork == serving.Network &&
		backupCheckpointHexID(serving.NetworkID) && backupCheckpointHexID(serving.EndpointID) &&
		serving.NetworkID != serving.EndpointID && serving.Address.Is4() && serving.Address.IsGlobalUnicast() &&
		serving.Identity.Validate() == nil
}
