package executionplan

import (
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// StartedBackingPostgresCandidate identifies the process and attached endpoint
// of the exact approved dormant container. PostgreSQL readiness and consumer
// access each require their own observations.
type StartedBackingPostgresCandidate struct {
	Prepared   DormantBackingCandidate `json:"prepared"`
	StartedAt  time.Time               `json:"started_at"`
	Network    string                  `json:"network"`
	NetworkID  string                  `json:"network_id"`
	EndpointID string                  `json:"endpoint_id"`
	Address    string                  `json:"address"`
}

func (started StartedBackingPostgresCandidate) Validate() error {
	if _, err := started.Prepared.Generation(); err != nil {
		return err
	}
	registered, networkErr := networkname.New(strings.TrimPrefix(started.Network, "gp_net_"))
	address, addressErr := netip.ParseAddr(started.Address)
	if started.StartedAt.IsZero() || started.StartedAt.UnixNano() <= 0 || networkErr != nil ||
		registered != started.Network ||
		!backupCheckpointHexID(started.NetworkID) ||
		!backupCheckpointHexID(started.EndpointID) ||
		addressErr != nil ||
		!address.IsGlobalUnicast() ||
		address.Is4In6() ||
		address.Zone() != "" ||
		address.String() != started.Address {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// ValidateManagedPostgresCandidateNetwork binds the started PostgreSQL
// process to the exact private upstream bridge and reviewed spare address.
func ValidateManagedPostgresCandidateNetwork(
	started StartedBackingPostgresCandidate,
	authority backingchange.ManagedEndpointAuthority,
) error {
	name, err := networkname.New(authority.UpstreamNetwork.ID)
	if err != nil || started.Validate() != nil || started.Network != name ||
		started.NetworkID != authority.UpstreamNetwork.DockerID ||
		started.Address != authority.Transition.After.Upstream.String() ||
		started.EndpointID == authority.ConsumerEndpointID {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func EncodeStartedBackingPostgresCandidate(
	started StartedBackingPostgresCandidate,
) *agentpb.BackingChangeStartedPostgresCandidate {
	return &agentpb.BackingChangeStartedPostgresCandidate{
		Prepared: EncodeDormantBackingCandidate(started.Prepared), StartedAtUnixNano: started.StartedAt.UnixNano(),
		Network: started.Network, NetworkId: started.NetworkID, EndpointId: started.EndpointID, Address: started.Address,
	}
}

func DecodeStartedBackingPostgresCandidate(
	wire *agentpb.BackingChangeStartedPostgresCandidate,
) (StartedBackingPostgresCandidate, error) {
	if wire == nil || RejectUnknown(wire) != nil || wire.GetStartedAtUnixNano() <= 0 {
		return StartedBackingPostgresCandidate{}, invalidBackingChangeDelivery()
	}
	prepared, err := DecodeDormantBackingCandidate(wire.GetPrepared())
	if err != nil {
		return StartedBackingPostgresCandidate{}, err
	}
	started := StartedBackingPostgresCandidate{
		Prepared:   prepared,
		StartedAt:  time.Unix(0, wire.GetStartedAtUnixNano()).UTC(),
		Network:    wire.GetNetwork(),
		NetworkID:  wire.GetNetworkId(),
		EndpointID: wire.GetEndpointId(),
		Address:    wire.GetAddress(),
	}
	if err := started.Validate(); err != nil {
		return StartedBackingPostgresCandidate{}, err
	}
	return started, nil
}
