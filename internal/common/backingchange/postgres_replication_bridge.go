package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

const PostgresReplicationPrivateBridgeGrantWindow = 15 * time.Second

// PostgresReplicationBridgeTopology is approved by the Controller before
// publication. Docker identities do not exist at that point.
type PostgresReplicationBridgeTopology struct {
	Network        string       `json:"network"`
	Subnet         netip.Prefix `json:"subnet"`
	Gateway        netip.Addr   `json:"gateway"`
	SourceAddress  netip.Addr   `json:"source_address"`
	StandbyAddress netip.Addr   `json:"standby_address"`
}

func (topology PostgresReplicationBridgeTopology) Validate() error {
	network, err := networkname.New(topology.Network)
	subnet, gateway := topology.Subnet, topology.Gateway
	usable := func(address netip.Addr) bool {
		return address.Is4() && subnet.Contains(address) && address != subnet.Addr() && address != gateway &&
			subnet.Contains(address.Next())
	}
	if err != nil || network == "" || !subnet.IsValid() || subnet != subnet.Masked() || !subnet.Addr().Is4() ||
		!subnet.Addr().IsPrivate() || subnet.Bits() < 16 || subnet.Bits() > 29 || gateway != subnet.Addr().Next() ||
		topology.SourceAddress == topology.StandbyAddress || !usable(topology.SourceAddress) || !usable(topology.StandbyAddress) {
		return invalidPostgresReplication()
	}
	return nil
}

// Reference selects the exact host-bound reviewed bridge recipe for the
// current attempt. The canonical v1 fields are also used by the physical Agent
// preflight, without secret material or caller-supplied Docker identities.
func (topology PostgresReplicationBridgeTopology) Reference(
	attempt workexecution.Attempt,
	source RuntimeGeneration,
) (workexecution.Input, error) {
	if topology.Validate() != nil || attempt.Validate() != nil || attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		attempt.Direction != workexecution.Forward ||
		attempt.Executor.Executor != workexecution.Agent ||
		!validPostgresPrivateBridgeSource(source) {
		return workexecution.Input{}, invalidPostgresReplication()
	}
	name, err := networkname.New(topology.Network)
	if err != nil {
		return workexecution.Input{}, err
	}
	raw, err := json.Marshal(struct {
		Version, Task, Work, Attempt, Name, Subnet, Gateway, SourceAddress, StandbyAddress string
		Executor                                                                           workexecution.Identity
		Plan                                                                               workexecution.Input
		Original                                                                           RuntimeGeneration
	}{Version: "postgres16-private-replication-bridge-v1", Task: attempt.TaskID, Work: attempt.WorkItemID, Attempt: attempt.ID,
		Name: name, Subnet: topology.Subnet.String(), Gateway: topology.Gateway.String(), SourceAddress: topology.SourceAddress.String(),
		StandbyAddress: topology.StandbyAddress.String(), Executor: attempt.Executor, Plan: attempt.Input, Original: source})
	if err != nil {
		return workexecution.Input{}, err
	}
	digest := sha256.Sum256(raw)
	return workexecution.Input{ID: attempt.Input.ID, SHA256: hex.EncodeToString(digest[:])}, nil
}

type PostgresReplicationBridgeAction string

const (
	PostgresReplicationBridgeCreate PostgresReplicationBridgeAction = "create"
	PostgresReplicationBridgeAttach PostgresReplicationBridgeAction = "attach_source"
)

type PostgresReplicationPrivateBridgePreflight struct {
	Action                PostgresReplicationBridgeAction `json:"action"`
	Scope                 workexecution.Input             `json:"scope"`
	Source                RuntimeGeneration               `json:"source"`
	NetworkID             string                          `json:"network_id,omitempty"`
	CreateRevision        int64                           `json:"create_revision,omitempty"`
	ServingNetworksSHA256 string                          `json:"serving_networks_sha256"`
	ObservedAt            time.Time                       `json:"observed_at"`
}

func (preflight PostgresReplicationPrivateBridgePreflight) Validate() error {
	if preflight.Scope.Validate() != nil || !validPostgresPrivateBridgeSource(preflight.Source) ||
		preflight.ObservedAt.IsZero() ||
		!validFenceDigest(preflight.ServingNetworksSHA256) {
		return invalidPostgresReplication()
	}
	switch preflight.Action {
	case PostgresReplicationBridgeCreate:
		if preflight.CreateRevision == 0 && preflight.NetworkID == "" {
			return nil
		}
	case PostgresReplicationBridgeAttach:
		if preflight.CreateRevision > 0 && validFenceDigest(preflight.NetworkID) {
			return nil
		}
	}
	return invalidPostgresReplication()
}

func validPostgresPrivateBridgeSource(source RuntimeGeneration) bool {
	return source.Runtime.Validate() == nil && ids.Validate(ids.KindVolume, source.VolumeID) == nil
}

type PostgresReplicationPrivateBridgeGrant struct {
	Preflight  PostgresReplicationPrivateBridgePreflight `json:"preflight"`
	Revision   int64                                     `json:"revision"`
	AdmittedAt time.Time                                 `json:"admitted_at"`
	ExpiresAt  time.Time                                 `json:"expires_at"`
	Replay     bool                                      `json:"replay"`
}

type PostgresReplicationCreatedPrivateBridge struct {
	Scope                 workexecution.Input `json:"scope"`
	CreateRevision        int64               `json:"create_revision"`
	NetworkID             string              `json:"network_id"`
	CreatedAt             time.Time           `json:"created_at"`
	ObservedAt            time.Time           `json:"observed_at"`
	ServingNetworksSHA256 string              `json:"serving_networks_sha256"`
	ServingTopologySHA256 string              `json:"serving_topology_sha256,omitempty"`
}

func (created PostgresReplicationCreatedPrivateBridge) Validate(grant PostgresReplicationPrivateBridgeGrant) error {
	preflight := grant.Preflight
	if preflight.Action != PostgresReplicationBridgeCreate || preflight.Validate() != nil || grant.Revision <= 0 ||
		created.Scope != preflight.Scope || created.CreateRevision != grant.Revision || !validFenceDigest(created.NetworkID) ||
		created.ServingTopologySHA256 != "" && !validFenceDigest(created.ServingTopologySHA256) ||
		created.ServingNetworksSHA256 != preflight.ServingNetworksSHA256 || !created.CreatedAt.After(grant.AdmittedAt) ||
		!created.CreatedAt.Before(grant.ExpiresAt) || created.ObservedAt.Before(created.CreatedAt) {
		return invalidPostgresReplication()
	}
	return nil
}

type PostgresReplicationAttachedPrivateBridge struct {
	Created          PostgresReplicationCreatedPrivateBridge `json:"created"`
	AttachRevision   int64                                   `json:"attach_revision"`
	SourceEndpointID string                                  `json:"source_endpoint_id"`
	ObservedAt       time.Time                               `json:"observed_at"`
}

func (attached PostgresReplicationAttachedPrivateBridge) Validate(grant PostgresReplicationPrivateBridgeGrant,
	created PostgresReplicationCreatedPrivateBridge,
) error {
	preflight := grant.Preflight
	if preflight.Action != PostgresReplicationBridgeAttach || preflight.Validate() != nil ||
		grant.Revision <= created.CreateRevision ||
		attached.AttachRevision != grant.Revision ||
		attached.Created != created ||
		!validFenceDigest(attached.SourceEndpointID) ||
		preflight.Scope != created.Scope ||
		preflight.CreateRevision != created.CreateRevision ||
		preflight.NetworkID != created.NetworkID ||
		preflight.ServingNetworksSHA256 != created.ServingNetworksSHA256 ||
		attached.ObservedAt.Before(grant.AdmittedAt) {
		return invalidPostgresReplication()
	}
	return nil
}
