package executionplan

import (
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
)

// ManagedPostgresAdoptionPreflight is a secret-free observation of the exact
// incumbent and consumer endpoint. It grants no mutation authority.
type ManagedPostgresAdoptionPreflight struct {
	PriorReference     workexecution.Input                       `json:"prior_reference"`
	Actor              workexecution.Identity                    `json:"actor"`
	ContainerID        string                                    `json:"container_id"`
	ImageID            string                                    `json:"image_id"`
	StartedAt          time.Time                                 `json:"started_at"`
	Storage            backingchange.PostgresStorageIdentity     `json:"storage"`
	VolumeID           string                                    `json:"volume_id"`
	VolumeKey          string                                    `json:"volume_key"`
	ConsumerNetworkID  string                                    `json:"consumer_network_id"`
	ConsumerDockerID   string                                    `json:"consumer_docker_id"`
	ConsumerEndpointID string                                    `json:"consumer_endpoint_id"`
	StableAlias        string                                    `json:"stable_alias"`
	ConsumerIP         netip.Addr                                `json:"consumer_ip"`
	ConsumerSubnet     netip.Prefix                              `json:"consumer_subnet"`
	Primary            postgres16protocol.RecoveryCatalogPrimary `json:"primary"`
	ObservedAt         time.Time                                 `json:"observed_at"`
}

func ValidManagedPostgresAdoptionSubnet(subnet netip.Prefix) bool {
	return subnet.IsValid() && subnet == subnet.Masked() && subnet.Addr().Is4() && subnet.Addr().IsPrivate() &&
		subnet.Bits() <= 30
}

func (observation ManagedPostgresAdoptionPreflight) Validate(
	target PostgresRecoveryCatalogTarget,
	subnet netip.Prefix,
) error {
	prior := target.Predecessor
	if observation.PriorReference != target.PriorReference || observation.Actor.Validate() != nil ||
		observation.Actor.Executor != workexecution.Agent || observation.Actor.HostID != prior.HostID ||
		observation.ContainerID != prior.Target.ContainerID || observation.ImageID != prior.Target.ImageID ||
		!observation.StartedAt.Equal(prior.Target.StartedAt) || !observation.Storage.Valid() ||
		observation.VolumeID != prior.Target.DataVolumeID || observation.VolumeKey != prior.Target.DataVolumeKey ||
		observation.ConsumerNetworkID != prior.ConsumerNetworkID || observation.StableAlias != backingendpoint.New(prior.Target.ServiceID) ||
		!workloadimage.LocalIDValid(
			"sha256:"+observation.ConsumerDockerID,
		) || !workloadimage.LocalIDValid("sha256:"+observation.ConsumerEndpointID) ||
		observation.ConsumerDockerID == observation.ConsumerEndpointID || !ValidManagedPostgresAdoptionSubnet(subnet) ||
		observation.ConsumerSubnet != subnet || ipam.ValidateUsableIPv4(subnet, observation.ConsumerIP) != nil ||
		observation.Primary.Validate() != nil || observation.Primary.PostmasterStartedAt.Before(prior.Target.StartedAt.Add(-2*time.Second)) ||
		observation.ObservedAt.IsZero() || observation.ObservedAt.Location() != time.UTC ||
		observation.ObservedAt.Before(
			observation.Primary.PostmasterStartedAt,
		) || observation.ObservedAt.Before(observation.StartedAt) {
		return invalidPostgresRecoveryCatalogTarget()
	}
	return nil
}
