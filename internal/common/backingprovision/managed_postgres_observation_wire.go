package backingprovision

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func EncodeManagedPostgresObservation(
	observation *ManagedPostgresObservation,
) *agentpb.ManagedPostgresProvisionObservation {
	if observation == nil {
		return nil
	}
	var startedAt int64
	if !observation.StartedAt.IsZero() {
		startedAt = observation.StartedAt.UnixNano()
	}
	return &agentpb.ManagedPostgresProvisionObservation{
		GrantRevision:       observation.GrantRevision,
		ObservedAtUnixNano:  observation.ObservedAt.UnixNano(),
		Object:              observation.Object,
		DataDevice:          observation.Storage.Device,
		DataInode:           observation.Storage.Inode,
		StartedAtUnixNano:   startedAt,
		ContentSha256:       observation.ContentSHA256,
		PrimaryConfigSha256: observation.PrimaryHash,
		ProxyConfigSha256:   observation.ProxyHash,
	}
}

func DecodeManagedPostgresObservation(
	stage ManagedPostgresStage,
	value *agentpb.ManagedPostgresProvisionObservation,
) ManagedPostgresObservation {
	observation := ManagedPostgresObservation{
		Stage:         stage,
		GrantRevision: value.GetGrantRevision(),
		Object:        value.GetObject(),
		Storage: backingchange.PostgresStorageIdentity{
			Device: value.GetDataDevice(),
			Inode:  value.GetDataInode(),
		},
		ContentSHA256: value.GetContentSha256(),
		PrimaryHash:   value.GetPrimaryConfigSha256(),
		ProxyHash:     value.GetProxyConfigSha256(),
	}
	if at := value.GetObservedAtUnixNano(); at > 0 {
		observation.ObservedAt = time.Unix(0, at).UTC()
	}
	if at := value.GetStartedAtUnixNano(); at > 0 {
		observation.StartedAt = time.Unix(0, at).UTC()
	}
	return observation
}
