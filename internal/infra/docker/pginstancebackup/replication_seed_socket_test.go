package pginstancebackup

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestReplicationSeedSocketMatchesAdoptedRuntime(t *testing.T) {
	target := backingchange.FenceTarget{
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
		DataVolumeID:  ids.New(ids.KindVolume),
	}
	scoped := postgres16protocol.SocketVolume{
		EnvironmentID: target.EnvironmentID,
		ServiceID:     target.ServiceID,
		DataVolumeID:  target.DataVolumeID,
	}
	legacy, foreign := scoped, scoped
	legacy.DataVolumeID = ""
	foreign.DataVolumeID = ids.New(ids.KindVolume)
	for _, test := range []struct {
		name                string
		volume              postgres16protocol.SocketVolume
		writable, wantWrite bool
		shadow, accepted    bool
	}{
		{name: "adopted source", volume: scoped, writable: true, wantWrite: true, accepted: true},
		{name: "adopted helper", volume: scoped, accepted: true},
		{name: "service-scoped helper", volume: legacy, accepted: true},
		{name: "sibling runtime", volume: foreign},
		{name: "writable helper", volume: scoped, writable: true},
		{name: "shadowed socket", volume: scoped, shadow: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			mounts := []replicationSeedMount{{Type: "volume", Name: test.volume.DockerName(),
				Destination: socketDirectory, Writable: test.writable}}
			if test.shadow {
				mounts = append(mounts, replicationSeedMount{Type: "bind", Destination: "/var/run"})
			}
			got, err := replicationSeedSocketMount(target, mounts, test.wantWrite)
			if (err == nil) != test.accepted || test.accepted && got != test.volume {
				t.Fatalf("socket = %+v, error %v, accepted %t", got, err, test.accepted)
			}
		})
	}
}
