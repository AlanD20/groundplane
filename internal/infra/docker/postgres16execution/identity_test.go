package postgres16execution

import (
	"strings"
	"testing"

	"github.com/moby/moby/api/types/mount"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestExpectedPostgresSocketFollowsAdmittedDataVolume(t *testing.T) {
	socket := postgres16protocol.SocketVolume{
		EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID:     ids.New(ids.KindService),
		DataVolumeID:  ids.New(ids.KindVolume),
	}
	expected := Container{
		Socket: socket,
		Labels: map[string]string{
			"com.groundplane.environment-id": socket.EnvironmentID,
			"com.groundplane.service-id":     socket.ServiceID,
			"com.docker.compose.project":     socket.ProjectName(),
		},
		Mounts: []Mount{
			{
				Destination: postgresDataPath,
				Type:        mount.TypeVolume,
				Name:        "gp_vol_" + strings.ToLower(socket.DataVolumeID),
			},
			{
				Destination: postgres16protocol.SocketDirectory,
				Type:        mount.TypeVolume,
				Name:        socket.DockerName(),
				Source:      "/var/lib/docker/volumes/" + socket.DockerName() + "/_data",
				Driver:      "local",
				RW:          true,
			},
		},
	}
	if !validExpectedMounts(expected) {
		t.Fatal("expected to admit the socket for the selected data volume")
	}
	expected.Mounts[0].Name = "gp_vol_" + strings.ToLower(ids.New(ids.KindVolume))
	if validExpectedMounts(expected) {
		t.Fatal("admitted a scoped socket with a different data volume")
	}
	expected.Socket.DataVolumeID = ""
	if validExpectedMounts(expected) {
		t.Fatal("admitted a scoped mount using service-scoped authority")
	}
	expected.Mounts[1].Name = expected.Socket.DockerName()
	expected.Mounts[1].Source = "/var/lib/docker/volumes/" + expected.Mounts[1].Name + "/_data"
	if !validExpectedMounts(expected) {
		t.Fatal("rejected the exact original service-scoped authority")
	}
}
