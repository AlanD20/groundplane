package serviceobservation

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestPostgresReplicationSourceRequiresExactGenerationAndProof(t *testing.T) {
	request := observationRequest()
	target := request.GetTargets()[0]
	target.RuntimeRole, target.ReleaseId, target.Slot = "backing", "", ""
	probe := &agentpb.PostgresGenerationProbe{
		ArtifactId: ids.New(ids.KindConfig), ProjectId: ids.New(ids.KindProject),
		ComposeProject: "gp-" + strings.ToLower(target.EnvironmentId), ContainerId: strings.Repeat("a", 64),
		LocalImageId: "sha256:" + strings.Repeat("b", 64),
		ReplicationSource: &agentpb.PostgresReplicationSourceVolume{
			VolumeId:  ids.New(ids.KindVolume),
			VolumeKey: "pg-data",
		},
	}
	target.PostgresGenerationProbe = probe
	result := observationResult(request)
	row := result.GetObservations()[0]
	row.Containers = row.Containers[:1]
	row.Containers[0].Id = probe.ContainerId
	row.GetReplicas().Healthy = 1
	row.PostgresGeneration = &agentpb.PostgresGenerationObservation{
		ArtifactId: probe.ArtifactId, ContainerId: probe.ContainerId, LocalImageId: probe.LocalImageId,
		StartedAt: timestamppb.New(time.Now().UTC()), RestartPolicy: "unless-stopped",
		ReplicationSource: &agentpb.PostgresReplicationSourceObservation{
			ConfigSha256: bytes.Repeat([]byte{0xc3}, sha256.Size), DataDevice: 1, DataInode: 2,
		},
	}
	if err := ValidateRequest(request); err != nil {
		t.Fatal(err)
	}
	if err := ValidateResult(request, result); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*agentpb.ServiceObservationTarget){
		"MySQL": func(target *agentpb.ServiceObservationTarget) {
			target.MysqlGenerationProbe, target.PostgresGenerationProbe = target.PostgresGenerationProbe, nil
		},
		"absence": func(target *agentpb.ServiceObservationTarget) {
			target.PostgresGenerationProbe.AbsenceScope = &agentpb.PostgresAbsenceScope{
				ConsumerNetworkId: ids.New(ids.KindNetwork), RetainedVolumeId: ids.New(ids.KindVolume), RetainedVolumeKey: "pg-data",
			}
		},
		"ambiguous container": func(target *agentpb.ServiceObservationTarget) {
			target.PostgresGenerationProbe.ContainerId = ""
		},
		"foreign Compose project": func(target *agentpb.ServiceObservationTarget) {
			target.PostgresGenerationProbe.ComposeProject = "gp-" + strings.ToLower(ids.New(ids.KindEnvironment))
		},
		"absolute volume key": func(target *agentpb.ServiceObservationTarget) {
			target.PostgresGenerationProbe.ReplicationSource.VolumeKey = "/var/lib/postgresql"
		},
	} {
		t.Run(name, func(t *testing.T) {
			altered := proto.CloneOf(request)
			mutate(altered.Targets[0])
			if err := ValidateRequest(altered); err == nil {
				t.Fatal("accepted out-of-scope replication source request")
			}
		})
	}
	for name, mutate := range map[string]func(*agentpb.PostgresGenerationObservation){
		"omitted proof":    func(row *agentpb.PostgresGenerationObservation) { row.ReplicationSource = nil },
		"wrong generation": func(row *agentpb.PostgresGenerationObservation) { row.ContainerId = strings.Repeat("d", 64) },
		"missing inode":    func(row *agentpb.PostgresGenerationObservation) { row.ReplicationSource.DataInode = 0 },
		"missing device":   func(row *agentpb.PostgresGenerationObservation) { row.ReplicationSource.DataDevice = 0 },
		"zero digest":      func(row *agentpb.PostgresGenerationObservation) { clear(row.ReplicationSource.ConfigSha256) },
		"short digest":     func(row *agentpb.PostgresGenerationObservation) { row.ReplicationSource.ConfigSha256 = []byte{1} },
	} {
		t.Run(name, func(t *testing.T) {
			altered := proto.CloneOf(result)
			mutate(altered.Observations[0].PostgresGeneration)
			if err := ValidateResult(request, altered); err == nil {
				t.Fatal("accepted substituted or incomplete replication source proof")
			}
		})
	}
	stopped := proto.CloneOf(result)
	stopped.Observations[0].Containers[0].State, stopped.Observations[0].Containers[0].Health = "exited", "none"
	stopped.Observations[0].GetReplicas().Healthy, stopped.Observations[0].GetReplicas().Failed = 0, 1
	if err := ValidateResult(request, stopped); err == nil {
		t.Fatal("accepted a stopped replication source")
	}
	probe.ReplicationSource = nil
	if err := ValidateResult(request, result); err == nil {
		t.Fatal("accepted replication proof for an ordinary generation request")
	}
	row.PostgresGeneration.ReplicationSource = nil
	if err := ValidateResult(request, result); err != nil {
		t.Fatalf("ordinary generation observation regressed: %v", err)
	}
}
