package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func prepareBackingInstanceWithPredecessor(
	t *testing.T,
	repository *BackupRuntimeRepository,
	selected backupplanning.InstanceRestoreSelection,
	hostID string,
	input BackingInstanceRestoreWorkInput,
	servingStore *memoryHierarchyStore,
) (BackingInstanceRestoreWorkInput, PreparedBackingInstanceRestoreWork) {
	t.Helper()
	plan := input.Plan
	plan.PriorAbsence = nil
	plan.PriorVolume = ids.New(ids.KindVolume)
	priorRuntime := testBackingInstancePriorArtifact(t, plan, selected.Owner.BackingNetworkID)
	service := priorRuntime.Compose.Services[0]
	target := change.FenceTarget{Engine: change.Postgres, ContainerID: strings.Repeat("d", 64),
		ImageID: "sha256:" + hex.EncodeToString(
			priorRuntime.LocalImageIdSha256,
		), StartedAt: input.Accepted.Task.CreatedAt,
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
		ComposeName: service.ComposeName, AppliedPlanID: plan.ID, RenderGeneration: priorRuntime.RenderGeneration,
		DataVolumeID: plan.PriorVolume, RestartPolicy: change.RestartPolicy{Name: "unless-stopped"}}
	capture := executionplan.BackingInstancePredecessorCapture{Target: target, HostID: hostID, ServingRevision: 4,
		Applied: priorRuntime.Compose, ConsumerNetworkID: selected.Owner.BackingNetworkID}
	if servingStore != nil {
		capture.ServingRevision = seedInterruptedRestoreAppliedPostgres(
			t,
			servingStore,
			priorRuntime,
			capture,
			input.Accepted.Task.CreatedAt,
			true,
		)
	}
	proof, reference, err := executionplan.CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		capture,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &reference
	input.Plan, input.PriorRuntime, input.PriorAbsence = plan, proof, nil
	input.Approval, err = plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := repository.PrepareBackingInstanceRestoreWork(t.Context(), input)
	if err != nil {
		t.Fatalf("prepare approved present predecessor: %v", err)
	}
	stored := testInstanceInputsFromPrepared(t, prepared)
	if !bytes.Equal(stored.PriorRuntime, proof) {
		t.Fatal("native publication dropped the exact approved predecessor bytes")
	}
	missing := input
	missing.PriorRuntime = nil
	if _, err := repository.PrepareBackingInstanceRestoreWork(t.Context(), missing); err == nil {
		t.Fatal("present predecessor plan admitted missing bytes")
	}
	capture.HostID = ids.New(ids.KindHost)
	foreign := input
	foreignProof, foreignReference, err := executionplan.CaptureBackingInstancePredecessor(
		reference.ID,
		environmentpath.DefaultVolumeRoot,
		capture,
	)
	if err != nil {
		t.Fatal(err)
	}
	foreign.PriorRuntime, foreign.Plan.PriorRuntime = foreignProof, &foreignReference
	foreign.Approval, err = foreign.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PrepareBackingInstanceRestoreWork(t.Context(), foreign); err == nil {
		t.Fatal("approved proof from a different host admitted local execution")
	}
	return input, prepared
}

func testInstanceInputsFromPrepared(
	t *testing.T,
	prepared PreparedBackingInstanceRestoreWork,
) changeledger.InstanceInputs {
	t.Helper()
	var stored changeledger.InstanceInputs
	for _, mutation := range prepared.Authority.Mutations {
		if mutation.Key == changeledger.InstanceInputsKey(prepared.Item.ID) {
			if err := json.Unmarshal(mutation.Value, &stored); err != nil {
				t.Fatal(err)
			}
			return stored
		}
	}
	t.Fatal("native restore did not capture its InstanceInputs")
	return stored
}

func testBackingInstancePriorArtifact(
	t *testing.T,
	plan change.Plan,
	networkID string,
) *agentpb.BackingInstanceRuntime {
	t.Helper()
	plan.CandidateVolume = plan.PriorVolume
	runtime := testInstanceRestoreRuntime(plan)
	compose, service := runtime.Compose, runtime.Compose.Services[0]
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	socket := postgres16protocol.SocketVolume{EnvironmentID: plan.Environment, ServiceID: plan.Service}
	compose.CanonicalYaml = []byte(fmt.Sprintf(`services:
  postgres:
    image: %s
    restart: unless-stopped
    networks:
      consumers:
        aliases: [%s]
    volumes:
      - type: volume
        source: data
        target: /var/lib/postgresql/data
      - type: volume
        source: gp-postgres-socket
        target: /var/run/postgresql
        volume:
          nocopy: true
networks:
  consumers:
    name: %s
volumes:
  data:
    name: %s
    driver: local
    driver_opts:
      type: none
      o: bind
      device: %s/data
  gp-postgres-socket:
    name: %s
    driver: local
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
`, service.ImageReference, backingendpoint.New(plan.Service), network, compose.Volumes[0].DockerName,
		compose.AuthorizedVolumeDir, socket.DockerName(), plan.Environment, plan.Service))
	digest := sha256.Sum256(compose.CanonicalYaml)
	compose.YamlSha256 = digest[:]
	compose.Volumes[0].ComposeName = "data"
	compose.Volumes[0].ExpectedLabels = append(compose.Volumes[0].ExpectedLabels,
		&agentpb.LabelPair{Key: "com.groundplane.project-id", Value: plan.BackingProject})
	return runtime
}
