package backingservices

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestDirectPostgresReplicationRequiresImmutableEndpointAndTaskMembership(t *testing.T) {
	stamp := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	target := backingchange.FenceTarget{
		Engine: backingchange.Postgres, ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(ids.KindService), AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 1,
		ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64),
		ComposeName: "postgres", DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "retained",
		StartedAt: stamp.Add(-time.Minute), RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
	}
	storage := backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}
	source := PostgresReplicationWriterFenceSource{
		ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID, ServiceID: target.ServiceID, HostID: ids.New(ids.KindHost),
		TaskID: ids.New(
			ids.KindTask,
		), WorkID: ids.New(ids.KindWorkItem), WorkInput: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)},
		Original: backingchange.PostgresReplicationRuntimePin{
			Target:     target,
			Storage:    storage,
			ConfigHash: strings.Repeat("d", 64),
		},
		Revision: 44,
	}
	networkID := ids.New(ids.KindNetwork)
	artifact := directPostgresEndpointArtifact(t, target, networkID)
	prior, ref, err := executionplan.CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		executionplan.BackingInstancePredecessorCapture{Target: target, HostID: source.HostID, ServingRevision: 15,
			ConsumerNetworkID: networkID, Applied: artifact},
	)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := executionplan.OpenPostgresRecoveryCatalogTarget(prior, ref, environmentpath.DefaultVolumeRoot)
	if err != nil {
		t.Fatal(err)
	}
	actor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     source.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	proof := executionplan.ManagedPostgresAdoptionPreflight{
		PriorReference: ref, Actor: actor, ContainerID: target.ContainerID, StartedAt: target.StartedAt,
		ImageID: target.ImageID, Storage: storage, VolumeID: target.DataVolumeID, VolumeKey: target.DataVolumeKey,
		ConsumerNetworkID: networkID, ConsumerDockerID: strings.Repeat("e", 64), ConsumerEndpointID: strings.Repeat("f", 64),
		StableAlias: backingendpoint.New(target.ServiceID), ConsumerIP: netip.MustParseAddr("172.29.2.4"),
		ConsumerSubnet: netip.MustParsePrefix("172.29.2.0/24"), ObservedAt: stamp,
		Primary: postgres16protocol.RecoveryCatalogPrimary{
			ServerVersion:       "16.13",
			SystemID:            "7516445958384335921",
			PostmasterStartedAt: target.StartedAt,
		},
	}
	owner := BackupOwner{ReadRevision: source.Revision,
		Record: Record{
			ProjectID:        source.ProjectID,
			EnvironmentID:    source.EnvironmentID,
			ServiceID:        source.ServiceID,
			BackingNetworkID: networkID,
		},
		Environment: hierarchy.EnvironmentRecord{VolumeDir: artifact.AuthorizedVolumeDir}}
	runtimeGuard := keyvalue.Condition{
		Key:         backingpostgresruntime.Key(source.EnvironmentID, source.ServiceID),
		ModRevision: 15,
	}
	executorGuard := keyvalue.Condition{Key: workqueue.ExecutorKey(actor), ModRevision: 12}
	conditions := []keyvalue.Condition{
		runtimeGuard,
		executorGuard,
		{Key: ManagedPostgresInstallationKey(source.ProjectID)},
	}
	sort.Slice(conditions, func(i, j int) bool { return conditions[i].Key < conditions[j].Key })
	witness := directPostgresReplicationEndpointWitness{
		TaskID:       source.TaskID,
		WorkID:       source.WorkID,
		Plan:         source.WorkInput,
		Original:     source.Original,
		ReadRevision: 30,
		VolumeRoot:   environmentpath.DefaultVolumeRoot,
		Target:       selected,
		Subnet:       proof.ConsumerSubnet,
		Observed:     proof,
		RequestAt:    stamp.Add(-time.Second),
		ReceivedAt:   stamp.Add(time.Second),
		Conditions:   conditions,
	}
	encoded, err := recordcodec.Encode(directPostgresReplicationEndpointKind, witness)
	if err != nil {
		t.Fatal(err)
	}
	membership, err := recordcodec.Encode(
		"execution_owner",
		workqueue.ClaimOwner{TaskID: source.TaskID, WorkItemID: source.WorkID},
	)
	if err != nil {
		t.Fatal(err)
	}
	witnessKey := DirectPostgresReplicationEndpointKey(source.WorkID)
	memberKey := workqueue.TaskItemKey(source.TaskID, source.WorkID)
	store := &managedPromotionTestReader{revision: source.Revision, rows: map[string]*keyvalue.KeyValue{
		witnessKey:        {Key: witnessKey, ModRevision: 32, Version: 1, Value: encoded},
		memberKey:         {Key: memberKey, ModRevision: 32, Version: 1, Value: membership},
		runtimeGuard.Key:  {Key: runtimeGuard.Key, ModRevision: 15, Version: 1},
		executorGuard.Key: {Key: executorGuard.Key, ModRevision: 12, Version: 1},
	}}
	repository := &Repository{store: store}
	read := func() (backingchange.PostgresReplicationWriterFenceBinding, error) {
		binding, _, err := repository.readDirectPostgresReplicationEndpoint(
			context.Background(),
			source,
			owner,
			artifact,
			selected.Predecessor.AppliedArtifactSHA256,
			[]keyvalue.Condition{runtimeGuard},
		)
		return binding, err
	}
	binding, err := read()
	if err != nil || binding.Serving.EndpointID != proof.ConsumerEndpointID ||
		binding.Serving.Address != proof.ConsumerIP {
		t.Fatalf("exact ordinary Direct endpoint did not bind: %+v %v", binding, err)
	}
	if repeated, err := read(); err != nil || repeated != binding {
		t.Fatalf("reopened authority changed: %+v %v", repeated, err)
	}
	store.rows[memberKey].ModRevision++
	if _, err := read(); err == nil {
		t.Fatal("accepted a witness published separately from its Task member")
	}
	store.rows[memberKey].ModRevision--
	store.rows[executorGuard.Key].ModRevision++
	if _, err := read(); err == nil {
		t.Fatal("accepted a witness whose selected executor guard changed")
	}
}

func directPostgresEndpointArtifact(
	t *testing.T,
	target backingchange.FenceTarget,
	networkID string,
) *agentpb.ComposeArtifact {
	t.Helper()
	directory, err := environmentpath.Derive(environmentpath.DefaultVolumeRoot, environmentpath.Scope{
		ProjectKind: environmentpath.ProjectKindBacking, ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID,
	})
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	physicalVolume := "gp_vol_" + strings.ToLower(target.DataVolumeID)
	body := []byte(fmt.Sprintf(`services:
  postgres:
    image: %s
    restart: unless-stopped
    networks:
      backing: {aliases: [%s]}
    volumes:
      - {type: volume, source: retained, target: /var/lib/postgresql/data}
networks:
  backing: {external: true, name: %s}
volumes:
  retained:
    name: %s
    driver: local
    driver_opts: {type: none, o: bind, device: %s/retained}
`, target.ImageID, backingendpoint.New(target.ServiceID), network, physicalVolume, directory))
	digest := sha256.Sum256(body)
	return &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: target.EnvironmentID,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: "gp-" + strings.ToLower(target.EnvironmentID),
		AuthorizedVolumeDir: directory, CanonicalYaml: body, YamlSha256: digest[:],
		Services: []*agentpb.ComposeService{{ServiceId: target.ServiceID, ComposeName: target.ComposeName,
			ExpectedReplicas: 1, ImageReference: target.ImageID, ExpectedLabels: []*agentpb.LabelPair{
				{
					Key:   "com.groundplane.environment-id",
					Value: target.EnvironmentID,
				}, {Key: "com.groundplane.kind", Value: "service"},
				{
					Key:   "com.groundplane.managed",
					Value: "true",
				}, {Key: "com.groundplane.plan-id", Value: target.AppliedPlanID},
				{
					Key:   "com.groundplane.project-id",
					Value: target.ProjectID,
				}, {Key: "com.groundplane.render-generation", Value: "1"},
				{Key: "com.groundplane.service-id", Value: target.ServiceID},
			}}},
		Volumes: []*agentpb.ComposeVolume{{VolumeId: target.DataVolumeID, ComposeName: target.DataVolumeKey,
			DockerName: physicalVolume, ExpectedLabels: []*agentpb.LabelPair{
				{
					Key:   "com.groundplane.environment-id",
					Value: target.EnvironmentID,
				}, {Key: "com.groundplane.kind", Value: "volume"},
				{
					Key:   "com.groundplane.managed",
					Value: "true",
				}, {Key: "com.groundplane.project-id", Value: target.ProjectID},
			}}},
	}
}
