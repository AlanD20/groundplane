package etcd

import (
	"context"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRuntimeChangePublishesWorkWithPreparedDirectWitness(t *testing.T) {
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1128, "runtime-change")
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	enroll, err := hostbindings.PrepareLocalEnrollment(ctx, store, ids.New(ids.KindAgent))
	if err != nil {
		t.Fatal(err)
	}
	if result, err := queue.Commit(ctx, enroll); err != nil || !result.Succeeded {
		t.Fatalf("enroll fixture: %+v %v", result, err)
	}
	host, err := hostbindings.ReadLocal(ctx, store, 0)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	plan := change.Plan{
		ID:              ids.New(ids.KindPlan),
		BackingProject:  backing.ProjectID,
		Environment:     backing.EnvironmentID,
		Service:         backing.ServiceID,
		Operation:       change.ChangeRuntime,
		Mode:            change.Direct,
		Maintenance:     true,
		PriorVolume:     ids.New(ids.KindVolume),
		CandidateVolume: ids.New(ids.KindVolume),
	}
	old := testBackingInstancePriorArtifact(t, plan, backing.BackingNetworkID)
	prior := change.FenceTarget{Engine: change.Postgres, ContainerID: strings.Repeat("a", 64),
		ImageID: "sha256:" + hex.EncodeToString(old.LocalImageIdSha256), StartedAt: at.Add(-time.Minute),
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
		ComposeName: old.Compose.Services[0].ComposeName, AppliedPlanID: plan.ID, RenderGeneration: old.RenderGeneration,
		DataVolumeID: plan.PriorVolume, DataVolumeKey: old.Compose.Volumes[0].ComposeName}
	pin := change.PostgresReplicationRuntimePin{
		Target:     prior,
		Storage:    change.PostgresStorageIdentity{Device: 1, Inode: 2},
		ConfigHash: strings.Repeat("b", 64),
	}
	generation, err := pin.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorRuntime = &generation.Runtime
	seedInterruptedRestoreAppliedPostgres(t, store, old, executionplan.BackingInstancePredecessorCapture{Target: prior,
		Applied: old.Compose, HostID: host.Binding.HostID, ConsumerNetworkID: backing.BackingNetworkID}, at, false)
	effective, found, err := blueprints.ReadCurrentProjection(ctx, store, plan.Environment, 0)
	if err != nil || !found {
		t.Fatalf("read fixture effective runtime: %v", err)
	}
	effective.Record.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: prior.DataVolumeID, Key: prior.DataVolumeKey, Slug: "postgres-data"},
	}
	effective.Record.DesiredServices[0].Desired.Mounts = []core.Mount{
		{Volume: prior.DataVolumeID, Mount: "/var/lib/postgresql/data"},
	}
	effective.Record.VolumeMounts = []environmentprojection.EnvironmentServiceVolumeMount{{
		ServiceID: plan.Service, VolumeID: prior.DataVolumeID, Target: "/var/lib/postgresql/data",
	}}
	effective.Record.NormalizedCompose = old.Compose.CanonicalYaml
	effective.Record.ComposeArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(old.Compose)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := environmentprojection.EncodeEnvironmentComposeProjectionStorage(effective.Record)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, nil, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: blueprints.EnvironmentBlueprintEffectiveProjectionKey(plan.Environment, effective.Record.RevisionID), Value: projected,
	}}); err != nil || !result.Succeeded {
		t.Fatalf("seed retained effective Volume: %+v %v", result, err)
	}
	repository, err := newBackupRuntimeRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	consumers, err := repository.Planner.PrepareInstanceRestoreConsumers(ctx, plan.BackingProject, 0)
	if err != nil {
		t.Fatal(err)
	}
	plan.Consumers, err = changeledger.InstanceConsumerReference(ids.New(ids.KindPlan), consumers.Consumers)
	if err != nil {
		t.Fatal(err)
	}
	candidate := testInstanceRestoreRuntime(plan)
	raw, runtime, err := executionplan.CaptureBackingInstanceRuntime(ids.New(ids.KindPlan), plan, candidate)
	if err != nil {
		t.Fatal(err)
	}
	plan.CandidateInput = runtime
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: testBackupDigest}
	task := workexecution.Task{
		ID:             ids.New(ids.KindTask),
		Actor:          workexecution.OperatorActor,
		Action:         workexecution.ActionUpdate,
		Scope:          workexecution.Scope{ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
		TargetID:       plan.BackingProject,
		TargetName:     "runtime-change",
		AcceptedIntent: &intent,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	accepted := publishPostgresAcceptedRecoveryFixture(t, queue, task)
	root := netip.MustParsePrefix("10.0.0.0/8")
	selected, err := networkreservations.NewPlanner(store).
		ReviewPostgresReplicationBridge(ctx, root, ids.New(ids.KindNetwork), consumers.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	input := PostgresRuntimeChangeWorkInput{
		Accepted:     accepted,
		HostID:       host.Binding.HostID,
		Plan:         plan,
		Approval:     approval,
		Runtime:      raw,
		ReadRevision: consumers.ReadRevision,
		ReviewGuards: selected.Conditions,
		PreparedAt:   at.Add(time.Minute),
		Slot: changeledger.PostgresReplicationSlotReview{Source: pin, AllocationNonce: [16]byte{1},
			MaximumRetainedWALBytes: 64 << 20, SeedTools: postgresRuntimeChangeToolsFixture()},
		Bridge:     selected.Topology,
		BridgePool: root,
		ProtectedSetup: changeledger.PostgresReplicationProtectedSetupReview{
			CandidateImage:     candidate.GetImageReference(),
			SourceConfigSHA256: pin.ConfigHash,
		},
	}
	if _, err := repository.PreparePostgresRuntimeChangeWork(ctx, input); err == nil {
		t.Fatal("Direct ChangeRuntime admitted without protected endpoint preparation")
	}
	input.DirectEndpoint = func(_ context.Context, source backingservices.PostgresReplicationWriterFenceSource, item workexecution.Item) (workqueue.Change, error) {
		if source.WorkID != item.ID || source.TaskID != task.ID || source.Original != pin ||
			source.WorkInput != approval ||
			source.HostID != host.Binding.HostID ||
			source.Revision != consumers.ReadRevision {
			t.Fatalf("endpoint callback opened different original authority: %+v", source)
		}
		key := backingservices.DirectPostgresReplicationEndpointKey(item.ID)
		return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: key, Value: []byte("fixture authenticated endpoint")},
			}}, nil
	}
	wrongHost := input
	wrongHost.HostID = ids.New(ids.KindHost)
	if _, err := repository.PreparePostgresRuntimeChangeWork(ctx, wrongHost); err == nil {
		t.Fatal("approved runtime change was moved to a different host")
	}
	prepared, err := repository.PreparePostgresRuntimeChangeWork(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	promote, err := queue.PrepareAcceptedTaskPromotion(
		ctx,
		accepted,
		prepared.Task,
		[]workexecution.Item{prepared.Item},
		nil,
		false,
		input.PreparedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(ctx, promote, prepared.Authority)
	if err != nil || !result.Succeeded {
		t.Fatalf("promote runtime Work: %+v %v", result, err)
	}
	keys := []string{workqueue.TaskItemKey(task.ID, prepared.Item.ID), changeledger.StateKey(prepared.Item.ID),
		backingservices.DirectPostgresReplicationEndpointKey(
			prepared.Item.ID,
		), changeledger.PostgresReplicationConsumerAccessKey(prepared.Item.ID),
		hierarchy.EnvironmentOperationLockKey(plan.Environment), networkreservations.EnvironmentPoolRegistryKey}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: result.Revision})
	if err != nil {
		t.Fatal(err)
	}
	for index, row := range read.Values {
		if row == nil || row.ModRevision != result.Revision {
			t.Fatalf("%s was not published with the native Work", keys[index])
		}
	}
}

func postgresRuntimeChangeToolsFixture() postgres16protocol.ManagedReleaseImage {
	hash := strings.Repeat("a", 64)
	profile := postgres16protocol.ManagedLaunchProfileSHA256()
	return postgres16protocol.ManagedReleaseImage{
		RepositoryDigest: "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("b", 64),
		ImageID:          "sha256:" + strings.Repeat("d", 64),
		Manifest: postgres16protocol.ManagedReleaseManifest{
			Schema: 1, OS: "linux", Architecture: "amd64", PostgreSQLMajor: 16,
			HelperSHA256: hash, GateSHA256: hash, PGDumpSHA256: hash, PGRestoreSHA256: hash,
			PSQLSHA256: hash, LaunchProfileSHA256: hex.EncodeToString(profile[:]), GateSeccompSHA256: hash,
		},
	}
}
