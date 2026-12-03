package etcd

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/serviceremovalwork"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestServiceRemovalCapturesStatelessMovedRuntime(t *testing.T) {
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	repository := &ServiceRepository{store: store}
	runtime := moveDestinationFixture(t).Runtime
	artifact := new(agentpb.ComposeArtifact)
	if err := proto.Unmarshal(runtime.Runtime.CurrentArtifact, artifact); err != nil {
		t.Fatal(err)
	}
	artifact.AuthorizedVolumeDir = "/var/lib/groundplane/vol/" + runtime.EnvironmentID
	var err error
	runtime.Runtime.CurrentArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	referenceBytes := stageTestRuntimeConfiguration(t, store, runtime.EnvironmentID, 1)
	reference, err := runtimeconfiguration.DecodeReference(referenceBytes)
	if err != nil {
		t.Fatal(err)
	}
	runtime.Configuration = &reference
	task := ids.New(ids.KindTask)
	input := serviceremovalwork.Input{
		TaskID: task, WorkItemID: ids.New(ids.KindWorkItem), PlanID: ids.New(ids.KindPlan),
		Scope: workexecution.Scope{
			TenantID: ids.New(
				ids.KindTenant,
			), ProjectID: ids.New(ids.KindProject), EnvironmentID: runtime.EnvironmentID,
		},
		ServiceID: runtime.Runtime.ServiceID, ServiceName: "echo",
		ServiceRevision: 1, RuntimeSourceRevision: 1,
		DesiredRevisionID: task, BaseRevisionID: ids.New(ids.KindTask),
		DesiredSHA256: strings.Repeat("a", 64), Generation: 2,
		CreatedAt: runtime.Source.AcknowledgedAt, HostID: runtime.Source.Executor.HostID, Runtime: &runtime,
	}
	revision := store.revision
	removal, guards, err := repository.captureRemovalConfiguration(ctx, input, revision)
	if err != nil {
		t.Fatal(err)
	}
	head := runtimeconfiguration.HeadKey(runtime.EnvironmentID)
	if removal.Configuration == nil || *removal.Configuration != reference || removal.ConfigurationRevision != 0 ||
		len(guards) != 2 || guards[0] != (keyvalue.Condition{Key: head}) || guards[1].ModRevision <= 0 {
		t.Fatalf("stateless removal failed to preserve the runtime source and absent head: %+v", guards)
	}
	item, err := serviceremovalwork.NewItem(removal, removal.CreatedAt.AddDate(0, 0, 1))
	if err != nil || item.Placement.HostID != runtime.Source.Executor.HostID {
		t.Fatalf("stateless removal did not target the acknowledged Agent: %+v %v", item.Placement, err)
	}
	_, pinChange, err := repository.prepareRemovalSecretPins(ctx, removal, revision, guards)
	if err != nil || len(pinChange.Mutations) != 0 {
		t.Fatalf("empty snapshot acquired Secret retention: %+v %v", pinChange, err)
	}

	root := guards[1].Key
	put := func(key string, value []byte) {
		t.Helper()
		result, err := store.Transact(
			ctx,
			nil,
			[]keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}},
		)
		if err != nil || !result.Succeeded {
			t.Fatalf("fixture write for %s failed: %+v %v", key, result, err)
		}
	}
	assertStaleCaptureFenced := func(key string, value []byte) {
		t.Helper()
		put(key, value)
		result, err := store.Transact(ctx, guards, []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: "/test/remove-published", Value: []byte("published")},
		})
		if err != nil || result.Succeeded {
			t.Fatalf("removal published after %s changed: %+v %v", key, result, err)
		}
	}
	referenceBytes = stageTestRuntimeConfiguration(t, store, runtime.EnvironmentID, 2)
	assertStaleCaptureFenced(head, referenceBytes)
	selected, _, err := repository.captureRemovalConfiguration(ctx, input, store.revision)
	if err != nil || selected.Configuration == nil || selected.Configuration.ID == reference.ID ||
		selected.ConfigurationRevision != store.revision {
		t.Fatalf("existing files head did not take precedence over the former empty snapshot: %v", err)
	}
	result, err := store.Transact(ctx, nil, []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: head}})
	if err != nil || !result.Succeeded {
		t.Fatalf("could not restore the test head's original absence: %+v %v", result, err)
	}
	assertStaleCaptureFenced(root, []byte(`{"invalid":"manifest"}`))
	if _, _, err := repository.captureRemovalConfiguration(ctx, input, store.revision); err == nil {
		t.Fatal("removal accepted a corrupt configuration root")
	}
}
