package releaseoperation

import (
	"context"
	"slices"
	"strings"
	"testing"

	componentsdk "github.com/AlanD20/groundplane-component-sdk/component"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/hostplacement"
	"github.com/AlanD20/groundplane/internal/controller/taskplanning"
	"github.com/AlanD20/groundplane/internal/core"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
)

func TestRemoteProxyImageUsesSelectedHostAssetAndExactFetch(t *testing.T) {
	source, store, selected, projection, serviceID, compiled := remoteProxyImageFixture(t)
	if _, _, err := source.Capture(t.Context(), selected, projection, serviceID, nil); err == nil ||
		!strings.Contains(err.Error(), compiled.Reference()) {
		t.Fatalf("Fetch did not require the approved ARM64 child on the selected Host: %v", err)
	}
	for _, test := range []struct {
		name    string
		edit    func(*remoteimages.Witness)
		allowed bool
	}{
		{"older process of the same enrolled Agent", func(witness *remoteimages.Witness) { witness.Executor.Generation-- }, true},
		{"Docker reports the platform manifest digest", func(witness *remoteimages.Witness) {
			witness.LocalImageID = "sha256:" + compiled.Platform.ChildDigest
		}, true},
		{"wrong Docker config digest", func(witness *remoteimages.Witness) {
			witness.LocalImageID = "sha256:" + strings.Repeat("b", 64)
		}, false},
		{"future Agent process", func(witness *remoteimages.Witness) { witness.Executor.Generation++ }, false},
		{"different enrolled Agent", func(witness *remoteimages.Witness) { witness.Executor.AgentID = ids.New(ids.KindAgent) }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			witness := remoteimages.Witness{HostID: selected.Identity.HostID, Image: compiled.Reference(),
				LocalImageID: "sha256:" + compiled.Platform.ConfigDigest, Executor: selected.Identity}
			test.edit(&witness)
			guard := store.save(t, witness, 9)
			image, guards, err := source.Capture(t.Context(), selected, projection, serviceID, nil)
			if !test.allowed {
				if err == nil {
					t.Fatal("accepted a substituted or unrelated native Fetch")
				}
				return
			}
			head := keyvalue.Condition{Key: blueprints.EnvironmentBlueprintHeadKey(projection.Record.EnvironmentID),
				ModRevision: projection.Revision}
			if err != nil || image != compiled || len(guards) != 2 || !slices.Contains(guards, guard) ||
				!slices.Contains(guards, head) {
				t.Fatalf("captured image did not preserve Host platform, exact config and MVCC guards: %v", err)
			}
		})
	}
	projection.ReadRevision--
	if _, _, err := source.Capture(t.Context(), selected, projection, serviceID, nil); err == nil {
		t.Fatal("mixed desired state and image evidence from different revisions")
	}
}

func TestRemoteProxyImageKeepsExactHistoricalIncumbent(t *testing.T) {
	source, store, selected, projection, serviceID, compiled := remoteProxyImageFixture(t)
	historical := compiled
	historical.Platform.ChildDigest = strings.Repeat("a", 64)
	historical.Platform.ConfigDigest = strings.Repeat("b", 64)
	prior := keyvalue.Versioned[releaserender.ReleaseRenderInput]{
		ReadRevision: selected.ReadRevision, Revision: 7,
		Record: releaserender.ReleaseRenderInput{
			ReleaseID: ids.New(ids.KindDeployment), EnvironmentID: projection.Record.EnvironmentID,
			ServiceID: serviceID, ProxyImplementation: serviceproxy.Caddy, ProxyImage: &historical,
		},
	}
	store.save(t, remoteimages.Witness{HostID: selected.Identity.HostID, Image: compiled.Reference(),
		LocalImageID: "sha256:" + compiled.Platform.ConfigDigest, Executor: selected.Identity}, 9)
	if _, _, err := source.Capture(t.Context(), selected, projection, serviceID, &prior); err == nil {
		t.Fatal("a catalog update substituted a different pinned image on the incumbent proxy")
	}
	priorFetch := store.save(t, remoteimages.Witness{HostID: selected.Identity.HostID, Image: historical.Reference(),
		LocalImageID: "sha256:" + historical.Platform.ConfigDigest, Executor: selected.Identity}, 10)
	image, guards, err := source.Capture(t.Context(), selected, projection, serviceID, &prior)
	predecessor := keyvalue.Condition{Key: releases.ReleaseRenderInputStagingKey("", prior.Record.ReleaseID),
		ModRevision: prior.Revision}
	if err != nil || image != historical || !slices.Contains(guards, predecessor) ||
		!slices.Contains(guards, priorFetch) {
		t.Fatalf("historical proxy did not retain its exact image and Fetch authority: %v", err)
	}
}

func remoteProxyImageFixture(t *testing.T) (*RemoteProxyImageAuthority, *remoteProxyImageTestStore,
	hostplacement.Snapshot, keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection], string, domain.ProxyImage,
) {
	t.Helper()
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
		AgentID: ids.New(ids.KindAgent), Generation: 3}
	selected := hostplacement.Snapshot{Identity: identity, ReadRevision: 12, ProcessGeneration: [16]byte{1},
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: identity.HostID},
		Platform:  hostbindings.Platform{HostID: identity.HostID, OS: "linux", Architecture: "arm64", Variant: "v8"},
	}
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	projection := keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
		Record: releaseOperationProxyProjection(environmentID), ReadRevision: 12, Revision: 6,
	}
	projection.Record.DesiredServices = []services.EnvironmentServiceProjection{{
		EnvironmentID: environmentID, Desired: core.Service{ID: serviceID},
	}}
	plans := &taskplanning.TaskPlanResolver{}
	caddy := remoteProxyImageTestManifest("docker.io/library/caddy")
	envoy := remoteProxyImageTestManifest("docker.io/envoyproxy/envoy")
	if err := plans.EnableServiceProxyImages(caddy, envoy); err != nil {
		t.Fatal(err)
	}
	wanted := domain.ProxyImage{Repository: caddy.Repository, IndexDigest: caddy.IndexDigest, SelectedTag: caddy.Tag,
		Platform: caddy.Platforms[1]}
	caddy.Platforms[1].ConfigDigest = strings.Repeat("a", 64)
	store := &remoteProxyImageTestStore{values: map[string]keyvalue.KeyValue{}}
	source, err := NewRemoteProxyImageAuthority(store, plans)
	if err != nil {
		t.Fatal(err)
	}
	return source, store, selected, projection, serviceID, wanted
}

func remoteProxyImageTestManifest(repository string) componentsdk.OCIImage {
	return componentsdk.OCIImage{Repository: repository, IndexDigest: strings.Repeat("f", 64), Tag: "v1.2.3",
		Platforms: []componentsdk.OCIPlatform{
			{
				OS:           "linux",
				Architecture: "amd64",
				ChildDigest:  strings.Repeat("1", 64),
				ConfigDigest: strings.Repeat("2", 64),
			},
			{
				OS:           "linux",
				Architecture: "arm64",
				ChildDigest:  strings.Repeat("3", 64),
				ConfigDigest: strings.Repeat("4", 64),
			},
		},
	}
}

type remoteProxyImageTestStore struct{ values map[string]keyvalue.KeyValue }

func (store *remoteProxyImageTestStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision: request.Revision,
		Values:       make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if value, ok := store.values[key]; ok && value.ModRevision <= request.Revision {
			value.Value = slices.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}

func (store *remoteProxyImageTestStore) save(
	t *testing.T,
	witness remoteimages.Witness,
	revision int64,
) keyvalue.Condition {
	t.Helper()
	change, err := remoteimages.PrepareWitness(witness, 0)
	if err != nil {
		t.Fatal(err)
	}
	mutation := change.Mutations[0]
	store.values[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, ModRevision: revision, Value: mutation.Value}
	return keyvalue.Condition{Key: mutation.Key, ModRevision: revision}
}
