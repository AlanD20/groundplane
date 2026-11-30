package hierarchydeletionplanning

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/core/serviceports"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// A projected Service can still have a proxy and separate singleton from its
// acknowledged Release. Deletion must recognize both exact Docker identities.
func TestEnvironmentRemovalCapturesAcknowledgedProxyAndSingleton(t *testing.T) {
	const revision int64 = 42
	stamp := time.Date(2026, 9, 13, 12, 0, 0, 0, time.UTC)
	environmentID := ids.NewAt(ids.KindEnvironment, stamp, 1)
	serviceID := ids.NewAt(ids.KindService, stamp, 2)
	releaseID := ids.NewAt(ids.KindDeployment, stamp, 3)
	networkID := ids.NewAt(ids.KindNetwork, stamp, 4)
	volumeID := ids.NewAt(ids.KindVolume, stamp, 5)
	planID := ids.NewAt(ids.KindPlan, stamp, 6)
	project := "gp-" + strings.ToLower(environmentID)
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	base := &agentpb.ComposeArtifact{
		ArtifactId: ids.NewAt(ids.KindConfig, stamp, 7), OwnerId: environmentID,
		OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: project,
		AuthorizedVolumeDir: "/var/lib/groundplane/vol/" + ids.NewAt(ids.KindTenant, stamp, 8) + "/" +
			ids.NewAt(ids.KindProject, stamp, 9) + "/" + environmentID,
		CanonicalYaml: []byte("services: {}\n"),
		Networks: []*agentpb.ComposeNetwork{{NetworkId: networkID, ComposeName: "private", DockerName: network,
			ExpectedLabels: removalArtifactFixtureLabels(environmentID, "network")}},
		Volumes: []*agentpb.ComposeVolume{{VolumeId: volumeID, ComposeName: "data", DockerName: project + "_data",
			ExpectedLabels: removalArtifactFixtureLabels(environmentID, "volume")}},
	}
	yamlDigest := sha256.Sum256(base.CanonicalYaml)
	base.YamlSha256 = yamlDigest[:]
	proxyConfig, err := release.RenderProxyConfig(serviceproxy.Caddy, "scope-probe", releaseID,
		release.WorkloadSingleton, 4, []release.ProxyPort{{Port: 8080, Protocol: serviceports.TCP}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	proxyChild := bytes.Repeat([]byte{0xab}, sha256.Size)
	proxy := &agentpb.ComposeService{
		ServiceId: serviceID, ComposeName: "scope-probe", ExpectedReplicas: 1,
		Role:                agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_STABLE_PROXY,
		ProxyImplementation: agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY,
		ProxyConfigJson:     proxyConfig.JSON, ProxyConfigSha256: proxyConfig.SHA256[:],
		ImageReference:   "docker.io/library/caddy@sha256:" + hex.EncodeToString(proxyChild),
		ImageChildDigest: proxyChild, ImageConfigDigest: bytes.Repeat([]byte{0xcd}, sha256.Size),
		ExpectedLabels: removalArtifactFixtureServiceLabels(environmentID, serviceID, planID, "proxy", ""),
	}
	workload := &agentpb.ComposeService{
		ServiceId: serviceID, ComposeName: "scope-probe--singleton", ExpectedReplicas: 1,
		Role:           agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_RECREATE_SINGLETON,
		ImageReference: "sha256:" + strings.Repeat("a", 64),
		ExpectedLabels: removalArtifactFixtureServiceLabels(environmentID, serviceID, planID, "singleton", releaseID),
	}
	applied := proto.CloneOf(base)
	applied.ArtifactId = ids.NewAt(ids.KindConfig, stamp, 10)
	applied.Networks, applied.Volumes = nil, nil
	applied.Services = []*agentpb.ComposeService{proxy, workload}
	staleProxy := proto.CloneOf(proxy)
	staleProxy.ExpectedLabels = removalArtifactFixtureServiceLabels(
		environmentID, serviceID, ids.NewAt(ids.KindPlan, stamp, 11), "proxy", "",
	)
	staleProxy.ImageReference = "docker.io/library/caddy@sha256:" + strings.Repeat("b", 64)
	base.Services = []*agentpb.ComposeService{staleProxy}
	identity := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.NewAt(ids.KindHost, stamp, 12),
		AgentID: ids.NewAt(ids.KindAgent, stamp, 13), Generation: 1,
	}
	input := workexecution.Input{ID: planID, SHA256: strings.Repeat("d", 64)}
	attemptID := ids.NewAt(ids.KindAttempt, stamp, 14)
	record := serviceruntimerecord.Record{
		EnvironmentID: environmentID,
		Runtime: executionplan.CandidateRuntime{
			ServiceID: serviceID, ReleaseID: releaseID, Target: "singleton", ProxyGeneration: 4,
			ProxyConfigSHA256: proxyConfig.SHA256[:], CurrentArtifact: marshalEnvironmentRemovalFixture(t, applied),
		},
		Source: serviceruntimerecord.Acknowledgement{
			TaskID: ids.NewAt(
				ids.KindTask,
				stamp,
				15,
			), WorkItemID: ids.NewAt(ids.KindWorkItem, stamp, 16), AttemptID: attemptID,
			Executor: identity, Input: input, RenderGeneration: 4, AcknowledgedAt: stamp,
			Checkpoint: workexecution.Checkpoint{
				AttemptID: attemptID, Sequence: 1, StageID: ids.NewAt(ids.KindStep, stamp, 17),
				Evidence: input, RecordedAt: stamp,
			},
		},
	}
	if err := serviceruntimerecord.Validate(record); err != nil {
		t.Fatal(err)
	}
	stored, err := releases.EncodeReleaseRecord("service-acknowledged-runtime", record)
	if err != nil {
		t.Fatal(err)
	}
	store := &environmentRemovalArtifactReader{t: t, revision: revision,
		key: serviceruntimerecord.Key(serviceID), value: stored}
	projection := keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection]{
		ReadRevision: revision, Revision: revision - 3,
		Record: environmentprojection.EnvironmentComposeProjection{
			EnvironmentID: environmentID, RenderGeneration: 5,
			ComposeArtifact: marshalEnvironmentRemovalFixture(t, base),
			DesiredServices: []services.EnvironmentServiceProjection{{
				EnvironmentID: environmentID, Desired: core.Service{ID: serviceID, Name: "scope-probe"},
			}},
		},
	}
	planner := NewPlanner(store)
	result, err := planner.captureEnvironmentRemovalArtifact(t.Context(), revision, identity.HostID, projection)
	if err != nil {
		t.Fatal(err)
	}
	var got agentpb.ComposeArtifact
	if err := proto.Unmarshal(result, &got); err != nil {
		t.Fatal(err)
	}
	actual := make(map[string]*agentpb.ComposeService, len(got.Services))
	for _, service := range got.Services {
		actual[service.ComposeName] = service
	}
	if len(got.Services) != 2 || !proto.Equal(actual[proxy.ComposeName], proxy) ||
		!proto.Equal(actual[workload.ComposeName], workload) {
		t.Fatalf("removal inventory did not capture the acknowledged proxy and singleton: %v", got.Services)
	}
	if len(got.Networks) != 1 || !proto.Equal(got.Networks[0], base.Networks[0]) ||
		len(got.Volumes) != 1 || !proto.Equal(got.Volumes[0], base.Volumes[0]) {
		t.Fatal("removal inventory changed the captured Zone or Volume")
	}
	otherHostID := ids.NewAt(ids.KindHost, stamp, 18)
	result, err = planner.captureEnvironmentRemovalArtifact(t.Context(), revision, otherHostID, projection)
	if kind, ok := errs.KindOf(err); !ok || kind != errs.KindResourceInUse || result != nil {
		t.Fatalf("removal must reject acknowledged runtime on another Host, got %d bytes and %v", len(result), err)
	}
}

func removalArtifactFixtureLabels(environmentID, kind string) []*agentpb.LabelPair {
	return []*agentpb.LabelPair{
		{Key: "com.groundplane.environment-id", Value: environmentID},
		{Key: "com.groundplane.kind", Value: kind},
		{Key: "com.groundplane.managed", Value: "true"},
	}
}

func removalArtifactFixtureServiceLabels(
	environmentID, serviceID, planID, role, releaseID string,
) []*agentpb.LabelPair {
	labels := append(removalArtifactFixtureLabels(environmentID, "service"),
		&agentpb.LabelPair{Key: "com.groundplane.plan-id", Value: planID},
	)
	if releaseID != "" {
		labels = append(labels, &agentpb.LabelPair{Key: "com.groundplane.release-id", Value: releaseID})
	}
	return append(labels,
		&agentpb.LabelPair{Key: "com.groundplane.render-generation", Value: "4"},
		&agentpb.LabelPair{Key: "com.groundplane.runtime-role", Value: role},
		&agentpb.LabelPair{Key: "com.groundplane.service-id", Value: serviceID},
	)
}

func marshalEnvironmentRemovalFixture(t *testing.T, artifact *agentpb.ComposeArtifact) []byte {
	t.Helper()
	value, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

type environmentRemovalArtifactReader struct {
	membershipStore
	t        *testing.T
	revision int64
	key      string
	value    []byte
}

func (store *environmentRemovalArtifactReader) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	store.t.Helper()
	if request.Revision != store.revision || len(request.Keys) != 1 || request.Keys[0] != store.key {
		store.t.Fatalf("runtime capture escaped its selected Service or snapshot: %v", request)
	}
	return &keyvalue.GetManyResult{ReadRevision: store.revision, ResponseRevision: store.revision + 1,
		Values: []*keyvalue.KeyValue{
			{Key: store.key, ModRevision: store.revision - 1, Value: bytes.Clone(store.value)},
		}}, nil
}
