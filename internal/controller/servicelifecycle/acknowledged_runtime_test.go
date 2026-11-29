package servicelifecycle

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	testenvironmentprojection "github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	testkeyvalue "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	testreleasequeries "github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
	testreleaserender "github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type acknowledgedRuntimeReader struct {
	*authorityReader
	runtimes []testkeyvalue.Versioned[serviceruntimerecord.Record]
}

func (reader *acknowledgedRuntimeReader) LoadAcknowledgedServiceRuntimesAtRevision(
	_ context.Context,
	_ string,
	_ []string,
	revision int64,
) ([]testkeyvalue.Versioned[serviceruntimerecord.Record], error) {
	reader.revisions = append(reader.revisions, revision)
	return reader.runtimes, nil
}

// Rationale: SVC-15/JOURNEY-02 recovery must select the acknowledged runtime
// changed by Attach/Entry, not the older immutable Release rendering.
func TestCaptureAcknowledgedRuntimePreservesReceiptBytesAndRetainedProxy(t *testing.T) {
	const revision = int64(91)
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	releaseID, retainedReleaseID := ids.New(ids.KindDeployment), ids.New(ids.KindDeployment)
	record := acknowledgedRuntimeFixture(t, environmentID, serviceID, releaseID, retainedReleaseID)
	reader := acknowledgedRuntimeFixtureReader(record, revision)
	reader.serving.Intent.PriorServingReleaseID = retainedReleaseID
	reader.renders[releaseID] = testkeyvalue.Versioned[testreleaserender.ReleaseRenderInput]{
		Record: testreleaserender.ReleaseRenderInput{
			ReleaseID: releaseID, ServiceID: serviceID, EnvironmentID: environmentID,
			Strategy: domain.StrategyBlueGreen, PriorStrategy: domain.StrategyBlueGreen,
			CandidateTarget: domain.WorkloadBlue, PriorTarget: domain.WorkloadGreen,
			PriorArtifactID: ids.New(ids.KindConfig),
		},
		Revision: 83, ReadRevision: revision,
	}
	reader.renders[retainedReleaseID] = testkeyvalue.Versioned[testreleaserender.ReleaseRenderInput]{
		Record: testreleaserender.ReleaseRenderInput{
			ReleaseID: retainedReleaseID, ServiceID: serviceID, EnvironmentID: environmentID,
			Strategy: domain.StrategyBlueGreen, CandidateTarget: domain.WorkloadGreen,
		},
		Revision:     84,
		ReadRevision: revision,
	}
	captured, err := CaptureAcknowledgedRuntime(
		context.Background(),
		reader,
		testkeyvalue.Versioned[testenvironmentprojection.EnvironmentComposeProjection]{
			ReadRevision: revision,
		},
		environmentID,
		serviceID,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer captured.Clear()
	if captured.RuntimeRevision != 89 || captured.RetainedPriorReleaseID != retainedReleaseID ||
		captured.Release.RetainedPrior == nil || captured.Release.RetainedPrior.ReleaseID != retainedReleaseID {
		t.Fatalf("capture identity = %#v", captured)
	}
	if !bytes.Equal(record.Runtime.CurrentArtifact, captured.CurrentArtifact) ||
		captured.CurrentArtifactID != mustOpenRuntimeArtifact(
			t,
			record.Runtime.CurrentArtifact,
		).GetArtifactId() {
		t.Fatal("capture rewrote acknowledged runtime bytes or identity")
	}
	retained := new(agentpb.ComposeArtifact)
	if proto.Unmarshal(captured.RetainedPriorArtifact, retained) != nil {
		t.Fatal("open retained acknowledged runtime")
	}
	if !bytes.Equal(record.Runtime.RetainedPriorArtifact, captured.RetainedPriorArtifact) {
		t.Fatal("capture rewrote the retained acknowledged artifact")
	}
	current := new(agentpb.ComposeArtifact)
	if proto.Unmarshal(captured.CurrentArtifact, current) != nil ||
		len(current.GetServices()) != 2 ||
		!bytes.Contains(current.GetCanonicalYaml(), []byte("attached-after-release")) ||
		!bytes.Equal(
			current.GetServices()[1].GetProxyConfigJson(),
			mustOpenRuntimeArtifact(t, record.Runtime.CurrentArtifact).GetServices()[1].GetProxyConfigJson(),
		) {
		t.Fatal("capture did not preserve acknowledged network, file, or proxy bytes")
	}
	for _, used := range reader.revisions {
		if used != revision {
			t.Fatalf("runtime source read at revision %d, want %d", used, revision)
		}
	}
}

func TestCaptureAcknowledgedRuntimeRejectsMissingForeignAndMismatchedReceipts(t *testing.T) {
	const revision = int64(91)
	environmentID, serviceID := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	releaseID := ids.New(ids.KindDeployment)
	record := acknowledgedRuntimeFixture(t, environmentID, serviceID, releaseID, "")
	for _, test := range []struct {
		name   string
		mutate func(*acknowledgedRuntimeReader)
	}{
		{name: "missing", mutate: func(reader *acknowledgedRuntimeReader) { reader.runtimes = nil }},
		{name: "foreign", mutate: func(reader *acknowledgedRuntimeReader) {
			reader.runtimes[0].Record.EnvironmentID = ids.New(ids.KindEnvironment)
		}},
		{name: "target mismatch", mutate: func(reader *acknowledgedRuntimeReader) {
			reader.renders[releaseID] = testkeyvalue.Versioned[testreleaserender.ReleaseRenderInput]{
				Record: testreleaserender.ReleaseRenderInput{ReleaseID: releaseID, ServiceID: serviceID,
					EnvironmentID: environmentID, CandidateTarget: domain.WorkloadGreen},
				Revision: 83, ReadRevision: revision,
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader := acknowledgedRuntimeFixtureReader(record, revision)
			test.mutate(reader)
			if _, err := CaptureAcknowledgedRuntime(
				context.Background(),
				reader,
				testkeyvalue.Versioned[testenvironmentprojection.EnvironmentComposeProjection]{ReadRevision: revision},
				environmentID,
				serviceID,
			); err == nil {
				t.Fatal("invalid acknowledged runtime was accepted")
			}
		})
	}
}

func acknowledgedRuntimeFixtureReader(
	record serviceruntimerecord.Record,
	revision int64,
) *acknowledgedRuntimeReader {
	releaseID := record.Runtime.ReleaseID
	return &acknowledgedRuntimeReader{
		authorityReader: &authorityReader{
			serving: testreleasequeries.ServingRelease{Intent: domain.Intent{ID: releaseID},
				ProjectionRevision: 81, IntentRevision: 82, Revision: revision},
			renders: map[string]testkeyvalue.Versioned[testreleaserender.ReleaseRenderInput]{
				releaseID: {
					Record: testreleaserender.ReleaseRenderInput{
						ReleaseID:       releaseID,
						ServiceID:       record.Runtime.ServiceID,
						EnvironmentID:   record.EnvironmentID,
						CandidateTarget: domain.WorkloadBlue,
					},
					Revision: 83, ReadRevision: revision,
				},
			},
		},
		runtimes: []testkeyvalue.Versioned[serviceruntimerecord.Record]{{
			Record: record, Revision: 89, ReadRevision: revision,
		}},
	}
}

func acknowledgedRuntimeFixture(
	t *testing.T,
	environmentID string,
	serviceID string,
	releaseID string,
	retainedReleaseID string,
) serviceruntimerecord.Record {
	t.Helper()
	current, proxyConfig := acknowledgedRuntimeArtifact(
		t,
		environmentID,
		serviceID,
		releaseID,
		"blue",
		true,
	)
	runtime := executionplan.CandidateRuntime{
		ServiceID: serviceID, ReleaseID: releaseID, Target: "blue", CurrentArtifact: current,
	}
	if retainedReleaseID != "" {
		runtime.RetainedPriorArtifact, _ = acknowledgedRuntimeArtifact(
			t, environmentID, serviceID, retainedReleaseID, "green", false,
		)
	}
	runtime.ProxyGeneration = 7
	digest := sha256.Sum256(proxyConfig)
	runtime.ProxyConfigSHA256 = slices.Clone(digest[:])
	at := time.Date(2026, 9, 14, 12, 0, 0, 0, time.UTC)
	attemptID := ids.New(ids.KindAttempt)
	record := serviceruntimerecord.Record{
		EnvironmentID: environmentID,
		Runtime:       runtime,
		Source: serviceruntimerecord.Acknowledgement{
			TaskID: ids.New(
				ids.KindTask,
			), WorkItemID: ids.New(ids.KindWorkItem), AttemptID: attemptID,
			Executor: workexecution.Identity{
				Executor:   workexecution.Agent,
				HostID:     ids.New(ids.KindHost),
				AgentID:    ids.New(ids.KindAgent),
				Generation: 1,
			},
			Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
			Checkpoint: workexecution.Checkpoint{
				AttemptID: attemptID,
				Sequence:  1,
				StageID:   ids.New(ids.KindStep),
				Evidence: workexecution.Input{
					ID:     ids.New(ids.KindPlan),
					SHA256: strings.Repeat("b", 64),
				},
				RecordedAt: at,
			},
			RenderGeneration: 1, AcknowledgedAt: at,
		},
	}
	if err := serviceruntimerecord.Validate(record); err != nil {
		t.Fatal(err)
	}
	return record
}

func acknowledgedRuntimeArtifact(
	t *testing.T,
	environmentID string,
	serviceID string,
	releaseID string,
	target string,
	proxy bool,
) ([]byte, []byte) {
	t.Helper()
	image := "sha256:" + strings.Repeat(map[string]string{"blue": "a", "green": "b"}[target], 64)
	labels := []*agentpb.LabelPair{
		{Key: "com.groundplane.release-id", Value: releaseID},
		{Key: "com.groundplane.runtime-role", Value: "slot"},
		{Key: "com.groundplane.slot", Value: target},
	}
	workload := &agentpb.ComposeService{
		ServiceId: serviceID, ComposeName: "api--" + target,
		Role: agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_WORKLOAD_SLOT, Slot: target,
		ExpectedReplicas: 1, HasHealthcheck: true, ImageReference: image, ExpectedLabels: labels,
	}
	yaml := []byte("services:\n  api--" + target + ":\n    image: " + image +
		"\n    networks: [attached-after-release]\n    configs: [entry-file]\n")
	artifact := &agentpb.ComposeArtifact{
		ArtifactId: ids.New(
			ids.KindConfig,
		), OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
		OwnerId: environmentID, ProjectName: "gp-" + strings.ToLower(environmentID),
		AuthorizedVolumeDir: "/var/lib/groundplane/vol/" + environmentID,
		Services:            []*agentpb.ComposeService{workload},
	}
	var proxyConfig []byte
	if proxy {
		yaml = append(
			yaml,
			[]byte("  api--proxy:\n    image: sha256:"+strings.Repeat("c", 64)+"\n")...)
		var err error
		proxyConfig, err = serviceproxy.Render(serviceproxy.Configuration{
			Implementation: serviceproxy.Caddy,
			ReleaseID:      releaseID,
			Generation:     7,
			Ports:          []serviceproxy.Port{{Number: 8080, Protocol: serviceproxy.TCP}},
			Upstreams:      []string{"api--" + target},
		})
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(proxyConfig)
		artifact.Services = append(artifact.Services, &agentpb.ComposeService{
			ServiceId: serviceID, ComposeName: "api--proxy",
			Role:                agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_STABLE_PROXY,
			ProxyImplementation: agentpb.ServiceProxyImplementation_SERVICE_PROXY_IMPLEMENTATION_CADDY,
			ExpectedReplicas:    1, ImageReference: "sha256:" + strings.Repeat("c", 64),
			ExpectedLabels: []*agentpb.LabelPair{
				{Key: "com.groundplane.runtime-role", Value: "proxy"},
			},
			ProxyConfigJson: proxyConfig, ProxyConfigSha256: digest[:],
		})
	}
	planID := ids.New(ids.KindPlan)
	for _, service := range artifact.Services {
		service.ExpectedLabels = append([]*agentpb.LabelPair{
			{Key: "com.groundplane.plan-id", Value: planID},
			{Key: "com.groundplane.render-generation", Value: "1"},
		}, service.ExpectedLabels...)
		slices.SortFunc(service.ExpectedLabels, func(a, b *agentpb.LabelPair) int {
			return cmp.Compare(a.Key, b.Key)
		})
	}
	artifact.CanonicalYaml = yaml
	yamlDigest := sha256.Sum256(yaml)
	artifact.YamlSha256 = yamlDigest[:]
	value, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	return value, proxyConfig
}

func mustOpenRuntimeArtifact(t *testing.T, value []byte) *agentpb.ComposeArtifact {
	t.Helper()
	artifact := new(agentpb.ComposeArtifact)
	if proto.Unmarshal(value, artifact) != nil {
		t.Fatal("open acknowledged runtime artifact")
	}
	return artifact
}
