package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackAssignmentRetainsExactPreflight(t *testing.T) {
	t.Parallel()
	attempt, saved := managedPostgresRollbackAssignmentFixture(t)
	observed := ManagedPostgresRollbackPreflightObservation{CurrentContainerID: saved.Current.Primary.ContainerID,
		CurrentStartedAt: saved.Current.Primary.StartedAt, CurrentStorage: saved.Current.PrimaryStorage,
		OriginalStorage: saved.Original.PrimaryStorage, OriginalFence: saved.OriginalFence,
		EnvoyReadback: managedRollbackEnvoyFixture(t, saved.Current), ObservedAt: attempt.StartedAt.Add(time.Second)}
	proof, err := ValidateManagedPostgresRollbackPreflight(attempt, saved, observed)
	if err != nil || proof.Validate() != nil {
		t.Fatalf("valid exact current topology and complete Envoy observation refused: %v", err)
	}
	request, err := EncodeManagedPostgresRollbackPreflightReport(attempt, observed)
	if err != nil {
		t.Fatal(err)
	}
	claimed, readback, err := OpenManagedPostgresRollbackPreflightReport(request, attempt.Executor)
	if err != nil || !workexecution.SameAssignment(claimed, attempt) || !claimed.StartedAt.Equal(*attempt.StartedAt) ||
		!bytes.Equal(readback.EnvoyReadback, observed.EnvoyReadback) {
		t.Fatalf("exact preflight changed over the wire: %v", err)
	}
	ack, err := EncodeManagedPostgresRollbackPreflightAck(request, saved.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	other := proto.CloneOf(request)
	other.CurrentDataInode++
	if _, err := OpenManagedPostgresRollbackPreflightAck(ack, other); err == nil {
		t.Fatal("preflight ACK accepted a different inode")
	}
	wrong := observed
	wrong.EnvoyReadback = []byte("only the correct configuration digest")
	if _, err := ValidateManagedPostgresRollbackPreflight(attempt, saved, wrong); err == nil {
		t.Fatal("trusted a partial Envoy readback")
	}
	wrong = observed
	wrong.CurrentStartedAt = wrong.CurrentStartedAt.Add(time.Millisecond)
	if _, err := ValidateManagedPostgresRollbackPreflight(attempt, saved, wrong); err == nil {
		t.Fatal("trusted an unreviewed restarted process")
	}
	saved.Preflight, saved.PreflightRevision = &observed, saved.ReadRevision
	wire, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	reopened, assignment, err := OpenManagedPostgresRollbackAssignment(wire, attempt.Executor)
	if err != nil || !reopened.StartedAt.Equal(*attempt.StartedAt) ||
		assignment.PreflightRevision != saved.PreflightRevision ||
		!bytes.Equal(assignment.Preflight.EnvoyReadback, observed.EnvoyReadback) ||
		assignment.Authority != saved.Authority {
		t.Fatalf("reopened Managed preflight lost reviewed or committed evidence: %v", err)
	}
	wire.Plan = []byte("mixed forward assignment")
	if _, _, err := OpenManagedPostgresRollbackAssignment(wire, attempt.Executor); err == nil {
		t.Fatal("accepted a forward input in Managed rollback")
	}
	wire.Plan = nil
	wire.ManagedPostgresRollback = append(wire.ManagedPostgresRollback, 32)
	if _, _, err := OpenManagedPostgresRollbackAssignment(wire, attempt.Executor); err == nil {
		t.Fatal("accepted noncanonical Managed assignment encoding")
	}
	unstarted := attempt
	unstarted.StartedAt = nil
	if _, err := EncodeManagedPostgresRollbackAssignment(unstarted, saved); err == nil {
		t.Fatal("an unstarted attempt published a committed preflight")
	}
	foreign := attempt
	foreign.Input.SHA256 = strings.Repeat("b", 64)
	if _, err := EncodeManagedPostgresRollbackAssignment(foreign, saved); err == nil {
		t.Fatal("Managed assignment accepted a different review approval")
	}
}

func managedPostgresRollbackAssignmentFixture(t *testing.T) (workexecution.Attempt, ManagedPostgresRollbackAssignment) {
	t.Helper()
	attempt, snapshot, _ := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	return attempt, snapshot
}

func managedPostgresRollbackAssignmentFixtureWithArtifact(
	t *testing.T,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, []byte) {
	t.Helper()
	attempt, direct, preflight, _, _ := postgresRollbackAssignmentFixture(t)
	forward := direct.ForwardPlan
	forward.Mode, forward.Maintenance, forward.EndpointEpoch = backingchange.Managed, false, 5
	past := attempt.StartedAt.Add(-time.Hour)
	docker := func(value string) string { return strings.Repeat(value, 64) }
	originalTarget := direct.OriginalRuntime.Target
	originalTarget.ServiceID = ids.New(ids.KindService)
	originalTarget.ComposeName = "gp-db-instance-" + strings.ToLower(originalTarget.ServiceID)
	originalTarget.StartedAt, originalTarget.RenderGeneration = past, 7
	capture, _ := directPredecessorFixture(t)
	artifact := capture.Applied
	service := artifact.GetServices()[0]
	yaml := strings.NewReplacer(service.ComposeName, originalTarget.ComposeName,
		service.ImageReference, originalTarget.ImageID, "/var/lib/mysql", "/var/lib/postgresql/data")
	artifact.CanonicalYaml = []byte(yaml.Replace(string(artifact.CanonicalYaml)))
	digest := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = digest[:]
	service.ComposeName, service.ImageReference, service.ServiceId = originalTarget.ComposeName, originalTarget.ImageID, originalTarget.ServiceID
	for _, label := range service.ExpectedLabels {
		if label.Key == labelServiceID {
			label.Value = originalTarget.ServiceID
		}
	}
	retained, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	retainedDigest := sha256.Sum256(retained)
	proxy := ids.New(ids.KindService)
	original := backingchange.ManagedPostgresTopology{ServiceID: forward.Service, HostID: attempt.Executor.HostID,
		OwnerHeadRevision: 7, RenderGeneration: 7, Port: 5432, Primary: originalTarget,
		PrimaryStorage: direct.OriginalFence.Storage, PrimaryArtifactID: artifact.ArtifactId,
		PrimaryArtifactSHA256: hex.EncodeToString(retainedDigest[:]), PrimaryEndpointID: docker("1"),
		Proxy: backingchange.ManagedEndpointProxy{
			ServiceID:   proxy,
			ComposeName: "gp-db-proxy-" + strings.ToLower(proxy),
			ContainerID: docker(
				"2",
			),
			ImageID:          "sha256:" + docker("3"),
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 7,
			StartedAt:        past,
		},
		ConsumerNetwork:    backingchange.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("4")},
		ConsumerEndpointID: docker("5"), ConsumerIP: netip.MustParseAddr("10.91.1.3"),
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("6")},
		UpstreamSubnet:  netip.MustParsePrefix("10.91.2.0/28"), ProxyUpstreamIP: netip.MustParseAddr("10.91.2.2"),
		ProxyUpstreamEndpointID: docker(
			"7",
		), SpareIP: netip.MustParseAddr("10.91.2.4"), ObservedAt: past.Add(time.Minute),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 5,
			Upstream:   netip.MustParseAddr("10.91.2.3"),
		},
	}
	original.ConfigSHA256 = managedRollbackConfigDigest(t, original)
	prior, err := original.Reference(original.Primary.AppliedPlanID)
	if err != nil {
		t.Fatal(err)
	}
	forward.PriorRuntime = &prior
	current := original
	current.OwnerHeadRevision, current.RenderGeneration = 11, 8
	current.Primary.ServiceID = ids.New(ids.KindService)
	current.Primary.ComposeName = "gp-db-instance-" + strings.ToLower(current.Primary.ServiceID)
	current.Primary.StartedAt, current.ObservedAt = past.Add(10*time.Minute), past.Add(11*time.Minute)
	current.Primary.AppliedPlanID, current.Primary.RenderGeneration = forward.ID, 8
	current.Primary.ContainerID, current.PrimaryEndpointID = docker("8"), docker("9")
	current.Primary.DataVolumeID, current.Primary.DataVolumeKey = forward.CandidateVolume, "candidate"
	current.PrimaryArtifactID, current.PrimaryArtifactSHA256 = ids.New(ids.KindConfig), docker("b")
	current.PrimaryStorage.Inode++
	current.Route = backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: 6,
		Upstream:   original.SpareIP,
	}
	current.SpareIP = original.Route.Upstream
	current.ConfigSHA256 = managedRollbackConfigDigest(t, current)

	ref, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := forward.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := preflight.Serving.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		cutover, err = cutover.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		receipt := backingchange.Receipt{Effect: *cutover.Pending, Observed: cutover.Pending.Target, Proof: ref,
			ObservedEndpointEpoch: cutover.Pending.EndpointEpoch}
		if receipt.Effect.Step == backingchange.VerifyCandidate {
			receipt.Observed, receipt.Proof = candidate, candidate.Runtime
		}
		cutover, err = cutover.Acknowledge(forward, receipt)
		if err != nil {
			t.Fatal(err)
		}
	}
	endpoint := backingchange.ManagedEndpointAuthority{Plan: ref, HostID: original.HostID,
		Original: backingchange.RuntimeGeneration{
			Runtime:  prior,
			VolumeID: original.Primary.DataVolumeID,
		}, OriginalVolumeKey: original.Primary.DataVolumeKey,
		CandidateInput: forward.CandidateInput, CandidateVolumeID: forward.CandidateVolume, CandidateServiceID: current.Primary.ServiceID,
		CandidateComposeName: current.Primary.ComposeName, CandidateRenderGeneration: current.Primary.RenderGeneration,
		Proxy: original.Proxy, ConsumerNetwork: original.ConsumerNetwork, ConsumerEndpointID: original.ConsumerEndpointID,
		ConsumerIP: original.ConsumerIP, UpstreamNetwork: original.UpstreamNetwork,
		Transition: backingendpoint.ManagedTransition{
			ServiceID: forward.Service,
			Port:      5432,
			Before:    original.Route,
			After:     current.Route,
		},
	}
	plan, err := backingchange.PlanRollback(forward, cutover, backingchange.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: endpoint.Original, EndpointEpoch: current.Route.Generation, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	fence := PostgresRollbackFencedRuntime{
		ContainerID: original.Primary.ContainerID,
		StartedAt:   original.Primary.StartedAt,
		FinishedAt:  past.Add(5 * time.Minute),
		Storage:     original.PrimaryStorage,
	}
	authority, approval, err := backingchange.CaptureManagedPostgresRollbackAuthority(
		plan,
		forward,
		cutover,
		endpoint,
		current,
		original,
		fence.FinishedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Input = approval
	rollback, err := plan.NewCutover(authority.Plan)
	if err != nil {
		t.Fatal(err)
	}
	return attempt, ManagedPostgresRollbackAssignment{
		Plan:           plan,
		ForwardPlan:    forward,
		ForwardCutover: cutover,
		Authority:      authority,
		Endpoint:       endpoint,
		Current:        current,
		Original:       original,
		OriginalFence:  fence,
		Progress:       rollback,
		ReadRevision:   30,
		StateRevision:  20,
	}, retained
}

func managedRollbackConfigDigest(t *testing.T, topology backingchange.ManagedPostgresTopology) string {
	t.Helper()
	raw, err := backingendpoint.RenderManagedProxy(
		topology.Route.ReleaseID,
		topology.Route.Generation,
		topology.Port,
		topology.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func managedRollbackEnvoyFixture(t *testing.T, topology backingchange.ManagedPostgresTopology) []byte {
	t.Helper()
	manifest, err := backingendpoint.RenderManagedProxy(
		topology.Route.ReleaseID,
		topology.Route.Generation,
		topology.Port,
		topology.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		t.Fatal(err)
	}
	var bootstrap struct {
		Static struct {
			Listeners []json.RawMessage `json:"listeners"`
		} `json:"static_resources"`
	}
	var discovery struct {
		Resources []json.RawMessage `json:"resources"`
		Version   string            `json:"version_info"`
	}
	if json.Unmarshal(source.Bootstrap, &bootstrap) != nil || len(bootstrap.Static.Listeners) != 1 ||
		json.Unmarshal(source.Discovery, &discovery) != nil || len(discovery.Resources) != 1 {
		t.Fatal("could not assemble valid one-listener Envoy readback")
	}
	listener := `{"@type":"type.googleapis.com/envoy.config.listener.v3.Listener",` + string(
		bootstrap.Static.Listeners[0][1:],
	)
	body := fmt.Sprintf(
		`{"configs":[{"@type":"type.googleapis.com/envoy.admin.v3.ClustersConfigDump","version_info":%q,"dynamic_active_clusters":[{"version_info":%q,"cluster":%s}]},{"@type":"type.googleapis.com/envoy.admin.v3.ListenersConfigDump","static_listeners":[{"listener":%s}]}]}`,
		discovery.Version,
		discovery.Version,
		discovery.Resources[0],
		listener,
	)
	admin := fmt.Appendf(nil, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
	return bytes.Join([][]byte{manifest, source.Bootstrap, source.Discovery, admin}, []byte{'\n'})
}
