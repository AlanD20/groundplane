package backingservices

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

func TestManagedPostgresProgressRequiresOrderedPhysicalReceipts(t *testing.T) {
	capture := managedPostgresProvisionFixture(t)
	compiled, err := CompileManagedPostgresProvision(capture)
	if err != nil {
		t.Fatal(err)
	}
	plan := compiled.Basis
	start := time.Now().UTC()
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		Input:      compiled.Reference,
		StartedAt:  &start,
		Deadline:   start.Add(time.Minute),
		TaskID:     plan.TaskID,
		WorkItemID: plan.WorkItemID,
		Direction:  workexecution.Forward,
		Executor:   workexecution.Identity{Executor: workexecution.Agent, HostID: plan.Placement.HostID},
	}
	progress := backingprovision.ManagedPostgresProgress{AttemptID: attempt.ID, Input: attempt.Input}
	var descriptor agentpb.MaterializeFile
	if err := proto.Unmarshal(plan.Environment, &descriptor); err != nil {
		t.Fatal(err)
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(plan.EnvironmentID, plan.Compose)
	if err != nil {
		t.Fatal(err)
	}
	primaryIndex := slices.IndexFunc(
		artifact.Services,
		func(service *agentpb.ComposeService) bool { return service.ServiceId == plan.PrimaryID },
	)
	socket, err := postgres16protocol.SelectSocketVolume(artifact, artifact.Services[primaryIndex])
	if err != nil || socket == nil {
		t.Fatal("fixture did not seal the primary socket", err)
	}
	storage := backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}
	primary, proxy := strings.Repeat("1", 64), strings.Repeat("2", 64)
	consumer, upstream := strings.Repeat("3", 64), strings.Repeat("4", 64)
	for index, observation := range []backingprovision.ManagedPostgresObservation{
		{Stage: backingprovision.ManagedPrepareDirectories, Storage: storage},
		{Stage: backingprovision.ManagedWriteConfiguration, ContentSHA256: hex.EncodeToString(descriptor.Sha256)},
		{Stage: backingprovision.ManagedConsumerBridge, Object: consumer}, {Stage: backingprovision.ManagedUpstreamBridge, Object: upstream},
		{Stage: backingprovision.ManagedDataVolume, Object: artifact.Volumes[0].DockerName},
		{Stage: backingprovision.ManagedSocketVolume, Object: socket.DockerName()},
		{Stage: backingprovision.ManagedPrimaryCreate, Object: primary}, {Stage: backingprovision.ManagedProxyCreate, Object: proxy},
		{Stage: backingprovision.ManagedVerifyDormant, Storage: storage, PrimaryHash: strings.Repeat("a", 64), ProxyHash: strings.Repeat("b", 64)},
		{Stage: backingprovision.ManagedStartPrimary, Object: primary}, {Stage: backingprovision.ManagedStartProxy, Object: proxy},
	} {
		admittedAt := start.Add(time.Duration(2*index+1) * time.Second)
		if !progress.CanBegin(observation.Stage) || progress.Complete() {
			t.Fatal("managed installation lost its ordered effect boundary", observation.Stage)
		}
		grant := backingprovision.ManagedPostgresGrant{Stage: observation.Stage, AdmittedAt: admittedAt}
		progress.Pending = &grant
		if err := progress.Validate(plan, attempt); err != nil ||
			progress.CanBegin(backingprovision.ManagedStartProxy) {
			t.Fatalf("pending grant was not an exclusive write boundary: %v", err)
		}
		observation.GrantRevision = int64(2*index + 11)
		observation.ObservedAt = admittedAt.Add(time.Second)
		if observation.Stage == backingprovision.ManagedStartPrimary ||
			observation.Stage == backingprovision.ManagedStartProxy {
			observation.StartedAt = admittedAt.Add(time.Millisecond)
		}
		wire := backingprovision.EncodeManagedPostgresObservation(&observation)
		if decoded := backingprovision.DecodeManagedPostgresObservation(observation.Stage, wire); decoded != observation {
			t.Fatalf("stage %s changed its evidence on the Agent channel: %+v", observation.Stage, decoded)
		}
		progress.Receipts = append(
			progress.Receipts,
			backingprovision.ManagedPostgresReceipt{Grant: grant, Observation: observation},
		)
		progress.Pending = nil
		if err := progress.Validate(plan, attempt); err != nil {
			t.Fatalf("valid stage %s was rejected: %v", observation.Stage, err)
		}
	}
	startedPrimary, _ := progress.Receipt(backingprovision.ManagedStartPrimary)
	startedProxy, _ := progress.Receipt(backingprovision.ManagedStartProxy)
	topology := backingchange.ManagedPostgresTopology{
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			DockerID: consumer,
		}, UpstreamNetwork: backingchange.ManagedEndpointNetwork{DockerID: upstream},
		PrimaryStorage: storage, ObservedAt: startedProxy.Observation.ObservedAt,
		Primary: backingchange.FenceTarget{ContainerID: primary, StartedAt: startedPrimary.Observation.StartedAt},
		Proxy:   backingchange.ManagedEndpointProxy{ContainerID: proxy, StartedAt: startedProxy.Observation.StartedAt},
	}
	if !progress.MatchesInstallation(topology) {
		t.Fatal("the exact committed primary and proxy could not complete installation")
	}
	topology.Proxy.StartedAt = topology.Proxy.StartedAt.Add(time.Millisecond)
	if progress.MatchesInstallation(topology) {
		t.Fatal("a replacement process on the same proxy container completed the original installation")
	}
	progress.Receipts[3].Observation.Object = consumer
	if err := progress.Validate(plan, attempt); err == nil {
		t.Fatal("the consumer bridge was accepted as the upstream bridge")
	}
}

func TestManagedPostgresRecoveryBindsUnacknowledgedGrant(t *testing.T) {
	compiled, err := CompileManagedPostgresProvision(managedPostgresProvisionFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	plan := compiled.Basis
	start := time.Now().UTC()
	finished := start.Add(3 * time.Second)
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: plan.Placement.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	forward := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		Input:      compiled.Reference,
		StartedAt:  &start,
		Deadline:   start.Add(time.Minute),
		TaskID:     plan.TaskID,
		WorkItemID: plan.WorkItemID,
		Direction:  workexecution.Forward,
		Executor:   identity,
		Number:     1,
		AssignedAt: start,
	}
	boundary := backingprovision.ManagedPostgresProgress{AttemptID: forward.ID, Input: forward.Input,
		Pending: &backingprovision.ManagedPostgresGrant{
			Stage:      backingprovision.ManagedPrepareDirectories,
			AdmittedAt: start.Add(time.Second),
		}}
	checkpoint, err := boundary.Checkpoint(plan, forward)
	if err != nil {
		t.Fatal(err)
	}
	failure := backingprovision.Failure{
		AttemptID:  forward.ID,
		Input:      forward.Input,
		Reason:     backingprovision.Interrupted,
		Checkpoint: &checkpoint,
		RecordedAt: finished,
	}
	_, evidence, err := backingprovision.EncodeManagedPostgresFailure(forward, plan, failure)
	if err != nil {
		t.Fatal(err)
	}
	forward.FinishedAt, forward.Outcome, forward.Result = &finished, workexecution.Failed, &evidence
	recovery := backingprovision.ManagedPostgresRecovery{Forward: forward, Failure: failure, Evidence: evidence,
		Boundary: boundary, BoundaryRevision: 10}
	wire, err := backingprovision.EncodeManagedPostgresRecovery(recovery, plan)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := backingprovision.DecodeManagedPostgresRecovery(wire, plan)
	if err != nil || reopened.Boundary.Pending == nil || *reopened.Boundary.Pending != *boundary.Pending {
		t.Fatalf("recovery lost the consumed grant with no known outcome: %v", err)
	}
	reopened.Boundary.Pending.AdmittedAt = start.Add(2 * time.Second)
	if _, err := backingprovision.EncodeManagedPostgresRecovery(reopened, plan); err == nil {
		t.Fatal("a different dispatch could stand in for the failed attempt's captured grant")
	}
	next := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		Input:      forward.Input,
		Deadline:   start.Add(2 * time.Minute),
		TaskID:     forward.TaskID,
		WorkItemID: forward.WorkItemID,
		Direction:  workexecution.Recovery,
		Executor:   identity,
		Number:     2,
		AssignedAt: finished,
	}
	if err := recovery.ValidateFor(next, plan); err != nil {
		t.Fatalf("the next cleanup could not reopen the exact failed creation: %v", err)
	}
	delivery, err := backingprovision.EncodeManagedPostgresRecoveryAssignment(next, compiled.Wire, recovery)
	if err != nil {
		t.Fatal(err)
	}
	received, deliveredPlan, deliveredRecovery, err := backingprovision.DecodeManagedPostgresRecoveryAssignment(
		delivery,
		identity,
	)
	if err != nil || !workexecution.SameAssignment(received, next) || deliveredPlan.ServiceID != plan.ServiceID ||
		deliveredRecovery.Evidence != evidence || delivery.GetManagedPostgres().GetConfiguration() != nil {
		t.Fatalf("cleanup assignment did not reopen its exact failed creation: %v", err)
	}
	received.StartedAt = &finished
	report := backingprovision.RecoveryReport{
		AttemptID:     received.ID,
		ForwardID:     forward.ID,
		Failure:       evidence,
		Input:         received.Input,
		ServiceID:     plan.ServiceID,
		Status:        backingprovision.RecoveryComplete,
		HelperStopped: true,
		FilesStopped:  true,
		RuntimeAbsent: true,
		ObservedAt:    finished.Add(time.Second),
	}
	raw, proof, err := backingprovision.EncodeManagedPostgresRecoveryReport(
		received,
		deliveredRecovery,
		deliveredPlan,
		report,
	)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, reference, err := backingprovision.DecodeManagedPostgresRecoveryReport(received, deliveredRecovery, deliveredPlan, raw); err != nil ||
		reference != proof ||
		decoded != report {
		t.Fatalf("cleanup report changed its captured proof: %v", err)
	}
	report.FilesStopped = false
	if _, _, err := backingprovision.EncodeManagedPostgresRecoveryReport(received, deliveredRecovery, deliveredPlan, report); err == nil {
		t.Fatal("cleanup completion was accepted without file-helper termination")
	}
	next.Executor.HostID = ids.New(ids.KindHost)
	if err := recovery.ValidateFor(next, plan); err == nil {
		t.Fatal("a foreign host acquired the cleanup assignment")
	}
}

func TestManagedPostgresProvisionSealsFreshOwnedBridgesAndFiles(t *testing.T) {
	input := managedPostgresProvisionFixture(t)
	plan, err := CompileManagedPostgresProvision(input)
	if err != nil {
		t.Fatal(err)
	}
	again, err := CompileManagedPostgresProvision(input)
	if err != nil || again.Reference != plan.Reference || !bytes.Equal(again.Wire, plan.Wire) {
		t.Fatalf("same native reservation produced a different installation input: %v", err)
	}
	at := time.Now().UTC()
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: input.Placement.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     plan.Basis.TaskID,
		WorkItemID: input.WorkItemID,
		Number:     1,
		Direction:  workexecution.Forward,
		Executor:   identity,
		Input:      plan.Reference,
		AssignedAt: at,
		StartedAt:  &at,
		Deadline:   at.Add(time.Minute),
	}
	opened, err := backingprovision.OpenManagedPostgresProvision(attempt, identity, plan.Wire)
	if err != nil || !bytes.Equal(opened.Compose, plan.Basis.Compose) ||
		!bytes.Equal(opened.Environment, plan.Basis.Environment) {
		t.Fatalf("current host could not open the sealed Compose and generated settings: %v", err)
	}
	for _, scope := range []string{opened.ServiceID, opened.PrimaryID, opened.ProxyID, opened.ConsumerID, opened.UpstreamID, opened.DataVolumeID} {
		if !slices.Contains(opened.Claims(), workexecution.Claim{ScopeID: scope}) ||
			!slices.Contains(opened.Claims(), workexecution.Claim{HostID: identity.HostID, ScopeID: scope}) {
			t.Fatalf("installation lost exclusive native placement on %s", scope)
		}
	}
	configurationID, err := backingprovision.ManagedPostgresBootstrapConfigurationID(plan.Basis.PlanID)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := backingprovision.EncodeManagedPostgresAssignment(
		attempt,
		plan.Wire,
		&agentpb.WorkConfigurationReference{
			ConfigurationId: configurationID, EnvironmentId: plan.Basis.EnvironmentID, Generation: 1, Sha256: bytes.Repeat([]byte{1}, 32),
		},
		10,
	)
	if err != nil {
		t.Fatal(err)
	}
	assigned, delivered, err := backingprovision.DecodeManagedPostgresAssignment(delivery, identity)
	if err != nil || !workexecution.SameAssignment(assigned, attempt) ||
		!bytes.Equal(delivered.Compose, plan.Basis.Compose) {
		t.Fatalf("native delivery changed the approved assignment or Compose: %v", err)
	}
	foreignConfiguration := proto.CloneOf(delivery)
	foreignConfiguration.ManagedPostgres.Configuration.ConfigurationId = ids.New(ids.KindConfig)
	if _, _, err := backingprovision.DecodeManagedPostgresAssignment(foreignConfiguration, identity); err == nil {
		t.Fatal("foreign bootstrap configuration was delivered with the approved plan")
	}
	missingHead := proto.CloneOf(delivery)
	missingHead.ManagedPostgres.OwnerHeadRevision = 0
	if _, _, err := backingprovision.DecodeManagedPostgresAssignment(missingHead, identity); err == nil {
		t.Fatal("assignment without its approved Blueprint head was accepted")
	}
	mixed := proto.CloneOf(delivery)
	mixed.Input = &agentpb.BackingProvisionInput{}
	if _, _, err := backingprovision.DecodeManagedPostgresAssignment(mixed, identity); err == nil {
		t.Fatal("assignment admitted both Direct and Managed provisioning inputs")
	}
	other := identity
	other.HostID = ids.New(ids.KindHost)
	attempt.Executor = other
	if _, err := backingprovision.OpenManagedPostgresProvision(attempt, other, plan.Wire); err == nil {
		t.Fatal("foreign host opened the native installation")
	}
}

func TestManagedPostgresProvisionRejectsUnsafePhysicalTopology(t *testing.T) {
	plan, err := CompileManagedPostgresProvision(managedPostgresProvisionFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	collision := plan.Basis
	collision.SpareIP = collision.ProxyIP
	if _, _, err := backingprovision.CaptureManagedPostgresProvision(collision); err == nil {
		t.Fatal("installer sealed the live proxy address as vacant")
	}
	for _, change := range []struct {
		name   string
		mutate func(map[string]any, map[string]any, map[string]any)
	}{
		{"primary bypasses proxy on consumer bridge", func(doc, primary, proxy map[string]any) {
			primary["networks"] = proxy["networks"]
		}},
		{"host port published by proxy", func(doc, primary, proxy map[string]any) {
			proxy["ports"] = []any{map[string]any{"published": "5432", "target": 5432, "protocol": "tcp"}}
		}},
		{"upstream reused as external network", func(doc, primary, proxy map[string]any) {
			for name := range primary["networks"].(map[string]any) {
				doc["networks"].(map[string]any)[name].(map[string]any)["external"] = true
			}
		}},
		{"tools directory auto-created as a host bind", func(doc, primary, proxy map[string]any) {
			for _, entry := range primary["volumes"].([]any) {
				mount := entry.(map[string]any)
				if mount["type"] == "bind" {
					delete(mount["bind"].(map[string]any), "create_host_path")
				}
			}
		}},
	} {
		t.Run(change.name, func(t *testing.T) {
			changed := plan.Basis
			artifact, err := executionplan.OpenNativePredecessorArtifact(changed.EnvironmentID, changed.Compose)
			if err != nil {
				t.Fatal(err)
			}
			var document map[string]any
			if err := yaml.Unmarshal(artifact.CanonicalYaml, &document); err != nil {
				t.Fatal(err)
			}
			services := document["services"].(map[string]any)
			var primary, proxy map[string]any
			for _, service := range artifact.Services {
				if service.ServiceId == changed.PrimaryID {
					primary = services[service.ComposeName].(map[string]any)
				} else {
					proxy = services[service.ComposeName].(map[string]any)
				}
			}
			change.mutate(document, primary, proxy)
			raw, err := yaml.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(raw)
			artifact.CanonicalYaml, artifact.YamlSha256 = raw, digest[:]
			changed.Compose, err = (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := backingprovision.CaptureManagedPostgresProvision(changed); err == nil {
				t.Fatal("installer accepted an unsafe topology with a recomputed artifact hash")
			}
		})
	}
}

func managedPostgresProvisionFixture(t *testing.T) ManagedPostgresProvisionCapture {
	t.Helper()
	_, restore := managedRestorePreparationFixture(t)
	topology := restore.Topology
	topology.Prior, topology.PriorVolume = nil, core.Volume{}
	topology.ProxyGeneration, topology.ProxyTargetRuntimeID = 1, topology.Candidate.ID
	topology.Environment.ProvisioningState = hierarchy.EnvironmentProvisioningProvisioning
	topology.Environment.CreateTaskID = ids.New(ids.KindTask)
	return ManagedPostgresProvisionCapture{PlanID: ids.New(ids.KindPlan), WorkItemID: ids.New(ids.KindWorkItem),
		Placement:  workexecution.Placement{Executor: workexecution.Agent, HostID: restore.HostID},
		VolumeRoot: environmentpath.DefaultVolumeRoot, Topology: topology,
		SpareIP: netip.MustParseAddr("10.92.3.8"), Environment: restore.CandidateEnvironment, Architecture: "amd64"}
}
