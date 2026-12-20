package backingservices

import (
	"bytes"
	"context"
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
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestManagedRestorePlannerRequiresTheInstalledProxyBeforeCandidateAdmission(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	draft.PriorRuntime, draft.PriorVolume, draft.EndpointEpoch = nil, "", 0
	identity, err := ManagedPostgresCandidateIdentity(draft.ID)
	if err != nil {
		t.Fatal(err)
	}
	at, err := ids.Timestamp(ids.KindPlan, draft.ID)
	if err != nil {
		t.Fatal(err)
	}
	name := "gp-db-instance-" + strings.ToLower(identity.ID)
	candidate := ManagedPostgresCandidateReview{
		ConsumerZone:  profile.Topology.ConsumerZone,
		Spec:          profile.Topology.CandidateSpec,
		Image:         profile.CandidateImage,
		LocalImageID:  profile.Topology.CandidateImageID,
		PostgresTools: profile.Topology.PostgresToolsImage,
		GeneratedEnv:  profile.CandidateEnvironment,
	}
	candidate.Image.ServiceID = identity.ID
	candidate.GeneratedEnv.ArtifactId = ids.DeriveAt(ids.KindConfig, at, draft.ID, "instance-restore-compose")
	candidate.GeneratedEnv.ServiceId, candidate.GeneratedEnv.ServiceName = identity.ID, name
	candidate.GeneratedEnv.Destination = environmentfile.ServiceEnvFileName(draft.Environment, name)
	owner, installed, observation := managedPostgresInstalledFixture(t, draft, profile)
	store := &managedInstallationTestStore{revision: owner.ReadRevision}
	reader, err := backingrecords.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := PlanManagedPostgresRestore(ctx, reader, owner, draft, candidate); err == nil {
		t.Fatal("candidate planned without any installed listener")
	}
	guards, mutation, err := backingrecords.PrepareManagedPostgresInstallation(owner, installed, observation)
	if err != nil {
		t.Fatal(err)
	}
	if mutation.Key != backingrecords.ManagedPostgresInstallationKey(owner.ProjectID) ||
		guards[len(guards)-1] != (keyvalue.Condition{Key: mutation.Key}) {
		t.Fatalf("installation did not require the exact no-existing-owner comparison: %v", guards)
	}
	store.row = &keyvalue.KeyValue{Key: mutation.Key, ModRevision: 11, Version: 1, Value: mutation.Value}
	review, err := PlanManagedPostgresRestore(ctx, reader, owner, draft, candidate)
	if err != nil {
		t.Fatal(err)
	}
	topology := installed.Topology
	if review.Installation != *installed.InstalledBy.Result ||
		review.Preparation.Authority.Proxy != topology.Proxy || review.Preparation.Authority.Transition.Before != topology.Route ||
		review.Preparation.Authority.CandidateServiceID != identity.ID || review.Preparation.Authority.Transition.After.Upstream != topology.SpareIP ||
		review.Preparation.Authority.CandidateRenderGeneration != topology.RenderGeneration+1 {
		t.Fatalf("planner lost the original listener or candidate allocation: %+v", review.Preparation.Authority)
	}
	admission, err := RequireManagedPostgresRestoreAdmission(ctx, reader, owner, review, topology.HostID)
	if err != nil || len(admission) == 0 ||
		admission[len(admission)-1] != (keyvalue.Condition{Key: mutation.Key, ModRevision: 11}) {
		t.Fatalf("admission lost exact installation guard: %v, %v", admission, err)
	}
	if _, err := RequireManagedPostgresRestoreAdmission(ctx, reader, owner, review, ids.New(ids.KindHost)); err == nil {
		t.Fatal("approved listener could be used on another Host")
	}
	tampered := review
	tampered.Preparation.Authority.Transition.After.Upstream = netip.MustParseAddr("10.92.3.8")
	tampered.Preparation.AuthorityInput, err = tampered.Preparation.Authority.Reference(review.Preparation.Plan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RequireManagedPostgresRestoreAdmission(ctx, reader, owner, tampered, topology.HostID); err == nil {
		t.Fatal("review admission accepted a destination beyond the installed address reservation")
	}
	ownerChanged := owner
	ownerChanged.RenderGeneration++
	if _, err := RequireManagedPostgresRestoreAdmission(ctx, reader, ownerChanged, review, topology.HostID); err == nil {
		t.Fatal("previous topology evidence survived a new desired generation")
	}
	store.row.Version++
	if _, err := RequireManagedPostgresRestoreAdmission(ctx, reader, owner, review, topology.HostID); err == nil {
		t.Fatal("overwritten installation was accepted as an initial authenticated record")
	}
}

func TestManagedPostgresInstallationNeedsConvergedPrivatePortAndDistinctAddresses(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	owner, installation, observation := managedPostgresInstalledFixture(t, draft, profile)
	if _, _, err := backingrecords.PrepareManagedPostgresInstallation(owner, installation, []byte("{}")); err == nil {
		t.Fatal("unknown live configuration passed exact installation")
	}
	for _, trial := range []struct {
		name   string
		mutate func(*backingchange.ManagedPostgresTopology)
	}{
		{"replacement port changes", func(topology *backingchange.ManagedPostgresTopology) { topology.Port = 5433 }},
		{"spare address already belongs to serving primary", func(topology *backingchange.ManagedPostgresTopology) {
			topology.SpareIP = topology.Route.Upstream
		}},
		{"consumer and upstream physical networks coincide", func(topology *backingchange.ManagedPostgresTopology) {
			topology.UpstreamNetwork.DockerID = topology.ConsumerNetwork.DockerID
		}},
		{"consumer and upstream Docker endpoints coincide", func(topology *backingchange.ManagedPostgresTopology) {
			topology.ProxyUpstreamEndpointID = topology.ConsumerEndpointID
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := installation
			trial.mutate(&changed.Topology)
			if _, _, err := backingrecords.PrepareManagedPostgresInstallation(owner, changed, observation); err == nil {
				t.Fatal("unproved Managed endpoint was installable")
			}
		})
	}
}

func TestManagedPostgresInstallationRejectsSuccessfulAttemptFromOtherRuntimeLineage(t *testing.T) {
	draft, profile := managedRestorePreparationFixture(t)
	owner, installation, observation := managedPostgresInstalledFixture(t, draft, profile)
	installation.Topology.Proxy.AppliedPlanID = ids.New(ids.KindPlan)
	proof, err := backingchange.CaptureManagedPostgresInstallationEvidence(
		installation.Topology,
		installation.InstalledBy.Input.ID,
		observation,
	)
	if err != nil {
		t.Fatal(err)
	}
	installation.InstalledBy.Result = &proof
	if _, _, err := backingrecords.PrepareManagedPostgresInstallation(owner, installation, observation); err == nil {
		t.Fatal("recorder accepted a fresh proof from a successful attempt unrelated to the installed proxy")
	}
}

type managedInstallationTestStore struct {
	keyvalue.Store
	revision int64
	row      *keyvalue.KeyValue
}

func (store *managedInstallationTestStore) GetMany(_ context.Context, request keyvalue.GetManyRequest) (
	*keyvalue.GetManyResult, error,
) {
	if request.Revision != store.revision || len(request.Keys) != 1 {
		return nil, fmt.Errorf("unexpected installation read at revision %d", request.Revision)
	}
	var row *keyvalue.KeyValue
	if store.row != nil {
		copy := *store.row
		copy.Value = bytes.Clone(store.row.Value)
		row = &copy
	}
	return &keyvalue.GetManyResult{ReadRevision: store.revision, Values: []*keyvalue.KeyValue{row}}, nil
}

func managedPostgresInstalledFixture(t *testing.T, draft backingchange.Plan, profile ManagedPostgresRestoreProfile) (
	backingrecords.BackupOwner, backingrecords.ManagedPostgresInstallation, []byte,
) {
	t.Helper()
	now, inputID := time.Now().UTC(), ids.New(ids.KindPlan)
	topology := profile.Topology
	profile.Proxy.StartedAt = now.Add(-30 * time.Second)
	profile.Proxy.AppliedPlanID = inputID
	owner := backingrecords.BackupOwner{
		Record: backingrecords.Record{ProjectID: draft.BackingProject, EnvironmentID: draft.Environment,
			ServiceID: draft.Service, BackingNetworkID: topology.ConsumerZone.ID},
		Environment: topology.Environment, Adapter: "postgres", AdapterVersion: "16", ReadRevision: 12, RenderGeneration: 2,
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: topology.PriorVolume.ID, Key: topology.PriorVolume.Key},
		},
		Conditions: []keyvalue.Condition{
			{Key: blueprints.EnvironmentBlueprintHeadKey(draft.Environment), ModRevision: 10},
		},
	}
	route := backingendpoint.ManagedRoute{
		ReleaseID:  topology.Prior.ReleaseID,
		Generation: topology.ProxyGeneration,
		Upstream:   topology.Prior.UpstreamIP,
	}
	manifest, err := backingendpoint.RenderManagedProxy(route.ReleaseID, route.Generation, 5432, route.Upstream)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(manifest)
	installed := backingchange.ManagedPostgresTopology{
		ServiceID: owner.ServiceID, OwnerHeadRevision: 10, RenderGeneration: owner.RenderGeneration, HostID: profile.HostID, Proxy: profile.Proxy,
		Primary: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ContainerID: strings.Repeat("3", 64), ImageID: topology.CandidateImageID,
			StartedAt: now.Add(-30 * time.Second), ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID,
			ServiceID: topology.Prior.ID, ComposeName: "gp-db-instance-" + strings.ToLower(topology.Prior.ID),
			AppliedPlanID: inputID, RenderGeneration: owner.RenderGeneration, DataVolumeID: topology.PriorVolume.ID,
			DataVolumeKey: topology.PriorVolume.Key, RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
		},
		PrimaryStorage: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  2,
		}, PrimaryArtifactID: ids.New(ids.KindConfig),
		PrimaryArtifactSHA256: strings.Repeat("e", 64), PrimaryEndpointID: strings.Repeat("2", 64),
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       topology.ConsumerZone.ID,
			DockerID: profile.ConsumerDockerID,
		},
		ConsumerEndpointID: profile.ConsumerEndpointID, ConsumerIP: profile.ConsumerIP,
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       topology.UpstreamNetworkID,
			DockerID: profile.UpstreamDockerID,
		},
		UpstreamSubnet: topology.UpstreamSubnet, ProxyUpstreamEndpointID: strings.Repeat("a", 64),
		ProxyUpstreamIP: topology.ProxyUpstreamIP, SpareIP: topology.Candidate.UpstreamIP,
		Route: route, Port: 5432, ConfigSHA256: hex.EncodeToString(digest[:]), ObservedAt: now.Add(-time.Second),
	}
	observation := managedInstallationEnvoyFrame(t, manifest)
	evidence, err := backingchange.CaptureManagedPostgresInstallationEvidence(installed, inputID, observation)
	if err != nil {
		t.Fatal(err)
	}
	startedAt := now.Add(-time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Direction:  workexecution.Forward,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: profile.HostID,
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Input:      workexecution.Input{ID: inputID, SHA256: strings.Repeat("d", 64)},
		Result:     &evidence,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		FinishedAt: &now,
		Deadline:   now.Add(time.Minute),
		Outcome:    workexecution.Succeeded,
	}
	return owner, backingrecords.ManagedPostgresInstallation{Topology: installed, InstalledBy: attempt}, observation
}

func managedInstallationEnvoyFrame(t *testing.T, manifest []byte) []byte {
	t.Helper()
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
		t.Fatal("failed to create a one-listener Envoy readback fixture")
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
	return bytes.Join([][]byte{manifest, source.Bootstrap, source.Discovery, admin}, []byte{10})
}
