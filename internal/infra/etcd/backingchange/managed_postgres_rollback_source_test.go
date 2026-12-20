package backingchange

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
)

func TestManagedPostgresRollbackRequiresExactLiveTopologyAndRetainedFence(t *testing.T) {
	_, _, ref, now := nativeCutoverFixture(t)
	project, environment, service := ids.New(ids.KindProject), ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	priorVolume, oldService, proxyService := ids.New(ids.KindVolume), ids.New(ids.KindService), ids.New(ids.KindService)
	oldPlan := ids.New(ids.KindPlan)
	dockerID := func(value string) string { return strings.Repeat(value, 64) }
	original := change.ManagedPostgresTopology{
		ServiceID: service, HostID: ref.Executor.HostID, OwnerHeadRevision: 7, RenderGeneration: 3, Port: 5432,
		Primary: change.FenceTarget{
			Engine: change.Postgres, ProjectID: project, EnvironmentID: environment, ServiceID: oldService,
			ComposeName: "gp-db-instance-" + strings.ToLower(
				oldService,
			), ContainerID: dockerID("1"), ImageID: "sha256:" + dockerID("2"),
			StartedAt: now.Add(-time.Hour), AppliedPlanID: oldPlan, RenderGeneration: 3,
			DataVolumeID: priorVolume, DataVolumeKey: "retained", RestartPolicy: change.RestartPolicy{Name: "unless-stopped"},
		},
		Proxy: change.ManagedEndpointProxy{
			ServiceID: proxyService, ComposeName: "gp-db-proxy-" + strings.ToLower(proxyService),
			ContainerID: dockerID("3"), ImageID: "sha256:" + dockerID("4"), StartedAt: now.Add(-time.Hour),
			AppliedPlanID: oldPlan, RenderGeneration: 3,
		},
		PrimaryStorage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, PrimaryArtifactID: ids.New(ids.KindConfig),
		PrimaryArtifactSHA256: dockerID("5"), PrimaryEndpointID: dockerID("6"),
		ConsumerNetwork:    change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: dockerID("7")},
		UpstreamNetwork:    change.ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: dockerID("8")},
		ConsumerEndpointID: dockerID("9"), ConsumerIP: netip.MustParseAddr("10.91.1.3"),
		ProxyUpstreamEndpointID: dockerID("a"), ProxyUpstreamIP: netip.MustParseAddr("10.91.2.2"),
		UpstreamSubnet: netip.MustParsePrefix("10.91.2.0/28"), SpareIP: netip.MustParseAddr("10.91.2.4"),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 3,
			Upstream:   netip.MustParseAddr("10.91.2.3"),
		},
		ObservedAt: now.Add(-time.Minute),
	}
	rendered, err := backingendpoint.RenderManagedProxy(
		original.Route.ReleaseID,
		original.Route.Generation,
		original.Port,
		original.Route.Upstream,
	)
	if err != nil {
		t.Fatal(err)
	}
	original.ConfigSHA256 = managedRollbackArtifactSHA(rendered)
	prior, err := original.Reference(oldPlan)
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{ID: ids.New(ids.KindPlan), Mode: change.Managed, BackingProject: project,
		Environment: environment, Service: service, PriorRuntime: &prior, PriorVolume: priorVolume,
		CandidateVolume: ids.New(ids.KindVolume), EndpointEpoch: original.Route.Generation}
	current := original
	current.Route = backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: original.Route.Generation + 1,
		Upstream:   original.SpareIP,
	}
	current.SpareIP = original.Route.Upstream
	current.RenderGeneration++
	current.Primary.ServiceID = ids.New(ids.KindService)
	current.Primary.ComposeName = "gp-db-instance-" + strings.ToLower(current.Primary.ServiceID)
	current.Primary.ContainerID, current.Primary.StartedAt = dockerID("b"), now.Add(time.Second)
	current.Primary.DataVolumeID, current.Primary.DataVolumeKey = plan.CandidateVolume, "candidate"
	current.Primary.RenderGeneration, current.Primary.AppliedPlanID = current.RenderGeneration, plan.ID
	current.PrimaryStorage.Inode++
	current.PrimaryEndpointID, current.PrimaryArtifactID, current.ObservedAt = dockerID(
		"c",
	), ids.New(
		ids.KindConfig,
	), now.Add(
		5*time.Second,
	)
	endpoint := change.ManagedEndpointAuthority{Proxy: original.Proxy, ConsumerNetwork: original.ConsumerNetwork,
		UpstreamNetwork: original.UpstreamNetwork, OriginalVolumeKey: original.Primary.DataVolumeKey,
		CandidateServiceID: current.Primary.ServiceID, CandidateComposeName: current.Primary.ComposeName, CandidateRenderGeneration: current.RenderGeneration,
		Transition: backingendpoint.ManagedTransition{Before: original.Route, After: current.Route}}
	serving := executionplan.PostgresServingObservation{
		ObservedAt: current.ObservedAt,
		Candidate: executionplan.StartedBackingPostgresCandidate{
			Prepared: executionplan.DormantBackingCandidate{
				ContainerID:  current.Primary.ContainerID,
				LocalImageID: current.Primary.ImageID,
				ArtifactID:   current.PrimaryArtifactID,
				DataDevice:   current.PrimaryStorage.Device,
				DataInode:    current.PrimaryStorage.Inode,
			},
			StartedAt: current.Primary.StartedAt, EndpointID: current.PrimaryEndpointID,
		},
	}
	for _, test := range []struct {
		name   string
		change func(*change.ManagedPostgresTopology)
	}{
		{name: "exact promoted primary"},
		{name: "old endpoint epoch", change: func(value *change.ManagedPostgresTopology) { value.Route.Generation-- }},
		{name: "restarted candidate", change: func(value *change.ManagedPostgresTopology) { value.Primary.StartedAt = now.Add(2 * time.Second) }},
		{name: "replaced stable proxy attachment", change: func(value *change.ManagedPostgresTopology) { value.ProxyUpstreamEndpointID = dockerID("d") }},
		{name: "same volume mapped to another inode", change: func(value *change.ManagedPostgresTopology) { value.PrimaryStorage.Inode++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			installed := backingrecords.ManagedPostgresInstallationSnapshot{
				Installation: backingrecords.ManagedPostgresInstallation{Topology: current},
				Previous:     &backingrecords.ManagedPostgresPreviousInstallation{Topology: original, Reference: prior},
			}
			if test.change != nil {
				test.change(&installed.Installation.Topology)
			}
			if matchesManagedPostgresRollbackTopology(
				plan,
				endpoint,
				ref.Executor.HostID,
				installed,
				serving,
			) != (test.change == nil) {
				t.Fatal("rollback accepted a different generation or rejected the exact one")
			}
		})
	}
	t.Run("refresh binds a new process to the exact promotion", func(t *testing.T) {
		promoted := backingrecords.ManagedPostgresTerminalPromotion{Topology: current, Authority: endpoint,
			Previous: backingrecords.ManagedPostgresPreviousInstallation{Topology: original, Reference: prior}}
		for _, trial := range []struct {
			name   string
			change func(*backingrecords.ManagedPostgresInstallationSnapshot)
		}{
			{name: "exact new process and endpoint"},
			{name: "stale process", change: func(value *backingrecords.ManagedPostgresInstallationSnapshot) {
				value.Installation.Topology.Primary.StartedAt = current.Primary.StartedAt
			}},
			{name: "different retained preimage", change: func(value *backingrecords.ManagedPostgresInstallationSnapshot) {
				value.Previous.Topology.PrimaryStorage.Inode++
			}},
			{name: "changed proxy route", change: func(value *backingrecords.ManagedPostgresInstallationSnapshot) {
				value.Installation.Topology.Route.Generation++
			}},
			{name: "changed data inode", change: func(value *backingrecords.ManagedPostgresInstallationSnapshot) {
				value.Installation.Topology.PrimaryStorage.Inode++
			}},
		} {
			t.Run(trial.name, func(t *testing.T) {
				refreshed := current
				refreshed.Primary.StartedAt, refreshed.ObservedAt = now.Add(time.Minute), now.Add(2*time.Minute)
				refreshed.PrimaryEndpointID = dockerID("d")
				previous := promoted.Previous
				snapshot := backingrecords.ManagedPostgresInstallationSnapshot{
					Revision:          42,
					PromotionRevision: 40,
					Previous:          &previous,
					Installation: backingrecords.ManagedPostgresInstallation{
						Topology:       refreshed,
						RecoveryTaskID: ids.New(ids.KindTask),
					},
				}
				if trial.change != nil {
					trial.change(&snapshot)
				}
				if matchesManagedPostgresRefreshedRollback(
					plan,
					ref.Executor.HostID,
					snapshot,
					promoted,
					serving,
				) != (trial.change == nil) {
					t.Fatal("rollback lost or substituted the recovered primary's promotion ancestry")
				}
			})
		}
	})
	t.Run("retained inode and clean fence", func(t *testing.T) {
		planRef := workexecution.Input{ID: plan.ID, SHA256: dockerID("d")}
		fenceProof := workexecution.Input{ID: plan.ID, SHA256: dockerID("e")}
		servingProof := workexecution.Input{ID: plan.ID, SHA256: dockerID("f")}
		source := ManagedPostgresRollbackSource{Forward: plan, ForwardAttempt: ref, Original: original,
			Cutover: change.Cutover{Plan: planRef, Receipts: []change.Receipt{{}, {Proof: fenceProof}}}}
		fence := PostgresFencePresent{
			ContainerID:     original.Primary.ContainerID,
			Status:          "exited",
			RestartDisabled: true,
			StartedAt:       original.Primary.StartedAt,
			FinishedAt:      now,
			Storage:         original.PrimaryStorage,
		}
		directory := "/srv/gp/platform/" + project + "/" + environment
		retained := PostgresRetainedPhysical{
			RetiredBy:       ref,
			Action:          workexecution.ActionRestore,
			ForwardTaskID:   ref.TaskID,
			ApprovedPlan:    planRef,
			FenceProof:      fenceProof,
			ServingProof:    servingProof,
			PublishedAt:     now.Add(time.Minute),
			ServiceID:       service,
			ProjectID:       project,
			EnvironmentID:   environment,
			VolumeDirectory: directory,
			Volume: change.RetainedPredecessorVolume{
				ID:  priorVolume,
				Key: original.Primary.DataVolumeKey,
			},
			ServingVolumeAtCutover: plan.CandidateVolume,
			Runtime:                &original.Primary,
			ManagedPredecessor:     &original,
			Fence:                  &fence,
			ArtifactSHA256:         original.PrimaryArtifactSHA256,
		}
		if !matchesManagedPostgresRollbackRetained(source, retained, fence, servingProof, directory) {
			t.Fatal("exact retained primary and clean fence were rejected")
		}
		changed := fence
		changed.Storage.Inode++
		retained.Fence = &changed
		if matchesManagedPostgresRollbackRetained(source, retained, fence, servingProof, directory) {
			t.Fatal("rollback accepted a substituted retained directory")
		}
	})
}
