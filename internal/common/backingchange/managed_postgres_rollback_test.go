package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestManagedPostgresRollbackSealsReverseRouteAndRetainedStorage(t *testing.T) {
	forward := cutoverPlan(t, true)
	artifact := cutoverReference("a")
	forward.Operation, forward.Database, forward.RestoreArtifact = RestoreInstance, "", &artifact
	cutover := forwardThrough(t, forward, verifyServingIndex+1)
	host := ids.New(ids.KindHost)
	current, original, endpoint, stoppedAt := managedRollbackTestTopologies(t, forward, host, cutover)
	request := RollbackRequest{
		ID:            ids.New(ids.KindPlan),
		Retained:      originalGeneration(forward),
		EndpointEpoch: current.Route.Generation,
	}
	if _, err := PlanRollback(forward, cutover, request); err == nil {
		t.Fatal("rollback omitted consent after the candidate could accept writes")
	}
	request.DiscardCandidateWrites = true
	rollback, err := PlanRollback(forward, cutover, request)
	if err != nil {
		t.Fatal(err)
	}
	authority, approval, err := CaptureManagedPostgresRollbackAuthority(
		rollback,
		forward,
		cutover,
		endpoint,
		current,
		original,
		stoppedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	if authority.Reverse.Before != current.Route || authority.Reverse.After.Upstream != original.Route.Upstream ||
		authority.Reverse.After.ReleaseID != original.Route.ReleaseID ||
		authority.Reverse.After.Generation != current.Route.Generation+1 ||
		authority.OriginalFence != cutover.Receipts[fenceOriginalIndex].Proof {
		t.Fatal("review changed the original route identity, reused an epoch or lost its fence")
	}
	if _, err := OpenManagedPostgresRollbackAuthority(rollback, forward, cutover, endpoint, authority, approval, host); err != nil {
		t.Fatal(err)
	}
	for name, replace := range map[string]func(*ManagedPostgresRollbackAuthority){
		"adjacent inode": func(value *ManagedPostgresRollbackAuthority) { value.Original.PrimaryStorage.Inode++ },
		"same storage": func(value *ManagedPostgresRollbackAuthority) {
			value.Original.PrimaryStorage = value.Current.PrimaryStorage
		},
		"proxy moved": func(value *ManagedPostgresRollbackAuthority) {
			value.Original.ProxyUpstreamEndpointID = strings.Repeat("e", 64)
		},
		"stale epoch": func(value *ManagedPostgresRollbackAuthority) {
			value.Reverse.After.Generation = original.Route.Generation
		},
		"later fence": func(value *ManagedPostgresRollbackAuthority) {
			value.OriginalStoppedAt = current.Primary.StartedAt.Add(time.Second)
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := authority
			replace(&changed)
			if _, err := OpenManagedPostgresRollbackAuthority(rollback, forward, cutover, endpoint, changed, approval, host); err == nil {
				t.Fatal("rollback reopened altered authority")
			}
		})
	}
	if _, err := OpenManagedPostgresRollbackAuthority(rollback, forward, cutover, endpoint, authority, approval, ids.New(ids.KindHost)); err == nil {
		t.Fatal("rollback reopened on a different host")
	}
}

func managedRollbackTestTopologies(t *testing.T, forward Plan, host string, cutover Cutover) (
	ManagedPostgresTopology, ManagedPostgresTopology, ManagedEndpointAuthority, time.Time,
) {
	t.Helper()
	now := time.Now().UTC()
	oldID, proxyID := ids.New(ids.KindService), ids.New(ids.KindService)
	docker := func(char string) string { return strings.Repeat(char, 64) }
	original := ManagedPostgresTopology{
		ServiceID: forward.Service, HostID: host, OwnerHeadRevision: 7, RenderGeneration: 3, Port: 5432,
		Primary: FenceTarget{
			Engine:        Postgres,
			ProjectID:     forward.BackingProject,
			EnvironmentID: forward.Environment,
			ServiceID:     oldID,
			ComposeName: "gp-db-instance-" + strings.ToLower(
				oldID,
			),
			ContainerID:      docker("1"),
			ImageID:          "sha256:" + docker("2"),
			StartedAt:        now.Add(-time.Hour),
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 3,
			DataVolumeID:     forward.PriorVolume,
			DataVolumeKey:    "retained",
			RestartPolicy:    RestartPolicy{Name: "unless-stopped"},
		},
		Proxy: ManagedEndpointProxy{ServiceID: proxyID, ComposeName: "gp-db-proxy-" + strings.ToLower(proxyID),
			ContainerID: docker("3"), ImageID: "sha256:" + docker("4"), StartedAt: now.Add(-time.Hour),
			AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 3},
		PrimaryStorage: PostgresStorageIdentity{Device: 1, Inode: 1 << 56}, PrimaryArtifactID: ids.New(ids.KindConfig),
		PrimaryArtifactSHA256: docker("5"), PrimaryEndpointID: docker("6"),
		ConsumerNetwork:    ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("7")},
		UpstreamNetwork:    ManagedEndpointNetwork{ID: ids.New(ids.KindNetwork), DockerID: docker("8")},
		ConsumerEndpointID: docker("9"), ConsumerIP: netip.MustParseAddr("10.91.1.3"),
		ProxyUpstreamEndpointID: docker("a"), ProxyUpstreamIP: netip.MustParseAddr("10.91.2.2"),
		UpstreamSubnet: netip.MustParsePrefix("10.91.2.0/28"), SpareIP: netip.MustParseAddr("10.91.2.4"),
		Route: backingendpoint.ManagedRoute{ReleaseID: ids.New(ids.KindDeployment), Generation: forward.EndpointEpoch,
			Upstream: netip.MustParseAddr("10.91.2.3")}, ObservedAt: now.Add(-time.Minute),
	}
	seal := func(topology *ManagedPostgresTopology) {
		rendered, err := backingendpoint.RenderManagedProxy(
			topology.Route.ReleaseID,
			topology.Route.Generation,
			topology.Port,
			topology.Route.Upstream,
		)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.Sum256(rendered)
		topology.ConfigSHA256 = hex.EncodeToString(digest[:])
	}
	seal(&original)
	current := original
	current.OwnerHeadRevision, current.RenderGeneration = 11, 4
	current.Primary.ServiceID = ids.New(ids.KindService)
	current.Primary.ComposeName = "gp-db-instance-" + strings.ToLower(current.Primary.ServiceID)
	current.Primary.ContainerID, current.Primary.StartedAt = docker("b"), now.Add(time.Second)
	current.Primary.AppliedPlanID, current.Primary.RenderGeneration = forward.ID, 4
	current.Primary.DataVolumeID, current.Primary.DataVolumeKey = forward.CandidateVolume, "candidate"
	current.PrimaryStorage.Inode = 3
	current.PrimaryEndpointID, current.PrimaryArtifactID, current.ObservedAt = docker(
		"c",
	), ids.New(
		ids.KindConfig,
	), now.Add(
		5*time.Second,
	)
	current.Route = backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: original.Route.Generation + 1,
		Upstream:   original.SpareIP,
	}
	current.SpareIP = original.Route.Upstream
	seal(&current)
	endpoint := ManagedEndpointAuthority{Plan: cutover.Plan, HostID: host,
		Original: originalGeneration(
			forward,
		), OriginalVolumeKey: original.Primary.DataVolumeKey, CandidateInput: forward.CandidateInput,
		CandidateVolumeID: forward.CandidateVolume, CandidateServiceID: current.Primary.ServiceID,
		CandidateComposeName: current.Primary.ComposeName, CandidateRenderGeneration: current.Primary.RenderGeneration,
		Proxy: current.Proxy, ConsumerNetwork: current.ConsumerNetwork, ConsumerEndpointID: current.ConsumerEndpointID,
		ConsumerIP: current.ConsumerIP, UpstreamNetwork: current.UpstreamNetwork,
		Transition: backingendpoint.ManagedTransition{
			ServiceID: forward.Service,
			Port:      current.Port,
			Before:    original.Route,
			After:     current.Route,
		}}
	return current, original, endpoint, now
}
