package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestManagedPostgresRollbackPreflightBracketsRouteWithExactFenceAndStorage(t *testing.T) {
	for _, trial := range []struct {
		name                string
		restartedOriginal   bool
		replacedVolumeInode bool
		wrongEndpoint       bool
	}{
		{name: "serving replacement and retained original"},
		{name: "original restarted while checking route", restartedOriginal: true},
		{name: "different data inode", replacedVolumeInode: true},
		{name: "proxy serves a different generation", wrongEndpoint: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			input := managedPostgresRollbackPreflightFixture(t)
			if err := validateManagedPostgresRollbackPreflight(input); err != nil {
				t.Fatal(err)
			}
			original, current := input.OriginalFence, backingfence.Observation{
				ContainerID: input.Current.Primary.ContainerID, StartedAt: input.Current.Primary.StartedAt,
				Status: backingfence.Running, RestartDisabled: true,
			}
			proxyChecked := false
			read := managedPostgresRollbackReadback{
				container: func(_ context.Context, target backingchange.FenceTarget) (backingfence.Observation, error) {
					if target == input.Original.Primary {
						return original, nil
					}
					if target != input.Current.Primary {
						t.Fatalf("unexpected container selection: %s", target.ContainerID)
					}
					return current, nil
				},
				storage: func(_ context.Context, target backingchange.FenceTarget) (PostgresDataIdentity, error) {
					if target == input.Original.Primary {
						data := PostgresDataIdentity(input.OriginalStorage)
						if trial.replacedVolumeInode {
							data.Inode++
						}
						return data, nil
					}
					return PostgresDataIdentity(input.Current.PrimaryStorage), nil
				},
				endpoint: func(_ context.Context, topology backingchange.ManagedPostgresTopology) ([]byte, error) {
					expected := input.Current
					expected.ObservedAt = time.Time{}
					if topology != expected {
						t.Fatal("proxy observer did not get the exact serving topology")
					}
					proxyChecked = true
					if trial.restartedOriginal {
						original.Status = backingfence.Running
					}
					if trial.wrongEndpoint {
						return nil, errs.New(errs.KindStateConflict, "fake Envoy generation changed")
					}
					return []byte("verified Envoy state"), nil
				},
			}
			observed, err := inspectManagedPostgresRollback(t.Context(), input, read)
			if trial.restartedOriginal || trial.replacedVolumeInode || trial.wrongEndpoint {
				if err == nil || observed.EnvoyReadback != nil || observed.ObservedAt != (time.Time{}) ||
					proxyChecked == trial.replacedVolumeInode {
					t.Fatalf("unsafe readback was published: %v, %v", observed, err)
				}
				return
			}
			if err != nil || !proxyChecked || observed.Current != current || observed.Original != original ||
				observed.OriginalStorage != input.OriginalStorage || observed.CurrentStorage != input.Current.PrimaryStorage ||
				string(observed.EnvoyReadback) != "verified Envoy state" || observed.ObservedAt.IsZero() {
				t.Fatalf("expected exact observations: %v, %v", observed, err)
			}
		})
	}
}

func managedPostgresRollbackPreflightFixture(t *testing.T) ManagedPostgresRollbackPreflight {
	t.Helper()
	at := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	proxy, database := ids.New(ids.KindService), ids.New(ids.KindService)
	plan := ids.New(ids.KindPlan)
	prior := backingchange.ManagedPostgresTopology{
		ServiceID: ids.New(ids.KindService), HostID: ids.New(ids.KindHost), OwnerHeadRevision: 20, RenderGeneration: 1,
		Proxy: backingchange.ManagedEndpointProxy{
			ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: at,
			ServiceID: proxy, ComposeName: "gp-db-proxy-" + strings.ToLower(proxy), AppliedPlanID: plan, RenderGeneration: 1,
		},
		Primary: backingchange.FenceTarget{
			Engine: backingchange.Postgres, ContainerID: strings.Repeat("c", 64),
			ImageID: "sha256:" + strings.Repeat("d", 64), StartedAt: at,
			ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: database,
			ComposeName: "gp-db-instance-" + strings.ToLower(database), AppliedPlanID: plan, RenderGeneration: 1,
			DataVolumeID: ids.New(
				ids.KindVolume,
			), DataVolumeKey: "db-old", RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
		},
		PrimaryStorage:    backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
		PrimaryArtifactID: ids.New(ids.KindConfig), PrimaryArtifactSHA256: strings.Repeat("1", 64),
		PrimaryEndpointID: strings.Repeat("2", 64),
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("3", 64),
		},
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       ids.New(ids.KindNetwork),
			DockerID: strings.Repeat("4", 64),
		},
		ConsumerEndpointID: strings.Repeat("5", 64), ConsumerIP: netip.MustParseAddr("172.29.1.3"),
		UpstreamSubnet: netip.MustParsePrefix("172.29.2.0/28"), ProxyUpstreamEndpointID: strings.Repeat("6", 64),
		ProxyUpstreamIP: netip.MustParseAddr("172.29.2.3"), SpareIP: netip.MustParseAddr("172.29.2.9"),
		Route: backingendpoint.ManagedRoute{
			ReleaseID:  ids.New(ids.KindDeployment),
			Generation: 1,
			Upstream:   netip.MustParseAddr("172.29.2.7"),
		},
		Port: backingchange.ManagedPostgresPort, ObservedAt: at.Add(time.Second),
	}
	prior.ConfigSHA256 = managedRollbackConfigSHA(t, prior)
	current := prior
	current.OwnerHeadRevision, current.RenderGeneration = 30, 2
	current.Primary.ServiceID, current.Primary.ContainerID = ids.New(ids.KindService), strings.Repeat("e", 64)
	current.Primary.ComposeName, current.Primary.AppliedPlanID = "gp-db-instance-"+strings.ToLower(
		current.Primary.ServiceID,
	), ids.New(
		ids.KindPlan,
	)
	current.Primary.RenderGeneration, current.Primary.StartedAt = 2, at.Add(3*time.Second)
	current.Primary.DataVolumeID, current.Primary.DataVolumeKey = ids.New(ids.KindVolume), "db-new"
	current.Primary.RestartPolicy = backingchange.RestartPolicy{Name: "no"}
	current.PrimaryStorage.Inode++
	current.PrimaryArtifactID, current.PrimaryArtifactSHA256 = ids.New(ids.KindConfig), strings.Repeat("7", 64)
	current.PrimaryEndpointID = strings.Repeat("8", 64)
	current.Route = backingendpoint.ManagedRoute{
		ReleaseID:  ids.New(ids.KindDeployment),
		Generation: 2,
		Upstream:   prior.SpareIP,
	}
	current.SpareIP, current.ObservedAt = prior.Route.Upstream, at.Add(4*time.Second)
	current.ConfigSHA256 = managedRollbackConfigSHA(t, current)
	return ManagedPostgresRollbackPreflight{
		HostID:           prior.HostID,
		VolumeRoot:       "/var/lib/groundplane/vol",
		ForwardOperation: backingchange.RestoreInstance,
		Current:          current,
		Original:         prior,
		OriginalStorage:  prior.PrimaryStorage,
		OriginalFence: backingfence.Observation{ContainerID: prior.Primary.ContainerID, Status: backingfence.Exited,
			RestartDisabled: true, StartedAt: prior.Primary.StartedAt, FinishedAt: at.Add(2 * time.Second)},
	}
}

func managedRollbackConfigSHA(t *testing.T, topology backingchange.ManagedPostgresTopology) string {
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
	digest := sha256.Sum256(manifest)
	return hex.EncodeToString(digest[:])
}
