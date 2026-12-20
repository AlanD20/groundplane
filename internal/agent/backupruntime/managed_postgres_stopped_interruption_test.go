package backupruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedStoppedPostgresCleanupRequiresUnchangedOriginalAcrossRouteRead(t *testing.T) {
	started := time.Now().UTC().Add(-time.Hour)
	original := backingchange.ManagedPostgresTopology{
		Primary: backingchange.FenceTarget{ContainerID: "original", StartedAt: started,
			RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"}},
		PrimaryStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
	}
	running := backingfence.Observation{
		ContainerID: original.Primary.ContainerID,
		StartedAt:   started,
		Status:      backingfence.Running,
	}
	for _, trial := range []struct {
		name        string
		legacy      bool
		change      func(*backingfence.Observation)
		badRoute    bool
		drift       bool
		reads       int
		routeChecks int
		ok          bool
	}{
		{name: "brackets exact converged original route", reads: 2, routeChecks: 1, ok: true},
		{name: "legacy default policy reads back explicitly disabled", legacy: true, reads: 2, routeChecks: 1, ok: true,
			change: func(view *backingfence.Observation) { view.RestartDisabled = true }},
		{name: "legacy default policy retains its Docker spelling", legacy: true, reads: 2, routeChecks: 1, ok: true},
		{name: "old route could not be re-confirmed", badRoute: true, reads: 1, routeChecks: 1},
		{name: "original has stopped", reads: 1, change: func(view *backingfence.Observation) { view.Status = backingfence.Exited }},
		{name: "original restart policy no longer matches", reads: 1, change: func(view *backingfence.Observation) { view.RestartDisabled = true }},
		{name: "original storage inode changed during route read", drift: true, reads: 2, routeChecks: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			original := original
			if trial.legacy {
				original.Primary.RestartPolicy.Name = ""
			}
			reads, routeChecks := 0, 0
			err := requireManagedStoppedPostgresOriginal(t.Context(), original,
				func(context.Context) (backingfence.Observation, backingchange.PostgresStorageIdentity, error) {
					reads++
					observed, storage := running, original.PrimaryStorage
					if trial.change != nil {
						trial.change(&observed)
					}
					if trial.drift && reads == 2 {
						storage.Inode++
					}
					return observed, storage, nil
				}, func(context.Context) error {
					routeChecks++
					if trial.badRoute {
						return errors.New("old Envoy route changed")
					}
					return nil
				})
			if (err == nil) != trial.ok || reads != trial.reads || routeChecks != trial.routeChecks {
				t.Fatalf("private cleanup authority err=%v reads=%d route checks=%d", err, reads, routeChecks)
			}
		})
	}
}
