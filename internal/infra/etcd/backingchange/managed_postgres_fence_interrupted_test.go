package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedManagedPostgresFenceRequiresExactTimelyShutdown(t *testing.T) {
	granted := time.Now().UTC()
	shutdown := granted.Add(2 * time.Second)
	stopped := granted.Add(4 * time.Second)
	deadline := granted.Add(20 * time.Second)
	now := deadline.Add(time.Second)
	storage := change.PostgresStorageIdentity{Device: 5, Inode: 80}
	target := change.FenceTarget{Engine: change.Postgres, ContainerID: "original", StartedAt: granted.Add(-time.Hour),
		RestartPolicy: change.RestartPolicy{Name: "unless-stopped"}}
	scope := InterruptedManagedPostgresFence{
		Forward: workexecution.Attempt{Deadline: deadline}, GrantRevision: 10, DisableRevision: 11,
		ShutdownRevision: 12, ShutdownAt: shutdown, ShutdownExpiresAt: deadline,
		Candidate: executionplan.DormantBackingCandidate{DataDevice: 5, DataInode: 81},
		Original: change.ManagedPostgresTopology{
			Primary:        target,
			PrimaryStorage: storage,
			ConfigSHA256:   "original-config",
			Route:          backingendpoint.ManagedRoute{Generation: 6},
		},
	}
	readback := InterruptedManagedPostgresFenceReadback{
		ShutdownRevision: 12, ShutdownAt: shutdown, ShutdownExpiresAt: deadline, ConfigSHA256: "original-config",
		Route: backingendpoint.ManagedObservation{ActiveGeneration: 6, SavedGeneration: 6, RestartGeneration: 6},
		Request: PostgresFenceReceiptRequest{GrantRevision: 10, ObservedAt: now, Present: &PostgresFencePresent{
			ContainerID: target.ContainerID, StartedAt: target.StartedAt, FinishedAt: stopped,
			Status: "exited", RestartDisabled: true, Storage: storage}},
	}
	if !validInterruptedManagedPostgresFenceReadback(scope, readback, now) {
		t.Fatal("late readback of an in-window shutdown must be accepted")
	}
	for _, trial := range []struct {
		name   string
		change func(*InterruptedManagedPostgresFenceReadback)
	}{
		{"substituted action", func(value *InterruptedManagedPostgresFenceReadback) { value.ShutdownRevision++ }},
		{"substituted admission time", func(value *InterruptedManagedPostgresFenceReadback) {
			value.ShutdownAt = value.ShutdownAt.Add(time.Nanosecond)
		}},
		{"substituted expiration", func(value *InterruptedManagedPostgresFenceReadback) {
			value.ShutdownExpiresAt = value.ShutdownExpiresAt.Add(time.Nanosecond)
		}},
		{"stopped before admission", func(value *InterruptedManagedPostgresFenceReadback) {
			value.Request.Present.FinishedAt = shutdown.Add(-time.Nanosecond)
		}},
		{"stopped after expiry", func(value *InterruptedManagedPostgresFenceReadback) { value.Request.Present.FinishedAt = deadline }},
		{"different storage", func(value *InterruptedManagedPostgresFenceReadback) { value.Request.Present.Storage.Inode++ }},
		{"changed restart route", func(value *InterruptedManagedPostgresFenceReadback) { value.Route.RestartGeneration++ }},
		{"changed proxy config", func(value *InterruptedManagedPostgresFenceReadback) { value.ConfigSHA256 = "different-config" }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			observed, original := readback, *readback.Request.Present
			observed.Request.Present = &original
			trial.change(&observed)
			if validInterruptedManagedPostgresFenceReadback(scope, observed, now) {
				t.Fatal("substituted fence readback was accepted")
			}
		})
	}
	actions := postgresFenceActions{
		DisabledRevision: 11,
		DisabledAt:       granted.Add(time.Second),
		ShutdownRevision: 12,
		ShutdownAt:       shutdown,
	}
	if !managedPostgresFenceShutdownWindow(actions, target, granted, deadline) {
		t.Fatal("exact action timing lost recovery authority")
	}
	actions.DisabledAt = time.Time{}
	if managedPostgresFenceShutdownWindow(actions, target, granted, deadline) {
		t.Fatal("timestamp-less restart exclusion authorized recovery")
	}
}
