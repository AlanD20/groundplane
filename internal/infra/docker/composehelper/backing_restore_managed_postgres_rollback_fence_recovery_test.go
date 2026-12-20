package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestManagedPostgresRollbackFenceRecoveryRequiresExactStopWithinShutdownWindow(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	now := time.Now().UTC()
	start, deadline := now.Add(-time.Hour), now.Add(-time.Minute)
	old := workexecution.Identity{Executor: workexecution.Agent, HostID: fixture.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 2}
	replacement := old
	replacement.Generation++
	scope := executionplan.ManagedPostgresRollbackFencedRecoveryScope{
		PreflightRevision: 31, GrantRevision: 32, DisabledRevision: 33, ShutdownRevision: 34, ShutdownAdmittedAt: deadline.Add(-5 * time.Second),
		Recovery: executionplan.ManagedPostgresRollbackServingRecovery{
			Actor:      replacement,
			Revision:   35,
			AdmittedAt: now.Add(-time.Second),
			ExpiresAt:  now.Add(time.Second),
		},
	}
	input := ManagedPostgresRollbackFenceInput{
		Attempt: workexecution.Attempt{Executor: old, StartedAt: &start, Deadline: deadline},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{
			Current: fixture.Current, Original: fixture.Original, PreflightRevision: scope.PreflightRevision,
			Preflight: &executionplan.ManagedPostgresRollbackPreflightObservation{},
			OriginalFence: executionplan.PostgresRollbackFencedRuntime{ContainerID: fixture.OriginalFence.ContainerID,
				StartedAt: fixture.OriginalFence.StartedAt, FinishedAt: fixture.OriginalFence.FinishedAt, Storage: fixture.OriginalStorage},
		},
	}
	grant := ManagedPostgresRollbackFenceGrant{
		Revision:   scope.GrantRevision,
		AdmittedAt: deadline.Add(-10 * time.Second),
		Replay:     true,
	}
	if !validManagedPostgresRollbackFenceRecovery(input, grant, scope, now) {
		t.Fatal("replacement lease did not reopen its consumed shutdown after the original deadline")
	}
	unconsumed := scope
	unconsumed.ShutdownRevision = 0
	if validManagedPostgresRollbackFenceRecovery(input, grant, unconsumed, now) {
		t.Fatal("disable-only admission authorized completed-fence readback")
	}
	foreign := scope
	foreign.Recovery.Actor.HostID = ids.New(ids.KindHost)
	if validManagedPostgresRollbackFenceRecovery(input, grant, foreign, now) {
		t.Fatal("a foreign host authorized fence readback")
	}
	for _, trial := range []struct {
		name       string
		before     func(*PostgresRollbackFencedPair)
		after      func(*PostgresRollbackFencedPair)
		staleRoute bool
		takeover   bool
		wantReads  int
		ok         bool
	}{
		{name: "both exact stopped identities and unchanged route", wantReads: 2, ok: true},
		{name: "shutdown stopped after original deadline under takeover", takeover: true, wantReads: 2, ok: true},
		{name: "takeover shutdown stopped at lease expiry", takeover: true, wantReads: 1, before: func(pair *PostgresRollbackFencedPair) {
			pair.Candidate.FinishedAt = now.Add(-time.Millisecond)
		}},
		{name: "stale route cannot complete original fence", staleRoute: true, wantReads: 2},
		{name: "candidate exited before shutdown admission", wantReads: 1, before: func(pair *PostgresRollbackFencedPair) {
			pair.Candidate.FinishedAt = scope.ShutdownAdmittedAt.Add(-time.Nanosecond)
		}},
		{name: "candidate exited at original deadline", wantReads: 1, before: func(pair *PostgresRollbackFencedPair) {
			pair.Candidate.FinishedAt = deadline
		}},
		{name: "candidate still running after consumed shutdown", wantReads: 1, before: func(pair *PostgresRollbackFencedPair) {
			pair.Candidate.Status = backingfence.Running
		}},
		{name: "replacement storage changes during route read", wantReads: 2, after: func(pair *PostgresRollbackFencedPair) {
			pair.CandidateData.Inode++
		}},
		{name: "original restart no longer disabled", wantReads: 2, after: func(pair *PostgresRollbackFencedPair) {
			pair.Original.RestartDisabled = false
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			scope := scope
			if trial.takeover {
				scope.Takeover = executionplan.ManagedPostgresRollbackShutdownTakeoverScope{
					PreflightRevision: scope.PreflightRevision, GrantRevision: scope.GrantRevision,
					DisabledRevision: scope.DisabledRevision, DisabledAdmittedAt: grant.AdmittedAt.Add(time.Nanosecond),
					Recovery: executionplan.ManagedPostgresRollbackServingRecovery{Actor: replacement,
						Revision: scope.DisabledRevision + 1, AdmittedAt: deadline.Add(time.Second), ExpiresAt: now.Add(-time.Millisecond)},
				}
				scope.ShutdownRevision++
				scope.ShutdownAdmittedAt = scope.Takeover.Recovery.AdmittedAt.Add(time.Nanosecond)
				scope.Recovery.Revision++
				scope.Recovery.AdmittedAt = now
				scope.Recovery.ExpiresAt = now.Add(time.Minute)
			}
			if !validManagedPostgresRollbackFenceRecovery(input, grant, scope, now) {
				t.Fatal("exact consumed shutdown was rejected before observation")
			}
			var reads int
			read := managedPostgresRollbackFenceReads{
				inspect: func(context.Context) (PostgresRollbackFencedPair, error) {
					reads++
					pair := PostgresRollbackFencedPair{
						Original:      fixture.OriginalFence,
						OriginalData:  fixture.OriginalStorage,
						CandidateData: fixture.Current.PrimaryStorage,
						Candidate: backingfence.Observation{
							ContainerID: fixture.Current.Primary.ContainerID, StartedAt: fixture.Current.Primary.StartedAt,
							FinishedAt: scope.ShutdownAdmittedAt.Add(
								time.Nanosecond,
							), Status: backingfence.Exited, RestartDisabled: true,
						},
					}
					if reads == 1 && trial.before != nil {
						trial.before(&pair)
					}
					if reads == 2 && trial.after != nil {
						trial.after(&pair)
					}
					return pair, nil
				},
				route: func(_ context.Context, running bool) (backingendpoint.ManagedObservation, error) {
					if running {
						t.Fatal("readback allowed a live candidate on the private bridge")
					}
					epoch := fixture.Current.Route.Generation
					oldRoute := backingendpoint.ManagedObservation{
						ActiveGeneration:  epoch,
						SavedGeneration:   epoch,
						RestartGeneration: epoch,
					}
					if trial.staleRoute {
						oldRoute.RestartGeneration--
					}
					return oldRoute, nil
				},
			}
			proof := workexecution.Input{ID: "rollback", SHA256: strings.Repeat("a", 64)}
			seen, err := observeManagedPostgresRollbackFenceRecovery(t.Context(), input, grant, scope, proof, read)
			if (err == nil) != trial.ok || reads != trial.wantReads || input.Attempt.Deadline != deadline {
				t.Fatalf("read-only fence result=%+v err=%v reads=%d", seen, err, reads)
			}
			if trial.ok &&
				(seen.ObservedAt.Before(deadline) || seen.PreflightEvidence != proof || !seen.Candidate.Fenced() ||
					seen.GrantRevision != grant.Revision || !seen.Route.Converged(fixture.Current.Route.Generation)) {
				t.Fatalf("late observation lost the original fence identity: %+v", seen)
			}
		})
	}
}
