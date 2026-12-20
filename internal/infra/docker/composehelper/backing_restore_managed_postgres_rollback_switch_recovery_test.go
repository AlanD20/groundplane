package composehelper

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedPostgresRollbackSwitchRecoveryObservesOnlyExactConvergedRoute(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	reverse := backingendpoint.ManagedTransition{ServiceID: fixture.Current.ServiceID, Port: fixture.Current.Port,
		Before: fixture.Current.Route, After: fixture.Original.Route}
	reverse.After.Generation = reverse.Before.Generation + 1
	sealed, err := reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	settled := backingendpoint.ManagedObservation{ActiveGeneration: reverse.After.Generation,
		RestartGeneration: reverse.After.Generation, SavedGeneration: reverse.After.Generation}
	now := time.Now().UTC()
	start, deadline := now.Add(-time.Hour), now.Add(-time.Minute)
	old := workexecution.Identity{Executor: workexecution.Agent, HostID: fixture.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 2}
	replacement := old
	replacement.Generation++
	recovery := executionplan.ManagedPostgresRollbackServingRecovery{Actor: replacement, Revision: 45,
		AdmittedAt: now.Add(-time.Second), ExpiresAt: now.Add(time.Minute)}
	input := ManagedPostgresRollbackFenceInput{
		Attempt: workexecution.Attempt{Executor: old, StartedAt: &start, Deadline: deadline},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{
			Current: fixture.Current, Authority: backingchange.ManagedPostgresRollbackAuthority{Reverse: reverse},
			StartedRevision: 31, Started: &executionplan.ManagedPostgresRollbackStartedObservation{
				OriginalContainerID: fixture.Original.Primary.ContainerID, OriginalStartedAt: start.Add(time.Minute),
				OriginalEndpointID: strings.Repeat("f", 64),
			},
		},
	}
	grant := ManagedPostgresRollbackOriginalSwitchGrant{
		Revision:         40,
		DispatchRevision: 41,
		AdmittedAt:       deadline.Add(-time.Second),
	}
	if !validManagedPostgresRollbackSwitchRecovery(input, grant, recovery, now) {
		t.Fatal("replacement lease did not reopen its expired original switch")
	}
	undispatched := grant
	undispatched.DispatchRevision = 0
	if validManagedPostgresRollbackSwitchRecovery(input, undispatched, recovery, now) {
		t.Fatal("unconsumed switch reservation accepted as completed readback authority")
	}
	foreign := recovery
	foreign.Actor.HostID = ids.New(ids.KindHost)
	if validManagedPostgresRollbackSwitchRecovery(input, grant, foreign, now) {
		t.Fatal("foreign host could confirm the original switch")
	}
	failure := errors.New("process or route is unconfirmed")
	for _, trial := range []struct {
		name      string
		notActive bool
		badDigest bool
		routeTorn bool
		fenceLost bool
		sqlTorn   bool
		ok        bool
	}{
		{name: "both sides still exact and Envoy reads the reverse route", ok: true},
		{name: "switch still has old active generation", notActive: true},
		{name: "wrong restarted config", badDigest: true},
		{name: "route reverts during readback", routeTorn: true},
		{name: "replacement fence lost", fenceLost: true},
		{name: "postmaster changes after route converges", sqlTorn: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			var reconciles, healthChecks int
			read := managedPostgresRollbackOriginalSwitchReads{
				physical: func(context.Context) error {
					if trial.fenceLost {
						return failure
					}
					return nil
				},
				writable: func(context.Context) (ServingPostgresRestore, error) {
					healthChecks++
					started := input.Assignment.Started.OriginalStartedAt
					if trial.sqlTorn && healthChecks == 2 {
						started = started.Add(time.Second)
					}
					return ServingPostgresRestore{ServerVersion: "16.2", PostmasterStartedAt: started}, nil
				},
				route: func(context.Context) (backingendpoint.ManagedObservation, error) {
					seen := settled
					if trial.routeTorn {
						seen.ActiveGeneration--
					}
					return seen, nil
				},
				reconcile: func(context.Context) (backingproxy.Receipt, error) {
					reconciles++
					seen := settled
					if trial.notActive {
						seen.ActiveGeneration--
					}
					config := hex.EncodeToString(digest[:])
					if trial.badDigest {
						config = strings.Repeat("a", 64)
					}
					return backingproxy.Receipt{
						ContainerID:  fixture.Current.Proxy.ContainerID,
						StartedAt:    fixture.Current.Proxy.StartedAt,
						Observation:  seen,
						ConfigSHA256: config,
					}, nil
				},
			}
			observed, err := observeManagedPostgresRollbackSwitchRecovery(t.Context(), input, grant, recovery, read)
			if (err == nil) != trial.ok || reconciles != 1 || input.Attempt.Deadline != deadline {
				t.Fatalf("read only recovery outcome %+v, %v; reconciliations=%d", observed, err, reconciles)
			}
			if trial.ok && (observed.Recovery != recovery || observed.DispatchRevision != grant.DispatchRevision ||
				observed.OriginalEndpointID != input.Assignment.Started.OriginalEndpointID || observed.Route != settled ||
				observed.ObservedAt.Before(deadline)) {
				t.Fatalf("late observation lost its exact consumed switch: %+v", observed)
			}
		})
	}
}
