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
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedPostgresRollbackSwitchRequiresReadyPairAndFreshDispatch(t *testing.T) {
	fixture := managedPostgresRollbackPreflightFixture(t)
	reverse := backingendpoint.ManagedTransition{ServiceID: fixture.Current.ServiceID, Port: fixture.Current.Port,
		Before: fixture.Current.Route, After: fixture.Original.Route}
	reverse.After.Generation = reverse.Before.Generation + 1
	sealed, err := reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	generations := func(number uint64) backingendpoint.ManagedObservation {
		return backingendpoint.ManagedObservation{
			ActiveGeneration:  number,
			RestartGeneration: number,
			SavedGeneration:   number,
		}
	}
	before, after := generations(reverse.Before.Generation), generations(reverse.After.Generation)
	now := time.Now().UTC()
	input := ManagedPostgresRollbackFenceInput{Attempt: workexecution.Attempt{Deadline: now.Add(time.Minute)},
		Assignment: executionplan.ManagedPostgresRollbackAssignment{
			Current: fixture.Current, Authority: backingchange.ManagedPostgresRollbackAuthority{Reverse: reverse},
			StartedRevision: 31, StartedProof: workexecution.Input{ID: "rollback", SHA256: strings.Repeat("a", 64)},
			Started: &executionplan.ManagedPostgresRollbackStartedObservation{Route: before,
				OriginalContainerID: fixture.Original.Primary.ContainerID, OriginalStartedAt: now.Add(-time.Minute),
				OriginalEndpointID: strings.Repeat("f", 64)},
		}}
	failure := errors.New("unconfirmed rollback")
	for _, trial := range []struct {
		name          string
		reserved      bool
		replayed      bool
		activated     bool
		activateOnACK bool
		writable      bool
		unknownAck    bool
		fenceMovesAt  int
		changesHealth bool
		badDigest     bool
		wantWrites    int
		wantDispatch  int
		wantSuccess   bool
	}{
		{name: "ready pair fresh dispatch", writable: true, wantWrites: 1, wantDispatch: 1, wantSuccess: true},
		{name: "read only PostgreSQL", wantSuccess: false},
		{name: "lost activation ACK", writable: true, unknownAck: true, wantDispatch: 1},
		{name: "lost dispatch ACK replays without another write", writable: true, replayed: true, activateOnACK: true, wantDispatch: 1, wantSuccess: true},
		{name: "replayed dispatch while before route remains in place", writable: true, replayed: true, wantDispatch: 1},
		{name: "known dispatch and exact successor observed", writable: true, reserved: true, activated: true, wantSuccess: true},
		{name: "known dispatch and old route remains active", writable: true, reserved: true},
		{name: "candidate reappears after dispatch admission", writable: true, fenceMovesAt: 2, wantDispatch: 1},
		{name: "candidate reappears after activation", writable: true, fenceMovesAt: 3, wantWrites: 1, wantDispatch: 1},
		{name: "wrong restarted config", writable: true, reserved: true, activated: true, badDigest: true},
		{name: "PostgreSQL process changes across switch", writable: true, changesHealth: true, wantWrites: 1, wantDispatch: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			grant := ManagedPostgresRollbackOriginalSwitchGrant{Revision: 41, AdmittedAt: now}
			if trial.reserved {
				grant.DispatchRevision = 42
			}
			route := before
			if trial.activated {
				route = after
			}
			readReceipt := func() (backingproxy.Receipt, error) {
				if route != after {
					return backingproxy.Receipt{}, failure
				}
				config := hex.EncodeToString(digest[:])
				if trial.badDigest {
					config = strings.Repeat("d", 64)
				}
				return backingproxy.Receipt{
					ContainerID:  fixture.Current.Proxy.ContainerID,
					StartedAt:    fixture.Current.Proxy.StartedAt,
					Observation:  route,
					ConfigSHA256: config,
				}, nil
			}
			var dispatches, writes, reads, healthChecks int
			readback, err := switchManagedPostgresRollbackOriginal(
				t.Context(),
				input,
				grant,
				func(context.Context) (int64, bool, error) {
					dispatches++
					if trial.activateOnACK {
						route = after
					}
					if trial.unknownAck {
						return 0, false, failure
					}
					return 42, !trial.replayed, nil
				},
				managedPostgresRollbackOriginalSwitchEffects{
					managedPostgresRollbackOriginalSwitchReads: managedPostgresRollbackOriginalSwitchReads{
						physical: func(context.Context) error {
							reads++
							if trial.fenceMovesAt == reads {
								return failure
							}
							return nil
						},
						writable: func(context.Context) (ServingPostgresRestore, error) {
							healthChecks++
							if !trial.writable {
								return ServingPostgresRestore{}, failure
							}
							proof := ServingPostgresRestore{
								ServerVersion:       "16.2",
								PostmasterStartedAt: input.Assignment.Started.OriginalStartedAt,
							}
							if trial.changesHealth && healthChecks == 2 {
								proof.PostmasterStartedAt = proof.PostmasterStartedAt.Add(time.Second)
							}
							return proof, nil
						},
						route:     func(context.Context) (backingendpoint.ManagedObservation, error) { return route, nil },
						reconcile: func(context.Context) (backingproxy.Receipt, error) { return readReceipt() },
					},
					switchRoute: func(ctx context.Context, admit func(context.Context) error) (backingproxy.Receipt, error) {
						if err := admit(ctx); err != nil {
							return backingproxy.Receipt{}, err
						}
						writes++
						route = after
						return readReceipt()
					},
				},
			)
			if (err == nil) != trial.wantSuccess || dispatches != trial.wantDispatch || writes != trial.wantWrites {
				t.Fatalf("readback=%+v err=%v dispatches=%d writes=%d", readback, err, dispatches, writes)
			}
			if trial.wantSuccess &&
				(readback.DispatchRevision != 42 || readback.GrantRevision != grant.Revision || readback.Route != after ||
					readback.OriginalEndpointID != input.Assignment.Started.OriginalEndpointID) {
				t.Fatalf("readback lost exact dispatch or endpoint: %+v", readback)
			}
		})
	}
}
