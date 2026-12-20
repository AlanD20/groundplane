package composehelper

import (
	"context"
	"errors"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedPostgresRollbackSwitchTakeoverRequiresFreshDispatchAndOriginalRoute(t *testing.T) {
	const leaseRevision = 42
	prior := backingendpoint.ManagedObservation{ActiveGeneration: 2, RestartGeneration: 2, SavedGeneration: 2}
	failure := errors.New("unconfirmed switch")
	for _, trial := range []struct {
		name          string
		notWritable   bool
		routeEarly    bool
		routeMoves    bool
		fenceMovesAt  int
		skipCallback  bool
		replayed      bool
		staleRevision bool
		cancelOnAck   bool
		lostResult    bool
		wantDispatch  int
		wantCalls     int
		ok            bool
	}{
		{name: "fresh dispatch activates only exact prior", wantDispatch: 1, wantCalls: 1, ok: true},
		{name: "still on standby", notWritable: true},
		{name: "initial route is not converged", routeEarly: true},
		{name: "proxy converges without a fresh dispatch callback", skipCallback: true},
		{name: "prior dispatch ACK is replayed", replayed: true, wantDispatch: 1},
		{name: "returned revision is not newer than the lease", staleRevision: true, wantDispatch: 1},
		{name: "lease is canceled during admission", cancelOnAck: true, wantDispatch: 1},
		{name: "previous route moves during admission", routeMoves: true, wantDispatch: 1},
		{name: "replacement fence lost before dispatch", fenceMovesAt: 1},
		{name: "replacement fence lost during admission", fenceMovesAt: 2, wantDispatch: 1},
		{name: "lost Envoy reply never repeats activation", lostResult: true, wantDispatch: 1, wantCalls: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			route := prior
			if trial.routeEarly {
				route.SavedGeneration++
			}
			var dispatches, writes, physical int
			read := managedPostgresRollbackOriginalSwitchReads{
				physical: func(context.Context) error {
					physical++
					if physical == trial.fenceMovesAt {
						return failure
					}
					return nil
				},
				writable: func(context.Context) (ServingPostgresRestore, error) {
					if trial.notWritable {
						return ServingPostgresRestore{}, failure
					}
					return ServingPostgresRestore{}, nil
				},
				route: func(context.Context) (backingendpoint.ManagedObservation, error) { return route, nil },
			}
			effects := managedPostgresRollbackOriginalSwitchEffects{managedPostgresRollbackOriginalSwitchReads: read,
				switchRoute: func(ctx context.Context, admit func(context.Context) error) (backingproxy.Receipt, error) {
					if trial.skipCallback {
						return backingproxy.Receipt{}, nil
					}
					if err := admit(ctx); err != nil {
						return backingproxy.Receipt{}, err
					}
					writes++
					if trial.lostResult {
						return backingproxy.Receipt{}, failure
					}
					return backingproxy.Receipt{}, nil
				}}
			err := applyManagedPostgresRollbackSwitchTakeover(ctx, prior, prior.ActiveGeneration, leaseRevision,
				func(context.Context) (int64, bool, error) {
					dispatches++
					if trial.routeMoves {
						route.RestartGeneration++
					}
					if trial.cancelOnAck {
						cancel()
					}
					if trial.staleRevision {
						return leaseRevision, true, nil
					}
					return leaseRevision + 1, !trial.replayed, nil
				}, effects)
			if (err == nil) != trial.ok || dispatches != trial.wantDispatch || writes != trial.wantCalls ||
				trial.lostResult && !errors.Is(err, failure) {
				t.Fatalf("switch takeover err=%v dispatches=%d activations=%d", err, dispatches, writes)
			}
		})
	}
}
