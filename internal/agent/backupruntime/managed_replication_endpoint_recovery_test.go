package backupruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedReplicationContinuationRequiresLiveLeaseAndExactActivation(t *testing.T) {
	for _, trial := range []struct {
		name       string
		expired    bool
		failCheck  int
		wantChecks int
		wantWrites int
	}{
		{name: "started after forward expiry", wantChecks: 3, wantWrites: 1},
		{name: "expired continuation", expired: true},
		{name: "original reappeared before mutation", failCheck: 2, wantChecks: 2},
		{name: "candidate changed after mutation", failCheck: 3, wantChecks: 3, wantWrites: 1},
	} {
		t.Run(trial.name, func(t *testing.T) {
			input, admission, observed := managedEndpointSwitchFixtureFor(t, backingchange.ChangeRuntime)
			input.Attempt.Deadline = input.Candidate.StartedAt.Add(-time.Second)
			admission.Replay = true
			expiry := admission.AdmittedAt.Add(time.Minute)
			if trial.expired {
				expiry = admission.AdmittedAt.Add(-time.Second)
			}
			engine := &managedEndpointTestEngine{observation: observed, attested: func(actual backingproxy.Selection,
				transition backingendpoint.ManagedTransition,
			) {
				if actual.Destination.ContainerID != input.Candidate.Prepared.ContainerID ||
					transition != input.Reviewed.Transition {
					t.Fatal("proxy did not receive the exact activated destination")
				}
			}}
			checks := 0
			report, err := continueManagedPostgresReplicationSwitch(t.Context(), engine, input, admission,
				admission.Revision+1, expiry, func(ctx context.Context) error {
					checks++
					deadline, ok := ctx.Deadline()
					if !ok || !deadline.Equal(expiry) {
						t.Fatal("host attestation escaped the continuation deadline")
					}
					if checks == trial.failCheck {
						return errors.New("activated database pair changed")
					}
					return nil
				})
			wantError := trial.expired || trial.failCheck != 0
			if (err != nil) != wantError || engine.writes != trial.wantWrites || checks != trial.wantChecks {
				t.Fatalf("unexpected continuation result, writes=%d checks=%d error=%v", engine.writes, checks, err)
			}
			if !wantError && engine.reads != 1 {
				t.Fatal("proxy convergence was not read back after the final database attestation")
			}
			if !wantError &&
				(report.DispatchRevision != admission.Revision || report.ConfigSHA256 != observed.ConfigSHA256 ||
					report.Candidate != input.Progress.Pending.Target || !report.ObservedAt.Before(expiry)) {
				t.Fatalf("continuation returned the wrong observation: %+v", report)
			}
		})
	}
}
