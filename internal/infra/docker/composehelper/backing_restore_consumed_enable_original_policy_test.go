package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestPostgresConsumedEnableOriginalPolicyOneMutation(t *testing.T) {
	for _, scenario := range []struct {
		name            string
		replay, lostAck bool
		expire, drift   bool
		want            []string
	}{
		{name: "fresh", want: []string{"inspect fenced policy", "admit", "inspect fenced policy", "update", "inspect restored policy"}},
		{name: "lost Docker ACK", lostAck: true, want: []string{"inspect fenced policy", "admit", "inspect fenced policy", "update", "inspect restored policy"}},
		{name: "current policy absent on replay", replay: true, want: []string{"inspect restored policy"}},
		{name: "admission expires before update", expire: true, want: []string{"inspect fenced policy", "admit", "inspect fenced policy"}},
		{name: "primary changed before update", drift: true, want: []string{"inspect fenced policy", "admit", "inspect fenced policy"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			admittedAt := time.Now().UTC().Add(-time.Second)
			base := postgresConsumedEnableOriginalFixture()
			started := postgresConsumedEnableOriginalStartedFixture(
				base,
				PostgresConsumedEnableOriginalGrant{AdmittedAt: admittedAt.Add(-time.Second)},
			)
			input := PostgresConsumedEnableOriginalPolicyInput{
				RunningRevision:   40,
				RunningRecordedAt: admittedAt.Add(-time.Millisecond),
				Serving:           PostgresConsumedEnableOriginalServing{Original: started},
			}
			policy := backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 4}
			grant := PostgresConsumedEnableOriginalPolicyGrant{RunningRevision: 40, Revision: 41, Policy: policy,
				AdmittedAt: admittedAt, ExpiresAt: admittedAt.Add(time.Minute), Replay: scenario.replay}
			var calls []string
			changed := false
			effects := postgresConsumedEnableOriginalPolicyEffects{
				approved: policy,
				inspect: func(ctx context.Context, restored bool) (executionplan.PostgresRollbackStartedRuntime, error) {
					if restored {
						calls = append(calls, "inspect restored policy")
						if !changed {
							return executionplan.PostgresRollbackStartedRuntime{}, errors.New("policy still disabled")
						}
						return started, nil
					}
					calls = append(calls, "inspect fenced policy")
					if len(calls) == 3 && scenario.expire {
						<-ctx.Done()
					}
					if len(calls) == 3 && scenario.drift {
						modified := started
						modified.StartedAt = started.StartedAt.Add(time.Second)
						return modified, nil
					}
					return started, nil
				},
				update: func(_ context.Context, id string, approved backingchange.RestartPolicy) error {
					calls = append(calls, "update")
					if id != started.ContainerID || approved != policy {
						t.Fatalf("changed unapproved target %q or policy %+v", id, approved)
					}
					changed = true
					if scenario.lostAck {
						return errors.New("lost Docker ACK")
					}
					return nil
				},
			}
			var got PostgresConsumedEnableOriginalPolicyReadback
			var err error
			if scenario.replay {
				got, err = readConsumedEnableOriginalPolicy(ctx, input, effects, grant)
			} else {
				got, err = restoreConsumedEnableOriginalPolicy(ctx, input,
					func(_ context.Context, seen PostgresConsumedEnableOriginalPolicyObservation) (PostgresConsumedEnableOriginalPolicyGrant, error) {
						calls = append(calls, "admit")
						if seen.RunningRevision != input.RunningRevision || seen.Original != started || !seen.CandidateAbsent {
							t.Fatalf("incorrect policy preflight %+v", seen)
						}
						grant.AdmittedAt = seen.ObservedAt
						if scenario.expire {
							grant.ExpiresAt = grant.AdmittedAt.Add(time.Millisecond)
						}
						return grant, nil
					}, effects)
			}
			if !slices.Equal(calls, scenario.want) {
				t.Fatalf("effects %v, want %v", calls, scenario.want)
			}
			if scenario.replay || scenario.expire || scenario.drift {
				if err == nil || got != (PostgresConsumedEnableOriginalPolicyReadback{}) {
					t.Fatalf("unsafe policy proof %+v, %v", got, err)
				}
				return
			}
			if err != nil || got.Original != started || !got.CandidateAbsent || got.ActionRevision != grant.Revision ||
				got.Policy != policy {
				t.Fatalf("wrong policy proof %+v, %v", got, err)
			}
		})
	}
}
