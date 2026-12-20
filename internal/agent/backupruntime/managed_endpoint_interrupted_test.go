package backupruntime

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func TestInterruptedManagedEndpointReopensOnlyConvergedSuccessor(t *testing.T) {
	for _, trial := range []struct {
		name                string
		badHealth           bool
		restartedPostmaster bool
		oldRoute            bool
		secondFence         bool
		continued           bool
		wrongMutationTarget bool
		wantReads           []string
		wantWrites          int
	}{
		{name: "lost reply after convergence", wantReads: []string{"fence", "health", "route", "fence"}},
		{name: "replaced candidate", badHealth: true, wantReads: []string{"fence", "health"}},
		{name: "previous restart route still present", oldRoute: true, wantReads: []string{"fence", "health", "route"}},
		{name: "prior loses fence during readback", secondFence: true, wantReads: []string{"fence", "health", "route", "fence"}},
		{name: "continuation finishes the same transition", continued: true,
			wantReads: []string{"fence", "health", "continue", "fence", "health", "fence", "fence"}, wantWrites: 1},
		{name: "continuation cannot switch after postmaster restart", continued: true, restartedPostmaster: true,
			wantReads: []string{"fence", "health", "continue", "fence", "health"}},
		{name: "continuation cannot mutate after the fence is lost", continued: true, secondFence: true,
			wantReads: []string{"fence", "health", "continue", "fence"}},
		{name: "continuation cannot mutate a different target", continued: true, wrongMutationTarget: true,
			wantReads: []string{"fence", "health", "continue"}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			original, admission, receipt := managedEndpointSwitchFixture(t)
			admission.Replay = true
			input := InterruptedManagedEndpointSwitchInput{
				Forward: original.Attempt, Candidate: original.Candidate, Admission: admission,
				Bound: executionplan.BoundBackingChange{ManagedEndpoint: &original.Reviewed},
			}
			if trial.continued {
				input.ContinuationRevision = admission.Revision + 1
				input.ContinuationExpiresAt = admission.AdmittedAt.Add(time.Minute)
			}
			// A replacement read window may be after the original authority
			// window, but dispatch must have been recorded within it.
			input.Forward.Deadline = admission.AdmittedAt.Add(time.Nanosecond)
			selected, err := openManagedEndpointSwitch(ManagedEndpointSwitchInput{
				Attempt: input.Forward, Plan: original.Plan, Progress: original.Progress, GrantRevision: original.GrantRevision,
				Reviewed: original.Reviewed, AuthorityInput: original.AuthorityInput, Candidate: original.Candidate,
			}, admission.AdmittedAt)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var reads []string
			writes := 0
			report, err := readInterruptedManagedEndpointSwitch(ctx, input, selected, interruptedManagedEndpointReaders{
				fence: func(context.Context) error {
					reads = append(reads, "fence")
					if trial.secondFence && len(reads) == 4 {
						return errors.New("retained original is running")
					}
					return nil
				},
				health: func(context.Context) (composehelper.ServingPostgresRestore, error) {
					reads = append(reads, "health")
					candidate := input.Candidate
					if trial.badHealth {
						candidate.Prepared.DataInode++
					}
					postmaster := candidate.StartedAt
					if trial.restartedPostmaster && len(reads) == 5 {
						postmaster = postmaster.Add(time.Nanosecond)
					}
					return composehelper.ServingPostgresRestore{
						Started: candidate, ServerVersion: "16.11", PostmasterStartedAt: postmaster,
						VerifiedAt: time.Now().UTC(),
					}, nil
				},
				route: func(_ context.Context, actual backingproxy.Selection, transition backingendpoint.ManagedTransition) (backingproxy.Receipt, error) {
					reads = append(reads, "route")
					if actual != selected || transition != admission.Authority.Transition {
						t.Fatal("proxy observer used a different private route or runtime")
					}
					if trial.oldRoute {
						receipt.Observation.RestartGeneration = transition.Before.Generation
					}
					return receipt, nil
				},
				continueRoute: func(ctx context.Context, actual backingproxy.Selection, transition backingendpoint.ManagedTransition,
					beforeMutation backingproxy.RecordMutation,
				) (backingproxy.Receipt, error) {
					reads = append(reads, "continue")
					if trial.wrongMutationTarget {
						actual.Destination.ContainerID = actual.Proxy.ContainerID
					}
					if err := beforeMutation(ctx, actual, transition); err != nil {
						return backingproxy.Receipt{}, err
					}
					writes++
					return receipt, nil
				},
			})
			if !slices.Equal(reads, trial.wantReads) {
				t.Fatalf("read order = %v, want %v", reads, trial.wantReads)
			}
			if writes != trial.wantWrites {
				t.Fatalf("writes = %d, want %d", writes, trial.wantWrites)
			}
			if trial.badHealth || trial.oldRoute || trial.secondFence || trial.wrongMutationTarget ||
				trial.restartedPostmaster {
				if err == nil || report != (backingchange.ManagedEndpointSwitchReport{}) {
					t.Fatalf("unsafe readback returned a switch report: %v, %v", report, err)
				}
				return
			}
			if err != nil || report.GrantRevision != admission.GrantRevision ||
				report.DispatchRevision != admission.Revision ||
				report.Candidate != admission.Effect.Target ||
				report.ConfigSHA256 != receipt.ConfigSHA256 ||
				!report.ObservedAt.After(input.Forward.Deadline) {
				t.Fatalf("exact late switch readback was lost: %v, %v", report, err)
			}
		})
	}
}

func TestInterruptedManagedEndpointDispatchAfterDeadlineRequiresBoundContinuation(t *testing.T) {
	captured, admission, _ := managedEndpointSwitchFixture(t)
	admission.AdmittedAt = captured.Attempt.Deadline.Add(time.Second)
	input := InterruptedManagedEndpointSwitchInput{
		Forward:   captured.Attempt,
		Candidate: captured.Candidate,
		Admission: admission,
	}
	now := admission.AdmittedAt.Add(time.Second)
	if validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("late dispatch accepted without a continuation")
	}
	input.ContinuationRevision, input.ContinuationExpiresAt = admission.Revision, now.Add(time.Minute)
	if !validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("exact late first dispatch was rejected")
	}
	input.ContinuationExpiresAt = admission.AdmittedAt.Add(2*time.Minute + time.Nanosecond)
	if validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("late first dispatch accepted an unbounded lease")
	}
	now = now.Add(3 * time.Minute)
	input.ContinuationRevision++
	input.ContinuationExpiresAt = now.Add(time.Minute)
	if !validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("a renewed continuation could not carry the original late dispatch")
	}
	input.ContinuationExpiresAt = now
	if validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("expired continuation accepted")
	}
	input.ContinuationExpiresAt = now.Add(time.Minute)
	input.ContinuationRevision = admission.Revision - 1
	if validInterruptedManagedEndpointAdmission(input, captured, now) {
		t.Fatal("continuation earlier than dispatch accepted")
	}
}
