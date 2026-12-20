package backupruntime

import (
	"context"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func TestManagedCandidateAddressRejectsUnboundRuntimeBeforeDocker(t *testing.T) {
	fixture, _, _ := managedEndpointSwitchFixture(t)
	progress, err := fixture.Plan.NewCutover(fixture.Attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = progress.Begin(fixture.Plan)
	if err != nil {
		t.Fatal(err)
	}
	input := ManagedCandidateAddressInput{Attempt: fixture.Attempt, Plan: fixture.Plan, Progress: progress,
		GrantRevision: fixture.GrantRevision, Reviewed: fixture.Reviewed, AuthorityInput: fixture.AuthorityInput,
		RuntimeInput: []byte("differs from captured candidate"),
	}
	reader := unusedManagedCandidateAddressReader{t}
	if _, err := requireManagedPostgresCandidateAddress(t.Context(), reader, input.Attempt.Executor, input); err == nil {
		t.Fatal("foreign runtime bytes passed the candidate address gate")
	}
	input.Progress = fixture.Progress
	if _, err := requireManagedPostgresCandidateAddress(t.Context(), reader, input.Attempt.Executor, input); err == nil {
		t.Fatal("SwitchEndpoint was used as the earlier VerifyCandidate grant")
	}
	input.Progress = progress
	replacement := input.Attempt.Executor
	replacement.Generation++
	if _, err := requireManagedPostgresCandidateAddress(t.Context(), reader, replacement, input); err == nil {
		t.Fatal("foreign Agent generation used the original VerifyCandidate grant")
	}
}

type unusedManagedCandidateAddressReader struct{ t *testing.T }

func (reader unusedManagedCandidateAddressReader) InspectCandidateAddress(context.Context, backingchange.Plan,
	backingchange.ManagedEndpointAuthority,
) (backingproxy.CandidateAddressObservation, error) {
	reader.t.Fatal("an unauthenticated candidate address reached Docker")
	return backingproxy.CandidateAddressObservation{}, nil
}
