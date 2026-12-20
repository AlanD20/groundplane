package backingfence

import (
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestPostgresRollbackRestartReadbackBindsRetryCount(t *testing.T) {
	approved := RestartPolicy{Name: "on-failure", MaximumRetryCount: 5}
	actual := container.RestartPolicy{Name: container.RestartPolicyOnFailure, MaximumRetryCount: 5}
	if !postgresRollbackRestartMatches(actual, approved, true) ||
		postgresRollbackRestartMatches(actual, approved, false) {
		t.Fatal("exact approved policy was not confined to restored readback")
	}
	actual.MaximumRetryCount--
	if postgresRollbackRestartMatches(actual, approved, true) {
		t.Fatal("a policy with the same name and different retry count matched")
	}
	disabled := container.RestartPolicy{Name: container.RestartPolicyDisabled}
	if !postgresRollbackRestartMatches(disabled, approved, false) ||
		postgresRollbackRestartMatches(disabled, approved, true) {
		t.Fatal("disabled policy was accepted as an active restored policy")
	}
}
