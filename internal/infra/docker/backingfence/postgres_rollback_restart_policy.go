package backingfence

import "github.com/moby/moby/api/types/container"

func postgresRollbackRestartMatches(observed container.RestartPolicy, approved RestartPolicy, restored bool) bool {
	if !restored {
		return observed == (container.RestartPolicy{Name: container.RestartPolicyDisabled})
	}
	if approved.Name == "" {
		approved.Name = string(container.RestartPolicyDisabled)
	}
	return observed == dockerRestartPolicy(approved)
}
