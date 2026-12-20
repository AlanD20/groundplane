package environmentfence

import "github.com/AlanD20/groundplane/internal/common/workexecution"

// Scope carries the hierarchy already verified at the fence's read revision.
func (evidence Evidence) Scope() workexecution.Scope {
	scope := workexecution.Scope{EnvironmentID: evidence.environmentID}
	for _, condition := range evidence.conditions {
		switch condition.kind {
		case environmentMutationFenceProject:
			scope.ProjectID = condition.stableID
		case environmentMutationFenceTenant:
			scope.TenantID = condition.stableID
		}
	}
	return scope
}
