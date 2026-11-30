//go:build linux

package agentownership

import (
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// CheckRestoration binds failed-attempt cleanup or a separate Group or Git
// restoration to the exact active local worker. A successful source is already
// terminal and its local worker must have left before a separate restoration.
func (lease *Lease) CheckRestoration(input releaseexecution.RecoveryInput) error {
	if err := input.ValidateIdentity(); err != nil {
		return err
	}
	if !input.SeparateRestoration() {
		return lease.CheckRecovery(input.Forward, input.Input.Attempt)
	}
	if err := lease.Check(); err != nil {
		return err
	}
	lease.mu.Lock()
	defer lease.mu.Unlock()
	current, exists := lease.active[input.Input.Attempt.WorkItemID]
	_, sourceRunning := lease.active[input.Forward.WorkItemID]
	edgeRunning := false
	if input.Git != nil {
		_, edgeRunning = lease.active[input.Git.EdgeWorkItemID()]
	}
	if lease.closed || !lease.held || sourceRunning || edgeRunning || !exists ||
		!workexecution.SameAssignment(current, input.Input.Attempt) {
		return errs.New(
			errs.KindStateConflict,
			"Release restoration must exclusively own its local worker after the captured work stops executing",
		)
	}
	return nil
}
